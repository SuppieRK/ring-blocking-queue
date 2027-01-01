package io.github.suppierk.concurrent;

import com.sun.management.OperatingSystemMXBean;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

// Runs the queue under changing load until the time is over or a check fails. Every load phase
// consists of rounds. A round ends when all its jobs have run, and nobody inserts anything until
// then, so no later insertion can repair a missed wake-up.
final class Soak {
  private static final OperatingSystemMXBean OS =
      ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);
  private static final long CYCLE_STEP = 0x9E3779B97F4A7C15L;
  private static final long HEAP_LIMIT = 16L << 20;
  private static final double IDLE_CPU_LIMIT = 10;

  private final SoakMonitor monitor;
  private final Path directory;
  private final double phaseSeconds;
  private final Subject standard;
  private final Subject restless;
  private final Map<String, Delays> delays;
  private final long[] sequences;
  private final List<Long> heaps;
  private double highestIdleCpu;
  private double idleCpuTotal;
  private long longestShrink;

  private Soak(SoakMonitor monitor, Path directory, String variant, double phaseSeconds) {
    this.monitor = monitor;
    this.directory = directory;
    this.phaseSeconds = phaseSeconds;
    this.standard = Subject.standard(variant);
    this.restless = Subject.restless(variant);
    this.delays = new TreeMap<>();
    this.sequences = new long[Job.MAX_PRODUCERS];
    this.heaps = new ArrayList<>();
  }

  // Arguments have the form name=value.
  public static void main(String[] args) throws Exception {
    Map<String, String> options = options(args);
    final long seed = Long.parseLong(options.get("seed"));
    final double minutes = Double.parseDouble(options.get("minutes"));
    Path directory = Files.createDirectories(Path.of(options.get("out")).toAbsolutePath());
    Files.deleteIfExists(directory.resolve("failure.txt"));

    var monitor = new SoakMonitor(directory, Boolean.parseBoolean(options.get("heapDump")));
    monitor.start();
    monitor.log("START " + options);
    monitor.log(machine());

    var soak =
        new Soak(
            monitor, directory, options.get("queue"), Double.parseDouble(options.get("phase")));
    final long start = System.nanoTime();
    long cycle = Long.parseLong(options.get("cycle"));
    while (System.nanoTime() - start < minutes * 60e9) {
      soak.cycle(cycle, new SplittableRandom(seed + cycle * CYCLE_STEP));
      soak.summarize((System.nanoTime() - start) / 60e9);
      cycle++;
    }
    monitor.log("PASSED %s".formatted(monitor.totals()));
    System.exit(0);
  }

  private static Map<String, String> options(String[] args) {
    var options = new HashMap<String, String>();
    options.put("queue", "event-ring");
    options.put("minutes", "5");
    options.put("seed", Long.toString(System.nanoTime()));
    options.put("cycle", "0");
    options.put("phase", "8");
    options.put("heapDump", "true");
    options.put("out", "build/soak");

    for (String arg : args) {
      String[] pair = arg.split("=", 2);
      if (pair.length != 2 || options.replace(pair[0], pair[1]) == null) {
        throw new IllegalArgumentException(
            "Unknown option " + arg + ", expected " + options.keySet());
      }
    }
    return options;
  }

  private static String machine() {
    return "MACHINE %s %s, %s %s, %d processors, %s"
        .formatted(
            System.getProperty("java.vm.name"),
            System.getProperty("java.vm.version"),
            System.getProperty("os.name"),
            System.getProperty("os.version"),
            Runtime.getRuntime().availableProcessors(),
            ManagementFactory.getRuntimeMXBean().getInputArguments());
  }

  private void cycle(long number, SplittableRandom random) throws Exception {
    final Subject subject = random.nextInt(3) == 0 ? restless : standard;
    final int cpus = Runtime.getRuntime().availableProcessors();
    final int size = pick(random, 1, 2, 4, cpus, 2 * cpus, 64, 200, 256);
    final int producers = Math.min(cpus, pick(random, 1, 1, 2, 4, Job.MAX_PRODUCERS));
    final Workers workers =
        random.nextInt(3) == 0
            ? new PlainWorkers(monitor, subject, Math.min(size, 64), random.split())
            : new PoolWorkers(subject, size, random.split());
    monitor.observe(subject, workers);

    var line = new StringBuilder("cycle=%d queue=%s ".formatted(number, subject.name));
    line.append("producers=%d %s |".formatted(producers, workers.describe()));
    var phases = new ArrayList<>(List.of(Phase.Kind.values()));
    while (!phases.isEmpty()) {
      var kind = phases.remove(random.nextInt(phases.size()));
      run(kind, number, subject, workers, producers, random, line);
    }

    idle(number, subject, workers, random, line);
    monitor.log(line.toString());
    stop(workers, subject);
  }

  private static int pick(SplittableRandom random, int... values) {
    return values[random.nextInt(values.length)];
  }

  private void run(
      Phase.Kind kind,
      long cycle,
      Subject subject,
      Workers workers,
      int producers,
      SplittableRandom random,
      StringBuilder line)
      throws InterruptedException {
    Delays phaseDelays = delays.computeIfAbsent(subject.name + " " + kind, name -> new Delays());
    boolean backlog = kind == Phase.Kind.STEADY || kind == Phase.Kind.BURST;
    monitor.enter("cycle=%d phase=%s".formatted(cycle, kind), phaseDelays, backlog);

    long nanos = (long) (phaseSeconds * 1e9 * random.nextDouble(0.5, 1.5));
    var phase = new Phase(monitor, workers, kind, producers, nanos, random.split());
    phase.run(sequences);
    String longest = Delays.time(phaseDelays.endPhase(phase.rounds()));
    line.append(" %s rounds=%d max=%s".formatted(kind, phase.rounds(), longest));
  }

  // Nothing here calls the queue. The waiting consumers have to shrink it on their own.
  private void idle(
      long cycle, Subject subject, Workers workers, SplittableRandom random, StringBuilder line)
      throws InterruptedException {
    monitor.enter("cycle=%d phase=IDLE".formatted(cycle), new Delays(), false);
    final long start = System.nanoTime();
    // A consumer that finds the lock taken tries again after another retention.
    final long shrinkLimit = 2 * subject.retentionNanos + TimeUnit.SECONDS.toNanos(3);
    while (!subject.hasInitialCapacity()) {
      if (System.nanoTime() - start > shrinkLimit) {
        monitor.fail("NO_SHRINK", "The array still has %d slots".formatted(subject.capacity()));
      }

      TimeUnit.MILLISECONDS.sleep(50);
    }
    final long shrink = System.nanoTime() - start;
    longestShrink = Math.max(longestShrink, shrink);

    long minimum = phaseSeconds < 5 ? 0 : TimeUnit.SECONDS.toNanos(random.nextInt(5, 8));
    TimeUnit.NANOSECONDS.sleep(Math.max(0, minimum - shrink));
    checkWaiting(subject, workers);
    final double cpu = measureCpu();
    final long heap = measureHeap();
    line.append(
        " IDLE largest=%d shrink=%s cpu=%.2f%% heap=%.2fMB threads=%d | %s"
            .formatted(
                monitor.largestCapacity(),
                Delays.time(shrink),
                cpu,
                heap / 1048576.0,
                workers.expectedSleepers(),
                monitor.totals()));
  }

  private void checkWaiting(Subject subject, Workers workers) throws InterruptedException {
    if (!subject.isRing()) {
      return;
    }

    final long start = System.nanoTime();
    while (subject.selections() != 0
        || subject.sleepers() != workers.expectedSleepers()
        || subject.depth() != 0) {
      if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(3)) {
        monitor.fail(
            subject.selections() == 0 ? "SLEEPER_LIST" : "LEAKED_SELECTION",
            "depth=%d selections=%d listed=%d expected=%d"
                .formatted(
                    subject.depth(),
                    subject.selections(),
                    subject.sleepers(),
                    workers.expectedSleepers()));
      }

      TimeUnit.MILLISECONDS.sleep(1);
    }
  }

  // The CPU time of the whole process, in percent of one processor.
  private double measureCpu() throws InterruptedException {
    final long start = System.nanoTime();
    final long before = OS.getProcessCpuTime();
    TimeUnit.SECONDS.sleep(phaseSeconds < 5 ? 1 : 4);
    double percent = 100.0 * (OS.getProcessCpuTime() - before) / (System.nanoTime() - start);
    highestIdleCpu = Math.max(highestIdleCpu, percent);
    idleCpuTotal += percent;
    if (percent > IDLE_CPU_LIMIT) {
      monitor.fail("IDLE_CPU", "Idle workers use %.1f%% of a processor".formatted(percent));
    }

    return percent;
  }

  private long measureHeap() {
    System.gc();
    long used = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    heaps.add(used);
    if (used - heaps.getFirst() > HEAP_LIMIT) {
      monitor.fail("HEAP", "%d bytes live, first %d".formatted(used, heaps.getFirst()));
    }

    return used;
  }

  // Jetty interrupts its workers after 2.5 seconds, which would hide a missed wake-up.
  private void stop(Workers workers, Subject subject) throws Exception {
    final long pauses = monitor.pauses();
    final long start = System.nanoTime();
    workers.stop();
    long elapsed = System.nanoTime() - start;
    if (elapsed > TimeUnit.SECONDS.toNanos(2) && monitor.pauses() == pauses) {
      monitor.fail("STALL", "Stopping the workers took " + Delays.time(elapsed));
    }

    if (subject.depth() != 0) {
      monitor.fail("STALL", "Jobs remain after the workers have stopped");
    }
  }

  private void summarize(double minutes) throws IOException {
    var text = new StringBuilder("minutes=%.1f cycles=%d%n".formatted(minutes, heaps.size()));
    text.append("%s%n".formatted(monitor.totals()));
    delays.forEach((name, value) -> text.append("%s: %s%n".formatted(name, value.describe())));
    text.append(
        "longest wait for the initial capacity: %s%n".formatted(Delays.time(longestShrink)));
    text.append(
        "idle CPU: mean %.2f%%, highest %.2f%% of one processor%n"
            .formatted(idleCpuTotal / heaps.size(), highestIdleCpu));
    text.append("live heap in MB, median of each tenth of the run:");
    for (int i = 0; i < 10; i++) {
      var part = heaps.subList(i * heaps.size() / 10, (i + 1) * heaps.size() / 10);
      if (!part.isEmpty()) {
        long median = part.stream().sorted().toList().get(part.size() / 2);
        text.append(" %.2f".formatted(median / 1048576.0));
      }
    }
    Files.writeString(directory.resolve("summary.txt"), text.append("\n"));
  }

  // Every order of magnitude between the limits is equally likely.
  static long spread(SplittableRandom random, long from, long to) {
    return (long) Math.exp(random.nextDouble(Math.log(from), Math.log(to)));
  }

  // Sleeping takes much longer than asked for such short times, above all on Windows.
  static void pause(long nanos) {
    if (nanos > 200_000) {
      LockSupport.parkNanos(nanos);
      return;
    }

    long start = System.nanoTime();
    while (System.nanoTime() - start < nanos) {
      Thread.onSpinWait();
    }
  }

  // One load phase with its own producers.
  static final class Phase {
    enum Kind {
      STEADY,
      BURST,
      TRICKLE,
      RENDEZVOUS
    }

    private record Round(int jobs, long until, CountDownLatch gate, CountDownLatch meeting) {}

    private final SoakMonitor monitor;
    private final Workers workers;
    private final Kind kind;
    private final int producers;
    private final SplittableRandom random;
    private final long end;
    private final AtomicReference<Round> round;
    private final CyclicBarrier barrier;
    private long rounds;

    Phase(
        SoakMonitor monitor,
        Workers workers,
        Kind kind,
        int producers,
        long nanos,
        SplittableRandom random) {
      this.monitor = monitor;
      this.workers = workers;
      this.kind = kind;
      this.producers = producers;
      this.random = random;
      this.end = System.nanoTime() + nanos;
      this.round = new AtomicReference<>();
      this.barrier = new CyclicBarrier(producers, this::prepare);
    }

    long rounds() {
      return rounds;
    }

    void run(long[] sequences) throws InterruptedException {
      var threads = new ArrayList<Thread>();
      for (int i = 0; i < producers; i++) {
        final int producer = i;
        final var own = random.split();
        threads.add(
            Thread.ofPlatform()
                .daemon()
                .name("producer-" + i)
                .start(() -> produce(producer, sequences, own)));
      }
      for (Thread thread : threads) {
        thread.join();
      }
    }

    // The last producer to arrive runs this while the others wait.
    private void prepare() {
      awaitWorkers();
      if (System.nanoTime() - end >= 0) {
        round.set(null);
        return;
      }

      rounds++;
      workers.nextRound();
      // Workers need a few microseconds to fall asleep. Most gaps end around that moment.
      boolean rest = random.nextInt(50) == 0;
      pause(spread(random, 100, rest ? 50_000_000 : 200_000));
      round.set(plan());
    }

    private Round plan() {
      return switch (kind) {
        case STEADY ->
            new Round(0, System.nanoTime() + spread(random, 1_000_000, 1_000_000_000), null, null);
        case BURST -> {
          int jobs = (int) spread(random, 256, 200_000);
          yield new Round(
              jobs, 0, random.nextBoolean() ? new CountDownLatch(producers) : null, null);
        }
        case TRICKLE -> new Round(random.nextInt(1, producers + 1), 0, null, null);
        case RENDEZVOUS -> {
          int jobs = random.nextInt(1, workers.capacity() + 1);
          yield new Round(jobs, 0, null, new CountDownLatch(jobs));
        }
      };
    }

    private void awaitWorkers() {
      final long start = System.nanoTime();
      while (monitor.unfinished() != 0) {
        if (System.nanoTime() - start < 200_000) {
          Thread.onSpinWait();
        } else {
          LockSupport.parkNanos(20_000);
        }
      }
    }

    private void produce(int producer, long[] sequences, SplittableRandom own) {
      while (true) {
        try {
          barrier.await();
        } catch (InterruptedException | BrokenBarrierException error) {
          throw new IllegalStateException(error);
        }

        Round current = round.get();
        if (current == null) {
          return;
        }

        if (kind == Kind.STEADY) {
          arriveSteadily(current, producer, sequences, own);
        } else {
          insertShare(current, producer, sequences, own);
        }
      }
    }

    private void arriveSteadily(
        Round current, int producer, long[] sequences, SplittableRandom own) {
      while (System.nanoTime() - current.until < 0) {
        int batch = own.nextInt(1, 9);
        for (int i = 0; i < batch; i++) {
          boolean sleeps = own.nextInt(1000) == 0;
          int work = sleeps ? own.nextInt(1_000_000, 5_000_000) : own.nextInt(4_000);
          submit(producer, sequences, work, sleeps, null, null);
        }

        if (own.nextInt(4) == 0) {
          pause(own.nextLong(100_000));
        }

        while (monitor.unfinished() > 20_000) {
          LockSupport.parkNanos(50_000);
        }
      }
    }

    private void insertShare(Round current, int producer, long[] sequences, SplittableRandom own) {
      CountDownLatch gate = current.gate;
      if (gate != null && producer == 0) {
        // Hold the workers until all jobs are in the queue.
        for (int i = 0; i < workers.capacity(); i++) {
          submit(producer, sequences, 0, false, null, gate);
        }
      }

      // Another producer gets the larger share in every round.
      int share = current.jobs / producers;
      int first = (int) (rounds % producers);
      if (Math.floorMod(producer - first, producers) < current.jobs % producers) {
        share++;
      }

      if (kind != Kind.BURST) {
        pause(own.nextLong(3_000));
      }

      for (int i = 0; i < share; i++) {
        submit(producer, sequences, own.nextInt(1_000), false, current.meeting, current.meeting);
      }

      if (gate != null) {
        gate.countDown();
      }
    }

    private void submit(
        int producer,
        long[] sequences,
        int work,
        boolean sleeps,
        CountDownLatch arrival,
        CountDownLatch release) {
      long sequence = sequences[producer]++;
      monitor.submitted.increment();
      workers.execute(new Job(monitor, producer, sequence, work, sleeps, arrival, release));
    }
  }
}
