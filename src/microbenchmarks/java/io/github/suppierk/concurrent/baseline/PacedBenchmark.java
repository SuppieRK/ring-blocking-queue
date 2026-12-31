package io.github.suppierk.concurrent.baseline;

import com.sun.management.OperatingSystemMXBean;
import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.Locale;
import java.util.SplittableRandom;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.infra.IterationParams;
import org.openjdk.jmh.infra.ThreadParams;

// Jobs arrive at random times that do not depend on completions. One JMH invocation is a whole
// window. Both queues get the same times. Latency starts when a job is due, so a late sender
// counts.
@State(Scope.Benchmark)
@Threads(4)
@Fork(
    value = 1,
    jvmArgsAppend = {"-Xms512m", "-Xmx512m", "-XX:+UseG1GC"})
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 2)
@Measurement(iterations = 3)
public class PacedBenchmark {
  private static final OperatingSystemMXBean OS =
      ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);

  @Param({"jetty", "event-ring"})
  public String variant;

  @Param({"64"})
  public int workers;

  // Zero keeps the pool at a fixed size.
  @Param({"0"})
  public int minWorkers;

  // Supply the rate of Jetty's queue for 10 us jobs. CostBenchmark measures it.
  @Param({"0"})
  public long stockJobsPerSecond;

  // A percentage of that rate, or surge. A surge goes from 50% to 150% and back.
  @Param({"50"})
  public String load;

  @Param({"1"})
  public int batch;

  // uniform: 10 us. mixed: 90% with 1 us, 10% with 91 us. extreme: 99% with 1 us, 1% with 901 us.
  // These three average 10 us. blocking: 95% with 10 us, 5% sleep for 1 ms.
  @Param({"uniform"})
  public String work;

  @Param({"725"})
  public int tokensPerMicro;

  @Param({"3"})
  public int seconds;

  private QueuedThreadPool pool;
  private int commonTokens;
  private int rareTokens;
  private int rarePercent;
  private long duration;
  private long emptyHeap;
  private int round;
  private Window[] windows;
  private CyclicBarrier ready;
  private long origin;
  private long cpu;

  @Setup(Level.Trial)
  public void start(BenchmarkParams params) throws Exception {
    if (stockJobsPerSecond <= 0 || batch <= 0 || seconds <= 0 || seconds > 10) {
      throw new IllegalArgumentException("Check stockJobsPerSecond, batch and seconds");
    }

    rarePercent =
        switch (work) {
          case "uniform" -> 0;
          case "mixed" -> 10;
          case "extreme" -> 1;
          case "blocking" -> 5;
          default -> throw new IllegalArgumentException(work);
        };
    commonTokens = tokensPerMicro * ("mixed".equals(work) || "extreme".equals(work) ? 1 : 10);
    rareTokens =
        switch (work) {
          case "mixed" -> 91 * tokensPerMicro;
          case "extreme" -> 901 * tokensPerMicro;
          default -> 0;
        };
    duration = TimeUnit.SECONDS.toNanos(seconds);
    windows = new Window[params.getThreads()];
    pool = Queues.start(variant, minWorkers == 0 ? workers : minWorkers, workers);
    emptyHeap = usedHeap();
  }

  @Setup(Level.Iteration)
  public void prepare() {
    round++;
    for (int sender = 0; sender < windows.length; sender++) {
      windows[sender] = schedule(new SplittableRandom(1000L * round + sender));
    }
    ready = new CyclicBarrier(windows.length, () -> origin = System.nanoTime() + 2_000_000L);
    cpu = OS.getProcessCpuTime();
  }

  private Window schedule(SplittableRandom random) {
    double batchesPerNano = stockJobsPerSecond * 1e-9 / batch / windows.length;
    long[] due = new long[1024];
    int count = 0;
    double time = 0;
    while (true) {
      time -= Math.log(1 - random.nextDouble()) / (batchesPerNano * percentAt(time) / 100);
      if (time >= duration) {
        break;
      }

      if (count == due.length) {
        due = Arrays.copyOf(due, 2 * count);
      }

      due[count++] = (long) time;
    }

    boolean[] rare = new boolean[count * batch];
    for (int i = 0; i < rare.length; i++) {
      rare[i] = random.nextInt(100) < rarePercent;
    }
    return new Window(Arrays.copyOf(due, count), rare);
  }

  private int percentAt(double time) {
    if (!"surge".equals(load)) {
      return Integer.parseInt(load);
    }

    return time >= duration / 3.0 && time < surgeEnd() ? 150 : 50;
  }

  private long surgeEnd() {
    return duration / 2;
  }

  @Benchmark
  public void window(ThreadParams thread, BaselineProfiler.Counts counts) throws Exception {
    Window window = windows[thread.getThreadIndex()];
    ready.await(30, TimeUnit.SECONDS);
    long start = origin;
    for (int i = 0; i < window.due.length; i++) {
      window.waitUntil(start + window.due[i]);
      window.sent[i] = System.nanoTime() - start;
      for (int job = i * batch; job < (i + 1) * batch; job++) {
        int index = job;
        pool.execute(() -> perform(window, index, start));
      }
    }
    window.awaitCompletion();
    counts.quick += window.rare.length;
  }

  private void perform(Window window, int index, long start) {
    if (!window.rare[index]) {
      Blackhole.consumeCPU(commonTokens);
    } else if (rareTokens > 0) {
      Blackhole.consumeCPU(rareTokens);
    } else {
      sleep();
    }

    window.finished.setRelease(index, System.nanoTime() - start);
  }

  private static void sleep() {
    try {
      TimeUnit.MILLISECONDS.sleep(1);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(interrupted);
    }
  }

  @TearDown(Level.Iteration)
  public void report(IterationParams iteration) {
    long used = OS.getProcessCpuTime() - cpu;
    long[] finished = collectFinishTimes();
    long waited = Arrays.stream(windows).mapToLong(window -> window.waited).sum();
    long last = Math.max(duration, finished[finished.length - 1]);

    // The profiler's CPU figure includes the spinning senders. This one does not.
    System.out.printf(
        Locale.ROOT,
        "paced.rate,%s,jobs=%d,delivered=%.0f/s,cpu=%.0f ns/job%n",
        iteration.getType(),
        finished.length,
        finished.length / (last * 1e-9),
        (double) (used - waited) / finished.length);
    printLatency(iteration, "batch", batchLatency());
    printLatency(iteration, "common", jobLatency(false));
    printLatency(iteration, "rare", jobLatency(true));
    printLatency(iteration, "sender", senderDelay());
    printBacklog(iteration, finished);
    Arrays.fill(windows, null);
    if ("surge".equals(load)) {
      System.out.printf(
          "paced.heap,%s,kept=%d bytes%n", iteration.getType(), usedHeap() - emptyHeap);
    }
  }

  private long[] collectFinishTimes() {
    long[] times =
        Arrays.stream(windows)
            .flatMapToLong(window -> Arrays.stream(window.finishTimes()))
            .toArray();
    Arrays.sort(times);
    return times;
  }

  private long[] batchLatency() {
    var latencies = new LongList();
    for (Window window : windows) {
      for (int i = 0; i < window.due.length; i++) {
        long last = 0;
        for (int job = i * batch; job < (i + 1) * batch; job++) {
          last = Math.max(last, window.finished.get(job));
        }
        latencies.add(last - window.due[i]);
      }
    }
    return latencies.sorted();
  }

  private long[] jobLatency(boolean rare) {
    var latencies = new LongList();
    for (Window window : windows) {
      for (int job = 0; job < window.rare.length; job++) {
        if (window.rare[job] == rare) {
          latencies.add(window.finished.get(job) - window.due[job / batch]);
        }
      }
    }
    return latencies.sorted();
  }

  private long[] senderDelay() {
    var delays = new LongList();
    for (Window window : windows) {
      for (int i = 0; i < window.due.length; i++) {
        delays.add(window.sent[i] - window.due[i]);
      }
    }
    return delays.sorted();
  }

  private static void printLatency(IterationParams iteration, String name, long[] sorted) {
    if (sorted.length > 0) {
      System.out.printf(
          Locale.ROOT,
          "paced.%s,%s,p50=%.1f us,p99=%.1f us,p99.9=%.1f us%n",
          name,
          iteration.getType(),
          sorted[sorted.length / 2] * 1e-3,
          sorted[(int) (sorted.length * 0.99)] * 1e-3,
          sorted[(int) (sorted.length * 0.999)] * 1e-3);
    }
  }

  // The backlog of a surge is gone when no more jobs are unfinished than the pool has workers.
  private void printBacklog(IterationParams iteration, long[] finished) {
    var sent = new LongList();
    for (Window window : windows) {
      for (int job = 0; job < window.rare.length; job++) {
        sent.add(window.sent[job / batch]);
      }
    }
    long[] sentTimes = sent.sorted();

    int most = 0;
    int next = 0;
    long drained = -1;
    for (int done = 0; done < finished.length; done++) {
      while (next < sentTimes.length && sentTimes[next] <= finished[done]) {
        next++;
      }
      most = Math.max(most, next - done);
      if (drained < 0 && finished[done] >= surgeEnd() && next - done <= workers) {
        drained = finished[done] - surgeEnd();
      }
    }

    System.out.printf("paced.backlog,%s,most=%d", iteration.getType(), most);
    if ("surge".equals(load)) {
      System.out.printf(Locale.ROOT, ",drained=%.1f ms", drained * 1e-6);
    }

    System.out.println();
  }

  private static long usedHeap() {
    System.gc();
    return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
  }

  @TearDown(Level.Trial)
  public void stop() throws Exception {
    pool.stop();
    pool.join();
  }

  private static final class Window {
    private final long[] due;
    private final long[] sent;
    private final boolean[] rare;
    private final AtomicLongArray finished;
    private long waited;

    Window(long[] due, boolean[] rare) {
      this.due = due;
      this.sent = new long[due.length];
      this.rare = rare;
      this.finished = new AtomicLongArray(rare.length);
    }

    // Sleep through long gaps and spin through the rest. Spinning does not count as queue CPU.
    private void waitUntil(long time) {
      long now = System.nanoTime();
      while (now - time < 0) {
        if (time - now > 150_000) {
          LockSupport.parkNanos(time - now - 120_000);
          now = System.nanoTime();
        } else {
          Thread.onSpinWait();
          long before = now;
          now = System.nanoTime();
          // A longer step means that the sender has lost its CPU.
          waited += now - before < 5_000 ? now - before : 0;
        }
      }
    }

    private void awaitCompletion() {
      long start = System.nanoTime();
      for (int i = 0; i < finished.length(); i++) {
        while (finished.getAcquire(i) == 0) {
          if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(20)) {
            throw new IllegalStateException("Unfinished jobs");
          }

          LockSupport.parkNanos(100_000);
        }
      }
    }

    private long[] finishTimes() {
      long[] times = new long[finished.length()];
      for (int i = 0; i < times.length; i++) {
        times[i] = finished.get(i);
      }
      return times;
    }
  }

  private static final class LongList {
    private long[] values;
    private int size;

    LongList() {
      this.values = new long[1024];
    }

    private void add(long value) {
      if (size == values.length) {
        values = Arrays.copyOf(values, 2 * size);
      }

      values[size++] = value;
    }

    private long[] sorted() {
      long[] result = Arrays.copyOf(values, size);
      Arrays.sort(result);
      return result;
    }
  }
}
