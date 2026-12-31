package io.github.suppierk.concurrent.baseline;

import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.openjdk.jmh.annotations.AuxCounters;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Group;
import org.openjdk.jmh.annotations.GroupThreads;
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
import org.openjdk.jmh.infra.ThreadParams;

// Jetty's pool never removes a job from the middle. An executor that cancels waiting jobs does.
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 6, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(
    value = 1,
    jvmArgsAppend = {"-Xms512m", "-Xmx512m", "-XX:+UseG1GC"})
public class CancellationBenchmark {
  @Benchmark
  @Group("traffic")
  @GroupThreads(8)
  public void move(Traffic traffic) {
    Integer job = traffic.queue.poll();
    if (job != null) {
      traffic.queue.add(job);
    }
  }

  @Benchmark
  @Group("traffic")
  @GroupThreads(4)
  public void cancel(Traffic traffic, Cancelled cancelled) {
    Integer job = ThreadLocalRandom.current().nextInt(Traffic.JOBS);
    if (traffic.queue.remove((Object) job)) {
      traffic.queue.add(job);
      cancelled.successful++;
    }
  }

  // Nobody consumes here. The oldest job stays while each thread cancels its own jobs behind it.
  @Benchmark
  @Threads(4)
  public void behindWaiting(Waiting waiting, Owner owner) {
    Integer job = owner.first + owner.choose(waiting.order);
    if (!waiting.queue.remove((Object) job)) {
      throw new IllegalStateException("Lost job " + job);
    }

    waiting.queue.add(job);
  }

  // Most jobs of a backlog are cancelled at once. The threads then take what is left.
  @Benchmark
  @Threads(Backlog.THREADS)
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 50)
  @Measurement(iterations = 100)
  public void storm(Backlog backlog, ThreadParams thread) throws Exception {
    Integer[] cancelled = backlog.cancelled[thread.getThreadIndex()];
    backlog.ready.await(10, TimeUnit.SECONDS);
    for (Integer job : cancelled) {
      if (!backlog.queue.remove((Object) job)) {
        throw new IllegalStateException("Lost job " + job);
      }
    }
    backlog.ready.await(10, TimeUnit.SECONDS);
    while (backlog.queue.poll() != null) {
      backlog.taken.incrementAndGet();
    }
  }

  // Cancellations that found their job. JMH counts all attempts.
  @AuxCounters
  @State(Scope.Thread)
  public static class Cancelled {
    public long successful;
  }

  @State(Scope.Benchmark)
  public static class Traffic {
    private static final int JOBS = 64;

    @Param({"jetty", "event-ring"})
    public String variant;

    private BlockingQueue<Integer> queue;

    @Setup(Level.Trial)
    public void fill() {
      queue = Queues.blocking(variant);
      for (int job = 0; job < JOBS; job++) {
        queue.add(job);
      }
    }

    @TearDown(Level.Trial)
    public void verify() {
      verifyJobs(queue, JOBS);
    }
  }

  @State(Scope.Benchmark)
  public static class Waiting {
    private static final Integer OLDEST = -1;

    @Param({"jetty", "event-ring"})
    public String variant;

    // Which of its own jobs a thread cancels: random, oldest or newest.
    @Param({"random"})
    public String order;

    private BlockingQueue<Integer> queue;
    private int jobs;

    @Setup(Level.Trial)
    public void fill(BenchmarkParams params) {
      queue = Queues.blocking(variant);
      queue.add(OLDEST);
      jobs = params.getThreads() * Owner.JOBS;
    }

    @TearDown(Level.Trial)
    public void verify() {
      if (!OLDEST.equals(queue.poll())) {
        throw new IllegalStateException("The waiting job is gone");
      }

      if (queue.size() != jobs) {
        throw new IllegalStateException("Lost or excess jobs: " + queue.size());
      }

      verifyJobs(queue, jobs);
    }
  }

  @State(Scope.Thread)
  public static class Owner {
    private static final int JOBS = 16;
    private int first;
    private int position;

    @Setup(Level.Trial)
    public void add(Waiting waiting, ThreadParams thread) {
      first = thread.getThreadIndex() * JOBS;
      for (int i = 0; i < JOBS; i++) {
        waiting.queue.add(first + i);
      }
    }

    // A cancelled job is inserted again at the end. The oldest one is therefore the next in turn.
    private int choose(String order) {
      return switch (order) {
        case "random" -> ThreadLocalRandom.current().nextInt(JOBS);
        case "oldest" -> position++ % JOBS;
        case "newest" -> JOBS - 1;
        default -> throw new IllegalArgumentException(order);
      };
    }
  }

  @State(Scope.Benchmark)
  public static class Backlog {
    private static final int THREADS = 8;
    private static final int JOBS = 4096;

    @Param({"jetty", "event-ring"})
    public String variant;

    @Param({"90"})
    public int cancelledPercent;

    private BlockingQueue<Integer> queue;
    private Integer[][] cancelled;
    private AtomicInteger taken;
    private CyclicBarrier ready;

    @Setup(Level.Iteration)
    public void fill() {
      queue = Queues.blocking(variant);
      taken = new AtomicInteger();
      ready = new CyclicBarrier(THREADS);
      List<Integer> jobs = IntStream.range(0, JOBS).boxed().collect(Collectors.toList());
      queue.addAll(jobs);

      Collections.shuffle(jobs, new Random(1));
      int share = JOBS * cancelledPercent / 100 / THREADS;
      cancelled = new Integer[THREADS][];
      for (int i = 0; i < THREADS; i++) {
        cancelled[i] = jobs.subList(i * share, (i + 1) * share).toArray(Integer[]::new);
      }
    }

    @TearDown(Level.Iteration)
    public void verify() {
      int expected = JOBS - THREADS * cancelled[0].length;
      if (taken.get() != expected || !queue.isEmpty()) {
        throw new IllegalStateException("Took " + taken + " jobs instead of " + expected);
      }
    }
  }

  private static void verifyJobs(BlockingQueue<Integer> queue, int count) {
    boolean[] found = new boolean[count];
    for (int i = 0; i < count; i++) {
      int job = queue.remove();
      if (found[job]) {
        throw new IllegalStateException("Duplicate job " + job);
      }

      found[job] = true;
    }
    if (!queue.isEmpty()) {
      throw new IllegalStateException("Excess job");
    }
  }
}
