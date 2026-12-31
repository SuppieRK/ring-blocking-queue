package io.github.suppierk.concurrent.baseline;

import java.util.Arrays;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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
import org.openjdk.jmh.infra.IterationParams;
import org.openjdk.jmh.infra.ThreadParams;

@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 6, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(
    value = 1,
    jvmArgsAppend = {"-Xms512m", "-Xmx512m", "-XX:+UseG1GC"})
public class GrowthBenchmark {
  @Benchmark
  public void fillAndDrain(Private state, BaselineProfiler.Counts counts) {
    if (state.fresh) {
      state.queue = Queues.standalone(state.variant);
    }

    for (Integer value : state.values) {
      state.queue.add(value);
    }
    for (Integer value : state.values) {
      if (state.queue.remove() != value) {
        throw new IllegalStateException("Out of order");
      }
    }
    counts.quick += state.values.length;
  }

  // Producers insert at the same time. The slowest insertion shows how long growth stops them.
  @Benchmark
  @Threads(8)
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 50)
  @Measurement(iterations = 100)
  public void fillTogether(Shared state, ThreadParams thread, BaselineProfiler.Counts counts)
      throws Exception {
    int producer = thread.getThreadIndex();
    Integer[] values = state.values[producer];
    state.ready.await(10, TimeUnit.SECONDS);
    long slowest = 0;
    long before = System.nanoTime();
    for (Integer value : values) {
      state.queue.add(value);
      long after = System.nanoTime();
      slowest = Math.max(slowest, after - before);
      before = after;
    }
    state.slowest[producer] = slowest;
    state.inserted(before);
    counts.quick += values.length;
  }

  @State(Scope.Thread)
  public static class Private {
    @Param({"jetty", "event-ring", "lbq", "ltq", "abq", "clq"})
    public String variant;

    @Param({"false", "true"})
    public boolean fresh;

    private Queue<Integer> queue;
    private Integer[] values;

    @Setup(Level.Trial)
    public void setup() {
      values = new Integer[2048];
      for (int i = 0; i < values.length; i++) {
        values[i] = i;
      }
      queue = Queues.standalone(variant);
    }

    @TearDown(Level.Trial)
    public void check() {
      if (!queue.isEmpty()) {
        throw new IllegalStateException("Excess work");
      }
    }
  }

  @State(Scope.Benchmark)
  public static class Shared {
    private static final int PRODUCERS = 8;

    // Both queues start with 512 slots here. In a pool Jetty's queue starts with at least 8,192.
    @Param({"jetty", "event-ring"})
    public String variant;

    // A used queue has grown before. It shows what the same insertions cost without growth.
    @Param({"true"})
    public boolean fresh;

    // Eight times 64 elements fit into 512 slots. More of them make a fresh queue grow.
    @Param({"8192"})
    public int elements;

    // With fewer consumers than producers the queue grows while it is being drained.
    @Param({"0"})
    public int consumers;

    private BlockingQueue<Integer> queue;
    private Integer[][] values;
    private long[] slowest;
    private AtomicInteger inserting;
    private AtomicInteger missing;
    private Thread[] drains;
    private CyclicBarrier ready;
    private long released;
    private volatile long filled;
    private volatile int backlog;

    @Setup(Level.Trial)
    public void allocate() {
      queue = Queues.blocking(variant);
      slowest = new long[PRODUCERS];
      values = new Integer[PRODUCERS][elements];
      for (int producer = 0; producer < PRODUCERS; producer++) {
        for (int i = 0; i < elements; i++) {
          values[producer][i] = producer * elements + i;
        }
      }
    }

    @Setup(Level.Iteration)
    public void prepare() {
      if (fresh) {
        queue = Queues.blocking(variant);
      }

      inserting = new AtomicInteger(PRODUCERS);
      missing = new AtomicInteger(PRODUCERS * elements);
      ready = new CyclicBarrier(PRODUCERS + consumers, () -> released = System.nanoTime());
      drains = new Thread[consumers];
      for (int i = 0; i < consumers; i++) {
        drains[i] = Thread.ofPlatform().start(this::drain);
      }
    }

    private void drain() {
      try {
        ready.await(10, TimeUnit.SECONDS);
        while (missing.get() > 0) {
          if (queue.poll() != null) {
            missing.decrementAndGet();
          }
        }
      } catch (Exception failure) {
        throw new IllegalStateException(failure);
      }
    }

    private void inserted(long time) {
      if (inserting.decrementAndGet() == 0) {
        filled = time - released;
        backlog = queue.size();
      }
    }

    @TearDown(Level.Iteration)
    public void record(IterationParams iteration) throws InterruptedException {
      for (Thread drain : drains) {
        drain.join(TimeUnit.SECONDS.toMillis(10));
        if (drain.isAlive()) {
          throw new IllegalStateException("Lost elements: " + missing.get());
        }
      }
      if (consumers == 0) {
        verifyOrder();
      }

      if (!queue.isEmpty()) {
        throw new IllegalStateException("Excess elements");
      }

      System.out.printf(
          "growth,%s,slowest=%d ns,filled=%d ns,backlog=%d%n",
          iteration.getType(), Arrays.stream(slowest).max().orElseThrow(), filled, backlog);
    }

    private void verifyOrder() {
      int[] next = new int[PRODUCERS];
      for (int i = 0; i < PRODUCERS * elements; i++) {
        int value = queue.remove();
        if (value % elements != next[value / elements]++) {
          throw new IllegalStateException("Out of order");
        }
      }
    }
  }
}
