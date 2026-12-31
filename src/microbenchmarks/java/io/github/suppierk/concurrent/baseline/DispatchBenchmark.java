package io.github.suppierk.concurrent.baseline;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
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
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.infra.IterationParams;
import org.openjdk.jmh.infra.ThreadParams;
import org.openjdk.jmh.runner.IterationType;

@State(Scope.Benchmark)
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 6, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(
    value = 1,
    jvmArgsAppend = {"-Xms512m", "-Xmx512m", "-XX:+UseG1GC"})
public class DispatchBenchmark {
  @Param({"jetty", "event-ring", "lbq", "ltq"})
  public String variant;

  @Param({"64"})
  public int workers;

  // Zero keeps the pool at a fixed size.
  @Param({"0"})
  public int minWorkers;

  @Param({"1", "16", "50"})
  public int batch;

  @Param({"empty"})
  public String work;

  @Param({"1"})
  public int delayMillis;

  private QueuedThreadPool pool;
  private long[] memory;
  private int phase;
  private int active;
  private ThreadLocal<long[]> activity;
  private ConcurrentLinkedQueue<long[]> shares;
  private boolean diagnostic;
  private int round;

  @Setup(Level.Trial)
  public void start() throws Exception {
    shares = new ConcurrentLinkedQueue<>();
    activity = ThreadLocal.withInitial(this::register);
    memory = new long[8192];
    for (int i = 0; i < memory.length; i++) {
      memory[i] = i + 1;
    }
    pool = Queues.start(variant, minWorkers == 0 ? workers : minWorkers, workers);
  }

  @Setup(Level.Iteration)
  public void select(IterationParams iteration) {
    diagnostic = ++round == 2 && iteration.getType() == IterationType.WARMUP;
    active = 8;
    if (iteration.getType() == IterationType.MEASUREMENT) {
      int step = phase++ % 5;
      active =
          switch (work) {
            case "uneven" -> step == 1 || step == 2 ? 2 : 8;
            case "ramp" ->
                switch (step) {
                  case 0, 4 -> 1;
                  case 1 -> 2;
                  case 2 -> 4;
                  default -> 8;
                };
            default -> 8;
          };
    }
  }

  @Benchmark
  public void burst(BaselineProfiler.Counts counts) throws InterruptedException {
    var done = new CountDownLatch(batch);
    Runnable job =
        switch (work) {
          case "cpu" -> () -> calculate(done);
          case "memory" -> () -> read(done);
          case "empty", "uneven", "ramp" -> done::countDown;
          default -> throw new IllegalArgumentException(work);
        };
    for (int n = 0; n < batch; n++) {
      submit(job);
    }
    await(done);
    counts.quick += batch;
  }

  private void submit(Runnable job) {
    if (!diagnostic) {
      pool.execute(job);
      return;
    }

    long before = System.nanoTime();
    pool.execute(() -> {
      long now = System.nanoTime();
      long[] data = activity.get();
      long delay = now - before;
      data[0]++;
      data[1] += delay;
      data[2] = Math.max(data[2], delay);
      if (data[3] != 0) {
        data[4] = Math.max(data[4], now - data[3]);
      }

      data[3] = now;
      job.run();
    });
  }

  private long[] register() {
    long[] data = new long[5];
    shares.add(data);
    return data;
  }

  @TearDown(Level.Iteration)
  public void reportActivity() {
    if (diagnostic) {
      for (long[] data : shares) {
        System.out.printf("D5.worker,%d,%d,%d,%d%n", data[0], data[1], data[2], data[4]);
      }
    }
  }

  private static void calculate(CountDownLatch done) {
    Blackhole.consumeCPU(256);
    done.countDown();
  }

  private void read(CountDownLatch done) {
    long sum = 0;
    for (int i = 0; i < memory.length; i += 8) {
      sum += memory[i];
    }
    if (sum != 4191232L) {
      throw new IllegalStateException("Invalid checksum");
    }

    done.countDown();
  }

  private static void await(CountDownLatch done) throws InterruptedException {
    if (!done.await(10, TimeUnit.SECONDS)) {
      throw new IllegalStateException("Incomplete batch");
    }
  }

  @Benchmark
  @Group("mixed")
  @GroupThreads(2)
  public void shortBatch(BaselineProfiler.Counts counts) throws InterruptedException {
    burst(counts);
  }

  @Benchmark
  @Group("mixed")
  @GroupThreads(1)
  public void sleeper(BaselineProfiler.Counts counts) throws InterruptedException {
    blocking(counts);
  }

  @Benchmark
  public void blocking(BaselineProfiler.Counts counts) throws InterruptedException {
    var done = new CountDownLatch(1);
    submit(() -> sleep(done));
    await(done);
    counts.slow++;
  }

  private void sleep(CountDownLatch done) {
    try {
      TimeUnit.MILLISECONDS.sleep(delayMillis);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(interrupted);
    }

    done.countDown();
  }

  // Retain a separate JMH histogram for the producers that remain active.
  @Benchmark
  @Group("shift")
  @GroupThreads(1)
  public void steady(BaselineProfiler.Counts counts) throws InterruptedException {
    burst(counts);
  }

  @Benchmark
  @Group("shift")
  @GroupThreads(7)
  public void variable(BaselineProfiler.Counts counts, ThreadParams thread)
      throws InterruptedException {
    if (thread.getSubgroupThreadIndex() + 1 < active) {
      burst(counts);
    } else {
      LockSupport.parkNanos(1_000_000);
    }
  }

  @TearDown(Level.Trial)
  public void stop() throws Exception {
    pool.stop();
    pool.join();
  }
}
