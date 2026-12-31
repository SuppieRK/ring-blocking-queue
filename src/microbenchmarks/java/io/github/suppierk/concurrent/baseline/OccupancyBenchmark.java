package io.github.suppierk.concurrent.baseline;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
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

// Some workers remain occupied for the trial. Their sleep cycles are a comparability check,
// never short-job completions. A pair with more than 5% cycle-rate drift is unscored.
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Threads(8)
@Fork(
    value = 1,
    jvmArgsAppend = {"-Xms512m", "-Xmx512m", "-XX:+UseG1GC"})
@Warmup(iterations = 4, time = 1)
@Measurement(iterations = 5, time = 700, timeUnit = TimeUnit.MILLISECONDS)
public class OccupancyBenchmark {
  @Param({"jetty", "event-ring"})
  public String variant;

  @Param({"64", "200"})
  public int workers;

  @Param({"4"})
  public int occupied;

  private LongAdder cycles;
  private CountDownLatch ready;
  private CountDownLatch stopped;
  private volatile boolean closing;
  private QueuedThreadPool pool;
  private long start;
  private long previous;

  @Setup(Level.Trial)
  public void startPool() throws Exception {
    if (occupied < 1 || workers <= occupied) {
      throw new IllegalArgumentException("Need an occupied and a free worker");
    }

    cycles = new LongAdder();
    ready = new CountDownLatch(occupied);
    stopped = new CountDownLatch(occupied);
    pool = Queues.start(variant, workers);
    for (int i = 0; i < occupied; i++) {
      pool.execute(this::occupy);
    }
    if (!ready.await(10, TimeUnit.SECONDS)) {
      closing = true;
      pool.stop();
      throw new IllegalStateException("Some workers did not start");
    }
  }

  private void occupy() {
    ready.countDown();

    try {
      while (!closing) {
        TimeUnit.MILLISECONDS.sleep(1);
        cycles.increment();
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    } finally {
      stopped.countDown();
    }
  }

  @Setup(Level.Iteration)
  public void begin() {
    previous = cycles.sum();
    start = System.nanoTime();
  }

  @Benchmark
  public void shortBatch(BaselineProfiler.Counts counts) throws InterruptedException {
    var done = new CountDownLatch(16);
    Runnable job = done::countDown;
    for (int i = 0; i < 16; i++) {
      pool.execute(job);
    }
    if (!done.await(10, TimeUnit.SECONDS)) {
      throw new IllegalStateException("Stranded work");
    }

    counts.quick += 16;
  }

  @TearDown(Level.Iteration)
  public void countCycles() {
    long elapsed = System.nanoTime() - start;
    long completed = cycles.sum() - previous;
    if (stopped.getCount() != occupied || completed <= 0) {
      throw new IllegalStateException("Occupancy changed");
    }

    System.out.printf("occupied,%d,%d%n", completed, elapsed);
  }

  @TearDown(Level.Trial)
  public void finish() throws Exception {
    closing = true;

    try {
      if (!stopped.await(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException("Sleeper shutdown");
      }
    } finally {
      pool.stop();
      pool.join();
    }
  }
}
