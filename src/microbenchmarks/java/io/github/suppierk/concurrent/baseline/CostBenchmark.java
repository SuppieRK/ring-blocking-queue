package io.github.suppierk.concurrent.baseline;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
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
import org.openjdk.jmh.infra.Blackhole;

// Exercise queued dispatch with the reserve enabled. Adaptive handoffs require a live server.
// Freeze calibrated Blackhole token counts before comparing queues.
@State(Scope.Benchmark)
@Threads(8)
@Fork(
    value = 1,
    jvmArgsAppend = {"-Xms512m", "-Xmx512m", "-XX:+UseG1GC"})
@Warmup(iterations = 4, time = 1)
@Measurement(iterations = 5, time = 700, timeUnit = TimeUnit.MILLISECONDS)
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class CostBenchmark {
  @Param({"jetty", "event-ring"})
  public String variant;

  @Param({"64"})
  public int workers;

  @Param({"0"})
  public int tokens;

  @Param({"4"})
  public int reserved;

  private QueuedThreadPool pool;

  @Setup(Level.Trial)
  public void start() throws Exception {
    pool =
        new QueuedThreadPool(
            workers, workers, 60000, "jetty".equals(variant) ? null : Queues.blocking(variant));
    pool.setReservedThreads(reserved);
    pool.start();
    if (pool.getMaxReservedThreads() != reserved || pool.getThreads() != workers) {
      pool.stop();
      throw new IllegalStateException("Reservation mismatch");
    }
  }

  @Benchmark
  public void dispatch(BaselineProfiler.Counts counts) throws InterruptedException {
    var done = new CountDownLatch(50);
    Runnable job = () -> perform(done);
    for (int i = 0; i < 50; i++) {
      pool.execute(job);
    }
    if (!done.await(15, TimeUnit.SECONDS)) {
      throw new IllegalStateException("Missing jobs");
    }

    counts.quick += 50;
  }

  private void perform(CountDownLatch done) {
    if (tokens > 0) {
      Blackhole.consumeCPU(tokens);
    }

    done.countDown();
  }

  @TearDown(Level.Trial)
  public void finish() throws Exception {
    System.out.printf(
        "reserves,%d,%d%n", pool.getMaxReservedThreads(), pool.getCurrentReservedThreads());
    pool.stop();
    pool.join();
  }
}
