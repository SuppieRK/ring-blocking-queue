package io.github.suppierk.concurrent.baseline;

import com.sun.management.OperatingSystemMXBean;
import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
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
import org.openjdk.jmh.infra.IterationParams;
import org.openjdk.jmh.infra.ThreadParams;

@State(Scope.Benchmark)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 20)
@Measurement(iterations = 100)
@Threads(8)
@Fork(
    value = 1,
    jvmArgsAppend = {"-Xms512m", "-Xmx512m", "-XX:+UseG1GC"})
public class RecoveryBenchmark {
  private static final OperatingSystemMXBean OS =
      ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);

  @Param({"jetty", "event-ring", "lbq", "ltq"})
  public String variant;

  @Param({"64"})
  public int workers;

  // Jobs per producer. Eight producers with more than 64 jobs exceed the first array of the ring.
  @Param({"50"})
  public int batch;

  // Extra time after all workers have reported idle. The ring can shrink after five seconds.
  @Param({"0"})
  public int idleMillis;

  private QueuedThreadPool pool;
  private CyclicBarrier ready;
  private CountDownLatch drained;
  private AtomicInteger remaining;
  private AtomicLong first;
  private long released;
  private long last;
  private long idleCpu;

  @Setup(Level.Trial)
  public void start() throws Exception {
    pool = Queues.start(variant, workers);
  }

  @Setup(Level.Iteration)
  public void reset() {
    remaining = new AtomicInteger(8 * batch);
    first = new AtomicLong();
    drained = new CountDownLatch(1);
    ready = new CyclicBarrier(8, this::release);
  }

  private void release() {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (pool.getIdleThreads() != workers
        || pool.getQueueSize() != 0
        || pool.getThreads() != workers) {
      if (System.nanoTime() - deadline >= 0) {
        throw new IllegalStateException("Pool did not become idle");
      }

      Thread.yield();
    }

    if (idleMillis > 0) {
      long before = OS.getProcessCpuTime();
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(idleMillis));
      idleCpu = OS.getProcessCpuTime() - before;
    }

    released = System.nanoTime();
  }

  @Benchmark
  public void recover(BaselineProfiler.Counts counts) throws Exception {
    Runnable job = this::complete;
    ready.await(30, TimeUnit.SECONDS);
    for (int i = 0; i < batch; i++) {
      pool.execute(job);
    }
    if (!drained.await(10, TimeUnit.SECONDS)) {
      throw new IllegalStateException("Stranded jobs");
    }

    counts.quick += batch;
  }

  // Run in separate forks. Scored recovery never touches these counters or timestamps.
  @Benchmark
  public void observe(BaselineProfiler.Counts counts, ThreadParams producer, Observations data)
      throws Exception {
    int index = producer.getThreadIndex();
    Runnable job =
        () -> {
          data.completed();
          complete();
        };

    ready.await(30, TimeUnit.SECONDS);
    for (int i = 0; i < batch; i++) {
      pool.execute(job);
    }
    long returned = System.nanoTime();
    data.returns[index] = returned - released;

    if (!drained.await(10, TimeUnit.SECONDS)) {
      throw new IllegalStateException("Stranded jobs");
    }

    counts.quick += batch;
  }

  private void complete() {
    if (first.get() == 0) {
      first.compareAndSet(0, System.nanoTime() - released);
    }

    int left = remaining.decrementAndGet();
    if (left == 0) {
      last = System.nanoTime() - released;
      drained.countDown();
    }
  }

  @TearDown(Level.Iteration)
  public void record(IterationParams params) {
    if (remaining.get() != 0 || first.get() <= 0 || last < first.get()) {
      throw new IllegalStateException("Invalid burst accounting");
    }

    System.out.printf("D5.recovery,%s,%d,%d%n", params.getType(), first.get(), last);
    if (idleMillis > 0) {
      System.out.printf(
          "recovery.idle,%s,%d ms,%d ns CPU%n", params.getType(), idleMillis, idleCpu);
    }
  }

  @TearDown(Level.Trial)
  public void stop() throws Exception {
    pool.stop();
    pool.join();
  }

  @State(Scope.Benchmark)
  public static class Observations {
    private static final int STRIDE = 16;
    private int expected;
    private long[] returns;
    private long[] jobs;
    private ThreadLocal<Integer> slot;

    @Setup(Level.Trial)
    public void start(BenchmarkParams params) {
      if (params.getThreads() != 8) {
        throw new IllegalArgumentException("Expected eight producers");
      }

      expected = 8 * Integer.parseInt(params.getParam("batch"));
      returns = new long[8];
      jobs = new long[STRIDE * Integer.parseInt(params.getParam("workers"))];
      var next = new AtomicInteger();
      slot = ThreadLocal.withInitial(() -> STRIDE * next.getAndIncrement());
    }

    @Setup(Level.Iteration)
    public void reset() {
      Arrays.fill(returns, -1);
      Arrays.fill(jobs, 0);
    }

    private void completed() {
      int index = slot.get();
      if (index >= jobs.length) {
        throw new IllegalStateException("Unexpected replacement worker");
      }

      jobs[index]++;
    }

    @TearDown(Level.Iteration)
    public void record(IterationParams params) {
      int active = 0;
      long total = 0;
      for (int i = 0; i < jobs.length; i += STRIDE) {
        if (jobs[i] > 0) {
          active++;
          total += jobs[i];
        }
      }

      long firstReturn = Long.MAX_VALUE;
      long lastReturn = 0;
      for (long elapsed : returns) {
        if (elapsed < 0) {
          throw new IllegalStateException("Missing submission return");
        }

        firstReturn = Math.min(firstReturn, elapsed);
        lastReturn = Math.max(lastReturn, elapsed);
      }
      if (total != expected) {
        throw new IllegalStateException("Invalid worker completion total");
      }

      System.out.printf(
          "D5.submissions,%s,%d,%d,%d,%d,%s%n",
          params.getType(), firstReturn, lastReturn, active, total, Arrays.toString(returns));
    }
  }
}
