package io.github.suppierk.concurrent.baseline;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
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
import org.openjdk.jmh.infra.IterationParams;
import org.openjdk.jmh.infra.ThreadParams;

// Separate producers and consumers without a thread pool. JMH threads produce, so -t sets their
// number. Each producer has a fixed number of unfinished jobs, which bounds the backlog. The timed
// operation is one insertion, including the wait for an earlier job if all of them are unfinished.
@State(Scope.Benchmark)
@Threads(8)
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 6, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(
    value = 1,
    jvmArgsAppend = {"-Xms512m", "-Xmx512m", "-XX:+UseG1GC"})
public class HandoffBenchmark {
  @Param({"jetty", "event-ring"})
  public String variant;

  @Param({"64"})
  public int consumers;

  // With 1, every producer waits for its job before it sends the next one.
  @Param({"64"})
  public int outstanding;

  // How long a consumer waits. Short times make most waits fail. With 0, consumers never sleep.
  @Param({"60000000"})
  public long pollMicros;

  // Blackhole tokens spent before each insertion and on each job.
  @Param({"0"})
  public int producerTokens;

  @Param({"0"})
  public int consumerTokens;

  private Thread[] threads;
  private BlockingQueue<Job> queue;
  private LongAdder emptyPolls;

  @Setup(Level.Trial)
  public void start() throws InterruptedException {
    queue = Queues.blocking(variant);
    threads = new Thread[consumers];
    emptyPolls = new LongAdder();

    try {
      for (int i = 0; i < consumers; i++) {
        threads[i] = Thread.ofPlatform().start(this::consume);
      }
    } catch (RuntimeException | Error failure) {
      stop();
      throw failure;
    }
  }

  // Jetty's workers do the same. They wait only after an immediate poll has found nothing.
  private void consume() {
    try {
      while (true) {
        Job job = queue.poll(pollMicros, TimeUnit.MICROSECONDS);
        if (job == null) {
          emptyPolls.increment();
        }

        while (job != null) {
          work(consumerTokens);
          job.finish();
          job = queue.poll();
        }
      }
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
    }
  }

  @Benchmark
  public void send(Producer producer, BaselineProfiler.Counts counts) {
    Job job = producer.next();
    work(producerTokens);
    queue.add(job);
    counts.quick++;
  }

  private static void work(int tokens) {
    if (tokens > 0) {
      Blackhole.consumeCPU(tokens);
    }
  }

  @TearDown(Level.Iteration)
  public void reportEmptyPolls(IterationParams iteration) {
    System.out.printf("handoff.empty,%s,%d%n", iteration.getType(), emptyPolls.sumThenReset());
  }

  @TearDown(Level.Trial)
  public void stop() throws InterruptedException {
    for (Thread consumer : threads) {
      if (consumer != null) {
        consumer.interrupt();
      }
    }
    for (Thread consumer : threads) {
      if (consumer != null) {
        consumer.join();
      }
    }
    if (!queue.isEmpty()) {
      throw new IllegalStateException("Work left behind");
    }
  }

  @State(Scope.Thread)
  public static class Producer {
    private Job[] jobs;
    private int position;
    private long sent;
    private long reported;

    @Setup(Level.Trial)
    public void allocate(HandoffBenchmark benchmark) {
      jobs = new Job[benchmark.outstanding];
      for (int i = 0; i < jobs.length; i++) {
        jobs[i] = new Job();
      }
    }

    private Job next() {
      Job job = jobs[position];
      if (!job.finished) {
        // Let half of the jobs finish first. Otherwise every single one would wake the producer.
        jobs[(position + jobs.length / 2) % jobs.length].await();
        job.await();
      }

      position = (position + 1) % jobs.length;
      sent++;
      job.finished = false;
      return job;
    }

    @TearDown(Level.Iteration)
    public void verify(IterationParams iteration, ThreadParams thread) {
      long runs = 0;
      for (Job job : jobs) {
        job.await();
        runs += job.runs;
      }
      if (runs != sent) {
        throw new IllegalStateException("Sent " + sent + " jobs but ran " + runs);
      }

      // Compare these shares to see whether some producers fall behind.
      System.out.printf(
          "handoff.producer,%s,%d,%d%n",
          iteration.getType(), thread.getThreadIndex(), sent - reported);
      reported = sent;
    }
  }

  private static final class Job {
    private volatile boolean finished;
    private volatile Thread waiter;
    private long runs;

    Job() {
      this.finished = true;
    }

    private void finish() {
      runs++;
      finished = true;
      Thread producer = waiter;
      if (producer != null) {
        LockSupport.unpark(producer);
      }
    }

    private void await() {
      if (finished) {
        return;
      }

      long start = System.nanoTime();
      waiter = Thread.currentThread();
      while (!finished) {
        LockSupport.parkNanos(this, TimeUnit.SECONDS.toNanos(1));
        if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(10)) {
          throw new IllegalStateException("Stranded work");
        }
      }
      waiter = null;
    }
  }
}
