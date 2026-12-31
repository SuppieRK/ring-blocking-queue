package io.github.suppierk.concurrent.baseline;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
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

// One thread looks at the queue while seven others change it. Seven jobs can be on the move.
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 6, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(
    value = 1,
    jvmArgsAppend = {"-Xms512m", "-Xmx512m", "-XX:+UseG1GC"})
public class ReadBenchmark {
  private static final int JOBS = 64;

  @Param({"jetty", "event-ring"})
  public String variant;

  @Param({"peek", "size", "iterate"})
  public String read;

  private BlockingQueue<Integer> queue;

  @Setup(Level.Trial)
  public void fill() {
    queue = Queues.blocking(variant);
    for (int job = 0; job < JOBS; job++) {
      queue.add(job);
    }
  }

  @Benchmark
  @Group("busy")
  @GroupThreads(7)
  public void move() {
    Integer job = queue.poll();
    if (job != null) {
      queue.add(job);
    }
  }

  @Benchmark
  @Group("busy")
  @GroupThreads(1)
  public int look() {
    return switch (read) {
      case "peek" -> queue.peek();
      case "size" -> queue.size();
      case "iterate" -> visitAll();
      default -> throw new IllegalArgumentException(read);
    };
  }

  private int visitAll() {
    int sum = 0;
    for (Integer job : queue) {
      sum += job;
    }
    return sum;
  }

  @TearDown(Level.Trial)
  public void verify() {
    if (queue.size() != JOBS) {
      throw new IllegalStateException("Expected " + JOBS + " jobs but found " + queue.size());
    }
  }
}
