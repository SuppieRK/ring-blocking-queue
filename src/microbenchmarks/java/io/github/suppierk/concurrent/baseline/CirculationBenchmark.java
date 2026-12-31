package io.github.suppierk.concurrent.baseline;

import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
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
import org.openjdk.jmh.annotations.Warmup;

@State(Scope.Benchmark)
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 6, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(
    value = 1,
    jvmArgsAppend = {"-Xms512m", "-Xmx512m", "-XX:+UseG1GC"})
public class CirculationBenchmark {
  @Param({"jetty", "event-ring", "lbq", "ltq", "abq", "clq"})
  public String variant;

  @Param({"1", "12", "1024"})
  public int depth;

  // timed, immediate or depth, which polls immediately only with 1024 or more elements.
  @Param({"depth"})
  public String poll;

  private Queue<Integer> queue;
  private boolean timed;

  @Setup(Level.Trial)
  public void fill() {
    queue = Queues.standalone(variant);
    timed =
        switch (poll) {
          case "timed" -> true;
          case "immediate" -> false;
          case "depth" -> depth < 1024;
          default -> throw new IllegalArgumentException(poll);
        };

    for (int i = 0; i < depth; i++) {
      queue.add(i);
    }
  }

  @Benchmark
  public Integer pair(BaselineProfiler.Counts counts) throws InterruptedException {
    Integer item =
        timed && queue instanceof BlockingQueue<Integer> blocking
            ? blocking.poll(10, TimeUnit.MILLISECONDS)
            : queue.poll();
    if (item == null) {
      counts.missed++;
    } else {
      queue.add(item);
      counts.quick++;
    }

    return item;
  }

  @TearDown(Level.Trial)
  public void verify() {
    boolean[] found = new boolean[depth];
    for (int i = 0; i < depth; i++) {
      int value = queue.remove();
      if (found[value]) {
        throw new IllegalStateException("Duplicate token");
      }

      found[value] = true;
    }
    if (!queue.isEmpty()) {
      throw new IllegalStateException("Excess token");
    }
  }
}
