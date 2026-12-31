package io.github.suppierk.concurrent.baseline;

import com.sun.management.OperatingSystemMXBean;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.LongAdder;
import jdk.jfr.Recording;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.IterationParams;
import org.openjdk.jmh.profile.InternalProfiler;
import org.openjdk.jmh.results.AggregationPolicy;
import org.openjdk.jmh.results.IterationResult;
import org.openjdk.jmh.results.ScalarResult;
import org.openjdk.jmh.runner.IterationType;

// Count all completions within the profiler wall window (including JMH synchronization).
// Only JMH's sampled operation times contribute to its latency histograms.
public class BaselineProfiler implements InternalProfiler {
  private static final String DESCRIPTION = "Completed jobs, process CPU and warmup JFR";
  private static final LongAdder QUICK = new LongAdder();
  private static final LongAdder SLOW = new LongAdder();
  private static final LongAdder MISSED = new LongAdder();
  private static final OperatingSystemMXBean OS =
      ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);
  private long start;
  private long cpu;
  private int iteration;
  private Recording recording;

  @State(Scope.Thread)
  public static class Counts {
    long quick;
    long slow;
    long missed;

    @TearDown(Level.Iteration)
    public void publish() {
      QUICK.add(quick);
      SLOW.add(slow);
      MISSED.add(missed);
      quick = 0;
      slow = 0;
      missed = 0;
    }
  }

  @Override
  public String getDescription() {
    return DESCRIPTION;
  }

  @Override
  public void beforeIteration(BenchmarkParams benchmark, IterationParams params) {
    iteration++;
    QUICK.reset();
    SLOW.reset();
    MISSED.reset();
    String location = System.getProperty("baseline.jfr");
    if (location != null && iteration == 2 && params.getType() == IterationType.WARMUP) {
      recording = new Recording();

      try {
        recording.enable("jdk.ExecutionSample").withPeriod(Duration.ofMillis(10));
        for (String event :
            List.of(
                "jdk.ThreadPark",
                "jdk.JavaMonitorEnter",
                "jdk.ThreadSleep",
                "jdk.JavaMonitorWait")) {
          recording.enable(event).withThreshold(Duration.ofNanos(100_000)).withStackTrace();
        }
        for (String event :
            List.of(
                "jdk.GarbageCollection",
                "jdk.GCHeapSummary",
                "jdk.GCPhasePause",
                "jdk.DataLoss",
                "jdk.ThreadStart",
                "jdk.ThreadEnd",
                "jdk.Compilation",
                "jdk.JVMInformation",
                "jdk.CPUInformation")) {
          recording.enable(event);
        }
        recording.enable("jdk.ObjectAllocationSample").withStackTrace().with("throttle", "150/s");
        recording.enable("jdk.CPULoad").withPeriod(Duration.ofMillis(100));
        recording.setDestination(Path.of(location));
        recording.start();
      } catch (IOException e) {
        recording.close();
        throw new UncheckedIOException(e);
      }
    }

    System.out.printf(
        "D5.begin,%d,%d,%s%n", ProcessHandle.current().pid(), iteration, params.getType());
    cpu = OS.getProcessCpuTime();
    start = System.nanoTime();
  }

  @Override
  public List<ScalarResult> afterIteration(
      BenchmarkParams benchmark, IterationParams params, IterationResult result) {
    long elapsed = System.nanoTime() - start;
    long used = OS.getProcessCpuTime() - cpu;
    long quick = QUICK.sum();
    long slow = SLOW.sum();
    long misses = MISSED.sum();
    long total = quick + slow;
    System.out.printf(
        "D5.end,%d,%d,%s,%d,%d,%d,%d,%d,%d%n",
        ProcessHandle.current().pid(),
        iteration,
        params.getType(),
        elapsed,
        used,
        quick,
        slow,
        misses,
        result.getMetadata().getAllOps());
    if (recording != null) {
      try (Recording finished = recording) {
        finished.stop();
      }

      recording = null;
    }

    if (total == 0) {
      return List.of();
    }

    double seconds = elapsed * 1e-9;
    return List.of(
        metric("completed", total / seconds, "jobs/s"),
        metric("quick", quick / seconds, "jobs/s"),
        metric("blocking", slow / seconds, "jobs/s"),
        metric("misses", misses / seconds, "misses/s"),
        metric("cpuPerJob", (double) used / total, "ns/job"));
  }

  private static ScalarResult metric(String name, double value, String unit) {
    return new ScalarResult("wall." + name, value, unit, AggregationPolicy.AVG);
  }
}
