package io.github.suppierk.concurrent;

import com.sun.management.HotSpotDiagnosticMXBean;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;

// Counts jobs and watches from its own thread. It never calls the queue, so it cannot wake a
// worker.
// The first failure writes the evidence and ends the JVM while the queue is still in that state.
final class SoakMonitor {
  private static final long STALL_NANOS = 3_000_000_000L;
  private static final long LATE_NANOS = 100_000_000L;
  private static final long TICK_NANOS = 10_000_000L;

  final LongAdder submitted;
  final LongAdder finished;
  private final LongAdder started;
  private final LongAdder late;
  private final Path directory;
  private final boolean heapDump;
  private volatile Subject subject;
  private volatile Workers workers;
  private volatile Delays delays;
  private volatile String context;
  private volatile boolean backlogExpected;
  private volatile int largest;
  private volatile long grows;
  private volatile long returns;
  private volatile long pauses;

  SoakMonitor(Path directory, boolean heapDump) {
    this.submitted = new LongAdder();
    this.finished = new LongAdder();
    this.started = new LongAdder();
    this.late = new LongAdder();
    this.directory = directory;
    this.heapDump = heapDump;
    this.context = "start";
  }

  void start() {
    Thread.setDefaultUncaughtExceptionHandler((thread, error) -> {
      error.printStackTrace();
      fail("HARNESS", thread + " ended with " + error);
    });
    Thread.ofPlatform().daemon().name("soak-watchdog").start(this::watch);
  }

  void observe(Subject next, Workers nextWorkers) {
    largest = 0;
    workers = nextWorkers;
    subject = next;
  }

  void enter(String phase, Delays phaseDelays, boolean backlog) {
    backlogExpected = backlog;
    delays = phaseDelays;
    context = phase;
  }

  void started(long delay) {
    started.increment();
    delays.record(delay);
    if (delay > LATE_NANOS && !backlogExpected) {
      late.increment();
      log("LATE %s waited %s without a backlog".formatted(context, Delays.time(delay)));
    }
  }

  long unfinished() {
    // Read the smaller counter first. The difference is then never too small.
    long done = finished.sum();
    return submitted.sum() - done;
  }

  private void watch() {
    long changed = System.nanoTime();
    long last = -1;
    int capacity = 0;
    Subject previous = null;
    while (true) {
      final long before = System.nanoTime();
      LockSupport.parkNanos(TICK_NANOS);
      long now = System.nanoTime();
      if (now - before > 200_000_000L) {
        pauses++;
        log("PAUSE the watchdog slept %s instead of 10 ms".formatted(Delays.time(now - before)));
        changed = now;
      }

      final long progress = started.sum() + finished.sum();
      if (progress != last || unfinished() == 0) {
        last = progress;
        changed = now;
      } else if (now - changed > STALL_NANOS) {
        classifyStall();
      }

      Subject current = subject;
      if (current != null && current.isRing()) {
        int next = current.capacity();
        capacity = current == previous ? capacity : next;
        previous = current;
        countChange(current, capacity, next);
        capacity = next;
      }
    }
  }

  // Changes between two ticks stay unseen, so the counts are lower limits.
  private void countChange(Subject current, int before, int after) {
    largest = Math.max(largest, after);
    if (after > before) {
      grows++;
    } else if (after < before && current.hasInitialCapacity()) {
      returns++;
    }
  }

  private void classifyStall() {
    final long waiting = submitted.sum() - started.sum();
    final long running = started.sum() - finished.sum();
    final long depth = subject.depth();
    String counts = "waiting=%d running=%d depth=%d".formatted(waiting, running, depth);
    if (waiting > 0 && depth == 0) {
      fail("LOST_JOB", "The queue is empty but jobs are missing: " + counts);
    } else if (waiting > 0 && running < workers.capacity()) {
      fail("STALL", "Jobs wait although workers are free: " + counts);
    } else {
      fail("HARNESS", "Jobs do not finish: " + counts);
    }
  }

  synchronized void fail(String kind, String detail) {
    log("FAILED %s %s".formatted(kind, detail));

    try {
      // Take the state first. A thread dump stops all threads for a moment.
      Path file = directory.resolve("failure.txt");
      Files.writeString(file, kind + "\n" + detail + "\n" + state());
      Files.writeString(file, threads(), StandardOpenOption.APPEND);
      Thread.sleep(1000);
      Files.writeString(file, "\nOne second later\n" + state(), StandardOpenOption.APPEND);
      if (heapDump) {
        ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class)
            .dumpHeap(directory.resolve("failure.hprof").toString(), false);
      }
    } catch (IOException | InterruptedException | RuntimeException error) {
      error.printStackTrace();
    } finally {
      Runtime.getRuntime().halt(1);
    }
  }

  private String state() {
    return "%s%nsubmitted=%d started=%d finished=%d%nworkers=%s%n%s%n%n"
        .formatted(
            context,
            submitted.sum(),
            started.sum(),
            finished.sum(),
            workers == null ? "none" : workers.describe(),
            subject == null ? "none" : subject.describe());
  }

  private static String threads() {
    var text = new StringBuilder();
    for (var thread : ManagementFactory.getThreadMXBean().dumpAllThreads(true, true, 64)) {
      text.append('"').append(thread.getThreadName()).append("\" ").append(thread.getThreadState());
      if (thread.getLockInfo() != null) {
        text.append(" on ").append(thread.getLockInfo());
      }

      text.append(System.lineSeparator());
      for (StackTraceElement element : thread.getStackTrace()) {
        text.append("\tat ").append(element).append(System.lineSeparator());
      }
    }
    return text.toString();
  }

  int largestCapacity() {
    return largest;
  }

  long pauses() {
    return pauses;
  }

  String totals() {
    return "jobs=%d late=%d pauses=%d grows>=%d returns>=%d"
        .formatted(finished.sum(), late.sum(), pauses, grows, returns);
  }

  void log(String message) {
    String line = Instant.now().toString().substring(0, 19) + " " + message + "\n";
    System.out.print(line);

    try {
      Files.writeString(
          directory.resolve("progress.log"),
          line,
          StandardOpenOption.CREATE,
          StandardOpenOption.APPEND);
    } catch (IOException error) {
      System.err.println(error);
    }
  }
}
