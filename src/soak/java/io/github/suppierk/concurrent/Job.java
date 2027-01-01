package io.github.suppierk.concurrent;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

final class Job implements Runnable {
  static final int MAX_PRODUCERS = 8;

  // One thread takes elements one after the other, so it sees the jobs of each producer in order.
  private static final ThreadLocal<long[]> LAST_SEEN =
      ThreadLocal.withInitial(() -> {
        long[] sequences = new long[MAX_PRODUCERS];
        Arrays.fill(sequences, -1);
        return sequences;
      });

  private final SoakMonitor monitor;
  private final int producer;
  private final long sequence;
  private final int workNanos;
  private final boolean sleeps;
  private final CountDownLatch arrival;
  private final CountDownLatch release;
  private final AtomicBoolean ran;
  private final long submitted;

  // The job counts down arrival if there is one, and then waits for release.
  Job(
      SoakMonitor monitor,
      int producer,
      long sequence,
      int workNanos,
      boolean sleeps,
      CountDownLatch arrival,
      CountDownLatch release) {
    this.monitor = monitor;
    this.producer = producer;
    this.sequence = sequence;
    this.workNanos = workNanos;
    this.sleeps = sleeps;
    this.arrival = arrival;
    this.release = release;
    this.ran = new AtomicBoolean();
    this.submitted = System.nanoTime();
  }

  @Override
  public void run() {
    long start = System.nanoTime();
    monitor.started(start - submitted);
    if (!ran.compareAndSet(false, true)) {
      monitor.fail(
          "DUPLICATE_JOB", "Job %d of producer %d ran twice".formatted(sequence, producer));
    }

    checkOrder();
    work(start);
    monitor.finished.increment();
  }

  private void checkOrder() {
    long[] last = LAST_SEEN.get();
    if (last[producer] >= sequence) {
      monitor.fail(
          "ORDER",
          "Job %d of producer %d came after job %d".formatted(sequence, producer, last[producer]));
    }

    last[producer] = sequence;
  }

  private void work(long start) {
    if (arrival != null) {
      arrival.countDown();
    }

    if (release != null) {
      awaitRelease();
    } else if (sleeps) {
      LockSupport.parkNanos(workNanos);
    } else {
      while (System.nanoTime() - start < workNanos) {
        Thread.onSpinWait();
      }
    }
  }

  private void awaitRelease() {
    boolean interrupted = false;
    boolean released = false;
    while (!released) {
      try {
        released = release.await(1, TimeUnit.HOURS);
      } catch (InterruptedException ignored) {
        // The interruption belongs to the next wait on the queue.
        interrupted = true;
      }
    }

    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }
}
