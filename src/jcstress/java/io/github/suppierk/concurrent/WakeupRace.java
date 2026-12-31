package io.github.suppierk.concurrent;

import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.LockSupport;

// Park real workers, then hold the first publication just as a remover can.
// Selections and their returns always run through the unmodified queue.
final class WakeupRace {
  private static final int WORKERS = 7;

  private final RingBlockingQueue<Integer> queue;
  private final CyclicBarrier start;
  private final Thread[] workers;
  private final int[] claimed;

  WakeupRace(RingBlockingQueue<Integer> queue) {
    this.queue = queue;
    this.start = new CyclicBarrier(2);
    this.workers = new Thread[WORKERS];
    this.claimed = new int[WORKERS];
  }

  static int receive(RingBlockingQueue<Integer> queue, long timeout, TimeUnit unit) {
    try {
      Integer item = queue.poll(timeout, unit);
      return item == null ? 0 : item;
    } catch (InterruptedException error) {
      Thread.currentThread().interrupt();
      throw new AssertionError(error);
    }
  }

  void fillAndRelease() {
    parkReaders();

    // Hold back the first insertion so that selected workers cannot give back a selection yet.
    var ring = queue.consumed.get();
    if (!ring.cursors.compareAndSet(ring.cursors.length() - 16, 0, 1)) {
      throw new AssertionError("Could not claim the first position");
    }

    try {
      for (int job = 2; job < WORKERS - 1; job++) {
        final int item = job;
        await(Thread.ofPlatform().start(() -> queue.add(item)));
      }
      if (selections() != 4) {
        throw new AssertionError("Expected four outstanding selections");
      }

      queue.add(WORKERS - 1);
      meetPublisher();
    } finally {
      ring.items.set(0, 1);
      RingBlockingQueue.Ring.SLOT_SEQUENCE.setVolatile(ring.sequences, 0, (byte) 1);
    }
  }

  private void parkReaders() {
    for (int i = 0; i < WORKERS; i++) {
      final int slot = i;
      workers[i] =
          Thread.ofPlatform()
              .daemon()
              .start(() -> claimed[slot] = receive(queue, 3, TimeUnit.SECONDS));
    }

    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
    for (Thread worker : workers) {
      while (LockSupport.getBlocker(worker) != queue) {
        if (System.nanoTime() - deadline >= 0) {
          throw new AssertionError("Worker did not park");
        }

        Thread.yield();
      }
    }
  }

  void racingOffer() {
    meetPublisher();
    queue.add(WORKERS);
  }

  private void meetPublisher() {
    try {
      start.await(5, TimeUnit.SECONDS);
    } catch (InterruptedException error) {
      Thread.currentThread().interrupt();
      throw new AssertionError(error);
    } catch (BrokenBarrierException | TimeoutException error) {
      throw new AssertionError(error);
    }
  }

  boolean allReceivedOnce() {
    int seen = 0;
    for (int i = 0; i < WORKERS; i++) {
      await(workers[i]);
      int job = claimed[i];
      if (job < 1 || job > WORKERS || (seen & (1 << job)) != 0) {
        return false;
      }

      seen |= 1 << job;
    }
    return selections() == 0;
  }

  private int selections() {
    int count = 0;
    for (int i = 0; i < queue.wakers.length(); i++) {
      if (queue.wakers.get(i) != null) {
        count++;
      }
    }
    return count;
  }

  private static void await(Thread worker) {
    try {
      worker.join(4000);
      if (worker.isAlive()) {
        throw new AssertionError("Worker remained blocked");
      }
    } catch (InterruptedException error) {
      Thread.currentThread().interrupt();
      throw new AssertionError(error);
    }
  }

  int remaining() {
    return queue.size();
  }
}
