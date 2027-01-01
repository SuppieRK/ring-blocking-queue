package io.github.suppierk.concurrent;

import java.util.concurrent.BlockingQueue;
import org.eclipse.jetty.util.BlockingArrayQueue;

// Observes a queue without calling it. The size and isEmpty methods of the ring pass over removed
// elements and follow links, so they could repair the state that a stall leaves behind. This class
// only reads the cursors, links and selections. Jetty's size method is a single atomic read.
final class Subject {
  final String name;
  final BlockingQueue<Runnable> queue;
  final long retentionNanos;
  private final RingBlockingQueue<Runnable> ring;
  private final int minimum;

  private Subject(
      String name,
      BlockingQueue<Runnable> queue,
      RingBlockingQueue<Runnable> ring,
      long retentionNanos) {
    this.name = name;
    this.queue = queue;
    this.retentionNanos = retentionNanos;
    this.ring = ring;
    this.minimum = ring == null ? 0 : ring.consumed.get().capacity();
  }

  // The queue as applications create it.
  static Subject standard(String variant) {
    if ("jetty".equals(variant)) {
      return jetty("jetty", 512);
    }

    var queue = new RingBlockingQueue<Runnable>();
    return new Subject("default", queue, queue, 5_000_000_000L);
  }

  // Grows after a few elements and shrinks at almost every wait, which makes array changes
  // frequent.
  static Subject restless(String variant) {
    if ("jetty".equals(variant)) {
      return jetty("jetty-small", 4);
    }

    final long retention = 200_000;
    var queue = new RingBlockingQueue<Runnable>(4, retention);
    return new Subject("restless", queue, queue, retention);
  }

  private static Subject jetty(String name, int capacity) {
    BlockingQueue<Runnable> queue = BlockingArrayQueue.newInstance(capacity, Integer.MAX_VALUE);
    return new Subject(name, queue, null, 0);
  }

  boolean isRing() {
    return ring != null;
  }

  long depth() {
    if (ring == null) {
      return queue.size();
    }

    long elements = 0;
    var array = ring.consumed.get();
    while (array != null) {
      elements += array.tail() - array.head();
      var next = array.next.get();
      array = next == array ? null : next;
    }
    return elements;
  }

  // The largest array in use, or zero for Jetty.
  int capacity() {
    int largest = 0;
    var array = ring == null ? null : ring.consumed.get();
    while (array != null) {
      largest = Math.max(largest, array.capacity());
      var next = array.next.get();
      array = next == array ? null : next;
    }
    return largest;
  }

  boolean hasInitialCapacity() {
    return capacity() == minimum;
  }

  int selections() {
    int count = 0;
    for (int i = 0; ring != null && i < ring.wakers.length(); i++) {
      if (ring.wakers.get(i) != null) {
        count++;
      }
    }
    return count;
  }

  int sleepers() {
    return ring == null ? 0 : ring.sleepers.size();
  }

  String describe() {
    var text = new StringBuilder("queue=%s depth=%d".formatted(name, depth()));
    if (ring == null) {
      return text.toString();
    }

    var array = ring.consumed.get();
    while (array != null) {
      text.append(
          "%n  array capacity=%d head=%d tail=%d raw-tail=%d writers-locked=%s"
              .formatted(
                  array.capacity(),
                  array.head(),
                  array.tail(),
                  array.cursors.get(RingBlockingQueue.Ring.TAIL_INDEX),
                  array.writers.isLocked()));
      var next = array.next.get();
      array = next == array ? null : next;
    }

    for (int i = 0; i < ring.wakers.length(); i++) {
      text.append("%n  selection %d held for %s".formatted(i, ring.wakers.get(i)));
    }

    text.append("%n  listed sleepers=%d".formatted(sleepers()));
    for (var sleeper : ring.sleepers) {
      text.append("%n    %s".formatted(sleeper.get()));
    }
    return text.toString();
  }
}
