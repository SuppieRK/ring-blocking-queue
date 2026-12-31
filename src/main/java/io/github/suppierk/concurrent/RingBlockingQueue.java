package io.github.suppierk.concurrent;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.AbstractQueue;
import java.util.Collection;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;

/**
 * An unbounded {@linkplain BlockingQueue blocking queue} backed by growing circular arrays. This
 * queue orders elements FIFO (first-in-first-out). The <em>head</em> of the queue is the element
 * that has been on the queue the longest time. The <em>tail</em> is the element that has been on
 * the queue the shortest time. New elements are inserted at the tail, and retrieval operations
 * obtain elements at the head.
 *
 * <p>This queue suits work that many threads hand to a pool of workers that are often idle. As it
 * is unbounded, {@link #put put} and {@link #offer(Object) offer} never wait for space, though an
 * insertion may fail with an {@code OutOfMemoryError}. A consumer that finds the queue empty in
 * {@link #take take} or a timed {@link #poll(long, TimeUnit) poll} sleeps without using a
 * processor.
 *
 * <p>This queue does not permit {@code null} elements. Attempts to insert {@code null} throw {@link
 * NullPointerException}.
 *
 * <p>Iterators and spliterators are {@linkplain java.util.concurrent weakly consistent}. The same
 * applies to bulk operations such as {@link #removeIf removeIf}, {@link #drainTo(Collection)
 * drainTo}, {@code addAll}, {@code contains} and {@code toArray}, which are <em>not</em> performed
 * atomically. For example, an iterator operating concurrently with an {@code addAll} operation
 * might view only some of the added elements. The {@link #size size} method is an estimate while
 * other threads use the queue, even if they only read it.
 *
 * <p>This class does not order waiting consumers. If several threads wait, any of them can receive
 * the next element, and a thread that has just arrived may take it first.
 *
 * <p>Memory consistency effects: As with other concurrent collections, actions in a thread prior to
 * placing an object into a {@code RingBlockingQueue} {@linkplain java.util.concurrent
 * <i>happen-before</i>} actions subsequent to the access or removal of that element from the {@code
 * RingBlockingQueue} in another thread.
 *
 * <p>This class and its iterator implement all of the <em>optional</em> methods of the {@link
 * Collection} and {@link Iterator} interfaces.
 *
 * <h2>Suspended threads</h2>
 *
 * <p>This queue is not lock-free. If a thread is suspended in the middle of an insertion, elements
 * inserted later become available only after it resumes. Until then {@link #poll()}, {@link #peek
 * peek} and iterators spin or yield, and timed operations can notice a timeout or an interruption
 * late. This includes an insertion that begins when the time has just run out, because these
 * operations look once more before they give up. Insertions by other threads usually continue. A
 * thread suspended while it removes an element from the middle delays the consumer of that element
 * and other such removals. The queue is therefore a poor fit for threads of very different
 * priorities.
 *
 * <h2>Implementation notes</h2>
 *
 * <p>Producers claim increasing positions on a circular array and publish each slot separately.
 * Consumers follow them around the same array. A producer that is a full lap ahead of the slowest
 * consumer seals the array and continues on a new one, which is twice as large if more than half of
 * the old slots still hold elements. Once the array fits the backlog, insertions usually do not
 * allocate.
 *
 * <p>A consumer that finds the queue empty and has to wait also gives back memory. It replaces an
 * array that has grown with one of the initial capacity, but only five seconds after the queue last
 * changed arrays. Queues whose backlog comes and goes therefore do not allocate all the time. An
 * array stays large while the queue always holds elements, or while no consumer waits in {@link
 * #take take} or a timed {@code poll}.
 *
 * <p>Removing an element that is not at the head, for example with {@link #remove(Object) remove}
 * or an iterator, clears its slot. The slot becomes free when all elements in front of it in the
 * same array are gone. An array that has lost all its elements leaves the queue, even if elements
 * in earlier arrays are still waiting. The queue therefore has at most a few arrays more than
 * elements, no matter how many insertions were cancelled. An iterator that is kept while elements
 * are cancelled can hold on to more of them until it moves on or is discarded.
 *
 * <p>Each end normally advances with a compare-and-set. A thread that loses twice takes a retry
 * lock for its end, and arrivals that see the lock held join it. A suspended holder delays them.
 *
 * <p>A producer wakes a sleeping consumer unless the one it woke last, or four consumers in total,
 * are still on their way. A thread that inserts many elements in a row therefore does not pay for a
 * wake-up each time. Every consumer woken this way looks for an element and then, within the same
 * limits, wakes another one if elements remain. A large backlog therefore wakes consumers in a
 * chain rather than all at once. Consumers that are awake take elements without being woken. If the
 * consumer that a producer woke is suspended, further insertions by that producer wake nobody until
 * it resumes. Other threads can still wake consumers until four are on their way.
 *
 * @param <E> the type of elements held in this queue
 */
public final class RingBlockingQueue<E> extends AbstractQueue<E> implements BlockingQueue<E> {
  /** The number of elements that a queue created without a capacity holds before it first grows. */
  private static final int DEFAULT_CAPACITY = 512;

  /** How often a thread spins while it waits for the owner of a slot, before it starts to yield. */
  private static final int SPINS_BEFORE_YIELD = 64;

  /**
   * How often a thread may lose the compare-and-set for a position before it takes a retry lock.
   */
  private static final int RETRIES = 2;

  /** The nanoseconds for which an array stays in use before a smaller one can replace it. */
  private static final long DEFAULT_RETENTION = TimeUnit.SECONDS.toNanos(5);

  /** The largest number of selected consumers that have not yet looked for an element. */
  private static final int SELECTION_LIMIT = 4;

  /** The array that consumers take elements from. */
  final AtomicReference<Ring<E>> consumed;

  /**
   * Consumers that wait to be selected. An entry holds its own thread while the consumer waits. The
   * selecting thread replaces it with itself, and a consumer that leaves replaces it with null.
   */
  final ConcurrentLinkedQueue<AtomicReference<@Nullable Thread>> sleepers;

  /** Threads whose selected consumer has not yet looked for an element. Each appears only once. */
  final AtomicReferenceArray<@Nullable Thread> wakers;

  /**
   * Counts elements that were removed from the middle. The difference to {@link #passed} is the
   * number of them that still occupy a position. Both counters only grow, so two equal readings
   * mean that nothing has changed in between.
   */
  final AtomicLong cleared;

  /** Counts positions of removed elements that the head of an array has passed. */
  final AtomicLong passed;

  /** The nanoseconds for which a grown array stays in use before a smaller one can replace it. */
  private final long retention;

  /** The number of slots of the first array and of every smaller one that replaces a grown one. */
  private final int minimum;

  /** The array that producers insert elements into. */
  private final AtomicReference<Ring<E>> produced;

  /** Creates a {@code RingBlockingQueue} that is initially empty and has room for 512 elements. */
  public RingBlockingQueue() {
    this(DEFAULT_CAPACITY);
  }

  /**
   * Creates a {@code RingBlockingQueue} that is initially empty and has room for the given number
   * of elements. The queue grows when needed, so this is not a limit. After a backlog is gone, the
   * queue returns to this capacity once a consumer has to wait and the last growth is some time
   * ago.
   *
   * @param initialCapacity the number of elements the queue can hold before it first grows. It is
   *     rounded up to a power of two and to at least two.
   * @throws IllegalArgumentException if {@code initialCapacity} is less than 1 or greater than
   *     2<sup>30</sup>
   */
  public RingBlockingQueue(int initialCapacity) {
    this(initialCapacity, DEFAULT_RETENTION);
  }

  /**
   * Creates an empty queue that keeps a grown array for the given time. Tests use it to avoid long
   * waits.
   *
   * @param initialCapacity the number of elements the queue can hold before it first grows. It is
   *     rounded up to a power of two and to at least two.
   * @param retention how many nanoseconds an array stays in use before it can be replaced with a
   *     smaller one
   * @throws IllegalArgumentException if {@code initialCapacity} is less than 1 or greater than
   *     2<sup>30</sup>
   */
  RingBlockingQueue(int initialCapacity, long retention) {
    if (initialCapacity < 1 || initialCapacity > Ring.MAX_CAPACITY) {
      throw new IllegalArgumentException("Invalid capacity: " + initialCapacity);
    }

    final int slots = Math.max(2, Ring.powerOfTwo(initialCapacity));
    final var first = new Ring<E>(slots);

    this.consumed = new AtomicReference<>(first);
    this.sleepers = new ConcurrentLinkedQueue<>();
    this.wakers = new AtomicReferenceArray<>(SELECTION_LIMIT);
    this.cleared = new AtomicLong();
    this.passed = new AtomicLong();
    this.retention = retention;
    this.minimum = slots;
    this.produced = new AtomicReference<>(first);
  }

  /**
   * Inserts the specified element at the tail of this queue. As the queue is unbounded, this method
   * will never return {@code false}.
   *
   * @param item the element to add
   * @return {@code true} (as specified by {@link java.util.Queue#offer Queue.offer})
   * @throws NullPointerException if the specified element is null
   */
  @Override
  public boolean offer(E item) {
    insert(item);
    return true;
  }

  /**
   * Inserts the specified element at the tail of this queue. As the queue is unbounded, this method
   * will never wait for space or return {@code false}.
   *
   * @param item the element to add
   * @param timeout ignored, as the method never waits for space
   * @param unit the time unit of the {@code timeout} argument
   * @return {@code true} (as specified by {@link BlockingQueue#offer(Object, long, TimeUnit)
   *     BlockingQueue.offer})
   * @throws NullPointerException if the specified element or time unit is null
   */
  @Override
  public boolean offer(E item, long timeout, TimeUnit unit) {
    Objects.requireNonNull(unit);
    return offer(item);
  }

  /**
   * Inserts the specified element at the tail of this queue. As the queue is unbounded, this method
   * will never wait for space.
   *
   * @param item the element to add
   * @throws NullPointerException if the specified element is null
   */
  @Override
  public void put(E item) {
    insert(item);
  }

  /**
   * Appends an element and wakes a sleeping consumer if necessary.
   *
   * @param item the element to add
   * @throws NullPointerException if the specified element is null
   */
  private void insert(E item) {
    Objects.requireNonNull(item);

    Ring<E> ring = produced.get();
    while (!ring.offer(item)) {
      ring = replace(ring);
    }

    wakeConsumer();
  }

  /**
   * Installs an array behind the sealed one unless another producer has already done so. The
   * producer lock of the sealed array prevents several producers from allocating large arrays at
   * once.
   *
   * @param sealed an array that rejected an insertion
   * @return the array for new elements
   */
  private Ring<E> replace(Ring<E> sealed) {
    sealed.writers.lock();

    try {
      if (produced.get() == sealed) {
        link(sealed, new Ring<>(sealed.nextCapacity()));
        // A removal that emptied the array before it had a successor could not unlink it.
        dropIfExhausted(sealed);
      }

      return produced.get();
    } finally {
      sealed.writers.unlock();
    }
  }

  /**
   * Always returns {@code Integer.MAX_VALUE} because this queue is not capacity constrained.
   *
   * @return {@code Integer.MAX_VALUE} (as specified by {@link BlockingQueue#remainingCapacity()
   *     BlockingQueue.remainingCapacity})
   */
  @Override
  public int remainingCapacity() {
    return Integer.MAX_VALUE;
  }

  /**
   * Retrieves and removes the head of this queue, waiting if necessary until an element becomes
   * available.
   *
   * @return the head of this queue
   * @throws InterruptedException if the current thread is interrupted before or while waiting. No
   *     element is removed in this case. An interruption that arrives while the method is looking
   *     for an element may come too late. If the method finds an element, it returns it and the
   *     thread stays interrupted.
   */
  @Override
  public E take() throws InterruptedException {
    while (true) {
      E item = poll(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
      if (item != null) {
        return item;
      }
    }
  }

  /**
   * Retrieves and removes the head of this queue, waiting up to the specified wait time if
   * necessary for an element to become available.
   *
   * @param timeout how long to wait before giving up, in units of {@code unit}. The method does not
   *     wait at all if the value is zero or negative.
   * @param unit the time unit of the {@code timeout} argument
   * @return the head of this queue, or {@code null} if the specified waiting time elapses before an
   *     element is available
   * @throws InterruptedException if the current thread is interrupted before or while waiting. No
   *     element is removed in this case. An interruption that arrives while the method is looking
   *     for an element may come too late. If the method finds an element, it returns it and the
   *     thread stays interrupted.
   * @throws NullPointerException if the time unit is null
   */
  @Override
  public @Nullable E poll(long timeout, TimeUnit unit) throws InterruptedException {
    final long nanos = unit.toNanos(timeout);
    if (Thread.interrupted()) {
      throw new InterruptedException();
    }

    E item = poll();
    if (item != null || nanos <= 0) {
      return item;
    }

    long start = System.nanoTime();
    while (System.nanoTime() - start < nanos) {
      item = awaitElement(start, nanos);
      if (item != null) {
        return item;
      }
    }

    // The time is over. An interruption or an element may have arrived since the last check.
    if (Thread.interrupted()) {
      throw new InterruptedException();
    }

    return poll();
  }

  /**
   * Retrieves and removes the head of this queue, or returns {@code null} if this queue is empty.
   * This method does not wait for an insertion to begin, but it waits for one that has already
   * claimed the head position.
   *
   * @return the head of this queue, or {@code null} if this queue is empty
   */
  @Override
  public @Nullable E poll() {
    int misses = 0;
    int collisions = 0;
    while (true) {
      Ring<E> ring = consumed.get();
      long position = ring.head();
      if (ring.isPublished(position)) {
        position = ring.claimNext(position, collisions);
        if (position < 0) {
          collisions++;
        } else {
          E item = ring.release(position);
          if (item != null) {
            return item;
          }

          passed.incrementAndGet();
        }
      } else if (ring.tail() != position) {
        pause(misses++);
      } else if (!follow(ring)) {
        return null;
      }
    }
  }

  /**
   * Lists the calling thread as a sleeper and waits until another thread selects it or the time
   * runs out. A producer or a consumer that was itself selected can do this.
   *
   * <p>The thread joins the list before it checks the queue again. A producer claims its position
   * before it looks at the list. At least one side therefore notices the other.
   *
   * @param start when the whole wait began
   * @param nanos the duration of the whole wait
   * @return an element or null if the caller has to check the time and possibly wait again
   * @throws InterruptedException if the thread is interrupted. If it was already selected and
   *     elements remain, it first wakes another consumer within the usual limits.
   */
  private @Nullable E awaitElement(long start, long nanos) throws InterruptedException {
    var self = new AtomicReference<@Nullable Thread>(Thread.currentThread());

    try {
      sleepers.add(self);
      E item = poll();
      if (item != null) {
        return item;
      }

      while (self.get() == Thread.currentThread()) {
        if (Thread.interrupted()) {
          throw new InterruptedException();
        }

        final long untilShrink = shrink();
        long remaining = nanos - (System.nanoTime() - start);
        if (remaining <= 0) {
          break;
        }

        LockSupport.parkNanos(this, Math.min(remaining, untilShrink));
      }

      // The time may have run out just after an interruption.
      if (Thread.interrupted()) {
        throw new InterruptedException();
      }

      return poll();
    } finally {
      leave(self);
    }
  }

  /**
   * Ends a wait. A consumer that was not selected takes itself off the list. A selected one ends
   * its selection and wakes the next sleeper if elements remain, because a producer may have
   * skipped its own wake-up while the selection lasted.
   *
   * @param self the entry of the calling thread
   */
  private void leave(AtomicReference<@Nullable Thread> self) {
    Thread waker = self.getAndSet(null);
    if (waker == Thread.currentThread()) {
      sleepers.remove(self);
      return;
    }

    giveBack(waker);
    if (!isEmpty()) {
      wakeConsumer();
    }
  }

  /**
   * Replaces a grown array with a small one if the queue is empty and the array is old enough. The
   * lock keeps a producer that finds the array sealed from choosing the old size again.
   *
   * @return the nanoseconds after which another attempt makes sense
   */
  long shrink() {
    Ring<E> ring = produced.get();
    if (ring.capacity() <= minimum) {
      return Long.MAX_VALUE;
    }

    long remaining = retention - (System.nanoTime() - ring.created);
    if (remaining > 0) {
      return remaining;
    }

    // Do not wait for the lock. That could use up the wake-up of a producer, or hide an
    // interruption or the end of the waiting time. Shrinking can be tried again later.
    if (!ring.writers.tryLock()) {
      return Math.max(1, retention);
    }

    try {
      if (produced.get() == ring && ring.isDrained()) {
        // Allocate first. The array must not stay sealed without a successor if that fails.
        var next = new Ring<E>(minimum);
        if (ring.sealDrained()) {
          link(ring, next);
        }
      }
    } finally {
      ring.writers.unlock();
    }

    // Move the consumers along so that nothing refers to the old array.
    follow(ring);
    return produced.get().capacity() <= minimum ? Long.MAX_VALUE : Math.max(1, retention);
  }

  /**
   * Makes producers continue on a new array. The caller must hold the producer lock of the sealed
   * one.
   *
   * @param sealed the current array, which must be sealed
   * @param next the array for new elements
   */
  private void link(Ring<E> sealed, Ring<E> next) {
    sealed.next.set(next);
    produced.set(next);
  }

  /**
   * Selects one sleeping consumer unless the one that this thread selected last, or four in total,
   * are still on their way. Waking a thread takes the caller longer than inserting many elements. A
   * thread that inserts a burst therefore leaves further wake-ups to the consumer it has woken.
   */
  void wakeConsumer() {
    Thread caller = Thread.currentThread();
    while (true) {
      // A consumer that joins the list later looks for an element afterwards.
      if (sleepers.isEmpty() || !select(caller)) {
        return;
      }

      for (var sleeper = sleepers.poll(); sleeper != null; sleeper = sleepers.poll()) {
        // The entry names the waker from now on, so that the consumer can give the selection back.
        Thread thread = sleeper.get();
        if (thread != null && sleeper.compareAndSet(thread, caller)) {
          LockSupport.unpark(thread);
          return;
        }
      }

      // Everyone listed was leaving or already selected. Another producer may have seen the
      // limit reached because of this selection. Give it back before checking again.
      giveBack(caller);
      if (sleepers.isEmpty() || isEmpty()) {
        return;
      }
    }
  }

  /**
   * Reserves a selection for the calling thread. Only that thread enters itself, so it cannot
   * appear twice.
   *
   * @param caller the calling thread
   * @return whether it may wake a consumer
   */
  private boolean select(Thread caller) {
    for (int i = 0; i < SELECTION_LIMIT; i++) {
      if (wakers.get(i) == caller) {
        return false;
      }
    }

    for (int i = 0; i < SELECTION_LIMIT; i++) {
      if (wakers.get(i) == null && wakers.compareAndSet(i, null, caller)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Ends the selection that a thread has reserved. Either that thread found no sleeper, or the
   * consumer it selected is leaving.
   *
   * @param waker the thread that reserved the selection
   */
  private void giveBack(@Nullable Thread waker) {
    for (int i = 0; i < SELECTION_LIMIT; i++) {
      if (wakers.get(i) == waker) {
        wakers.set(i, null);
        return;
      }
    }
  }

  /**
   * Retrieves, but does not remove, the head of this queue, or returns {@code null} if this queue
   * is empty. Like {@link #poll()}, this method waits for an insertion that has already claimed the
   * head position.
   *
   * @return the head of this queue, or {@code null} if this queue is empty
   */
  @Override
  public @Nullable E peek() {
    int misses = 0;
    while (true) {
      Ring<E> ring = consumed.get();
      long position = ring.head();
      if (ring.isPublished(position)) {
        E item = ring.item(position);
        if (ring.head() == position) {
          if (item != null) {
            return item;
          }

          skip(ring, position);
        }
      } else if (ring.tail() != position) {
        pause(misses++);
      } else if (!follow(ring)) {
        return null;
      }
    }
  }

  /**
   * Returns {@code true} if this queue contains no elements. An insertion that has started but not
   * finished may already count as an element.
   *
   * @return {@code true} if this queue contains no elements
   */
  @Override
  public boolean isEmpty() {
    return !advanceToElement();
  }

  /**
   * Returns the number of elements in this queue. If this queue contains more than {@code
   * Integer.MAX_VALUE} elements, returns {@code Integer.MAX_VALUE}.
   *
   * <p>The result is an estimate while other threads use this queue. This includes threads that
   * only read it, because methods such as {@link #peek} and {@link #isEmpty} also free the
   * positions of removed elements. Each thread that is suspended while it does so can make the
   * result too large by one until it resumes. The size is typically useful for monitoring, not for
   * synchronization. The method does not traverse the elements.
   *
   * @return the number of elements in this queue
   */
  @Override
  public int size() {
    while (true) {
      final long clearedBefore = cleared.get();
      final long passedBefore = passed.get();
      final Ring<E> first = consumed.get();
      final long head = first.head();
      long positions = 0;
      Ring<E> ring = first;
      Ring<E> next;
      do {
        // The tail is final if there is a successor.
        next = ring.next.get();
        positions += ring.tail() - ring.head();
        ring = next == ring ? null : next;
      } while (ring != null);

      // Only consumers and removals from the middle advance a head.
      if (consumed.get() == first
          && first.head() == head
          && cleared.get() == clearedBefore
          && passed.get() == passedBefore) {
        // A thread that has announced a passed position may not have claimed it yet. Without this
        // limit an empty queue could then have a size.
        long count = Math.clamp(positions + passedBefore - clearedBefore, 0, positions);
        return (int) Math.min(count, Integer.MAX_VALUE);
      }
    }
  }

  /**
   * Removes all available elements from this queue and adds them to the given collection in FIFO
   * order. Elements inserted during the call may be included. Each element leaves this queue before
   * it is added to the collection. If adding it fails, it does not return to this queue, and the
   * collection decides whether it keeps the element.
   *
   * @param target the collection to transfer elements into
   * @return the number of elements transferred
   * @throws UnsupportedOperationException if the collection does not support additions
   * @throws ClassCastException if the class of an element prevents it from being added to the
   *     collection
   * @throws NullPointerException if the specified collection is null
   * @throws IllegalArgumentException if the specified collection is this queue, or some property of
   *     an element prevents it from being added to the collection
   */
  @Override
  public int drainTo(Collection<? super E> target) {
    return drainTo(target, Integer.MAX_VALUE);
  }

  /**
   * Removes at most the given number of available elements from this queue and adds them to the
   * given collection in FIFO order. Each element leaves this queue before it is added to the
   * collection. If adding it fails, it does not return to this queue, and the collection decides
   * whether it keeps the element.
   *
   * @param target the collection to transfer elements into
   * @param maxElements the maximum number of elements to transfer. Nothing is transferred if the
   *     value is zero or negative.
   * @return the number of elements transferred
   * @throws UnsupportedOperationException if the collection does not support additions
   * @throws ClassCastException if the class of an element prevents it from being added to the
   *     collection
   * @throws NullPointerException if the specified collection is null
   * @throws IllegalArgumentException if the specified collection is this queue, or some property of
   *     an element prevents it from being added to the collection
   */
  @Override
  public int drainTo(Collection<? super E> target, int maxElements) {
    Objects.requireNonNull(target);
    if (target == this) {
      throw new IllegalArgumentException("Cannot drain a queue to itself");
    }

    int count = 0;
    while (count < maxElements) {
      E item = poll();
      if (item == null) {
        break;
      }

      target.add(item);
      count++;
    }
    return count;
  }

  /**
   * Returns {@code true} if this queue contains the specified element. More formally, returns
   * {@code true} if and only if this queue contains at least one element {@code e} such that {@code
   * value.equals(e)}.
   *
   * @param value object to be checked for containment in this queue
   * @return {@code true} if this queue contains the specified element
   */
  @Override
  public boolean contains(@Nullable Object value) {
    if (value == null) {
      return false;
    }

    // An iterator looks one element ahead and could wait for an insertion behind the match.
    var cursor = new Cursor();
    for (E item = cursor.advance(); item != null; item = cursor.advance()) {
      if (value.equals(item)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Removes a single instance of the specified element from this queue, if it is present. More
   * formally, removes the first element {@code e} such that {@code value.equals(e)}, if this queue
   * contains one or more such elements. Returns {@code true} if this queue contained the specified
   * element (or equivalently, if this queue changed as a result of the call).
   *
   * @param value the element to be removed from this queue, if present
   * @return {@code true} if this queue changed as a result of the call
   */
  @Override
  public boolean remove(@Nullable Object value) {
    if (value == null) {
      return false;
    }

    // An iterator looks one element ahead and could miss an insertion made after that.
    var cursor = new Cursor();
    for (E item = cursor.advance(); item != null; item = cursor.advance()) {
      if (value.equals(item) && removeAt(cursor.ring, cursor.position, item)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Removes all of this queue's elements that are also contained in the specified collection. The
   * operation is not atomic.
   *
   * @param values the collection containing the elements to be removed
   * @return {@code true} if this queue changed as a result of the call
   * @throws ClassCastException if the class of an element is incompatible with the specified
   *     collection (optional)
   * @throws NullPointerException if the specified collection is null
   */
  @Override
  public boolean removeAll(Collection<?> values) {
    Objects.requireNonNull(values);
    return removeIf(values::contains);
  }

  /**
   * Retains only the elements in this queue that are contained in the specified collection. The
   * operation is not atomic.
   *
   * @param values the collection containing the elements to be retained
   * @return {@code true} if this queue changed as a result of the call
   * @throws ClassCastException if the class of an element is incompatible with the specified
   *     collection (optional)
   * @throws NullPointerException if the specified collection is null
   */
  @Override
  public boolean retainAll(Collection<?> values) {
    Objects.requireNonNull(values);
    return removeIf(item -> !values.contains(item));
  }

  /**
   * Removes all of the elements of this queue that satisfy the given predicate. The predicate sees
   * elements in FIFO order. Errors or runtime exceptions it throws are relayed to the caller, and
   * elements removed until then stay removed. Memory of removed elements behind a remaining one may
   * only become free when the method ends.
   *
   * @param filter a predicate which returns {@code true} for elements to be removed
   * @return {@code true} if any elements were removed
   * @throws NullPointerException if the specified filter is null
   */
  @Override
  public boolean removeIf(Predicate<? super E> filter) {
    Objects.requireNonNull(filter);
    boolean changed = false;
    boolean gaps = false;

    try {
      var cursor = new Cursor();
      for (E item = cursor.advance(); item != null; item = cursor.advance()) {
        if (filter.test(item) && clear(cursor.ring, cursor.position, item)) {
          changed = true;
          gaps |= leavesGap(cursor.ring);
        }
      }
      return changed;
    } finally {
      // One search at the end. A search after each array would take quadratic time.
      if (gaps) {
        unlinkExhausted();
      }
    }
  }

  /**
   * Removes an element from the middle and frees the slots of removed elements at the head of its
   * array. The array would otherwise fill up with them while there are no consumers, or while an
   * element in an earlier array is still waiting.
   *
   * @param ring the array of the element
   * @param position the position of the element
   * @param item the element
   * @return whether this call removed it
   */
  private boolean removeAt(Ring<E> ring, long position, E item) {
    if (!clear(ring, position, item)) {
      return false;
    }

    dropIfExhausted(ring);
    return true;
  }

  /**
   * Clears the slot of an element in the middle and counts it. The caller must check afterwards
   * whether the array has lost its last element.
   *
   * @param ring the array of the element
   * @param position the position of the element
   * @param item the element
   * @return whether this call removed it
   */
  private boolean clear(Ring<E> ring, long position, E item) {
    if (!ring.remove(position, item)) {
      return false;
    }

    cleared.incrementAndGet();
    return true;
  }

  /**
   * Passes over removed elements at the head of an array and takes the array out of the queue if
   * nothing is left and it has a successor.
   *
   * @param ring any array
   */
  private void dropIfExhausted(Ring<E> ring) {
    if (leavesGap(ring)) {
      unlinkExhausted();
    }
  }

  /**
   * Passes over removed elements at the head of an array and moves the consumers to the next
   * element.
   *
   * @param ring any array
   * @return whether the array is empty but still linked between others, so that the caller has to
   *     call {@link #unlinkExhausted}
   */
  private boolean leavesGap(Ring<E> ring) {
    if (advance(ring)) {
      return false;
    }

    advanceToElement();
    // An array that links to itself has already left the queue.
    Ring<E> next = ring.next.get();
    return next != null && next != ring;
  }

  /**
   * Unlinks all empty arrays between the one that consumers use and the one that producers use. An
   * array with a successor accepts no insertions, so it stays empty. It keeps its own link, because
   * a consumer or iterator that has just reached it must find the way out.
   *
   * <p>Several threads can do this at the same time. After unlinking an array, the thread looks at
   * the new successor of the same predecessor. Another thread may have found that one empty but
   * have changed only the link of the array that has just gone.
   */
  private void unlinkExhausted() {
    Ring<E> ring = consumed.get();
    Ring<E> next = ring.next.get();
    while (next != null) {
      Ring<E> afterNext = next.next.get();
      if (next == ring || afterNext == next) {
        // Consumers have left this part of the queue.
        ring = consumed.get();
      } else if (afterNext == null || next.head() != next.tail()) {
        ring = next;
      } else {
        ring.next.compareAndSet(next, afterNext);
      }

      next = ring.next.get();
    }
  }

  /**
   * Moves the consumers to the next element. This passes over elements that were removed from the
   * middle of the queue, so that producers can use their slots again.
   *
   * @return whether there is an element
   */
  private boolean advanceToElement() {
    while (true) {
      Ring<E> ring = consumed.get();
      if (advance(ring)) {
        return true;
      }

      if (!follow(ring)) {
        return false;
      }
    }
  }

  /**
   * Passes over removed elements at the head of an array. Consumers need not have reached the array
   * yet.
   *
   * @param ring any array
   * @return whether there is an element or an unfinished insertion at the head
   */
  private boolean advance(Ring<E> ring) {
    while (true) {
      long position = ring.head();
      if (ring.tail() == position) {
        return false;
      }

      boolean removed = ring.isRemoved(position);
      if (ring.head() == position) {
        if (!removed) {
          return true;
        }

        skip(ring, position);
      }
    }
  }

  /**
   * Waits for the owner of a slot. It is usually running and about to finish.
   *
   * @param misses how often the caller has already waited
   */
  private static void pause(int misses) {
    if (misses < SPINS_BEFORE_YIELD) {
      Thread.onSpinWait();
    } else {
      Thread.yield();
    }
  }

  /**
   * Moves the head of an array past an element that was removed from the middle of the queue. The
   * count changes first. Otherwise {@link #size} could briefly miss an element that is present. If
   * another thread moves the head, the other counter makes up for it, because neither may go back.
   *
   * @param ring the array of the element
   * @param position the position of the element
   */
  private void skip(Ring<E> ring, long position) {
    passed.incrementAndGet();
    if (ring.claim(position)) {
      ring.release(position);
    } else {
      cleared.incrementAndGet();
    }
  }

  /**
   * Moves the consumers from an exhausted array to its successor.
   *
   * @param ring an array that appeared empty
   * @return whether the caller has to look again because there is a successor
   */
  private boolean follow(Ring<E> ring) {
    Ring<E> next = ring.next.get();
    if (next == null) {
      return false;
    }

    // An array with a successor is sealed and its tail is final. The caller may have read an
    // earlier tail and missed the elements inserted since.
    if (ring.head() == ring.tail() && consumed.compareAndSet(ring, next)) {
      // A suspended thread can hold on to this array. Do not let it retain all later ones too.
      ring.next.set(ring);
    }

    return true;
  }

  /**
   * Returns an iterator over the elements in this queue in proper sequence. The elements will be
   * returned in order from first (head) to last (tail).
   *
   * <p>The returned iterator is {@linkplain java.util.concurrent weakly consistent}. Its {@code
   * remove} method has no effect if another thread has already removed the element.
   *
   * @return an iterator over the elements in this queue in proper sequence
   */
  @Override
  public Iterator<E> iterator() {
    return new Traversal();
  }

  /**
   * Returns a {@link Spliterator} over the elements in this queue.
   *
   * <p>The returned spliterator is {@linkplain java.util.concurrent weakly consistent}. It reports
   * {@link Spliterator#CONCURRENT}, {@link Spliterator#ORDERED} and {@link Spliterator#NONNULL},
   * and permits limited parallelism.
   *
   * @return a {@code Spliterator} over the elements in this queue
   */
  @Override
  public Spliterator<E> spliterator() {
    return Spliterators.spliteratorUnknownSize(
        iterator(), Spliterator.ORDERED | Spliterator.NONNULL | Spliterator.CONCURRENT);
  }

  /**
   * Walks through the queue from head to tail without claiming anything. Iterators and all methods
   * that search the queue or remove from its middle use it. It never delays producers or consumers.
   *
   * <p>A cursor stands on one position of one array. The two together identify an insertion for the
   * whole life of the queue, even if the same object is inserted several times. A removal can
   * therefore name exactly the element that the cursor has seen.
   *
   * <p>Other threads keep changing the queue during the walk. The cursor deals with this as
   * follows:
   *
   * <ul>
   *   <li>Positions that consumers have passed are skipped. The cursor jumps to the current head.
   *   <li>Elements removed from the middle are skipped. Their slots are published but empty.
   *   <li>A slot can be reused while the cursor reads it. The cursor reads the element first and
   *       the head second. If the head has not passed the position, the element belongs to it.
   *   <li>A claimed position without a published element makes the cursor wait, because skipping it
   *       could miss an element that was inserted before later ones.
   *   <li>At the end of a sealed array the cursor continues with the next one. If consumers have
   *       already left the array, it continues with the array they use now.
   * </ul>
   *
   * <p>The cursor visits positions in increasing order and none of them twice. Elements that stay
   * in the queue for the whole walk are all visited. Elements inserted during the walk may be
   * visited.
   *
   * <p>A cursor belongs to one thread. A cursor that is kept for long also keeps its array in
   * memory, together with all arrays that have followed it if that array has left the middle of the
   * queue.
   */
  private final class Cursor {
    /** The array that the cursor stands on. */
    private Ring<E> ring;

    /** The position of the element found last, or the one in front of the next element. */
    private long position;

    /** Creates a cursor in front of the current head. {@link #advance} has to be called first. */
    Cursor() {
      this.ring = consumed.get();
      this.position = ring.head() - 1;
    }

    /**
     * Moves to the next element that is still present. Afterwards {@link #ring} and {@link
     * #position} identify the returned element. Another thread may remove it at any moment.
     *
     * <p>If there is no further element, the cursor stays in front of the next insertion. A later
     * call can then find elements inserted in the meantime.
     *
     * @return the element, or null at the end of the queue
     */
    @Nullable E advance() {
      int misses = 0;
      long next = position + 1;
      while (true) {
        next = Math.max(next, ring.head());
        if (next == ring.tail()) {
          long following = leaveArray(next);
          if (following < 0) {
            position = next - 1;
            return null;
          }

          next = following;
        } else if (ring.isPublished(next)) {
          E item = ring.item(next);
          // The slot can hold a later element if the consumers have passed this position.
          if (item != null && ring.head() <= next) {
            position = next;
            return item;
          }

          next++;
        } else {
          pause(misses++);
        }
      }
    }

    /**
     * Moves on to the next array if there is one and the current array is exhausted.
     *
     * @param end the position at which the array appeared to end
     * @return the position to look at next, or -1 at the end of the queue
     */
    private long leaveArray(long end) {
      Ring<E> successor = ring.next.get();
      if (successor == null) {
        return -1;
      }

      // An array with a successor accepts no more insertions. Look at its final tail.
      if (end != ring.tail()) {
        return end;
      }

      ring = successor == ring ? consumed.get() : successor;
      return ring.head();
    }
  }

  /**
   * The weakly consistent iterator of this queue. It never throws {@link
   * java.util.ConcurrentModificationException}.
   *
   * <p>The iterator always holds the element that the next call of {@link #next} returns. Another
   * thread can remove that element from the queue after {@link #hasNext} has returned {@code true}.
   * Without the element at hand, {@code next} would then have nothing to return. As a consequence,
   * the iterator can return one element that has left the queue in the meantime, and it does not
   * see insertions made after it has reached the end.
   *
   * <p>The iterator is not safe for use by several threads.
   */
  private final class Traversal implements Iterator<E> {
    /** Stands on the upcoming element, or at the end of the queue. */
    private final Cursor cursor;

    /** The element that the next call of {@link #next} returns, or null at the end. */
    private @Nullable E upcoming;

    /** The array of the element returned last. */
    private Ring<E> lastRing;

    /** The position of the element returned last. */
    private long lastPosition;

    /** The element that {@link #remove} would remove, or null if there is none. */
    private @Nullable E last;

    /** Creates an iterator and fetches the first element. */
    Traversal() {
      this.cursor = new Cursor();
      this.lastRing = cursor.ring;
      this.upcoming = cursor.advance();
    }

    /**
     * Returns {@code true} if the iteration has more elements. The answer stays valid until the
     * next call of {@link #next}, whatever other threads do.
     *
     * @return {@code true} if {@code next} will return an element
     */
    @Override
    public boolean hasNext() {
      return upcoming != null;
    }

    /**
     * Returns the next element in FIFO order and looks for the one after it. The search can wait
     * for an insertion that has started but not finished.
     *
     * @return the next element
     * @throws NoSuchElementException if the iteration has no more elements
     */
    @Override
    public E next() {
      E item = upcoming;
      if (item == null) {
        throw new NoSuchElementException();
      }

      lastRing = cursor.ring;
      lastPosition = cursor.position;
      last = item;
      upcoming = cursor.advance();
      return item;
    }

    /**
     * Removes the element returned by the last call of {@link #next}. Nothing happens if another
     * thread has already taken or removed that element. An equal element, or the same object
     * inserted again, stays in the queue.
     *
     * @throws IllegalStateException if {@code next} has not been called yet, or this method has
     *     already been called after the last call of {@code next}
     */
    @Override
    public void remove() {
      if (last == null) {
        throw new IllegalStateException();
      }

      removeAt(lastRing, lastPosition, last);
      last = null;
    }
  }

  /**
   * One circular array in the chain that makes up the queue. A single array has a fixed number of
   * slots. The chain gives the queue its unbounded capacity.
   *
   * <h2>Positions and slots</h2>
   *
   * <p>Two cursors count upward and never wrap. The tail is the next position for an insertion. The
   * head is the next position for a removal. A thread claims a position by advancing the cursor and
   * then owns that position alone. The low bits of a position select the slot. The remaining bits
   * number the lap around the array.
   *
   * <h2>Slot states</h2>
   *
   * <p>The cursors only assign positions. The sequence of a slot says who may touch the payload.
   * For a position in lap {@code l}, with {@code b = 2 * l}:
   *
   * <table>
   * <caption>Sequence values during one lap</caption>
   * <tr><th>Sequence</th><th>State</th></tr>
   * <tr><td>{@code b}</td><td>Free. It waits for the producer that claims the position.</td></tr>
   * <tr><td>{@code b + 1}</td><td>Published. The payload belongs to the consumers. A null payload
   * marks an element removed from the middle of the queue.</td></tr>
   * <tr><td>{@code b + 2}</td><td>Released. This is the free state of the next lap.</td></tr>
   * </table>
   *
   * <p>A new array starts with zeros, which is the free state of the first lap. Writing a sequence
   * publishes the payload written before it.
   *
   * <p>A sequence is a single byte to save memory and starts again after 128 laps. A thread that
   * was suspended for a while can therefore mistake the sequence of another lap for the one it
   * expects. This is harmless because the cursors have 64 bits and never repeat a position. Every
   * thread that has read a sequence checks a cursor before it relies on what it has seen, and that
   * cursor has moved on. As long as the cursor has not moved, the sequence belongs to the current
   * lap or the one before.
   *
   * <h2>Removal from the middle</h2>
   *
   * <p>A thread that removes an element without claiming its position could meet the consumer of
   * that position. It announces the position first and looks at the head second. A consumer claims
   * the position first and looks for the announcement second. At least one side therefore notices
   * the other. The remover gives up if the head has passed the position. The consumer waits until
   * the announcement is gone. The slot cannot be used again in the meantime.
   *
   * <p>There is one announcement at a time in each array. Removals from the middle wait for each
   * other, while consumers of other positions continue.
   *
   * <h2>Unbounded growth</h2>
   *
   * <p>An array never changes its size and elements are never copied. If the slot at the tail is
   * still in use from the previous lap, the array is full. The producer that finds this seals it by
   * setting the sign bit of the tail. That bit makes every later attempt to advance the tail fail,
   * so the final tail is exact. The queue then links a new array through {@link #next}, twice as
   * large if the old one was crowded. Producers continue there at once. Consumers first take
   * everything that is left in the sealed array and only then follow the link. This keeps the
   * elements in FIFO order across any number of arrays.
   *
   * <p>Removals from the middle can empty an array before the consumers reach it. The removing
   * threads then move its head and finally link the array in front of it to the one behind it. One
   * waiting element therefore does not keep the arrays behind it.
   *
   * <p>There is no limit on the number of arrays. Only available memory bounds the queue. One array
   * has at most {@link #MAX_CAPACITY} slots. Larger backlogs continue in further arrays of that
   * size.
   *
   * <p>The queue shrinks the same way. It seals an empty array and links a small one. The garbage
   * collector reclaims an array after the consumers and iterators have left it.
   *
   * <h2>Contention</h2>
   *
   * <p>Each end has a retry lock. It neither protects the cursors nor excludes threads that do not
   * hold it. Threads that keep losing the compare-and-set line up on it, so that fewer of them
   * compete at the same time. The lock for producers also makes sure that only one thread replaces
   * the array.
   *
   * @param <E> the type of elements
   */
  static final class Ring<E> {
    /** The largest power of two that is a valid array length. */
    static final int MAX_CAPACITY = 1 << 30;

    /** Gives atomic access to the elements of {@link #sequences}. */
    static final VarHandle SLOT_SEQUENCE = MethodHandles.arrayElementVarHandle(byte[].class);

    /**
     * The index in {@link #cursors} of the announced removal. It holds one more than the position
     * that a thread is removing from the middle, or zero.
     */
    static final int REMOVAL = 8;

    /** The index in {@link #cursors} of the next position to remove. */
    static final int HEAD_INDEX = 16;

    /** The index in {@link #cursors} of the next position to insert at. */
    static final int TAIL_INDEX = 2 * HEAD_INDEX;

    /** The bit of the tail that marks an array which accepts no more insertions. */
    private static final long SEALED = Long.MIN_VALUE;

    /** The retry lock for producers. A thread must also hold it to link the next array. */
    final ReentrantLock writers;

    /**
     * The announced removal and the two cursors. Unused entries keep them on separate cache lines.
     */
    final AtomicLongArray cursors;

    /** The state of each slot. */
    final byte[] sequences;

    /** The payload of each slot, or null if the slot holds no element. */
    final AtomicReferenceArray<@Nullable E> items;

    /** The value of {@link System#nanoTime} when this array was allocated. */
    final long created;

    /**
     * The array that follows this one, or null while this array accepts insertions. It is set after
     * sealing and changes when the following array has lost all its elements. The queue points it
     * back to this array when the consumers have moved on, so that a thread that still holds this
     * array does not keep all later ones in memory.
     */
    final AtomicReference<@Nullable Ring<E>> next;

    /** Selects the slot from the low bits of a position. */
    private final int mask;

    /** The number of low bits of a position that select the slot. The rest count the laps. */
    private final int lapShift;

    /** The retry lock for consumers. */
    private final ReentrantLock readers;

    /**
     * Allocates an empty array that accepts insertions.
     *
     * @param capacity the number of slots, a power of two from 2 to {@link #MAX_CAPACITY}
     */
    Ring(int capacity) {
      this.writers = new ReentrantLock();
      this.cursors = new AtomicLongArray(TAIL_INDEX + HEAD_INDEX);
      this.sequences = new byte[capacity];
      this.items = new AtomicReferenceArray<>(capacity);
      this.created = System.nanoTime();
      this.next = new AtomicReference<>();
      this.mask = capacity - 1;
      this.lapShift = Integer.numberOfTrailingZeros(capacity);
      this.readers = new ReentrantLock();
    }

    /**
     * Rounds up to a power of two.
     *
     * @param capacity a number between one and the maximum capacity
     * @return the smallest sufficient power of two
     */
    static int powerOfTwo(int capacity) {
      int floor = Integer.highestOneBit(capacity);
      return floor == capacity ? floor : 2 * floor;
    }

    /**
     * Returns the number of slots.
     *
     * @return a power of two
     */
    int capacity() {
      return mask + 1;
    }

    /**
     * Chooses the size of the array that follows a full one. A single slow consumer or an element
     * that waits for long can keep a slot occupied in an otherwise empty array. This does not call
     * for more space. Any thread may call this method. The result is exact only for a sealed array
     * that nobody is using, and a good estimate otherwise.
     *
     * @return the current capacity, or twice as much if more than half of the slots hold elements
     */
    int nextCapacity() {
      int capacity = capacity();
      if (capacity == MAX_CAPACITY) {
        return capacity;
      }

      int elements = 0;
      long tail = tail();
      for (long position = head(); position < tail && elements <= capacity / 2; position++) {
        if (items.getOpaque(slot(position)) != null) {
          elements++;
        }
      }
      return elements > capacity / 2 ? 2 * capacity : capacity;
    }

    /**
     * Appends an element. Any number of threads may call this method. Claiming a position fixes the
     * place of the element in the queue. The element becomes visible to consumers when its sequence
     * is published, which happens before this method returns.
     *
     * <p>The method seals the array if the previous lap still occupies the next slot. Once an array
     * is sealed, all later calls fail and the caller has to use the next array.
     *
     * @param item the element, not null
     * @return {@code true} if the array has accepted the element, {@code false} if it is sealed
     */
    boolean offer(E item) {
      int collisions = 0;
      boolean locked = false;

      try {
        while (true) {
          if (!locked && (collisions >= RETRIES || writers.isLocked())) {
            writers.lock();
            locked = true;
          }

          long tail = cursors.get(TAIL_INDEX);
          if (tail < 0) {
            return false;
          }

          int slot = slot(tail);
          // The difference stays correct when the sequences start again.
          byte lead = (byte) (sequence(slot) - free(tail));
          if (lead < 0) {
            cursors.compareAndSet(TAIL_INDEX, tail, tail | SEALED);
          } else if (lead == 0 && cursors.compareAndSet(TAIL_INDEX, tail, tail + 1)) {
            items.setRelease(slot, item);
            SLOT_SEQUENCE.setRelease(sequences, slot, published(tail));
            return true;
          }

          collisions++;
        }
      } finally {
        if (locked) {
          writers.unlock();
        }
      }
    }

    /**
     * Checks whether consumers have claimed every element. Any thread may call this method. Another
     * thread can insert an element right after it returns.
     *
     * @return whether the array is empty and still accepts insertions
     */
    boolean isDrained() {
      return cursors.get(TAIL_INDEX) == head();
    }

    /**
     * Seals the array if there are no elements. The head never passes the tail. If the tail is
     * still equal to the head read earlier, no insertion has begun since. The array is therefore
     * empty for good after a successful call.
     *
     * <p>The caller must hold the producer lock and link the next array before releasing it.
     * Producers that find the array sealed wait for that lock.
     *
     * @return whether this call sealed the array
     */
    boolean sealDrained() {
      long head = head();
      return cursors.compareAndSet(TAIL_INDEX, head, head | SEALED);
    }

    /**
     * Returns the next position to claim for removal. Any thread may call this method. The head
     * only increases.
     *
     * @return the consumer cursor
     */
    long head() {
      return cursors.get(HEAD_INDEX);
    }

    /**
     * Returns the next position to claim for insertion, whether or not the array is sealed. Any
     * thread may call this method. The tail only increases, and it is final once {@link #next} is
     * set.
     *
     * @return the producer cursor without the sealing bit
     */
    long tail() {
      return cursors.get(TAIL_INDEX) & ~SEALED;
    }

    /**
     * Checks whether the producer that claimed a position has finished. If so, the calling thread
     * also sees everything the producer did before the insertion. Any thread may call this method.
     *
     * @param position a position at or after an observed head
     * @return whether the slot belongs to the consumers
     */
    boolean isPublished(long position) {
      return sequence(slot(position)) == published(position);
    }

    /**
     * Checks whether the element at the head was removed from the middle of the queue. A position
     * that a producer has claimed but not published has a null payload as well, but its sequence
     * still says free.
     *
     * @param position an observed head. The caller must check afterwards that the head has not
     *     moved.
     * @return whether the published payload has been cleared
     */
    boolean isRemoved(long position) {
      int slot = slot(position);
      return sequence(slot) == published(position) && items.get(slot) == null;
    }

    /**
     * Reads a payload without claiming its position. Any thread may call this method.
     *
     * @param position a published position. The caller must check afterwards that the head has not
     *     passed it. Otherwise the slot may already hold an element of a later lap.
     * @return the element, or null if it has been removed
     */
    @Nullable E item(long position) {
      return items.get(slot(position));
    }

    /**
     * Claims a published position. A caller that has lost too often, or that finds the retry lock
     * held, lines up on the lock. The caller must call {@link #release} for the returned position.
     *
     * @param position the observed head, which must be published
     * @param collisions how often the caller has already failed to claim a position
     * @return the claimed position, which can be later than the observed head, or -1 after a
     *     failure
     */
    long claimNext(long position, int collisions) {
      if (collisions >= RETRIES || readers.isLocked()) {
        return claimContended();
      }

      return claim(position) ? position : -1;
    }

    /**
     * Claims the next published position while holding the retry lock for consumers. Claims already
     * in flight can still win against the lock holder. The method leaves the lock instead of
     * waiting for a producer. The caller must call {@link #release} for the returned position.
     *
     * @return the claimed position, or -1 if the head is not published
     */
    private long claimContended() {
      readers.lock();

      try {
        long position = head();
        while (isPublished(position)) {
          if (claim(position)) {
            return position;
          }

          position = head();
        }
        return -1;
      } finally {
        readers.unlock();
      }
    }

    /**
     * Competes with other consumers for a published position. The winner owns the position and must
     * call {@link #release} for it. Until then producers cannot reuse the slot, but other consumers
     * continue.
     *
     * @param position the observed head, which must be published
     * @return whether the caller has won
     */
    boolean claim(long position) {
      return cursors.compareAndSet(HEAD_INDEX, position, position + 1);
    }

    /**
     * Takes the element out of a claimed slot and passes the slot to the producers of the next lap.
     * Only the thread that claimed the position may call this method, and only once. It waits while
     * another thread is removing the element from the middle.
     *
     * @param position the claimed position
     * @return the element, or null if it was removed from the middle earlier
     */
    @Nullable E release(long position) {
      int slot = slot(position);
      // The claim comes before this check. A remover announces the position before it looks at the
      // head. If this thread misses the announcement, the remover sees the claim.
      int misses = 0;
      while (cursors.get(REMOVAL) == position + 1) {
        pause(misses++);
      }

      E item = items.getPlain(slot);
      items.setRelease(slot, null);
      SLOT_SEQUENCE.setRelease(sequences, slot, free(position + mask + 1));
      return item;
    }

    /**
     * Clears the payload of a position that no consumer has claimed. Any number of threads may call
     * this method. At most one of them, or the consumer that claims the position, gets the element.
     * The slot itself stays published. A consumer passes over it later.
     *
     * <p>The method announces the position before it looks at the head. Without that, the same
     * object could have been inserted again in a later lap and would be removed by mistake. While
     * another removal is announced, the method waits for its end or until a consumer has claimed
     * the position.
     *
     * @param position a position that was published when the caller read it
     * @param item the element read from that position
     * @return whether this call removed the element
     */
    boolean remove(long position, E item) {
      int misses = 0;
      while (head() <= position) {
        if (cursors.compareAndSet(REMOVAL, 0, position + 1)) {
          try {
            return head() <= position && items.compareAndSet(slot(position), item, null);
          } finally {
            cursors.set(REMOVAL, 0);
          }
        }

        pause(misses++);
      }
      return false;
    }

    /**
     * Maps a position to its slot.
     *
     * @param position any position
     * @return the index into the arrays
     */
    private int slot(long position) {
      return (int) position & mask;
    }

    /**
     * Reads the state of a slot. The calling thread also sees everything that was written before
     * that state.
     *
     * @param slot the index into the arrays
     * @return the current sequence
     */
    private byte sequence(int slot) {
      return (byte) SLOT_SEQUENCE.getAcquire(sequences, slot);
    }

    /**
     * Returns the sequence of a slot that waits for the producer of a position.
     *
     * @param position any position
     * @return twice the lap of the position, reduced to its lowest eight bits
     */
    private byte free(long position) {
      return (byte) (position >>> lapShift << 1);
    }

    /**
     * Returns the sequence of a slot whose payload belongs to the consumers.
     *
     * @param position any position
     * @return the sequence after the free one
     */
    private byte published(long position) {
      return (byte) (free(position) + 1);
    }
  }
}
