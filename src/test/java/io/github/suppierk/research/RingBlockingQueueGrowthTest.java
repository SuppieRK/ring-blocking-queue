package io.github.suppierk.research;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(30)
class RingBlockingQueueGrowthTest {
  @Test
  void elementsCirculateInTheSameArrayWhileTheyFit() {
    var queue = create(8);
    var ring = queue.consumed.get();
    for (int i = 0; i < 10_000; i++) {
      queue.add(i);
      queue.add(-i);
      assertEquals(i, queue.poll());
      assertEquals(-i, queue.poll());
    }

    assertSame(ring, queue.consumed.get());
    assertNull(ring.next.get());
    assertEquals(20_000, ring.head());
  }

  @Test
  void fullArrayIsFinishedBeforeItsLargerSuccessor() {
    var queue = create(4);
    final var ring = queue.consumed.get();
    queue.addAll(List.of(0, 1));
    queue.remove();
    queue.addAll(List.of(2, 3, 4, 5, 6, 7));

    assertEquals(7, queue.size());
    assertEquals(IntStream.range(1, 8).boxed().toList(), new ArrayList<>(queue));
    var drained = new ArrayList<Integer>();
    assertEquals(7, queue.drainTo(drained));
    assertEquals(IntStream.range(1, 8).boxed().toList(), drained);
    assertTrue(queue.isEmpty());
    assertEquals(16, queue.consumed.get().nextCapacity() * 2);
    assertSame(ring, ring.next.get(), "a retired array must not retain its successors");
  }

  @Test
  void consumerStoppedAfterItsClaimDelaysNobody() {
    var queue = create(4);
    queue.addAll(List.of(1, 2));
    var ring = queue.consumed.get();
    assertTrue(ring.claim(0));

    for (int i = 3; i < 100; i++) {
      assertEquals(i - 1, queue.poll());
      queue.add(i);
    }
    assertEquals(99, queue.poll());
    assertTrue(queue.isEmpty());
    assertEquals(4, queue.consumed.get().nextCapacity(), "one held slot is no reason to grow");
    assertEquals(1, ring.release(0));
  }

  @Test
  void elementClaimedByConsumerCannotBeRemoved() {
    var queue = create(4);
    queue.add(1);
    assertTrue(queue.consumed.get().claim(0));

    assertFalse(queue.consumed.get().remove(0, 1));
    assertFalse(queue.remove(1));
    assertEquals(1, queue.consumed.get().release(0));
  }

  @Test
  void delayedRemovalCannotClearTheSameReferenceAfterReuse() {
    var queue = create(2);
    queue.add(1);
    var delayed = queue.iterator();
    assertEquals(1, delayed.next());
    assertEquals(1, queue.poll());
    queue.add(1);
    queue.add(1);
    delayed.remove();
    assertEquals(1, queue.poll());
    assertEquals(1, queue.poll());
    assertTrue(queue.isEmpty());
  }

  @Test
  void removalFromTheMiddleLeavesNoTrace() throws Exception {
    var queue = create(4);
    queue.addAll(List.of(1, 2, 3, 4, 5));

    assertTrue(queue.remove(1));
    assertTrue(queue.remove(3));
    assertFalse(queue.remove(3));
    assertEquals(3, queue.size());
    assertEquals(2, queue.peek());
    assertTrue(queue.removeIf(item -> true));
    assertEquals(0, queue.size());
    assertTrue(queue.isEmpty());
    assertNull(queue.peek());
    assertNull(queue.poll(1, TimeUnit.MILLISECONDS));
    queue.add(6);
    assertEquals(6, queue.take());
  }

  @Test
  void addingAndRemovingWithoutConsumersNeedsNoLargerArray() {
    var queue = create(4);

    for (int i = 0; i < 1000; i++) {
      queue.add(i);
      assertTrue(queue.remove(i));
    }

    assertEquals(4, capacity(queue));
    assertNull(queue.consumed.get().next.get(), "elements continue in another array");
    assertEquals(0, queue.size());
    assertNull(queue.poll());
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 8, 512})
  void elementsCancelledBehindWaitingOneNeedNoLargerArray(int capacity) {
    var queue = create(capacity);
    queue.add(-1);

    for (int i = 0; i < 100_000; i++) {
      queue.add(i);
      assertTrue(queue.remove(i));
    }

    assertEquals(List.of(capacity, capacity), capacities(queue));
    assertEquals(1, queue.size());
    queue.add(7);
    assertEquals(List.of(-1, 7), new ArrayList<>(queue));
    assertEquals(-1, queue.poll());
    assertEquals(7, queue.poll());
    assertNull(queue.poll());
  }

  @Test
  void everyWaitingElementKeepsAtMostOneArray() {
    var queue = create(4);
    for (int waiting = 1; waiting <= 8; waiting++) {
      queue.add(-waiting);
      cancelMany(queue);
    }

    assertEquals(List.of(4, 4, 4, 4, 4, 4, 4, 4, 4), capacities(queue));
    assertEquals(8, queue.size());
    for (int waiting = 1; waiting <= 8; waiting++) {
      assertEquals(-waiting, queue.poll());
    }
    assertNull(queue.poll());
    assertEquals(List.of(4), capacities(queue));
  }

  @Test
  void arraysWithoutElementsLeaveTheMiddleOfTheQueue() {
    var queue = create(4);
    queue.add(0);
    for (int waiting = 1; waiting < 1000; waiting++) {
      queue.add(-waiting);
      cancelMany(queue);
      assertTrue(queue.remove(-waiting));
      assertTrue(capacities(queue).size() <= 3, "arrays " + capacities(queue));
    }

    assertEquals(1, queue.size());
    assertEquals(0, queue.poll());
    assertNull(queue.poll());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void waitingElementsCanBeCancelledInAnyOrder(boolean oldestFirst) {
    var queue = create(4);
    for (int waiting = 0; waiting <= 50; waiting++) {
      queue.add(-waiting);
      cancelMany(queue);
    }

    for (int i = 1; i <= 50; i++) {
      assertTrue(queue.remove(oldestFirst ? -i : i - 51));
      assertEquals(51 - i, queue.size());
      assertTrue(capacities(queue).size() <= 53 - i, "arrays " + capacities(queue));
    }

    assertEquals(List.of(4, 4), capacities(queue));
    assertEquals(0, queue.poll());
    assertNull(queue.poll());
  }

  // So many positions would need hundreds of gigabytes. The cursors and counters are enough.
  @ParameterizedTest
  @ValueSource(longs = {Integer.MAX_VALUE, 1L << 31, (1L << 31) + 1, 1L << 32, 1L << 35, 1L << 40})
  void sizeIsExactWithAnyNumberOfOccupiedPositionsOfRemovedElements(long removed) {
    int waiting = 33;
    var queue = create(4);
    queue.consumed.get().cursors.set(RingBlockingQueue.Ring.TAIL, removed + waiting);
    queue.cleared.set(removed);

    assertEquals(waiting, queue.size());

    queue.consumed.get().cursors.set(RingBlockingQueue.Ring.HEAD, removed);
    queue.passed.set(removed);
    assertEquals(waiting, queue.size());
  }

  @Test
  void sizeOfMoreElementsThanAnIntHoldsIsTheLargestInt() {
    var queue = create(4);
    queue.consumed.get().cursors.set(RingBlockingQueue.Ring.TAIL, (1L << 35) + (1L << 31));
    queue.cleared.set(1L << 35);

    assertEquals(Integer.MAX_VALUE, queue.size());
  }

  @Test
  void countersOfRemovedElementsMatchAfterTheQueueIsEmpty() {
    var queue = create(4);
    for (int i = 0; i < 100; i++) {
      queue.addAll(List.of(3 * i, 3 * i + 1, 3 * i + 2));
      assertTrue(queue.remove(3 * i + 1));
      assertEquals(3 * i, queue.poll());
      assertEquals(1, queue.size());
      assertEquals(3 * i + 2, queue.poll());
    }

    assertEquals(100, queue.cleared.get());
    assertEquals(100, queue.passed.get());
  }

  @Test
  void containsFindsAnElementInFrontOfAnUnfinishedInsertion() throws Exception {
    var queue = create(4);
    queue.add(1);
    // Stop another insertion after its claim.
    queue.consumed.get().cursors.incrementAndGet(RingBlockingQueue.Ring.TAIL);
    var search = new FutureTask<>(() -> queue.contains(1));
    var searcher = Thread.ofPlatform().daemon().start(search);

    try {
      assertTrue(search.get(5, TimeUnit.SECONDS));
    } finally {
      // Finish the insertion, so that a search that waits for it can end.
      var ring = queue.consumed.get();
      ring.items.set(1, 2);
      RingBlockingQueue.Ring.SEQUENCES.setVolatile(ring.sequences, 1, (byte) 1);
      searcher.join(TimeUnit.SECONDS.toMillis(5));
    }
  }

  @Test
  void emptyQueueHasSizeZeroWhileReaderIsStopped() {
    var queue = create(4);
    queue.addAll(List.of(1, 2));
    assertTrue(queue.remove(2));
    assertEquals(1, queue.poll());
    // Stop a reader after it has announced the position of the removed element.
    queue.passed.incrementAndGet();

    assertTrue(queue.isEmpty());
    assertEquals(0, queue.size());

    // The reader finds that another thread has claimed the position.
    queue.cleared.incrementAndGet();
    queue.add(3);
    assertEquals(1, queue.size());
  }

  @ParameterizedTest
  @CsvSource({"0, 1, 1", "1, 1, 2", "0, 2, 50000"})
  void removingElementsFromManyArraysInOneCallTakesLinearTime(
      int first, int distance, int arraysLeft) {
    int arrays = 100_000;
    var queue = createWithOneElementPerArray(arrays);

    // Removes everything, all but the oldest element, or every second element.
    assertTimeout(
        Duration.ofSeconds(5),
        () -> assertTrue(queue.removeIf(item -> item >= first && (item - first) % distance == 0)));

    assertEquals(arrays - (arrays - first + distance - 1) / distance, queue.size());
    assertEquals(arraysLeft, capacities(queue).size());
  }

  @Test
  void failedPredicateLeavesNoEmptyArrayBehind() {
    var queue = createWithOneElementPerArray(100);

    assertThrows(
        IllegalStateException.class,
        () ->
            queue.removeIf(item -> {
              if (item == 50) {
                throw new IllegalStateException();
              }

              return item > 0;
            }));

    assertEquals(51, queue.size());
    assertEquals(51, capacities(queue).size());
    assertEquals(0, queue.poll());
    assertEquals(50, queue.poll());
  }

  private static RingBlockingQueue<Integer> createWithOneElementPerArray(int arrays) {
    var queue = create(2);
    var ring = queue.consumed.get();
    for (int i = 0; i < arrays; i++) {
      queue.add(i);
      ring = ring.next.get() == null ? ring : ring.next.get();
      queue.add(-1);
      // A search through the queue would take quadratic time itself.
      assertTrue(ring.remove(1, -1));
      queue.cleared.incrementAndGet();
    }
    assertEquals(arrays, queue.size());
    return queue;
  }

  @Test
  void iteratorLeavesAnArrayThatIsNoLongerLinked() {
    var queue = create(2);
    queue.addAll(List.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
    var iterator = queue.iterator();
    for (int i = 0; i < 3; i++) {
      assertEquals(i, iterator.next());
    }

    // These share an array, and the iterator stands on the second of them.
    assertTrue(queue.removeAll(List.of(2, 3, 4, 5)));

    assertEquals(List.of(2, 8), capacities(queue));
    var rest = new ArrayList<Integer>();
    iterator.forEachRemaining(rest::add);
    assertEquals(List.of(3, 6, 7, 8, 9), rest);
    assertEquals(List.of(0, 1, 6, 7, 8, 9), new ArrayList<>(queue));
  }

  @Test
  void concurrentCancellationsLeaveOnlyArraysInUse() throws Exception {
    final int workers = 6;
    var queue = create(2);
    queue.add(-1);

    try (var threads = Executors.newFixedThreadPool(workers)) {
      var results = new ArrayList<Future<?>>();
      for (int id = 0; id < workers; id++) {
        final int first = id * 1_000_000;
        results.add(
            threads.submit(() -> {
              for (int i = first; i < first + 20_000; i += 3) {
                queue.addAll(List.of(i, i + 1, i + 2));
                assertTrue(queue.remove(i + 1));
                assertTrue(queue.remove(i));
                assertTrue(queue.remove(i + 2));
              }
              return null;
            }));
      }
      for (Future<?> result : results) {
        result.get(20, TimeUnit.SECONDS);
      }
    }

    assertEquals(1, queue.size());
    assertTrue(capacities(queue).size() <= 2, "arrays " + capacities(queue));
    assertEquals(-1, queue.poll());
    assertNull(queue.poll());
  }

  private static void cancelMany(RingBlockingQueue<Integer> queue) {
    for (int i = 1; i <= 10; i++) {
      queue.add(i);
      assertTrue(queue.remove(i));
    }
  }

  private static List<Integer> capacities(RingBlockingQueue<?> queue) {
    var result = new ArrayList<Integer>();
    for (var ring = queue.consumed.get(); ring != null; ring = ring.next.get()) {
      result.add(ring.capacity());
    }
    return result;
  }

  @Test
  void iteratorOutlivesItsArrayAndSkipsConsumedElements() {
    var queue = create(2);
    queue.addAll(List.of(1, 2, 3));
    var iterator = queue.iterator();
    assertEquals(1, iterator.next());
    queue.clear();
    queue.addAll(IntStream.range(10, 30).boxed().toList());

    var rest = new ArrayList<Integer>();
    iterator.forEachRemaining(rest::add);
    assertEquals(2, rest.removeFirst());
    assertEquals(IntStream.range(10, 30).boxed().toList(), rest);
    assertEquals(20, queue.size());
  }

  @Test
  void millionElementsKeepTheirOrderAcrossArrays() {
    var queue = create(2);
    for (int i = 0; i < 1_000_000; i++) {
      queue.add(i);
    }

    assertEquals(1_000_000, queue.size());
    for (int i = 0; i < 1_000_000; i++) {
      assertEquals(i, queue.poll());
    }
    assertTrue(queue.isEmpty());
  }

  @Test
  void claimedButUnpublishedPositionHoldsBackLaterElements() throws Exception {
    var queue = create(8);
    var ring = queue.consumed.get();
    // Stop the first producer between its claim and its publication.
    assertTrue(ring.cursors.compareAndSet(ring.cursors.length() - 16, 0, 1));
    queue.add(2);
    queue.add(3);
    var poll = new FutureTask<>(() -> queue.poll());
    Thread.ofPlatform().daemon().start(poll);

    assertThrows(TimeoutException.class, () -> poll.get(50, TimeUnit.MILLISECONDS));
    ring.items.set(0, 1);
    RingBlockingQueue.Ring.SEQUENCES.setVolatile(ring.sequences, 0, (byte) 1);
    assertEquals(1, poll.get(5, TimeUnit.SECONDS));
    assertEquals(2, queue.poll());
    assertEquals(3, queue.poll());
  }

  // The counters of the slots turn negative after 64 laps and start again at zero after 128.
  @Test
  void elementsSurviveTheOverflowOfTheirSlotCounters() {
    var queue = create(4);
    final var ring = queue.consumed.get();

    for (int i = 0; i < 1000; i++) {
      queue.addAll(List.of(i, -1, 1000 + i));
      assertEquals(3, queue.size());
      assertEquals(i, queue.peek());
      assertTrue(queue.remove(-1));
      assertEquals(List.of(i, 1000 + i), new ArrayList<>(queue));
      assertEquals(i, queue.poll());
      assertEquals(1000 + i, queue.poll());
      assertNull(queue.poll());
    }

    assertSame(ring, queue.consumed.get(), "the array never was full");
    assertEquals(3000, ring.head());
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 62, 63, 64, 126, 127, 128, 255, 256})
  void fullArrayIsNoticedInEveryLap(int laps) {
    var queue = create(4);
    final var ring = queue.consumed.get();
    for (int i = 0; i < 4 * laps + 2; i++) {
      queue.add(i);
      assertEquals(i, queue.poll());
    }

    // Two of these fill the current lap and two the next one. The fifth finds the array full.
    queue.addAll(List.of(0, 1, 2, 3, 4));

    assertEquals(4L * laps + 6, ring.tail());
    assertEquals(8, ring.next.get().capacity());
    assertEquals(List.of(0, 1, 2, 3, 4), new ArrayList<>(queue));
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 127, 128, 129, 256})
  void lateRemovalSparesTheSameObjectOfLaterLaps(int laps) {
    var queue = create(2);
    queue.add(7);
    var late = queue.iterator();
    assertEquals(7, late.next());
    for (int i = 0; i < 2 * laps; i++) {
      queue.add(7);
      assertEquals(7, queue.poll());
    }

    late.remove();

    assertEquals(2 * laps, queue.consumed.get().head());
    assertEquals(1, queue.size());
    assertEquals(7, queue.poll());
    assertNull(queue.poll());
  }

  @Test
  void unfinishedRemovalDelaysOnlyTheConsumerOfItsElement() throws Exception {
    var queue = create(4);
    queue.addAll(List.of(1, 2, 3));
    var ring = queue.consumed.get();
    // Stop a removal of the first element after its announcement.
    ring.cursors.set(RingBlockingQueue.Ring.REMOVAL, 1);
    var first = new FutureTask<>(() -> queue.poll());
    Thread.ofPlatform().daemon().start(first);

    awaitHead(ring, 1);
    assertEquals(2, queue.poll());
    assertEquals(3, queue.poll());
    assertFalse(first.isDone());

    ring.cursors.set(RingBlockingQueue.Ring.REMOVAL, 0);
    assertEquals(1, first.get(5, TimeUnit.SECONDS));
    assertTrue(queue.isEmpty());
  }

  @Test
  void waitingRemovalEndsWhenItsElementIsTaken() throws Exception {
    var queue = create(4);
    queue.addAll(List.of(1, 2));
    var ring = queue.consumed.get();
    // Stop another removal, of the second element, after its announcement.
    ring.cursors.set(RingBlockingQueue.Ring.REMOVAL, 2);
    var removal = new FutureTask<>(() -> ring.remove(0, 1));
    Thread.ofPlatform().daemon().start(removal);

    assertThrows(TimeoutException.class, () -> removal.get(50, TimeUnit.MILLISECONDS));
    assertEquals(1, queue.poll());
    assertFalse(removal.get(5, TimeUnit.SECONDS));
  }

  private static void awaitHead(RingBlockingQueue.Ring<?> ring, long head) {
    long start = System.nanoTime();
    while (ring.head() < head) {
      assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(10), "nobody has claimed");
      Thread.onSpinWait();
    }
  }

  @Test
  void removedElementsCanBeCollected() throws Exception {
    var queue = new RingBlockingQueue<Object>(2);
    var polled = new WeakReference<>(new Object());
    var removed = new WeakReference<>(new Object());
    queue.add(polled.get());
    queue.add(new Object());
    queue.add(removed.get());
    queue.poll();
    assertTrue(queue.remove(removed.get()));

    awaitCollection(polled);
    awaitCollection(removed);
    assertEquals(1, queue.size());
  }

  @Test
  void outgrownArraysCanBeCollected() throws Exception {
    var queue = create(2);
    var first = new WeakReference<>(queue.consumed.get());
    for (int i = 0; i < 100; i++) {
      queue.add(i);
    }
    for (int i = 0; i < 100; i++) {
      assertEquals(i, queue.poll());
    }

    awaitCollection(first);
    assertTrue(queue.isEmpty());
  }

  @Test
  void emptyQueueShrinksEveryTimeItHasGrown() {
    var queue = new RingBlockingQueue<Integer>(4, 0);

    for (int round = 0; round < 100; round++) {
      fillAndDrain(queue, 1000);
      assertEquals(512, capacity(queue), "arrays from 4 to 256 slots hold only 508 elements");

      queue.shrink();
      assertEquals(4, capacity(queue));
    }
  }

  @Test
  void queueReturnsToItsInitialCapacityFiveSecondsAfterBacklog() throws Exception {
    var queue = new RingBlockingQueue<Integer>();
    var take = new FutureTask<>(queue::take);
    fillAndDrain(queue, 100_000);
    final var large = new WeakReference<>(queue.consumed.get());
    Thread.ofPlatform().daemon().start(take);

    Thread.sleep(2_000);
    assertTrue(capacity(queue) >= 100_000 / 2, "the array was given up too early");
    long start = System.nanoTime();
    while (capacity(queue) != 512) {
      assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(10), "did not shrink");
      Thread.sleep(10);
    }

    awaitCollection(large);
    queue.put(1);
    assertEquals(1, take.get(5, TimeUnit.SECONDS));
  }

  @Test
  void shrinkingLeavesRemainingElementsAlone() {
    var queue = new RingBlockingQueue<Integer>(2, 0);
    for (int i = 0; i < 100; i++) {
      queue.add(i);
    }
    for (int i = 0; i < 99; i++) {
      assertEquals(i, queue.poll());
    }
    final int capacity = capacity(queue);

    queue.shrink();

    assertEquals(capacity, capacity(queue));
    assertEquals(99, queue.poll());
    queue.shrink();
    assertEquals(2, capacity(queue));
  }

  @Test
  void queueNeverShrinksBelowItsInitialCapacity() {
    var queue = new RingBlockingQueue<Integer>(100, 0);
    final var initial = queue.consumed.get();

    assertEquals(Long.MAX_VALUE, queue.shrink());
    assertSame(initial, queue.consumed.get());
    assertEquals(128, capacity(queue));
  }

  @Test
  void iteratorContinuesAfterItsArrayWasReplacedBySmallerOne() {
    var queue = new RingBlockingQueue<Integer>(2, 0);
    for (int i = 0; i < 100; i++) {
      queue.add(i);
    }
    final var iterator = queue.iterator();
    queue.clear();
    queue.shrink();
    queue.add(100);

    assertEquals(0, iterator.next());
    assertEquals(100, iterator.next());
    assertFalse(iterator.hasNext());
  }

  @Test
  void concurrentUseKeepsOrderWhileTheQueueGrowsAndShrinks() throws Exception {
    final int producers = 4;
    final int consumers = 4;
    final int bursts = 200;
    final int burst = 500;
    var queue = new RingBlockingQueue<int[]>(2, 0);
    var seen = new AtomicIntegerArray(producers * bursts * burst);
    var drained = new Phaser(producers);
    var largest = new AtomicInteger();
    var shrunk = new AtomicInteger();

    try (var threads = Executors.newFixedThreadPool(producers + consumers)) {
      var results = new ArrayList<Future<?>>();
      for (int id = 0; id < producers; id++) {
        final int producer = id;
        results.add(
            threads.submit(() -> {
              for (int round = 0; round < bursts; round++) {
                for (int i = 0; i < burst; i++) {
                  queue.add(new int[] {producer, round * burst + i});
                }
                largest.accumulateAndGet(capacity(queue), Math::max);
                drained.arriveAndAwaitAdvance();
                if (producer == 0) {
                  awaitSmallArray(queue);
                  shrunk.incrementAndGet();
                }

                drained.arriveAndAwaitAdvance();
              }
              return null;
            }));
      }
      for (int id = 0; id < consumers; id++) {
        results.add(threads.submit(() -> consumeInOrder(queue, seen, producers, bursts * burst)));
      }
      for (Future<?> result : results) {
        result.get(60, TimeUnit.SECONDS);
      }
    }

    for (int i = 0; i < seen.length(); i++) {
      assertEquals(1, seen.get(i));
    }
    assertEquals(bursts, shrunk.get());
    assertTrue(largest.get() >= 64, "largest array had " + largest.get() + " slots");
  }

  private static Void consumeInOrder(
      RingBlockingQueue<int[]> queue, AtomicIntegerArray seen, int producers, int perProducer)
      throws Exception {
    int[] previous = new int[producers];
    Arrays.fill(previous, -1);
    for (int[] item = queue.poll(2, TimeUnit.SECONDS);
        item != null;
        item = queue.poll(2, TimeUnit.SECONDS)) {
      assertTrue(item[1] > previous[item[0]], "elements of one producer were reordered");
      previous[item[0]] = item[1];
      seen.incrementAndGet(item[0] * perProducer + item[1]);
    }
    return null;
  }

  private static void awaitSmallArray(RingBlockingQueue<?> queue) {
    long start = System.nanoTime();
    while (capacity(queue) > 2) {
      assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(10), "did not shrink");
      Thread.onSpinWait();
    }
  }

  private static void fillAndDrain(RingBlockingQueue<Integer> queue, int count) {
    for (int i = 0; i < count; i++) {
      queue.add(i);
    }
    for (int i = 0; i < count; i++) {
      assertEquals(i, queue.poll());
    }
  }

  private static int capacity(RingBlockingQueue<?> queue) {
    return queue.consumed.get().capacity();
  }

  private static void awaitCollection(WeakReference<?> reference) throws Exception {
    long start = System.nanoTime();
    while (reference.get() != null) {
      assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(10), "still reachable");
      System.gc();
      Thread.sleep(5);
    }
  }

  private static RingBlockingQueue<Integer> create(int capacity) {
    return new RingBlockingQueue<>(capacity);
  }
}
