package io.github.suppierk.concurrent;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Queue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(60)
class RingBlockingQueueTest {
  private static <E> Queue<E> create() {
    return new RingBlockingQueue<>(2);
  }

  static IntStream sizes() {
    return IntStream.of(0, 1, 3, 300, 5000);
  }

  static IntStream nonemptySizes() {
    return sizes().filter(size -> size > 0);
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void sizeAndEmptinessMatchTheContents(int size) {
    Queue<Integer> queue = filled(size);

    assertEquals(size, queue.size());
    assertEquals(size == 0, queue.isEmpty());
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void addAndOfferAppendAtTheTail(int size) {
    Queue<Integer> queue = filled(size);

    assertTrue(queue.add(size));
    assertTrue(queue.offer(size + 1));
    assertContents(range(0, size + 2), queue);
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void nullElementsAreRejected(int size) {
    Queue<Integer> queue = filled(size);

    assertThrows(NullPointerException.class, () -> queue.add(null));
    assertThrows(NullPointerException.class, () -> queue.offer(null));
    assertThrows(NullPointerException.class, () -> queue.addAll(Collections.singletonList(null)));
    assertContents(range(0, size), queue);
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void addAllAppendsInOrderAndReportsChange(int size) {
    Queue<Integer> queue = filled(size);

    assertFalse(queue.addAll(List.of()));
    assertContents(range(0, size), queue);
    assertTrue(queue.addAll(range(size, size + 600)));
    assertContents(range(0, size + 600), queue);
    assertTrue(queue.addAll(List.of(0)));
    assertEquals(size + 601, queue.size());
    assertThrows(NullPointerException.class, () -> queue.addAll(null));
    assertThrows(IllegalArgumentException.class, () -> queue.addAll(queue));
  }

  @Test
  void headMethodsReportAnEmptyQueue() {
    Queue<Integer> queue = create();

    assertNull(queue.peek());
    assertNull(queue.poll());
    assertThrows(NoSuchElementException.class, queue::element);
    assertThrows(NoSuchElementException.class, queue::remove);
    assertContents(List.of(), queue);
  }

  @ParameterizedTest
  @MethodSource("nonemptySizes")
  void peekAndElementReturnTheHeadWithoutRemovingIt(int size) {
    Queue<Integer> queue = filled(size);

    assertEquals(0, queue.peek());
    assertEquals(0, queue.element());
    assertContents(range(0, size), queue);
  }

  @ParameterizedTest
  @MethodSource("nonemptySizes")
  void pollRemovesElementsInInsertionOrder(int size) {
    Queue<Integer> queue = filled(size);

    for (int i = 0; i < size; i++) {
      assertEquals(i, queue.poll());
      assertEquals(size - i - 1, queue.size());
    }
    assertNull(queue.poll());
  }

  @ParameterizedTest
  @MethodSource("nonemptySizes")
  void removeTakesTheHead(int size) {
    Queue<Integer> queue = filled(size);

    assertEquals(0, queue.remove());
    assertContents(range(1, size), queue);
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void containsFindsOnlyPresentElements(int size) {
    Queue<Integer> queue = filled(size);

    for (int item : new int[] {0, size / 2, size - 1}) {
      assertEquals(size > 0, queue.contains(item));
    }
    assertFalse(queue.contains(size));
    assertFalse(queue.contains(null));
    assertFalse(queue.contains("wrong type"));
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void containsAllRequiresEveryElement(int size) {
    Queue<Integer> queue = filled(size);

    assertTrue(queue.containsAll(List.of()));
    assertTrue(queue.containsAll(range(0, size)));
    assertTrue(queue.containsAll(queue));
    assertFalse(queue.containsAll(List.of(0, size)));
    assertFalse(queue.containsAll(List.of(size)));
    assertFalse(queue.containsAll(Collections.singleton(null)));
    assertFalse(queue.containsAll(List.of("wrong type")));
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void removingAnAbsentElementChangesNothing(int size) {
    Queue<Integer> queue = filled(size);

    assertFalse(queue.remove((Object) size));
    assertFalse(queue.remove(null));
    assertFalse(queue.remove("wrong type"));
    assertContents(range(0, size), queue);
  }

  @ParameterizedTest
  @MethodSource("nonemptySizes")
  void removingAnElementKeepsTheOthersInOrder(int size) {
    for (int item : new int[] {0, size / 2, size - 1}) {
      Queue<Integer> queue = filled(size);
      var expected = new ArrayList<>(range(0, size));

      assertTrue(queue.remove((Object) item));
      expected.remove((Object) item);
      assertContents(expected, queue);
    }
  }

  @Test
  void removingAnElementTakesOnlyTheFirstEqualOne() {
    Queue<Integer> queue = create();
    queue.addAll(List.of(1, 2, 1, 3, 1));

    assertTrue(queue.remove((Object) 1));
    assertContents(List.of(2, 1, 3, 1), queue);
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void clearRemovesEverythingAndAllowsReuse(int size) {
    Queue<Integer> queue = filled(size);

    queue.clear();
    assertContents(List.of(), queue);
    assertNull(queue.poll());
    queue.add(7);
    assertContents(List.of(7), queue);
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void removeAllWithoutMatchesChangesNothing(int size) {
    Queue<Integer> queue = filled(size);

    assertFalse(queue.removeAll(List.of()));
    assertFalse(queue.removeAll(List.of(size)));
    assertFalse(queue.removeAll(Collections.singleton(null)));
    assertFalse(queue.removeAll(List.of("wrong type")));
    assertThrows(NullPointerException.class, () -> queue.removeAll(null));
    assertContents(range(0, size), queue);
  }

  @ParameterizedTest
  @MethodSource("nonemptySizes")
  void removeAllRemovesEveryMatchingElement(int size) {
    Queue<Integer> queue = filled(size);
    queue.add(0);

    assertTrue(queue.removeAll(List.of(0, 0, 0, size, size)));
    assertContents(range(1, size), queue);
    queue.add(0);
    assertTrue(queue.removeAll(queue));
    assertContents(List.of(), queue);
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void retainAllWithEveryElementChangesNothing(int size) {
    Queue<Integer> queue = filled(size);

    assertFalse(queue.retainAll(new HashSet<>(range(0, size))));
    assertFalse(queue.retainAll(new HashSet<>(range(0, size + 2))));
    assertFalse(queue.retainAll(queue));
    assertThrows(NullPointerException.class, () -> queue.retainAll(null));
    assertContents(range(0, size), queue);
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void retainAllWithoutMatchesRemovesEverything(int size) {
    for (Collection<Integer> retained :
        List.of(List.<Integer>of(), List.of(size), Collections.<Integer>singleton(null))) {
      Queue<Integer> queue = filled(size);

      assertEquals(size > 0, queue.retainAll(retained));
      assertContents(List.of(), queue);
    }
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void retainAllKeepsOnlyMatchingElements(int size) {
    Queue<Integer> queue = filled(size);
    int middle = size / 2;

    assertEquals(size > 1, queue.retainAll(List.of(middle, middle, size)));
    assertContents(size == 0 ? List.of() : List.of(middle), queue);
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void removeIfRemovesExactlyTheMatchingElements(int size) {
    Queue<Integer> queue = filled(size);

    assertFalse(queue.removeIf(item -> false));
    assertThrows(NullPointerException.class, () -> queue.removeIf(null));
    assertContents(range(0, size), queue);
    assertEquals(size > 0, queue.removeIf(item -> item % 2 == 0));
    assertContents(range(0, size).stream().filter(item -> item % 2 != 0).toList(), queue);
    assertEquals(size > 1, queue.removeIf(item -> true));
    assertContents(List.of(), queue);
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void arraysContainTheElementsInOrder(int size) {
    Queue<Integer> queue = filled(size);
    var expected = range(0, size);

    var plain = queue.toArray();
    assertSame(Object[].class, plain.getClass());
    assertEquals(expected, Arrays.asList(plain));
    var typed = queue.toArray(new Integer[0]);
    assertSame(Integer[].class, typed.getClass());
    assertEquals(expected, Arrays.asList(typed));
    var objects = queue.toArray(new Object[0]);
    assertSame(Object[].class, objects.getClass());
    assertEquals(expected, Arrays.asList(objects));
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void sufficientlyLargeArrayIsReused(int size) {
    Queue<Integer> queue = filled(size);
    var expected = range(0, size);

    var typed = new Integer[size];
    assertSame(typed, queue.toArray(typed));
    assertEquals(expected, Arrays.asList(typed));
    var objects = new Object[size];
    assertSame(objects, queue.toArray(objects));
    assertEquals(expected, Arrays.asList(objects));
    var larger = new Integer[size + 2];
    Arrays.fill(larger, -1);
    assertSame(larger, queue.toArray(larger));
    assertEquals(expected, Arrays.asList(larger).subList(0, size));
    assertNull(larger[size]);
    assertEquals(-1, larger[size + 1]);
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void arrayOfUnrelatedTypeIsRejectedUnlessTheQueueIsEmpty(int size) {
    Queue<Integer> queue = filled(size);
    var array = new String[0];

    if (size == 0) {
      assertSame(array, queue.toArray(array));
    } else {
      assertThrows(ArrayStoreException.class, () -> queue.toArray(array));
    }

    assertThrows(NullPointerException.class, () -> queue.toArray((Integer[]) null));
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void traversalsVisitElementsInOrder(int size) {
    Queue<Integer> queue = filled(size);
    var expected = range(0, size);

    var visited = new ArrayList<Integer>();
    queue.forEach(visited::add);
    assertEquals(expected, visited);
    var split = new ArrayList<Integer>();
    var tail = queue.spliterator();
    var head = tail.trySplit();
    if (head != null) {
      head.forEachRemaining(split::add);
    }

    tail.forEachRemaining(split::add);
    assertEquals(expected, split);
    assertEquals(size, queue.stream().count());
    assertArrayEquals(expected.toArray(), queue.stream().toArray());
    assertEquals(expected, queue.parallelStream().toList());
    assertThrows(NullPointerException.class, () -> queue.forEach(null));
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 3})
  void iteratorBehavesLikeListIteratorForEveryShortCallSequence(int size) {
    final int calls = 5;
    for (int sequence = 0; sequence < Math.pow(3, calls); sequence++) {
      Queue<Integer> queue = filled(size);
      var expected = new ArrayList<>(range(0, size));
      var actualIterator = queue.iterator();
      var expectedIterator = expected.iterator();

      int remaining = sequence;
      for (int call = 0; call < calls; call++) {
        int operation = remaining % 3;
        assertEquals(
            outcome(expectedIterator, operation),
            outcome(actualIterator, operation),
            "sequence " + sequence + ", call " + call);
        remaining /= 3;
      }
      assertContents(expected, queue);
    }
  }

  private static Object outcome(Iterator<Integer> iterator, int operation) {
    try {
      return switch (operation) {
        case 0 -> iterator.hasNext();
        case 1 -> iterator.next();
        default -> {
          iterator.remove();
          yield "removed";
        }
      };
    } catch (NoSuchElementException | IllegalStateException failure) {
      return failure.getClass();
    }
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void iteratorRemovesTheElementsItReturned(int size) {
    Queue<Integer> queue = filled(size);
    var iterator = queue.iterator();
    while (iterator.hasNext()) {
      if (iterator.next() % 2 == 0) {
        iterator.remove();
      }
    }

    assertThrows(NoSuchElementException.class, iterator::next);
    assertContents(range(0, size).stream().filter(item -> item % 2 != 0).toList(), queue);
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void textListsTheElementsInOrder(int size) {
    assertEquals(range(0, size).toString(), filled(size).toString());
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void queueEqualsOnlyItself(int size) {
    Queue<Integer> queue = filled(size);

    assertEquals(queue, queue);
    assertNotEquals(filled(size), queue);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4, 8, 20})
  void concurrentConsumersReceiveEachElementOnceInProducerOrder(int pairs) throws Exception {
    final int perProducer = 40_000 / pairs;
    Queue<int[]> queue = create();
    var remaining = new AtomicInteger(pairs * perProducer);
    var received = new AtomicIntegerArray(pairs * perProducer);

    runTogether(
        2 * pairs,
        worker -> {
          if (worker < pairs) {
            for (int i = 0; i < perProducer; i++) {
              assertTrue(queue.offer(new int[] {worker, i}));
            }
          } else {
            int[] last = new int[pairs];
            Arrays.fill(last, -1);
            while (remaining.get() > 0 && running()) {
              int[] item = queue.poll();
              if (item == null) {
                Thread.onSpinWait();
              } else {
                assertTrue(last[item[0]] < item[1], "elements of one producer changed order");
                last[item[0]] = item[1];
                received.incrementAndGet(item[0] * perProducer + item[1]);
                remaining.decrementAndGet();
              }
            }
          }
        });

    assertEachOnce(received);
    assertTrue(queue.isEmpty());
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 8, 16, 17, 40})
  void queueIsNeverEmptyBetweenAnOfferAndPollOfTheSameThread(int threads) throws Exception {
    Queue<Integer> queue = create();

    runTogether(
        threads,
        worker -> {
          for (int i = 0; i < 40_000 / threads; i++) {
            assertTrue(queue.offer(i));
            assertFalse(queue.isEmpty());
            assertNotNull(queue.peek());
            int size = queue.size();
            assertTrue(size > 0 && size <= threads, "size " + size);
            assertNotNull(queue.poll());
          }
        });

    assertTrue(queue.isEmpty());
    assertEquals(0, queue.size());
  }

  @Test
  void concurrentPollsAndRemovalsClaimEachElementOnce() throws Exception {
    final int count = 4000;
    Queue<Integer> queue = create();
    queue.addAll(IntStream.range(0, count).boxed().toList());
    var claimed = new AtomicIntegerArray(count);

    runTogether(
        8,
        worker -> {
          if (worker % 2 == 0) {
            for (Integer item = queue.poll(); item != null; item = queue.poll()) {
              claimed.incrementAndGet(item);
            }
          } else {
            for (int i = count - 1; i >= 0; i--) {
              if (queue.remove((Object) i)) {
                claimed.incrementAndGet(i);
              }
            }
          }
        });

    assertEachOnce(claimed);
    assertTrue(queue.isEmpty());
  }

  @Test
  void concurrentBulkRemovalKeepsEveryOtherElementInOrder() throws Exception {
    final int producers = 4;
    final int perProducer = 2000;
    Queue<int[]> queue = create();
    var producing = new AtomicInteger(producers);

    runTogether(
        producers + 2,
        worker -> {
          if (worker < producers) {
            for (int i = 0; i < perProducer; i++) {
              queue.add(new int[] {worker, i});
            }
            producing.decrementAndGet();
          } else {
            while (producing.get() > 0 && running()) {
              queue.removeIf(item -> item[1] % 2 == 0);
            }
          }
        });
    queue.removeIf(item -> item[1] % 2 == 0);

    assertEquals(producers * perProducer / 2, queue.size());
    int[] next = new int[producers];
    Arrays.fill(next, 1);
    for (int[] item : queue) {
      assertEquals(next[item[0]], item[1]);
      next[item[0]] += 2;
    }
  }

  @Test
  void observersAlwaysSeeElementsThatAreNeverRemoved() throws Exception {
    final int updaters = 3;
    Queue<Integer> queue = create();
    queue.addAll(List.of(1, 2, 3));
    var updating = new AtomicInteger(updaters);

    runTogether(
        updaters + 3,
        worker -> {
          if (worker < updaters) {
            for (int i = 0; i < 5000; i++) {
              queue.add(10 + worker);
              assertTrue(queue.remove((Object) (10 + worker)));
            }
            updating.decrementAndGet();
          } else {
            while (updating.get() > 0 && running()) {
              assertEquals(1, queue.peek());
              assertTrue(queue.contains(3));
              assertTrue(queue.containsAll(List.of(1, 2, 3)));
              assertEquals(List.of(1, 2, 3), copy(queue).subList(0, 3));
              assertTrue(queue.toString().startsWith("[1, 2, 3"));
              int size = queue.size();
              assertTrue(size >= 3 && size <= 3 + updaters, "size " + size);
            }
          }
        });

    assertEquals(List.of(1, 2, 3), copy(queue));
  }

  private static Queue<Integer> filled(int size) {
    Queue<Integer> queue = create();
    for (int i = 0; i < size; i++) {
      queue.add(i);
    }
    return queue;
  }

  static List<Integer> range(int start, int end) {
    return IntStream.range(start, end).boxed().toList();
  }

  private static void assertContents(List<Integer> expected, Queue<Integer> queue) {
    assertEquals(expected, copy(queue));
    assertEquals(expected.size(), queue.size());
    assertEquals(expected.isEmpty(), queue.isEmpty());
    assertEquals(expected.isEmpty() ? null : expected.get(0), queue.peek());
  }

  static List<Integer> copy(Iterable<Integer> values) {
    var result = new ArrayList<Integer>();
    for (Integer value : values) {
      result.add(value);
    }
    return result;
  }

  static void assertEachOnce(AtomicIntegerArray counts) {
    int missing = 0;
    int repeated = 0;
    for (int i = 0; i < counts.length(); i++) {
      if (counts.get(i) == 0) {
        missing++;
      } else if (counts.get(i) > 1) {
        repeated++;
      }
    }
    assertEquals("0 missing, 0 repeated", missing + " missing, " + repeated + " repeated");
  }

  static boolean running() {
    return !Thread.currentThread().isInterrupted();
  }

  static void until(BooleanSupplier condition) {
    long start = System.nanoTime();
    while (!condition.getAsBoolean()) {
      assertTrue(
          System.nanoTime() - start < TimeUnit.SECONDS.toNanos(10), "condition was not reached");
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
    }
  }

  static void runTogether(int threads, Worker worker) throws Exception {
    runTogether(Executors.newFixedThreadPool(threads), threads, worker);
  }

  static void runTogether(ExecutorService executor, int threads, Worker worker) throws Exception {
    var start = new CyclicBarrier(threads);

    try (executor) {
      var results = new ArrayList<Future<?>>();

      try {
        for (int i = 0; i < threads; i++) {
          final int index = i;
          results.add(
              executor.submit(() -> {
                start.await();
                worker.run(index);
                return null;
              }));
        }
        for (Future<?> result : results) {
          result.get(20, TimeUnit.SECONDS);
        }
      } finally {
        executor.shutdownNow();
      }
    }
  }

  @Test
  void insertionsNeverWaitForSpace() {
    var queue = new RingBlockingQueue<Integer>(1);

    queue.put(0);
    assertTrue(queue.offer(1, 0, TimeUnit.SECONDS));
    assertTrue(queue.offer(2, 1, TimeUnit.DAYS));
    assertContents(range(0, 3), queue);
    assertEquals(Integer.MAX_VALUE, queue.remainingCapacity());
  }

  @Test
  void blockingMethodsRejectNullArguments() {
    var queue = new RingBlockingQueue<Integer>();

    assertThrows(NullPointerException.class, () -> queue.put(null));
    assertThrows(NullPointerException.class, () -> queue.offer(null, 1, TimeUnit.SECONDS));
    assertThrows(NullPointerException.class, () -> queue.offer(1, 1, null));
    assertThrows(NullPointerException.class, () -> queue.poll(1, null));
    assertThrows(NullPointerException.class, () -> queue.drainTo(null));
    assertThrows(NullPointerException.class, () -> queue.drainTo(null, 1));
    assertTrue(queue.isEmpty());
  }

  @ParameterizedTest
  @MethodSource("sizes")
  void drainToMovesAtMostTheRequestedNumberInOrder(int size) {
    var queue = new RingBlockingQueue<Integer>(2);
    queue.addAll(range(0, size));
    var target = new ArrayList<Integer>();

    assertEquals(0, queue.drainTo(target, 0));
    assertEquals(0, queue.drainTo(target, -1));
    int part = Math.min(2, size);
    assertEquals(part, queue.drainTo(target, 2));
    assertEquals(size - part, queue.drainTo(target));
    assertEquals(range(0, size), target);
    assertTrue(queue.isEmpty());
    assertThrows(IllegalArgumentException.class, () -> queue.drainTo(queue));
    assertThrows(IllegalArgumentException.class, () -> queue.drainTo(queue, 1));
  }

  @Test
  void failedDrainKeepsTheRemainingElements() {
    var queue = new RingBlockingQueue<Integer>(2);
    queue.addAll(range(0, 3));

    assertThrows(UnsupportedOperationException.class, () -> queue.drainTo(List.of()));
    assertContents(range(1, 3), queue);
  }

  @Test
  void targetOfFailedDrainMayKeepTheElement() {
    var queue = new RingBlockingQueue<Integer>(2);
    queue.addAll(range(0, 3));
    var target = createTargetThatStoresAndFails();

    assertThrows(IllegalStateException.class, () -> queue.drainTo(target));
    assertEquals(List.of(0), target);
    assertContents(range(1, 3), queue);
  }

  private static List<Integer> createTargetThatStoresAndFails() {
    return new ArrayList<>() {
      @Override
      public boolean add(Integer item) {
        super.add(item);
        throw new IllegalStateException();
      }
    };
  }

  @Test
  void invalidCapacityIsRejected() {
    assertThrows(IllegalArgumentException.class, () -> new RingBlockingQueue<>(0));
    assertThrows(IllegalArgumentException.class, () -> new RingBlockingQueue<>(-1));
    assertThrows(IllegalArgumentException.class, () -> new RingBlockingQueue<>((1 << 30) + 1));
  }

  @FunctionalInterface
  interface Worker {
    void run(int index) throws Exception;
  }
}
