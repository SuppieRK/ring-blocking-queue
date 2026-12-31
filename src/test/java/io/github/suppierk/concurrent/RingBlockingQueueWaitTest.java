package io.github.suppierk.concurrent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class RingBlockingQueueWaitTest {
  @Test
  void takeReturnsAnElementOfferedLater() throws Exception {
    var queue = new RingBlockingQueue<Integer>(2);
    var take = new FutureTask<>(queue::take);
    Thread.ofPlatform().daemon().start(take);
    awaitSleepers(queue, 1);
    queue.put(7);

    assertEquals(7, take.get(5, TimeUnit.SECONDS));
    assertTrue(queue.isEmpty());
  }

  @Test
  void timedPollWaitsForTheWholeTimeoutOnAnEmptyQueue() throws Exception {
    var queue = new RingBlockingQueue<Integer>(2);
    long start = System.nanoTime();

    assertNull(queue.poll(30, TimeUnit.MILLISECONDS));
    assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(30));
    assertNull(queue.poll(0, TimeUnit.SECONDS));
    assertNull(queue.poll(-1, TimeUnit.SECONDS));
  }

  @Test
  void interruptionEndsTheWaitAndKeepsLaterElements() {
    var queue = new RingBlockingQueue<Integer>(2);
    var take = new FutureTask<>(queue::take);
    var consumer = Thread.ofPlatform().daemon().start(take);
    awaitSleepers(queue, 1);
    consumer.interrupt();

    var failure = assertThrows(ExecutionException.class, () -> take.get(5, TimeUnit.SECONDS));
    assertInstanceOf(InterruptedException.class, failure.getCause());
    queue.put(1);
    Thread.currentThread().interrupt();
    assertThrows(InterruptedException.class, queue::take);
    assertEquals(1, queue.poll());
  }

  // The windows are a few instructions wide. Eight pairs usually hit them several times.
  @Test
  void timedPollFindsAnElementAddedBeforeItsDeadlineAfterLosingAnotherOne() throws Exception {
    repeatInPairs(helpers ->
        () -> {
          var queue = new RingBlockingQueue<Integer>(2);
          final long deadline = System.nanoTime() + 60_000;
          final var added =
              helpers.submit(() -> loseElementThen(queue, deadline, () -> queue.add(2)));

          Integer item = queue.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);

          boolean inTime = get(added) - deadline < 0;
          assertFalse(item == null && inTime, "the queue holds an element that arrived in time");
          return null;
        });
  }

  @Test
  void timedPollReportsAnInterruptionBeforeItsDeadlineAfterLosingAnElement() throws Exception {
    repeatInPairs(helpers ->
        () -> {
          var queue = new RingBlockingQueue<Integer>(2);
          final var consumer = Thread.currentThread();
          final long deadline = System.nanoTime() + 60_000;
          final var interrupted =
              helpers.submit(() -> loseElementThen(queue, deadline, consumer::interrupt));

          boolean expired = false;

          try {
            expired = queue.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS) == null;
          } catch (InterruptedException expected) {
            // The usual outcome.
          }

          long time = getUninterruptibly(interrupted);
          assertFalse(expired && time - deadline < 0, "the interruption was reported as a timeout");
          return null;
        });
  }

  private static void repeatInPairs(Function<ExecutorService, Callable<Void>> attempt)
      throws Exception {
    final int pairs = 8;
    final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);

    try (var consumers = Executors.newFixedThreadPool(pairs);
        var helpers = Executors.newFixedThreadPool(pairs)) {
      var results = new ArrayList<Future<?>>();
      for (int i = 0; i < pairs; i++) {
        results.add(
            consumers.submit(() -> {
              while (System.nanoTime() - end < 0) {
                attempt.apply(helpers).call();
              }
              return null;
            }));
      }
      for (Future<?> result : results) {
        get(result);
      }
    }
  }

  // Wakes the consumer for an element that is gone when it looks, then acts near the deadline.
  private static long loseElementThen(
      RingBlockingQueue<Integer> queue, long deadline, Runnable action) {
    var random = ThreadLocalRandom.current();
    spinUntil(deadline - random.nextLong(40_000));
    queue.add(1);
    queue.poll();
    spinUntil(System.nanoTime() + random.nextLong(1_000));
    action.run();
    return System.nanoTime();
  }

  // The interruption can arrive after the poll has returned.
  private static long getUninterruptibly(Future<Long> result) throws Exception {
    while (!result.isDone()) {
      Thread.onSpinWait();
    }
    Thread.interrupted();
    return result.get();
  }

  private static void spinUntil(long time) {
    while (System.nanoTime() - time < 0) {
      Thread.onSpinWait();
    }
  }

  // No consumer returns for a second element. Every lost signal therefore leaves one behind.
  @Test
  void everyOfferReleasesOneOfTheConsumersThatNeverReturn() throws Exception {
    final int pairs = 8;
    final int rounds = 1500;
    var queue = new RingBlockingQueue<Integer>(2);

    try (var threads = Executors.newFixedThreadPool(2 * pairs)) {
      for (int round = 0; round < rounds; round++) {
        var consumers = new ArrayList<Future<Integer>>();
        for (int i = 0; i < pairs; i++) {
          final int item = i;
          consumers.add(threads.submit(queue::take));
          threads.execute(() -> queue.add(item));
        }

        int sum = 0;
        for (Future<Integer> consumer : consumers) {
          sum += get(consumer);
        }
        assertEquals(pairs * (pairs - 1) / 2, sum);
      }
    }

    assertTrue(queue.isEmpty());
  }

  @Test
  void expiringAndInterruptedConsumersDoNotStrandTheOthers() throws Exception {
    final int rounds = 1000;
    var queue = new RingBlockingQueue<Integer>(2);

    try (var threads = Executors.newCachedThreadPool()) {
      for (int round = 0; round < rounds; round++) {
        final long nanos = 1000L * (round % 50);
        final var expiring = threads.submit(() -> queue.poll(nanos, TimeUnit.NANOSECONDS));
        var interrupted = new FutureTask<>(queue::take);
        var victim = Thread.ofPlatform().daemon().start(interrupted);
        final var patient = threads.submit(queue::take);
        queue.put(1);
        victim.interrupt();
        queue.put(2);
        queue.put(3);

        int taken = get(patient);
        Integer early = get(expiring);
        taken += early == null ? 0 : early;

        try {
          taken += get(interrupted);
        } catch (ExecutionException failure) {
          assertInstanceOf(InterruptedException.class, failure.getCause());
        }

        for (Integer item = queue.poll(); item != null; item = queue.poll()) {
          taken += item;
        }
        assertEquals(6, taken);
      }
    }

    assertNobodyWaits(queue);
  }

  private static <T> T get(Future<T> result) throws Exception {
    return result.get(10, TimeUnit.SECONDS);
  }

  @Test
  void blockingConsumersReceiveEachElementOnceInProducerOrder() throws Exception {
    final int producers = 4;
    final int consumers = 6;
    final int perProducer = 20_000;
    var queue = new RingBlockingQueue<int[]>(2);
    var received = new AtomicIntegerArray(producers * perProducer);
    var working = new ArrayList<Callable<Void>>();
    for (int p = 0; p < producers; p++) {
      final int producer = p;
      working.add(() -> {
        for (int i = 0; i < perProducer; i++) {
          queue.put(new int[] {producer, i});
        }
        return null;
      });
    }
    var remaining = new AtomicInteger(producers * perProducer);
    for (int c = 0; c < consumers; c++) {
      working.add(() -> {
        int[] last = new int[producers];
        Arrays.fill(last, -1);
        while (remaining.getAndDecrement() > 0) {
          int[] item = queue.take();
          assertTrue(last[item[0]] < item[1]);
          last[item[0]] = item[1];
          received.incrementAndGet(item[0] * perProducer + item[1]);
        }
        return null;
      });
    }

    try (var threads = Executors.newFixedThreadPool(producers + consumers)) {
      var results = working.stream().map(threads::submit).toList();
      for (Future<Void> result : results) {
        result.get(30, TimeUnit.SECONDS);
      }
    }

    for (int i = 0; i < received.length(); i++) {
      assertEquals(1, received.get(i));
    }
    assertTrue(queue.isEmpty());
  }

  @Test
  void virtualThreadsExchangeEveryElement() throws Exception {
    final int pairs = 200;
    final int perPair = 100;
    var queue = new RingBlockingQueue<Integer>(2);
    var received = new AtomicIntegerArray(pairs * perPair);

    try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
      var results = new ArrayList<Future<?>>();
      for (int pair = 0; pair < pairs; pair++) {
        final int first = pair * perPair;
        results.add(
            threads.submit(() -> {
              for (int i = 0; i < perPair; i++) {
                received.incrementAndGet(queue.take());
              }
              return null;
            }));
        results.add(
            threads.submit(() -> {
              for (int i = 0; i < perPair; i++) {
                queue.put(first + i);
              }
            }));
      }
      for (Future<?> result : results) {
        result.get(30, TimeUnit.SECONDS);
      }
    }

    for (int i = 0; i < received.length(); i++) {
      assertEquals(1, received.get(i));
    }
    assertNobodyWaits(queue);
  }

  @Test
  void backlogWakesEverySleepingConsumer() throws Exception {
    final int consumers = 64;
    for (int round = 0; round < 50; round++) {
      var queue = new RingBlockingQueue<Integer>(2);

      try (var threads = Executors.newFixedThreadPool(consumers)) {
        var results = new ArrayList<Future<Integer>>();
        for (int i = 0; i < consumers; i++) {
          results.add(threads.submit(queue::take));
        }
        awaitSleepers(queue, consumers);
        for (int i = 0; i < consumers; i++) {
          queue.add(i);
        }

        int sum = 0;
        for (Future<Integer> result : results) {
          sum += get(result);
        }
        assertEquals(consumers * (consumers - 1) / 2, sum);
      }

      assertNobodyWaits(queue);
    }
  }

  private static void awaitSleepers(RingBlockingQueue<?> queue, int count) {
    RingBlockingQueueTest.until(() -> queue.sleepers.size() == count);
  }

  // A consumer lists itself before it stops for the last time.
  private static void awaitStop(RingBlockingQueue<?> queue, Thread consumer) {
    awaitSleepers(queue, 1);
    RingBlockingQueueTest.until(() ->
        consumer.getState() == Thread.State.TIMED_WAITING
            || consumer.getState() == Thread.State.WAITING);
  }

  @Test
  void insertionsSelectAtMostFourConsumersAtOnce() throws Exception {
    var queue = new RingBlockingQueue<Integer>(2);
    // Stand-ins never look for an element, so they keep their selections.
    for (int i = 0; i < 8; i++) {
      queue.sleepers.add(new AtomicReference<>(Thread.ofPlatform().unstarted(() -> {})));
    }

    for (int i = 0; i < 4; i++) {
      addFromNewThread(queue);
      assertEquals(7 - i, queue.sleepers.size());
    }
    addFromNewThread(queue);
    assertEquals(4, queue.sleepers.size());
  }

  private static void addFromNewThread(RingBlockingQueue<Integer> queue) throws Exception {
    var producer = Thread.ofPlatform().start(() -> queue.add(1));
    producer.join();
  }

  private static int selections(RingBlockingQueue<?> queue) {
    int count = 0;
    for (int i = 0; i < queue.wakers.length(); i++) {
      if (queue.wakers.get(i) != null) {
        count++;
      }
    }
    return count;
  }

  @Test
  void oneProducerSelectsOneConsumerAtOnce() {
    var queue = new RingBlockingQueue<Integer>(2);
    for (int i = 0; i < 2; i++) {
      queue.sleepers.add(new AtomicReference<>(Thread.ofPlatform().unstarted(() -> {})));
    }

    queue.add(1);
    queue.add(2);

    assertEquals(1, queue.sleepers.size());
    assertEquals(1, selections(queue));
  }

  @Test
  void insertionLeavesNoSelectionWhenNobodySleeps() {
    var queue = new RingBlockingQueue<Integer>(2);

    queue.add(1);

    assertEquals(0, selections(queue));
    assertEquals(1, queue.poll());
  }

  @Test
  void selectionIsGivenBackWhenEveryListedSleeperIsLeaving() {
    var queue = new RingBlockingQueue<Integer>(2);
    queue.sleepers.add(new AtomicReference<>());

    queue.add(1);

    assertEquals(0, selections(queue));
    assertEquals(1, queue.poll());
  }

  @Test
  void selectedConsumerThatIsInterruptedPassesTheSelectionOn() throws Exception {
    for (int round = 0; round < 500; round++) {
      var queue = new RingBlockingQueue<Integer>(2);
      var interrupted = new FutureTask<>(queue::take);
      final var victim = Thread.ofPlatform().daemon().start(interrupted);
      awaitSleepers(queue, 1);
      var patient = new FutureTask<>(queue::take);
      Thread.ofPlatform().daemon().start(patient);
      awaitSleepers(queue, 2);

      victim.interrupt();
      queue.put(1);

      try {
        assertEquals(1, get(interrupted));
        queue.put(2);
        assertEquals(2, get(patient));
      } catch (ExecutionException failure) {
        assertInstanceOf(InterruptedException.class, failure.getCause());
        assertEquals(1, get(patient));
      }
    }
  }

  @Test
  void consumerReceivesAnElementWhileAnotherThreadReplacesTheArray() throws Exception {
    var queue = grownAndDrained();
    var poll = new FutureTask<>(() -> queue.poll(5, TimeUnit.SECONDS));

    // This thread stands in for a consumer that is still replacing the array.
    final var writers = queue.consumed.get().writers;
    writers.lock();

    try {
      awaitStop(queue, Thread.ofPlatform().daemon().start(poll));
      queue.shrink();
      queue.add(7);

      assertEquals(7, poll.get(2, TimeUnit.SECONDS));
    } finally {
      writers.unlock();
    }

    assertNobodyWaits(queue);
  }

  @Test
  void interruptionEndsTheWaitWhileAnotherThreadReplacesTheArray() {
    var queue = grownAndDrained();
    var poll = new FutureTask<>(() -> queue.poll(5, TimeUnit.SECONDS));

    final var writers = queue.consumed.get().writers;
    writers.lock();

    try {
      final var consumer = Thread.ofPlatform().daemon().start(poll);
      awaitStop(queue, consumer);
      consumer.interrupt();

      var failure = assertThrows(ExecutionException.class, () -> poll.get(2, TimeUnit.SECONDS));
      assertInstanceOf(InterruptedException.class, failure.getCause());
    } finally {
      writers.unlock();
    }

    assertNobodyWaits(queue);
  }

  private static RingBlockingQueue<Integer> grownAndDrained() {
    var queue = new RingBlockingQueue<Integer>(2, 0);
    for (int i = 0; i < 100; i++) {
      queue.add(i);
    }
    queue.clear();
    return queue;
  }

  @Test
  void idleConsumersUseNoProcessorTime() throws Exception {
    var queue = new RingBlockingQueue<Integer>(2);
    var take = new FutureTask<>(queue::take);
    var consumer = Thread.ofPlatform().daemon().start(take);
    awaitStop(queue, consumer);
    var threads = ManagementFactory.getThreadMXBean();
    final long before = threads.getThreadCpuTime(consumer.threadId());
    assertThrows(TimeoutException.class, () -> take.get(300, TimeUnit.MILLISECONDS));
    long used = threads.getThreadCpuTime(consumer.threadId()) - before;

    assertTrue(used < TimeUnit.MILLISECONDS.toNanos(50), "used " + used + " ns");
    assertFalse(take.isDone());
    queue.put(1);
    assertEquals(1, get(take));
  }

  private static void assertNobodyWaits(RingBlockingQueue<?> queue) {
    assertEquals(0, selections(queue));
    assertTrue(queue.sleepers.isEmpty());
    assertTrue(queue.isEmpty());
  }
}
