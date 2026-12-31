package io.github.suppierk.concurrent;

import com.google.common.collect.testing.QueueTestSuiteBuilder;
import com.google.common.collect.testing.TestStringQueueGenerator;
import com.google.common.collect.testing.features.CollectionFeature;
import com.google.common.collect.testing.features.CollectionSize;
import java.util.List;
import java.util.Queue;
import java.util.function.Supplier;
import junit.framework.Test;
import junit.framework.TestSuite;

// JUnit Vintage finds the static suite method and runs every test that Guava generates.
public final class RingBlockingQueueGuavaSuite {
  private RingBlockingQueueGuavaSuite() {}

  public static Test suite() {
    var suite = new TestSuite(RingBlockingQueueGuavaSuite.class.getName());
    suite.addTest(contract("RingBlockingQueue that never grows", RingBlockingQueue::new));
    suite.addTest(contract("RingBlockingQueue that grows", () -> new RingBlockingQueue<>(1)));
    suite.addTest(
        contract("RingBlockingQueue that has shrunk", RingBlockingQueueGuavaSuite::shrunk));
    return suite;
  }

  private static TestSuite contract(String name, Supplier<Queue<String>> factory) {
    return QueueTestSuiteBuilder.using(new Generator(factory))
        .named(name)
        .withFeatures(
            CollectionSize.ANY,
            CollectionFeature.GENERAL_PURPOSE,
            CollectionFeature.KNOWN_ORDER,
            CollectionFeature.ALLOWS_NULL_QUERIES)
        .createTestSuite();
  }

  private static Queue<String> shrunk() {
    var queue = new RingBlockingQueue<String>(2, 0);
    for (int i = 0; i < 100; i++) {
      queue.add("old");
    }
    queue.clear();
    queue.shrink();
    return queue;
  }

  private static final class Generator extends TestStringQueueGenerator {
    private final Supplier<Queue<String>> factory;

    Generator(Supplier<Queue<String>> factory) {
      this.factory = factory;
    }

    @Override
    protected Queue<String> create(String[] elements) {
      Queue<String> queue = factory.get();
      queue.addAll(List.of(elements));
      return queue;
    }
  }
}
