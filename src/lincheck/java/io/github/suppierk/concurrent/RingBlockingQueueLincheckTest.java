package io.github.suppierk.concurrent;

import java.util.ArrayDeque;
import java.util.Queue;
import org.jetbrains.kotlinx.lincheck.LinChecker;
import org.jetbrains.kotlinx.lincheck.annotations.Operation;
import org.jetbrains.kotlinx.lincheck.strategy.managed.modelchecking.ModelCheckingOptions;
import org.jetbrains.kotlinx.lincheck.strategy.stress.StressOptions;
import org.junit.jupiter.api.Test;

public class RingBlockingQueueLincheckTest {
  @Test
  void stressedOperationsMatchSequentialQueue() {
    LinChecker.check(
        Ring.class,
        new StressOptions()
            .iterations(40)
            .threads(3)
            .actorsPerThread(4)
            .actorsBefore(2)
            .actorsAfter(3)
            .invocationsPerIteration(3000)
            .sequentialSpecification(Oracle.class));
  }

  @Test
  void exploredInterleavingsMatchSequentialQueue() {
    LinChecker.check(
        Ring.class,
        new ModelCheckingOptions()
            .iterations(40)
            .threads(3)
            .actorsPerThread(3)
            .actorsBefore(2)
            .actorsAfter(3)
            .invocationsPerIteration(1500)
            .sequentialSpecification(Oracle.class));
  }

  public static class Ring extends Operations {
    private final RingBlockingQueue<Integer> ring;

    public Ring() {
      this(new RingBlockingQueue<>(2, 0));
    }

    private Ring(RingBlockingQueue<Integer> ring) {
      super(ring);
      this.ring = ring;
    }

    @Override
    void shrinkIfPossible() {
      ring.shrink();
    }
  }

  public static class Oracle extends Operations {
    public Oracle() {
      super(new ArrayDeque<>());
    }

    @Override
    void shrinkIfPossible() {
      // Capacity is invisible to callers.
    }
  }

  public abstract static class Operations {
    private final Queue<Integer> queue;

    Operations(Queue<Integer> queue) {
      this.queue = queue;
    }

    @Operation
    public boolean first() {
      return queue.offer(1);
    }

    @Operation
    public boolean second() {
      return queue.offer(2);
    }

    @Operation
    public Integer poll() {
      return queue.poll();
    }

    @Operation
    public Integer peek() {
      return queue.peek();
    }

    @Operation
    public boolean empty() {
      return queue.isEmpty();
    }

    @Operation
    public void shrink() {
      shrinkIfPossible();
    }

    abstract void shrinkIfPossible();

    @Operation
    public boolean removeFirst() {
      return queue.remove(1);
    }
  }
}
