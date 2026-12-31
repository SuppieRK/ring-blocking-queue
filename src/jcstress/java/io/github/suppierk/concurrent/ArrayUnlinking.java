package io.github.suppierk.concurrent;

import java.util.List;
import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.Expect;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.IIII_Result;

@JCStressTest
@State
@Outcome(
    id = {"1, 0, 1, 67", "2, 1, 0, 67", "6, 1, 1, 7"},
    expect = Expect.ACCEPTABLE,
    desc = "The consumer gets the oldest element left, and later ones stay in order.")
@Outcome(expect = Expect.FORBIDDEN, desc = "Lost, duplicated or reordered element.")
public class ArrayUnlinking {
  private final RingBlockingQueue<Integer> queue;

  // The elements 1, 2 and 6 are in three different arrays.
  public ArrayUnlinking() {
    this.queue = new RingBlockingQueue<>(2);
    queue.addAll(List.of(0, 1, 2, 3, 4, 5, 6));
    queue.removeAll(List.of(0, 3, 4, 5));
  }

  @Actor
  public void poll(IIII_Result result) {
    Integer item = queue.poll();
    result.r1 = item == null ? 0 : item;
  }

  @Actor
  public void emptyTheFirstArray(IIII_Result result) {
    result.r2 = queue.remove(1) ? 1 : 0;
  }

  @Actor
  public void emptyTheMiddleArray(IIII_Result result) {
    result.r3 = queue.remove(2) ? 1 : 0;
    queue.add(7);
  }

  @Arbiter
  public void drain(IIII_Result result) {
    int size = queue.size();
    int count = 0;
    for (Integer item = queue.poll(); item != null; item = queue.poll()) {
      result.r4 = 10 * result.r4 + item;
      count++;
    }
    if (count != size) {
      result.r4 = -size;
    }
  }
}
