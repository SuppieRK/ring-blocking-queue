package io.github.suppierk.concurrent;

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
    id = {"0, 1, 2, 0", "1, 2, 0, 0"},
    expect = Expect.ACCEPTABLE,
    desc = "Both elements arrive in order around the change of arrays.")
@Outcome(expect = Expect.FORBIDDEN, desc = "Lost, duplicated or reordered element.")
public class RingShrinking {
  private final RingBlockingQueue<Integer> queue;

  public RingShrinking() {
    this.queue = new RingBlockingQueue<>(2, 0);
    for (int i = 0; i < 3; i++) {
      queue.add(i);
    }
    queue.clear();
  }

  @Actor
  public void offer() {
    queue.add(1);
    queue.add(2);
  }

  @Actor
  public void shrink() {
    queue.shrink();
  }

  @Actor
  public void poll(IIII_Result result) {
    result.r1 = value();
  }

  @Arbiter
  public void drain(IIII_Result result) {
    result.r2 = value();
    result.r3 = value();
    result.r4 = queue.size();
  }

  private int value() {
    Integer item = queue.poll();
    return item == null ? 0 : item;
  }
}
