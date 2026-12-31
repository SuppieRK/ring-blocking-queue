package io.github.suppierk.concurrent;

import java.util.concurrent.TimeUnit;
import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.Expect;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.III_Result;

@JCStressTest
@State
@Outcome(
    id = {"1, 2, 42", "2, 1, 42", "1, 42, 2", "42, 1, 2", "2, 42, 1", "42, 2, 1"},
    expect = Expect.ACCEPTABLE,
    desc = "Each initialized payload is delivered once across the growing arrays.")
@Outcome(expect = Expect.FORBIDDEN, desc = "Missing, duplicated or partially initialized payload.")
public class RingPublication {
  private final RingBlockingQueue<int[]> queue;

  public RingPublication() {
    this.queue = new RingBlockingQueue<>(2);
    queue.add(new int[] {1});
    queue.add(new int[] {2});
  }

  @Actor
  public void publish() {
    int[] payload = new int[1];
    payload[0] = 42;
    queue.add(payload);
  }

  @Actor
  public void poll(III_Result r) {
    r.r1 = value(queue.poll());
  }

  @Actor
  public void timedPoll(III_Result r) {
    try {
      r.r2 = value(queue.poll(1, TimeUnit.NANOSECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  @Arbiter
  public void leftover(III_Result r) {
    r.r3 = value(queue.poll());
  }

  private static int value(int[] item) {
    return item == null ? -1 : item[0];
  }
}
