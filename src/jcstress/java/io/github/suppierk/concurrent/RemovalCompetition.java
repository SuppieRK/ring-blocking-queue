package io.github.suppierk.concurrent;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.Expect;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.II_Result;

@JCStressTest
@State
@Outcome(id = "3, 0", expect = Expect.ACCEPTABLE, desc = "Every element left exactly once.")
@Outcome(expect = Expect.FORBIDDEN, desc = "Lost or repeated element, or a wrong size.")
public class RemovalCompetition {
  private final RingBlockingQueue<Integer> queue;
  private int first;
  private int second;
  private int polled;

  public RemovalCompetition() {
    this.queue = new RingBlockingQueue<>(2);
    queue.add(7);
    queue.add(7);
  }

  @Actor
  public void removeFirst() {
    first = queue.remove((Object) 7) ? 1 : 0;
  }

  @Actor
  public void removeSecond() {
    second = queue.remove((Object) 7) ? 1 : 0;
  }

  @Actor
  public void pollAndInsert() {
    polled = queue.poll() == null ? 0 : 1;
    queue.add(7);
  }

  @Arbiter
  public void drain(II_Result result) {
    result.r1 = first + second + polled;
    while (queue.poll() != null) {
      result.r1++;
    }
    result.r2 = queue.size();
  }
}
