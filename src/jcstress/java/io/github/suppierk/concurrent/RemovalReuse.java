package io.github.suppierk.concurrent;

import java.util.Iterator;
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
    id = {"1, 2, 0", "0, 2, 0"},
    expect = Expect.ACCEPTABLE,
    desc = "The late removal took its own element or nothing.")
@Outcome(expect = Expect.FORBIDDEN, desc = "The late removal took the same object inserted again.")
public class RemovalReuse {
  private final RingBlockingQueue<Integer> queue;
  private final Iterator<Integer> late;

  public RemovalReuse() {
    this.queue = new RingBlockingQueue<>(2);
    queue.add(7);
    this.late = queue.iterator();
    late.next();
  }

  @Actor
  public void remove() {
    late.remove();
  }

  @Actor
  public void insertAgain(III_Result result) {
    result.r1 = queue.poll() == null ? 0 : 1;
    queue.add(7);
    queue.add(7);
  }

  @Arbiter
  public void drain(III_Result result) {
    while (queue.poll() != null) {
      result.r2++;
    }
    result.r3 = queue.size();
  }
}
