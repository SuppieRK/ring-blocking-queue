package io.github.suppierk.concurrent;

import java.util.concurrent.TimeUnit;
import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.Expect;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.II_Result;

@JCStressTest
@State
@Outcome(
    id = "1, 0",
    expect = Expect.ACCEPTABLE,
    desc = "The only reader receives the offered job and leaves no copy.")
@Outcome(expect = Expect.FORBIDDEN, desc = "Lost, duplicated or stranded job.")
public class WakeupRegistration {
  private final RingBlockingQueue<Integer> queue;

  public WakeupRegistration() {
    this.queue = new RingBlockingQueue<>(8);
  }

  @Actor
  public void offer() {
    queue.add(1);
  }

  @Actor
  public void receive(II_Result result) {
    result.r1 = WakeupRace.receive(queue, 3, TimeUnit.SECONDS);
  }

  @Arbiter
  public void check(II_Result result) {
    result.r2 = queue.size();
  }
}
