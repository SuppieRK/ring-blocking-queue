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
    id = {"0, 1, 0", "1, 2, 0"},
    expect = Expect.ACCEPTABLE,
    desc = "The patient worker gets job one or the replacement for a claimed job.")
@Outcome(expect = Expect.FORBIDDEN, desc = "Lost, duplicated or stranded job.")
public class WakeupTimeout {
  private final RingBlockingQueue<Integer> queue;

  public WakeupTimeout() {
    this.queue = new RingBlockingQueue<>(8);
  }

  @Actor
  public void offer() {
    queue.add(1);
  }

  @Actor
  public void expire(III_Result result) {
    result.r1 = WakeupRace.receive(queue, 20, TimeUnit.MICROSECONDS);
    // Supply a replacement only if the expiring worker took the original.
    // A timeout must leave the patient reader able to finish unaided.
    if (result.r1 == 1) {
      queue.add(2);
    }
  }

  @Actor
  public void waitForWork(III_Result result) {
    result.r2 = WakeupRace.receive(queue, 3, TimeUnit.SECONDS);
  }

  @Arbiter
  public void check(III_Result result) {
    result.r3 = queue.size();
  }
}
