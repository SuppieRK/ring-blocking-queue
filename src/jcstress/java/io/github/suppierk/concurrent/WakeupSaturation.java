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
@Outcome(
    id = "1, 0",
    expect = Expect.ACCEPTABLE,
    desc = "The skipped wake-up and the racing offer still deliver every job exactly once.")
@Outcome(expect = Expect.FORBIDDEN, desc = "Lost, duplicated or stranded job.")
public class WakeupSaturation {
  private final WakeupRace race;

  public WakeupSaturation() {
    this.race = new WakeupRace(new RingBlockingQueue<>(8));
  }

  @Actor
  public void release() {
    race.fillAndRelease();
  }

  @Actor
  public void publish() {
    race.racingOffer();
  }

  @Arbiter
  public void check(II_Result result) {
    result.r1 = race.allReceivedOnce() ? 1 : 0;
    result.r2 = race.remaining();
  }
}
