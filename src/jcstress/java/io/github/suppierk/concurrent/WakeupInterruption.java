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
public class WakeupInterruption {
  private final RingBlockingQueue<Integer> queue;
  private volatile Thread victim;
  private volatile boolean delivered;

  public WakeupInterruption() {
    this.queue = new RingBlockingQueue<>(8);
  }

  @Actor
  public void offer() {
    queue.add(1);
    while (victim == null) {
      Thread.onSpinWait();
    }
    victim.interrupt();
    delivered = true;
  }

  @Actor
  public void stop(III_Result result) {
    victim = Thread.currentThread();

    try {
      result.r1 = queue.take();
    } catch (InterruptedException expected) {
      result.r1 = 0;
    }

    // Do not hand a pending interrupt back to the harness.
    while (!delivered) {
      Thread.onSpinWait();
    }
    Thread.interrupted();
    // Supply a replacement only if the interrupted worker took the original.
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
