package io.github.suppierk.concurrent;

import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

// Patient consumers wait in take and are never interrupted. Flighty ones give up after a short
// timeout or an interruption and then stay away until the next round. A wake-up that reaches a
// flighty consumer as it leaves must therefore go on to a patient one, or the round never ends.
final class PlainWorkers implements Workers {
  private final SoakMonitor monitor;
  private final Subject subject;
  private final List<Thread> patient;
  private final List<Thread> expiring;
  private final List<Thread> interrupted;
  private final List<Thread> interrupter;
  private final Object roundChange;
  private volatile long round;
  private volatile boolean stopped;

  PlainWorkers(SoakMonitor monitor, Subject subject, int consumers, SplittableRandom random) {
    this.monitor = monitor;
    this.subject = subject;
    this.patient = new ArrayList<>();
    this.expiring = new ArrayList<>();
    this.interrupted = new ArrayList<>();
    this.interrupter = new ArrayList<>();
    this.roundChange = new Object();

    for (int i = 0; i < consumers; i++) {
      patient.add(thread("patient-" + i, this::waitPatiently));
    }

    boolean onlyPatient = random.nextInt(3) == 0;
    for (int i = onlyPatient ? 4 : 0; i < 4; i++) {
      var own = random.split();
      expiring.add(thread("expiring-" + i, () -> waitBriefly(own)));
      interrupted.add(thread("interrupted-" + i, this::waitUntilInterrupted));
    }

    if (!onlyPatient) {
      var own = random.split();
      interrupter.add(thread("interrupter", () -> interruptEachRound(own)));
    }

    all().forEach(Thread::start);
  }

  private static Thread thread(String name, Runnable body) {
    return Thread.ofPlatform().daemon().name(name).unstarted(body);
  }

  private List<Thread> all() {
    var threads = new ArrayList<>(patient);
    threads.addAll(expiring);
    threads.addAll(interrupted);
    threads.addAll(interrupter);
    return threads;
  }

  private void waitPatiently() {
    while (!stopped) {
      try {
        subject.queue.take().run();
      } catch (InterruptedException expected) {
        // Only stop interrupts these consumers.
      }
    }
  }

  private void waitBriefly(SplittableRandom random) {
    while (!stopped) {
      final long seen = round;

      try {
        Runnable job =
            subject.queue.poll(Soak.spread(random, 1_000, 2_000_000), TimeUnit.NANOSECONDS);
        if (job != null) {
          job.run();
          continue;
        }
      } catch (InterruptedException expected) {
        // Only stop interrupts these consumers.
      }

      stayAway(seen);
    }
  }

  private void waitUntilInterrupted() {
    while (!stopped) {
      final long seen = round;

      try {
        subject.queue.take().run();
      } catch (InterruptedException expected) {
        stayAway(seen);
      }
    }
  }

  private void interruptEachRound(SplittableRandom random) {
    while (!stopped) {
      stayAway(round);
      Soak.pause(Soak.spread(random, 1_000, 1_000_000));
      interrupted.forEach(Thread::interrupt);
    }
  }

  private void stayAway(long seen) {
    synchronized (roundChange) {
      while (round == seen && !stopped) {
        try {
          roundChange.wait();
        } catch (InterruptedException ignored) {
          // A late interruption. The consumer is already away.
        }
      }
    }
  }

  @Override
  public void execute(Job job) {
    subject.queue.add(job);
  }

  @Override
  public int capacity() {
    return patient.size();
  }

  @Override
  public int expectedSleepers() {
    int parked = 0;
    for (Thread thread : all()) {
      if (LockSupport.getBlocker(thread) == subject.queue) {
        parked++;
      }
    }
    return parked;
  }

  @Override
  public void nextRound() {
    synchronized (roundChange) {
      round++;
      roundChange.notifyAll();
    }
  }

  @Override
  public void stop() throws Exception {
    stopped = true;
    nextRound();
    for (Thread thread : all()) {
      thread.interrupt();
    }
    for (Thread thread : all()) {
      thread.join(10_000);
      if (thread.isAlive()) {
        monitor.fail("STALL", thread + " ignored an interruption");
      }
    }
  }

  @Override
  public String describe() {
    return "plain(patient=%d expiring=%d interrupted=%d)"
        .formatted(patient.size(), expiring.size(), interrupted.size());
  }
}
