package io.github.suppierk.concurrent;

import java.util.SplittableRandom;
import org.eclipse.jetty.util.thread.QueuedThreadPool;

// Uses the queue as the job queue of Jetty's pool.
final class PoolWorkers implements Workers {
  private final QueuedThreadPool pool;
  private final String setup;

  PoolWorkers(Subject subject, int max, SplittableRandom random) throws Exception {
    boolean fixed = random.nextBoolean();
    boolean leaving = !fixed && random.nextInt(4) > 0;
    int min = fixed ? max : random.nextInt(1, max + 1);
    // Zero makes workers wait without a limit. Jetty's default is a minute.
    int idleMillis = leaving ? random.nextInt(150, 1000) : random.nextInt(3) == 0 ? 0 : 60_000;
    int evictions = leaving ? random.nextInt(1, max + 1) : 1;

    this.pool = new QueuedThreadPool(max, min, idleMillis, subject.queue);
    this.setup =
        "pool(max=%d min=%d idle=%dms evict=%d)".formatted(max, min, idleMillis, evictions);
    pool.setMaxEvictCount(evictions);
    if (max == 1) {
      // Jetty reserves a thread by default and then refuses to start with only one.
      pool.setReservedThreads(0);
    }

    pool.setDaemon(true);
    pool.start();
  }

  @Override
  public void execute(Job job) {
    pool.execute(job);
  }

  @Override
  public int capacity() {
    return pool.getMaxThreads();
  }

  @Override
  public int expectedSleepers() {
    return pool.getThreads();
  }

  @Override
  public void nextRound() {
    // All workers of a pool serve every round.
  }

  @Override
  public void stop() throws Exception {
    pool.stop();
  }

  // These counters belong to the pool. Reading them does not touch the queue.
  @Override
  public String describe() {
    return "%s threads=%d idle=%d queued=%d"
        .formatted(setup, pool.getThreads(), pool.getIdleThreads(), pool.getQueueSize());
  }
}
