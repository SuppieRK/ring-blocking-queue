package io.github.suppierk.concurrent.baseline;

import io.github.suppierk.concurrent.RingBlockingQueue;
import java.util.Queue;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.LinkedTransferQueue;
import org.eclipse.jetty.util.BlockingArrayQueue;
import org.eclipse.jetty.util.thread.QueuedThreadPool;

final class Queues {
  private Queues() {}

  static <E> Queue<E> standalone(String name) {
    return "clq".equals(name) ? new ConcurrentLinkedQueue<>() : blocking(name);
  }

  static <E> BlockingQueue<E> blocking(String name) {
    return switch (name) {
      case "jetty" -> BlockingArrayQueue.newInstance(512, Integer.MAX_VALUE);
      case "event-ring" -> new RingBlockingQueue<>(512);
      case "lbq" -> new LinkedBlockingQueue<>();
      case "ltq" -> new LinkedTransferQueue<>();
      case "abq" -> new ArrayBlockingQueue<>(32768);
      default -> throw new IllegalArgumentException(name);
    };
  }

  static QueuedThreadPool start(String name, int workers) throws Exception {
    return start(name, workers, workers);
  }

  static QueuedThreadPool start(String name, int minWorkers, int workers) throws Exception {
    if ("abq".equals(name)) {
      throw new IllegalArgumentException("Pool needs an unbounded queue");
    }

    BlockingQueue<Runnable> jobs = "jetty".equals(name) ? null : blocking(name);
    var pool = new QueuedThreadPool(workers, minWorkers, 60000, jobs);
    pool.setReservedThreads(0);

    try {
      pool.start();
      if (pool.getThreads() != minWorkers || pool.getMaxReservedThreads() != 0) {
        throw new IllegalStateException("Unexpected pool configuration");
      }

      return pool;
    } catch (Exception | Error failure) {
      try {
        pool.stop();
      } catch (Exception | Error cleanup) {
        failure.addSuppressed(cleanup);
      }

      throw failure;
    }
  }
}
