package io.github.suppierk.concurrent.baseline;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import org.openjdk.jol.info.GraphLayout;

// Count the storage graph without charging the queue for the shared payload.
public final class QueueGraph {
  private QueueGraph() {}

  public static void main(String[] args) throws InterruptedException {
    Object token = new Object();
    long payload = GraphLayout.parseInstance(token).totalSize();
    var variants =
        args.length == 0
            ? List.of("jetty", "event-ring", "lbq", "ltq", "abq", "clq")
            : List.of(args);
    for (String name : variants) {
      var queue = Queues.standalone(name);
      for (int depth : new int[] {0, 1, 512, 1024, 2048, 16000}) {
        for (int i = 0; i < depth; i++) {
          queue.add(token);
        }
        long full = GraphLayout.parseInstance(queue).totalSize() - (depth == 0 ? 0 : payload);
        for (int i = 0; i < depth; i++) {
          if (queue.remove() != token) {
            throw new IllegalStateException("Payload changed");
          }
        }
        if (!queue.isEmpty()) {
          throw new IllegalStateException("Queue did not drain");
        }

        long drained = GraphLayout.parseInstance(queue).totalSize();
        System.out.printf("D5.graph,%s,%d,%d,%d%n", name, depth, full, drained);
      }

      if (queue instanceof BlockingQueue<Object> blocking) {
        // A consumer that waits this long lets the ring return to its first capacity.
        if (blocking.poll(6, TimeUnit.SECONDS) != null) {
          throw new IllegalStateException("Unexpected element");
        }

        System.out.printf("D5.idle,%s,%d%n", name, GraphLayout.parseInstance(queue).totalSize());
      }
    }
  }
}
