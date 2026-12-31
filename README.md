# RingBlockingQueue

**A Java `BlockingQueue` that grows like a linked queue and reuses memory like a ring buffer.**

[![Build](https://github.com/SuppieRK/ring-blocking-queue/actions/workflows/build.yml/badge.svg?branch=main)](https://github.com/SuppieRK/ring-blocking-queue/actions/workflows/build.yml)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.suppierk/ring-blocking-queue.svg)](https://central.sonatype.com/artifact/io.github.suppierk/ring-blocking-queue)
[![Javadoc](https://javadoc.io/badge2/io.github.suppierk/ring-blocking-queue/javadoc.svg)](https://javadoc.io/doc/io.github.suppierk/ring-blocking-queue)
[![Quality gate](https://sonarcloud.io/api/project_badges/measure?project=SuppieRK_ring-blocking-queue&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=SuppieRK_ring-blocking-queue)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=SuppieRK_ring-blocking-queue&metric=coverage)](https://sonarcloud.io/summary/new_code?id=SuppieRK_ring-blocking-queue)

Hand work from many threads to a pool of workers without choosing a size limit and without creating a node for every element. `RingBlockingQueue` is a drop-in FIFO queue for Java 21 and has no runtime dependencies.

```java
BlockingQueue<Runnable> jobs = new RingBlockingQueue<>(); // was: new LinkedBlockingQueue<>()
```

## Why try it?

The blocking FIFO queues in the JDK make you choose. An array is compact, but you must guess its size. A linked queue takes any backlog, but every element costs a new object that the garbage collector must clean up. `RingBlockingQueue` gives you the good half of both:

| Queue | Grows with the backlog | Storage | After a backlog |
|---|---|---|---|
| `ArrayBlockingQueue` | No, the capacity is fixed | One array, reused | Keeps its array |
| `LinkedBlockingQueue` | Yes | A new node per element | Leaves the nodes to the garbage collector |
| `LinkedTransferQueue` | Yes | A new node per element | Leaves the nodes to the garbage collector |
| **`RingBlockingQueue`** | **Yes** | **Arrays, reused** | **Returns to its initial capacity** |

- **Less garbage.** Once the array fits your backlog, insertions usually allocate nothing.
- **No size to guess.** The queue grows when a burst arrives. It shrinks again when the burst is over and a worker waits for more.
- **Fast with a thread pool.** It ran 3.7 times as many single jobs as `LinkedBlockingQueue` in [our benchmark](#performance).
- **Quiet when idle.** Waiting workers sleep and use no processor time.
- **Fewer wake-ups in a burst.** A producer does not wake a worker for every element. Workers that are already awake take the next elements themselves.
- **Cheap to try.** It implements the whole `BlockingQueue` interface, including timeouts, interruption, iterators and removal. Change one constructor call, and change it back if you don't like it.
- **Tested like a concurrency library should be.** See [how it is tested](#how-it-is-tested).

## Install

You need Java 21 or later.

**Maven**

```xml
<dependency>
  <groupId>io.github.suppierk</groupId>
  <artifactId>ring-blocking-queue</artifactId>
  <version>0.1.0</version>
</dependency>
```

**Gradle**

```groovy
implementation 'io.github.suppierk:ring-blocking-queue:0.1.0'
```

**Gradle Kotlin**

```kotlin
implementation("io.github.suppierk:ring-blocking-queue:0.1.0")
```

## Use it

### Run a thread pool

```java
import io.github.suppierk.concurrent.RingBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public class PoolExample {
  public static void main(String[] args) {
    var jobs = new RingBlockingQueue<Runnable>();

    try (var pool = new ThreadPoolExecutor(8, 8, 60, TimeUnit.SECONDS, jobs)) {
      for (int i = 1; i <= 100; i++) {
        int order = i;
        pool.execute(() -> System.out.println("Shipped order " + order));
      }
    }
  }
}
```

### Pass messages between threads

```java
import io.github.suppierk.concurrent.RingBlockingQueue;
import java.util.concurrent.TimeUnit;

public class MessageExample {
  public static void main(String[] args) throws InterruptedException {
    var messages = new RingBlockingQueue<String>();

    Thread.ofPlatform().start(() -> {
      messages.add("Hello");
      messages.add("Goodbye");
    });

    System.out.println(messages.take()); // Sleeps until a message arrives.
    System.out.println(messages.poll(1, TimeUnit.SECONDS)); // Gives up after a second.
  }
}
```

If you know the usual size of your backlog, pass it to the constructor. It is a starting point, not a limit. The [Javadoc](https://javadoc.io/doc/io.github.suppierk/ring-blocking-queue) describes every method.

## Performance

Millions of jobs per second on a 16-thread cloud machine. Higher is better, and the fastest queue is bold:

| Workload | `RingBlockingQueue` | `LinkedBlockingQueue` | `LinkedTransferQueue` | `ArrayBlockingQueue` | Jetty `BlockingArrayQueue` |
|---|---|---|---|---|---|
| Pool, single jobs | **1.22** | 0.33 | 0.69 | – | 0.32 |
| Pool, single jobs with work | **1.07** | 0.33 | 0.66 | – | 0.33 |
| Pool, bursts of 50 jobs | **4.34** | 3.83 | 1.42 | – | 4.14 |
| 8 producers, 8 consumers | **6.35** | 4.03 | 4.69 | 4.74 | 5.24 |
| 8 producers, 8 consumers with work | 3.17 | 1.71 | **5.01** | 1.71 | 1.90 |
| 1 producer, 1 consumer | **5.00** | 3.49 | 4.29 | 4.24 | **4.77** (tie) |

- **Fewer slow jobs.** In the pool with single jobs, 99% were submitted and finished within 27 µs. `LinkedTransferQueue` was about equal at 26 µs. `LinkedBlockingQueue` and Jetty’s queue needed more than 420 µs.
- **Less garbage.** Without a pool, the linked queues allocated 24 to 33 bytes per job. `RingBlockingQueue` stayed below 5, including what the benchmark itself allocates.
- **It isn’t free.** In bursts it used 27% more processor time per job than `LinkedBlockingQueue` and 37% more than Jetty’s queue.

These are medians of 20 rounds on one machine. The pool is Jetty’s `QueuedThreadPool` with 64 workers and 8 submitting threads for every queue. It needs an unbounded queue, which rules out `ArrayBlockingQueue`. Your hardware and jobs will give other numbers, so [run the benchmarks](CONTRIBUTING.md#run-the-benchmarks) yourself. [All results, the method and the raw data](benchmarks/results/2026-12-31-0.1.0/README.md) are in the repository.

## When to choose something else

- **Producers must slow down when consumers fall behind.** Use a bounded queue such as `ArrayBlockingQueue`. This queue grows until memory runs out.
- **Your threads have very different priorities.** This queue is not lock-free. A thread that is suspended in the middle of an insertion delays the elements behind it until it resumes.
- **Producers hand work straight to consumers and you only care about throughput.** `LinkedTransferQueue` was 1.6 times as fast in [one such case](#performance), at the price of more processor time and garbage.
- **Nobody ever waits for an element.** `ConcurrentLinkedQueue`, or `ArrayDeque` in a single thread, is simpler.

## How it is tested

Concurrency bugs hide from ordinary tests, so every code change on `main` must pass more than unit tests:

- Google’s [Guava queue test suite](https://github.com/google/guava/tree/master/guava-testlib) checks the behavior that the JDK interfaces promise.
- [Lincheck](https://github.com/JetBrains/lincheck) looks for results that no correct order of operations could explain.
- [jcstress](https://github.com/openjdk/jcstress) runs races between threads over and over to catch rare outcomes.
- [TLA+](https://lamport.azurewebsites.net/tla/tla.html) models explore every step order of the wake-up, growth, shrinking and removal algorithms, within small limits. Broken variants of the models must fail.

## Contribute

Questions, bug reports and ideas are welcome in the [issues](https://github.com/SuppieRK/ring-blocking-queue/issues). [Contributing](CONTRIBUTING.md) explains how to build, test and benchmark the queue. Please report vulnerabilities as the [security policy](SECURITY.md) describes.

## License

[MIT](LICENSE)
