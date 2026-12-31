# RingBlockingQueue

[`RingBlockingQueue<E>`](src/main/java/io/github/suppierk/research/RingBlockingQueue.java) is an unbounded FIFO `BlockingQueue<E>` for Java 21. It stores elements in growing circular arrays in the style of the LMAX Disruptor. Idle consumers sleep until a producer wakes them. The benchmarks call it **event-ring**.

[Use it](#use-it) · [Copy it to another project](#copy-it-to-another-project) · [Benchmarks](#benchmarks) · [Build and verify](#build-and-verify) · [Contribute](CONTRIBUTING.md)

## Use it

The class needs only the JDK. This gives a thread pool the queue:

```java
var jobs = new RingBlockingQueue<Runnable>();
var pool = new ThreadPoolExecutor(8, 8, 60, TimeUnit.SECONDS, jobs);
```

The queue returns to its initial capacity a few seconds after a backlog is gone, provided that a consumer waits for the next element. An element that stays at the head keeps the space of all elements removed behind it. A thread that stops in the middle of an insertion holds back later elements until it resumes. The [class documentation](src/main/java/io/github/suppierk/research/RingBlockingQueue.java) describes ordering, waiting and these limits.

## Copy it to another project

Take the class, change its package and add the tests that apply. [`package-info.java`](src/main/java/io/github/suppierk/research/package-info.java) marks the package as non-null with [JSpecify](https://jspecify.dev). Add `compileOnly 'org.jspecify:jspecify:1.0.1'` or remove the annotations. Keep the copyright notice from the [license](LICENSE).

| Files | Extra dependencies |
|---|---|
| `src/main`: `RingBlockingQueue` | JSpecify at compile time |
| `src/test`: `RingBlockingQueueTest`, `RingBlockingQueueGrowthTest`, `RingBlockingQueueWaitTest` | JUnit 5 |
| `src/lincheck`: `RingBlockingQueueLincheckTest` | JUnit 5 and Lincheck 2.39 |
| `src/jcstress` | jcstress 0.16 |
| `src/test`: `RingBlockingQueueGuavaTest` | Guava testlib and the JUnit Vintage engine |
| `src/tla` and the `tlc` tasks in [`build.gradle`](build.gradle) | TLA+ tools |

The jcstress tests and the growth and wait tests use package-private fields. Keep them in the same package as the queue.

## Benchmarks

Compare queues only within one run on the same machine and JDK. This example submits 50 empty jobs per batch from eight threads to a pool of 64 workers:

```sh
./gradlew jmh --args='baseline.DispatchBenchmark.burst -t 8 -p workers=64 -p batch=50 -p variant=jetty,event-ring -prof io.github.suppierk.research.baseline.BaselineProfiler'
```

To see the results as charts, add `-rf json -rff build/jmh/results.json` to the arguments. Then run `./gradlew jmhReport` and open `build/jmh/index.html`. The [plugin](https://github.com/jzillmann/gradle-jmh-report) shows only what JMH itself reports. The fixed-rate, growth and recovery benchmarks print their most important figures to the console.

The [queue factory](src/microbenchmarks/java/io/github/suppierk/research/baseline/Queues.java) accepts `event-ring`, `jetty` (Jetty’s `BlockingArrayQueue`), `lbq` (LinkedBlockingQueue), `ltq` (LinkedTransferQueue), `abq` (ArrayBlockingQueue) and `clq` (ConcurrentLinkedQueue). Each benchmark lists the ones it supports.

Pick single cases with `-p`, as JMH combines all values that it is given. The comments beside each parameter explain the choices.

| Workload | What a measurement covers |
|---|---|
| [Pool dispatch](src/microbenchmarks/java/io/github/suppierk/research/baseline/DispatchBenchmark.java) | Submit jobs and wait for each batch to finish. `batch` sets the burst size per submitter. |
| [Fixed-rate arrivals](src/microbenchmarks/java/io/github/suppierk/research/baseline/PacedBenchmark.java) | Send jobs at random times that do not depend on completions. Covers mixed task durations and a short overload. |
| [Separate producers and consumers](src/microbenchmarks/java/io/github/suppierk/research/baseline/HandoffBenchmark.java) | Change the number of threads on each side. Covers timeouts and each producer’s share. |
| [Fixed occupancy](src/microbenchmarks/java/io/github/suppierk/research/baseline/OccupancyBenchmark.java) | Hold some workers in sleep loops while measuring short jobs. |
| [Task cost](src/microbenchmarks/java/io/github/suppierk/research/baseline/CostBenchmark.java) | Compare empty jobs with calibrated CPU work. |
| [Idle recovery](src/microbenchmarks/java/io/github/suppierk/research/baseline/RecoveryBenchmark.java) | Measure time to first and last completion after a chosen idle time. |
| [Circulation](src/microbenchmarks/java/io/github/suppierk/research/baseline/CirculationBenchmark.java) | Exercise the queue without a thread pool. |
| [Growth](src/microbenchmarks/java/io/github/suppierk/research/baseline/GrowthBenchmark.java) | Fill and drain in one thread, or find the slowest insertion while eight threads fill the queue. |
| [Cancellation](src/microbenchmarks/java/io/github/suppierk/research/baseline/CancellationBenchmark.java) | Remove jobs from the middle during traffic, behind a waiting job, or most of a backlog at once. |
| [Reads](src/microbenchmarks/java/io/github/suppierk/research/baseline/ReadBenchmark.java) | Call `peek`, `size` or an iterator while other threads change the queue. |
| [Reachable memory](src/microbenchmarks/java/io/github/suppierk/research/baseline/QueueGraph.java) | Run `./gradlew footprint`. |

[Adding an experiment](CONTRIBUTING.md#add-an-experiment) explains how to compare a change.

## Build and verify

```sh
./gradlew clean spotlessApply build javadoc
```

The build runs the unit and policy tests, the [Guava testlib](https://github.com/google/guava/tree/master/guava-testlib) queue suite on the JUnit Vintage engine, [Lincheck](https://github.com/JetBrains/lincheck), [jcstress](https://github.com/openjdk/jcstress), Spotless and Checkstyle. Open `build/docs/javadoc/index.html` for the API reference.

Three TLA+ models check the design. [`RingWake.tla`](src/tla/RingWake.tla) covers wake-ups, [`RingArrays.tla`](src/tla/RingArrays.tla) covers growing and shrinking and [`RingRemoval.tla`](src/tla/RingRemoval.tla) covers removal from the middle. The build runs them with TLC and also checks that the variants named `Fault` fail. TLC is not on Maven Central, so the repository contains [`lib/tla2tools.jar`](lib/tla2tools.jar) from the [TLA+ releases](https://github.com/tlaplus/tlaplus/releases). To run only the models:

```sh
./gradlew tlc
```

The largest wake-up model takes about two minutes. Run it with `./gradlew tlcLimit`.

## License

[MIT](LICENSE)
