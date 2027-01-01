# Contributing

Please follow the [code of conduct](CODE_OF_CONDUCT.md). Report vulnerabilities as described in the [security policy](SECURITY.md). Contributions are published under the [MIT license](LICENSE).

## Make a change

1. Open an issue first if you want to change the behavior of the queue.
2. Create a branch from `main`.
3. Add a test that fails without your change. Name it after the behavior it checks.
4. Run the full build. You need JDK 21.

   ```sh
   ./gradlew clean spotlessApply build
   ```

5. Open a pull request against `main` and fill in the template.

`RingBlockingQueue` must stay a FIFO `BlockingQueue` that needs only the JDK at run time. [JSpecify](https://jspecify.dev) is the only library whose annotations production code may use.

## What to run

| Your change affects | Checks that matter most |
|---|---|
| Any Java code | `./gradlew test lincheck` |
| The order of reads and writes between threads | `./gradlew jcstress` and a test in `src/jcstress` |
| Waking, growing, shrinking or removal | `./gradlew tlc`, after you update the model in `src/tla` |
| Wake-up rules | `./gradlew tlcLimit tlcSenderPair`, the two largest models. The normal build leaves them out. |
| Waiting, waking, growing or shrinking, before a release | [The soak test](#run-the-soak-test) for several hours |
| Speed or memory | [An experiment](#add-an-experiment) |

The [models](src/tla) run with TLC, the TLA+ model checker. It is not on Maven Central, so the repository contains [`lib/tla2tools.jar`](lib/tla2tools.jar) from the [TLA+ releases](https://github.com/tlaplus/tlaplus/releases). The variants named `Fault` contain a deliberate error and must fail.

## Run the soak test

The soak test uses the queue for hours under changing load, mostly as the job queue of Jetty's `QueuedThreadPool`. It fails at the first lost, repeated or overtaken job, at a job that waits while workers sleep, and if memory or CPU use stay high while the queue is idle. It is not part of the build.

```sh
./gradlew soak --args='minutes=240 seed=42'
```

| Option | Meaning |
|---|---|
| `minutes` | Duration. The default is 5. The last cycle of about a minute is completed. |
| `seed` | Repeats sizes and planned times. The log shows the seed. The order in which threads run still differs. |
| `cycle` | Number of the first cycle. Use it with the seed from a log to start with the cycle that failed. |
| `phase` | Mean seconds of each of the four load phases. The default is 8. |
| `queue` | `event-ring`, or `jetty` for a control run with Jetty's own queue. Run the control for any failure before you blame the queue. |
| `out` | Directory for the results. The default is `build/soak`. |

`progress.log` gets a line after every cycle, and `summary.txt` contains the totals so far. After a failure the test stops, and `failure.txt` holds the state of the queue and a thread dump. Keep the computer awake. To leave some processors free, start Gradle with `taskset -c 0-7` on Linux or `start /affinity FF` on Windows, and add `--no-daemon`.

`./gradlew soakFaults` checks the test itself. It runs the soak test with deliberately broken copies of the queue, each of which must fail. This takes a few minutes. Add a fault there when you add a check.

## Continuous integration

One [workflow](.github/workflows/build.yml) checks pull requests and `main`. It skips changes that touch only Markdown files. You can also start it by hand on the [Actions page](https://github.com/SuppieRK/ring-blocking-queue/actions/workflows/build.yml). Its jobs run side by side: the build with unit tests and style checks, the Lincheck and jcstress tests, and the TLA+ models. It does not compile or run the benchmarks, so build locally after you change them.

[SonarQube Cloud](https://sonarcloud.io/project/overview?id=SuppieRK_ring-blocking-queue) then analyzes the code. The workflow fails if the quality gate fails or if a single issue, accepted issue or unreviewed security hotspot remains. Pull requests from forks and from Dependabot get no access to Sonar. Their code is analyzed after the merge.

## Publish a release

Only the maintainer publishes. A version on Maven Central cannot be changed or removed.

1. Set `VERSION_NAME` in [`gradle.properties`](gradle.properties) and the version in the three README snippets. Merge the change into `main`.
2. Wait until the build on `main` succeeds.
3. Create the tag `v` plus the version on that commit, for example `v0.1.0`. A GitHub release that creates the tag works too.

The tag starts the [publish workflow](.github/workflows/publish.yml). It stops if the tag does not match the version or if no successful build on `main` had the same content, apart from Markdown files. Otherwise it signs the files, uploads them and releases them without another confirmation.

## Add an experiment

1. **State the decision.** Label each proposed improvement **Measured result** or **Hypothesis (guess)**. Before you run anything, name the control, workload, metric, rejection threshold and acceptable regressions.
2. **Check the contract.** Test JDK behavior, ordering, cancellation, publication and reuse. Report the progress of paused workers separately from lost work and speed. A failed prototype only rules out what it tested.
3. **Measure comparable work.** Include the queue without your change and the JDK queues that apply. Cover 1, 4, 16, 64 and 256 workers where that makes sense. Run JFR diagnostics separately from timing.
4. **Decide by the stated criteria.** A single fork can reject a candidate only if it misses a target by more than a factor of two. For close results, run five matched pairs. The median and at least four of five valid pairs must meet the targets. Otherwise the result is inconclusive.
5. **Record the evidence.** Put the revision, hardware, JVM, garbage collector, fork count, warmup, measurement time and failed runs into the pull request.

The next section lists the benchmarks.

## Run the benchmarks

The benchmarks call `RingBlockingQueue` **event-ring**. Compare queues only within one run on the same machine and JDK. This example submits 50 empty jobs per batch from eight threads to a pool of 64 workers:

```sh
./gradlew jmh --args='baseline.DispatchBenchmark.burst -t 8 -p workers=64 -p batch=50 -p variant=jetty,event-ring -prof io.github.suppierk.concurrent.baseline.BaselineProfiler'
```

To see the results as charts, add `-rf json -rff build/jmh/results.json` to the arguments. Then run `./gradlew jmhReport` and open `build/jmh/index.html`. The [plugin](https://github.com/jzillmann/gradle-jmh-report) shows only what JMH itself reports. The fixed-rate, growth and recovery benchmarks print their most important figures to the console.

The [queue factory](src/microbenchmarks/java/io/github/suppierk/concurrent/baseline/Queues.java) accepts `event-ring`, `jetty` (Jetty’s `BlockingArrayQueue`), `lbq` (LinkedBlockingQueue), `ltq` (LinkedTransferQueue), `abq` (ArrayBlockingQueue) and `clq` (ConcurrentLinkedQueue). Each benchmark lists the ones it supports.

Pick single cases with `-p`, as JMH combines all values that it is given. The comments beside each parameter explain the choices.

| Workload | What a measurement covers |
|---|---|
| [Pool dispatch](src/microbenchmarks/java/io/github/suppierk/concurrent/baseline/DispatchBenchmark.java) | Submit jobs and wait for each batch to finish. `batch` sets the burst size per submitter. |
| [Fixed-rate arrivals](src/microbenchmarks/java/io/github/suppierk/concurrent/baseline/PacedBenchmark.java) | Send jobs at random times that do not depend on completions. Covers mixed task durations and a short overload. |
| [Separate producers and consumers](src/microbenchmarks/java/io/github/suppierk/concurrent/baseline/HandoffBenchmark.java) | Change the number of threads on each side. Covers timeouts and each producer’s share. |
| [Fixed occupancy](src/microbenchmarks/java/io/github/suppierk/concurrent/baseline/OccupancyBenchmark.java) | Hold some workers in sleep loops while measuring short jobs. |
| [Task cost](src/microbenchmarks/java/io/github/suppierk/concurrent/baseline/CostBenchmark.java) | Compare empty jobs with calibrated CPU work. |
| [Idle recovery](src/microbenchmarks/java/io/github/suppierk/concurrent/baseline/RecoveryBenchmark.java) | Measure time to first and last completion after a chosen idle time. |
| [Circulation](src/microbenchmarks/java/io/github/suppierk/concurrent/baseline/CirculationBenchmark.java) | Exercise the queue without a thread pool. |
| [Growth](src/microbenchmarks/java/io/github/suppierk/concurrent/baseline/GrowthBenchmark.java) | Fill and drain in one thread, or find the slowest insertion while eight threads fill the queue. |
| [Cancellation](src/microbenchmarks/java/io/github/suppierk/concurrent/baseline/CancellationBenchmark.java) | Remove jobs from the middle during traffic, behind a waiting job, or most of a backlog at once. |
| [Reads](src/microbenchmarks/java/io/github/suppierk/concurrent/baseline/ReadBenchmark.java) | Call `peek`, `size` or an iterator while other threads change the queue. |
| [Reachable memory](src/microbenchmarks/java/io/github/suppierk/concurrent/baseline/QueueGraph.java) | Run `./gradlew footprint`. |
