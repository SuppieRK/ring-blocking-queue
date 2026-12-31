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
| Speed or memory | [An experiment](#add-an-experiment) |

## Continuous integration

One [workflow](.github/workflows/build.yml) checks pull requests and `main`. Its jobs run side by side: the build with unit tests, Lincheck and style checks, the jcstress tests, and the TLA+ models. It does not compile or run the benchmarks, so build locally after you change them.

[SonarQube Cloud](https://sonarcloud.io/project/overview?id=SuppieRK_ring-blocking-queue) then analyzes the code. The workflow fails if the quality gate fails or if a single issue, accepted issue or unreviewed security hotspot remains. Pull requests from forks and from Dependabot get no access to Sonar. Their code is analyzed after the merge.

## Add an experiment

1. **State the decision.** Label each proposed improvement **Measured result** or **Hypothesis (guess)**. Before you run anything, name the control, workload, metric, rejection threshold and acceptable regressions.
2. **Check the contract.** Test JDK behavior, ordering, cancellation, publication and reuse. Report the progress of paused workers separately from lost work and speed. A failed prototype only rules out what it tested.
3. **Measure comparable work.** Include the queue without your change and the JDK queues that apply. Cover 1, 4, 16, 64 and 256 workers where that makes sense. Run JFR diagnostics separately from timing.
4. **Decide by the stated criteria.** A single fork can reject a candidate only if it misses a target by more than a factor of two. For close results, run five matched pairs. The median and at least four of five valid pairs must meet the targets. Otherwise the result is inconclusive.
5. **Record the evidence.** Put the revision, hardware, JVM, garbage collector, fork count, warmup, measurement time and failed runs into the pull request.

The README lists the [benchmarks](README.md#benchmarks) and shows how to run them.
