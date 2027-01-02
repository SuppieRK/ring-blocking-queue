# Results for 0.1.0, 31 December 2026

Measured with the library from Maven Central, on a rented Google Cloud `c4-standard-16`: Intel Emerald Rapids, 8 cores with 16 threads, Ubuntu 24.04, OpenJDK 21.0.13.1, G1 with a 512 MB heap.

- **20 rounds.** Every round measured each case once with each queue, in a new random order. Each measurement used a fresh JVM, five seconds of warmup and five measured intervals of one second.
- **540 measurements.** None failed and none is left out.
- **Rates** use the middle interval of each measurement. The last interval of a thread pool case also contains the shutdown of the pool, which lowers its rate for every queue.
- **CPU, bytes, p50 and p99** use all five intervals. Bytes include what the benchmark itself allocates. p50 and p99 are the time to submit a batch and wait for it in a thread pool case, and the time to insert one element otherwise.
- **Ratios** above 1 mean that `RingBlockingQueue` completed more jobs.

| Case | Setup |
|---|---|
| `pool-single` | 8 threads submit one empty job each to 64 workers and wait for it |
| `pool-work` | The same with a short calculation in every job |
| `pool-burst` | The same with 50 empty jobs at a time |
| `threads-8-to-8` | 8 producers and 8 consumers without a pool, at most 64 unfinished jobs per producer |
| `threads-8-to-8-work` | The same with a short calculation in every job |
| `threads-1-to-1` | One producer and one consumer without a pool |

The pool is Jetty’s `QueuedThreadPool` for every queue. It needs an unbounded queue, so `ArrayBlockingQueue` appears only without a pool. Its capacity is 32,768.

| File | Content |
|---|---|
| [`runs.jsonl`](runs.jsonl) | Every measurement, with the CPU load, clock and memory of the machine |
| [`environment.json`](environment.json) | Machine, Linux, Java, library versions and benchmark arguments |
| [`memory.csv`](memory.csv) | Queue, number of elements, bytes with these elements, bytes after removing them. `D5.idle` is the size after a consumer has waited for six seconds. |
| [`run.py`](run.py), [`summary.py`](summary.py) | The scripts that measured and that calculated the tables below. `run.py` expects the JARs from `environment.json` in a folder named `lib`. |
| [`charts.py`](charts.py), [`charts`](charts) | The script that draws the charts, and the charts in a light and a dark version. It needs matplotlib. |

## Charts

The box is the middle half of the 20 rounds, the line in it is the median, and the whiskers reach to the lowest and the highest round. Nothing is left out as an outlier. The size of a queue was measured once, so that chart has no boxes.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="charts/throughput-dark.svg">
  <img alt="Box plots of jobs per second in six workloads. RingBlockingQueue has the highest median in five. LinkedTransferQueue is faster with 8 producers, 8 consumers and work." src="charts/throughput-light.svg">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="charts/latency-dark.svg">
  <img alt="Box plots of 99th percentile latency in six workloads. With single jobs in a pool, RingBlockingQueue and LinkedTransferQueue stay near 26 microseconds and the other queues exceed 420." src="charts/latency-light.svg">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="charts/cpu-dark.svg">
  <img alt="Box plots of processor time per job in six workloads. LinkedTransferQueue uses the most in five. In a pool, RingBlockingQueue uses more than LinkedBlockingQueue and Jetty." src="charts/cpu-light.svg">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="charts/allocation-dark.svg">
  <img alt="Box plots of bytes allocated per job in six workloads. Without a pool, the linked queues allocate 24 to 33 bytes and the array queues stay below 6." src="charts/allocation-light.svg">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="charts/retained-dark.svg">
  <img alt="Bar charts of the memory one queue holds. With 16,000 elements RingBlockingQueue holds 156 kilobytes, LinkedBlockingQueue 384 and LinkedTransferQueue 512. After a wait RingBlockingQueue is back at 3." src="charts/retained-light.svg">
</picture>

## pool-burst

| Queue | M jobs/s (95% interval) | Ratio (95% interval) | CPU ns/job | Bytes/job | p50 µs | p99 µs |
|---|---|---|---|---|---|---|
| RingBlockingQueue | 4.337 (4.284–4.506) | 1.00 (1.00–1.00) | 1095 | 6.2 | 81.54 | 237.1 |
| LinkedBlockingQueue | 3.828 (3.786–3.906) | 1.13 (1.10–1.17) | 860 | 29.4 | 72.96 | 677.4 |
| LinkedTransferQueue | 1.418 (1.415–1.421) | 3.06 (3.02–3.18) | 10153 | 35.4 | 269.82 | 568.3 |
| Jetty BlockingArrayQueue | 4.139 (3.730–4.183) | 1.09 (1.04–1.18) | 797 | 5.3 | 63.23 | 646.7 |

## pool-single

| Queue | M jobs/s (95% interval) | Ratio (95% interval) | CPU ns/job | Bytes/job | p50 µs | p99 µs |
|---|---|---|---|---|---|---|
| RingBlockingQueue | 1.219 (1.214–1.226) | 1.00 (1.00–1.00) | 8217 | 139.9 | 6.56 | 27.4 |
| LinkedBlockingQueue | 0.327 (0.317–0.334) | 3.73 (3.64–3.84) | 7813 | 175.7 | 8.22 | 426.2 |
| LinkedTransferQueue | 0.689 (0.688–0.691) | 1.77 (1.76–1.78) | 12331 | 162.1 | 10.68 | 25.6 |
| Jetty BlockingArrayQueue | 0.323 (0.313–0.339) | 3.80 (3.57–3.91) | 7832 | 152.0 | 8.25 | 427.8 |

## pool-work

| Queue | M jobs/s (95% interval) | Ratio (95% interval) | CPU ns/job | Bytes/job | p50 µs | p99 µs |
|---|---|---|---|---|---|---|
| RingBlockingQueue | 1.072 (1.070–1.075) | 1.00 (1.00–1.00) | 9285 | 141.8 | 7.29 | 25.2 |
| LinkedBlockingQueue | 0.332 (0.319–0.341) | 3.23 (3.11–3.37) | 8426 | 174.6 | 8.34 | 426.2 |
| LinkedTransferQueue | 0.661 (0.661–0.663) | 1.62 (1.62–1.63) | 12792 | 162.3 | 11.12 | 26.4 |
| Jetty BlockingArrayQueue | 0.326 (0.311–0.342) | 3.26 (3.15–3.45) | 8366 | 151.1 | 8.26 | 425.7 |

## threads-1-to-1

| Queue | M jobs/s (95% interval) | Ratio (95% interval) | CPU ns/job | Bytes/job | p50 µs | p99 µs |
|---|---|---|---|---|---|---|
| RingBlockingQueue | 5.002 (4.819–5.172) | 1.00 (1.00–1.00) | 384 | 4.9 | 0.18 | 3.9 |
| LinkedBlockingQueue | 3.487 (3.146–3.850) | 1.43 (1.22–1.62) | 569 | 24.3 | 0.35 | 4.5 |
| LinkedTransferQueue | 4.293 (4.246–4.326) | 1.17 (1.11–1.20) | 473 | 33.1 | 0.28 | 0.5 |
| ArrayBlockingQueue | 4.242 (4.048–4.295) | 1.20 (1.14–1.28) | 385 | 5.3 | 0.06 | 6.9 |
| Jetty BlockingArrayQueue | 4.766 (4.527–5.357) | 1.02 (0.88–1.18) | 374 | 0.6 | 0.19 | 4.5 |

## threads-8-to-8

| Queue | M jobs/s (95% interval) | Ratio (95% interval) | CPU ns/job | Bytes/job | p50 µs | p99 µs |
|---|---|---|---|---|---|---|
| RingBlockingQueue | 6.347 (6.127–6.499) | 1.00 (1.00–1.00) | 651 | 2.9 | 0.10 | 46.7 |
| LinkedBlockingQueue | 4.032 (3.917–4.169) | 1.55 (1.46–1.64) | 769 | 26.8 | 0.11 | 63.7 |
| LinkedTransferQueue | 4.685 (4.661–4.718) | 1.35 (1.30–1.40) | 3374 | 33.1 | 1.54 | 4.8 |
| ArrayBlockingQueue | 4.736 (4.605–4.806) | 1.36 (1.29–1.41) | 360 | 1.8 | 0.07 | 95.4 |
| Jetty BlockingArrayQueue | 5.235 (4.805–5.289) | 1.23 (1.18–1.26) | 598 | 2.2 | 0.12 | 61.4 |

## threads-8-to-8-work

| Queue | M jobs/s (95% interval) | Ratio (95% interval) | CPU ns/job | Bytes/job | p50 µs | p99 µs |
|---|---|---|---|---|---|---|
| RingBlockingQueue | 3.168 (3.011–3.269) | 1.00 (1.00–1.00) | 1146 | 2.7 | 0.07 | 144.4 |
| LinkedBlockingQueue | 1.709 (1.650–1.783) | 1.83 (1.72–1.91) | 1421 | 28.1 | 0.09 | 244.2 |
| LinkedTransferQueue | 5.009 (4.956–5.064) | 0.62 (0.60–0.65) | 3060 | 32.6 | 1.35 | 7.3 |
| ArrayBlockingQueue | 1.711 (1.659–1.773) | 1.82 (1.73–1.93) | 1286 | 5.2 | 0.07 | 171.9 |
| Jetty BlockingArrayQueue | 1.900 (1.836–1.960) | 1.66 (1.61–1.75) | 1327 | 3.7 | 0.10 | 231.2 |

## Machine

- cpuBusyPercent: median 18.44, lowest 10.32, highest 90.33
- cpuStolenPercent: median 0.0, lowest 0.0, highest 0.0
- cpuWaitingForDiskPercent: median 0.0, lowest 0.0, highest 0.105
- contextSwitchesPerSecond: median 545345.0, lowest 2440, highest 2170451
- meanMegahertz: median 2300.0, lowest 2300, highest 2300
- freeMemoryMegabytes: median 59234.0, lowest 59105, highest 59265
- reference calculation: median 40.77 ms, lowest 39.77, highest 43.97
- missing runs: 0
