"""Print medians with 95% bootstrap intervals, and paired ratios. Usage: summary.py RESULTS_DIRECTORY"""
import json, random, sys
from pathlib import Path
from statistics import median

sys.stdout.reconfigure(encoding="utf-8")
rows = [json.loads(line) for line in (Path(sys.argv[1]) / "runs.jsonl").read_text().splitlines()]
for row in rows:
    # The last interval of a thread pool case also contains the shutdown, so take the middle one of five.
    row["jobsPerSecond"] = median(row["jobsPerSecondByIteration"])
rounds = max(row["round"] for row in rows) + 1
value = {(r["case"], r["queue"], r["round"]): r for r in rows}
pick = random.Random(1)
NAMES = {"event-ring": "RingBlockingQueue", "lbq": "LinkedBlockingQueue", "ltq": "LinkedTransferQueue", "abq": "ArrayBlockingQueue", "jetty": "Jetty BlockingArrayQueue"}


def interval(data):
    middles = sorted(median(pick.choices(data, k=len(data))) for _ in range(2000))
    return middles[50], middles[-51]


print(f"{rounds} rounds. Ratio: RingBlockingQueue jobs per second divided by those of the other queue, paired by round.\n")
for case in dict.fromkeys(row["case"] for row in sorted(rows, key=lambda r: r["case"])):
    print(f"## {case}\n\n| Queue | M jobs/s (95% interval) | Ratio (95% interval) | CPU ns/job | Bytes/job | p50 µs | p99 µs |\n|---|---|---|---|---|---|---|")
    for queue, name in NAMES.items():
        data = [value[case, queue, n] for n in range(rounds) if (case, queue, n) in value]
        if not data:
            continue
        rate = [d["jobsPerSecond"] / 1e6 for d in data]
        ratio = [value[case, "event-ring", d["round"]]["jobsPerSecond"] / d["jobsPerSecond"] for d in data]
        middle = lambda key: median(d[key] for d in data)
        low, high = interval(rate)
        under, over = interval(ratio)
        print(f"| {name} | {median(rate):.3f} ({low:.3f}–{high:.3f}) | {median(ratio):.2f} ({under:.2f}–{over:.2f}) | {middle('cpuNanosPerJob'):.0f} "
              f"| {middle('bytesPerJob'):.1f} | {middle('p50Micros'):.2f} | {middle('p99Micros'):.1f} |")
    print()
machine = [row["machine"] for row in rows]
speeds = [row["referenceMillis"] for row in rows]
print("## Machine\n")
for name in ("cpuBusyPercent", "cpuStolenPercent", "cpuWaitingForDiskPercent", "contextSwitchesPerSecond", "meanMegahertz", "freeMemoryMegabytes"):
    data = [m[name] for m in machine if m[name] is not None]
    if data:
        print(f"- {name}: median {round(median(data), 2)}, lowest {min(data)}, highest {max(data)}")
print(f"- reference calculation: median {round(median(speeds), 2)} ms, lowest {min(speeds)}, highest {max(speeds)}")
print(f"- missing runs: {rounds * len({(r['case'], r['queue']) for r in rows}) - len(rows)}")
