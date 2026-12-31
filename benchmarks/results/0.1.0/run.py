"""Run every case once per round, in a new random order each time. Usage: run.py ROUNDS [--quick]"""
import json, os, platform, random, subprocess, sys, time, urllib.request
from pathlib import Path

HERE = Path(__file__).parent
CLASSPATH = f"{HERE}/lib/*"
POOL = ["event-ring", "lbq", "ltq", "jetty"]  # The pool needs an unbounded queue.
ALL = POOL + ["abq"]
DISPATCH = "DispatchBenchmark.burst$ -t 8 -p workers=64"
HANDOFF = "HandoffBenchmark.send$ -p outstanding=64"
CASES = {
    "pool-single": (POOL, f"{DISPATCH} -p batch=1"),
    "pool-burst": (POOL, f"{DISPATCH} -p batch=50"),
    "pool-work": (POOL, f"{DISPATCH} -p batch=1 -p work=cpu"),
    "threads-8-to-8": (ALL, f"{HANDOFF} -t 8 -p consumers=8"),
    "threads-8-to-8-work": (ALL, f"{HANDOFF} -t 8 -p consumers=8 -p consumerTokens=256"),
    "threads-1-to-1": (ALL, f"{HANDOFF} -t 1 -p consumers=1"),
}


def java(*arguments, timeout=180):
    return subprocess.run(["java", *arguments], capture_output=True, text=True, timeout=timeout)


def read(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None


def counters():
    """Totals since boot. Differences show what the machine did during one run."""
    stat = read("/proc/stat").splitlines()
    ticks = [int(n) for n in stat[0].split()[1:9]]  # user nice system idle iowait irq softirq steal
    switches = next(int(line.split()[1]) for line in stat if line.startswith("ctxt"))
    return ticks, switches, time.monotonic()


def telemetry(before):
    (old, old_switches, start), (new, switches, end) = before, counters()
    spent = [b - a for a, b in zip(old, new)]
    total = sum(spent) or 1
    clock = [float(line.split(":")[1]) for line in read("/proc/cpuinfo").splitlines() if line.startswith("cpu MHz")]
    free = next(int(line.split()[1]) for line in read("/proc/meminfo").splitlines() if line.startswith("MemAvailable"))
    return {
        "seconds": round(end - start, 2),
        "cpuBusyPercent": round(100 * (total - spent[3] - spent[4]) / total, 2),
        "cpuStolenPercent": round(100 * spent[7] / total, 3),
        "cpuWaitingForDiskPercent": round(100 * spent[4] / total, 3),
        "contextSwitchesPerSecond": round((switches - old_switches) / (end - start)),
        "meanMegahertz": round(sum(clock) / len(clock)) if clock else None,
        "freeMemoryMegabytes": free // 1024,
        "load": read("/proc/loadavg").split()[0],
    }


def reference():
    """Milliseconds for a fixed calculation. A change between rounds means that the machine changed speed."""
    def once():
        start = time.perf_counter()
        sum(n * n for n in range(1_000_000))
        return (time.perf_counter() - start) * 1000
    return round(min(once() for _ in range(5)), 2)


def measure(case, queue, times, out):
    result = out / "last.json"
    run = java("-cp", CLASSPATH, "org.openjdk.jmh.Main", *CASES[case][1].split(), "-p", f"variant={queue}",
               "-f", "1", *times, "-foe", "true", "-prof", "gc",
               "-prof", "io.github.suppierk.concurrent.baseline.BaselineProfiler", "-rf", "json", "-rff", str(result))
    if run.returncode:
        raise RuntimeError(run.stdout[-3000:] + run.stderr[-1000:])
    data = json.loads(result.read_text())[0]
    extra = data["secondaryMetrics"]
    jobs = int(data["params"].get("batch", 1))
    return {
        "jobsPerSecond": extra["wall.completed"]["score"],
        "cpuNanosPerJob": extra["wall.cpuPerJob"]["score"],
        "bytesPerJob": extra["gc.alloc.rate.norm"]["score"] / jobs,
        "p50Micros": data["primaryMetric"]["scorePercentiles"]["50.0"],
        "p99Micros": data["primaryMetric"]["scorePercentiles"]["99.0"],
        "jobsPerSecondByIteration": [round(n) for n in extra["wall.completed"]["rawData"][0]],
        "collections": extra["gc.count"]["score"],
        "collectionMillis": extra.get("gc.time", {}).get("score", 0),
    }


def google(name):
    """Google's description of this machine, without its project number."""
    request = urllib.request.Request(f"http://169.254.169.254/computeMetadata/v1/instance/{name}", headers={"Metadata-Flavor": "Google"})
    try:
        with urllib.request.urlopen(request, timeout=2) as answer:
            return answer.read().decode().rsplit("/", 1)[-1]
    except OSError:
        return None


def environment():
    def output(*command):
        run = subprocess.run(command, capture_output=True, text=True)
        return (run.stdout + run.stderr).splitlines()

    return {
        "started": time.strftime("%FT%TZ", time.gmtime()),
        "google": {name: google(name) for name in ("machine-type", "zone", "image", "cpu-platform", "scheduling/preemptible")},
        "system": platform.platform(),
        "release": read("/etc/os-release").splitlines()[0],
        "cpus": os.cpu_count(),
        "lscpu": output("lscpu"),
        "caches": output("lscpu", "-C"),
        "memory": read("/proc/meminfo").splitlines()[0],
        "clocksource": read("/sys/devices/system/clocksource/clocksource0/current_clocksource"),
        "governor": read("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        "hugePages": read("/sys/kernel/mm/transparent_hugepage/enabled"),
        "java": java("-version").stderr.splitlines(),
        "javaDefaults": output("java", "-XX:+PrintCommandLineFlags", "-version")[0],
        "libraries": sorted(jar.name for jar in (HERE / "lib").iterdir()),
        "cases": {case: arguments for case, (_, arguments) in CASES.items()},
    }


def main():
    rounds, quick = int(sys.argv[1]), "--quick" in sys.argv
    times = "-wi 2 -w 200ms -i 2 -r 200ms" if quick else "-wi 5 -w 1s -i 5 -r 1s"
    out = HERE / ("quick" if quick else "results")
    out.mkdir()  # Fails rather than mixing two runs.
    (out / "environment.json").write_text(json.dumps(environment() | {"times": times, "rounds": rounds}, indent=1))
    memory = java("-Xmx1g", "-Djol.magicFieldOffset=true", "-Djdk.attach.allowAttachSelf=true", "-XX:+EnableDynamicAgentLoading",
                  "-cp", CLASSPATH, "io.github.suppierk.concurrent.baseline.QueueGraph", *ALL)
    (out / "memory.csv").write_text("\n".join(l for l in memory.stdout.splitlines() if l.startswith("D5.")) + "\n")
    order = random.Random(1)
    failures = 0
    with open(out / "runs.jsonl", "a") as log:
        for number in range(rounds):
            plan = [(case, queue) for case, (queues, _) in CASES.items() for queue in queues]
            order.shuffle(plan)
            speed = reference()
            for case, queue in plan:
                row = {"round": number, "case": case, "queue": queue, "referenceMillis": speed}
                before = counters()
                try:
                    row |= measure(case, queue, times.split(), out)
                except (RuntimeError, subprocess.TimeoutExpired) as failure:
                    # Keep going, so that one bad run does not cost all the others.
                    failures += 1
                    print(f"FAILED round {number + 1} {case} {queue}: {failure}", flush=True)
                    if quick or failures > 5:
                        raise SystemExit("Too many failures")
                    continue
                row["machine"] = telemetry(before)
                log.write(json.dumps(row) + "\n")
                log.flush()
            print(time.strftime("%T"), "round", number + 1, "of", rounds, flush=True)
    (out / "last.json").unlink(missing_ok=True)
    print("done,", failures, "failures")


main()
