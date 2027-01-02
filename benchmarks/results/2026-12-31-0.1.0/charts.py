"""Draw the charts in the folder named charts from runs.jsonl and memory.csv. Needs matplotlib. Usage: charts.py"""
import json
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("svg")
import matplotlib.pyplot as plt

HERE = Path(__file__).parent
QUEUES = {"event-ring": "RingBlockingQueue", "lbq": "LinkedBlockingQueue", "ltq": "LinkedTransferQueue",
          "abq": "ArrayBlockingQueue", "jetty": "Jetty BlockingArrayQueue"}
POOL = [queue for queue in QUEUES if queue != "abq"]  # The pool needs an unbounded queue.
CASES = [
    ("pool-single", "Pool, single jobs", POOL),
    ("pool-work", "Pool, single jobs with work", POOL),
    ("pool-burst", "Pool, bursts of 50 jobs", POOL),
    ("threads-8-to-8", "8 producers, 8 consumers", QUEUES),
    ("threads-8-to-8-work", "8 producers, 8 consumers, work", QUEUES),
    ("threads-1-to-1", "1 producer, 1 consumer", QUEUES),
]
MEASURES = {
    # The last interval of a thread pool case also contains the shutdown, so take the middle one of five.
    "throughput": ("Millions of jobs per second, higher is better", lambda r: median(r["jobsPerSecondByIteration"]) / 1e6),
    "latency": ("99th percentile latency in microseconds, lower is better", lambda r: r["p99Micros"]),
    "cpu": ("Processor time per job in microseconds, lower is better", lambda r: r["cpuNanosPerJob"] / 1000),
    "allocation": ("Bytes allocated per job, lower is better", lambda r: r["bytesPerJob"]),
}
THEMES = {
    "light": {"surface": "#ffffff", "text": "#191919", "muted": "#666666", "grid": "#e6e6e6", "ring": "#257de0", "other": "#b4b4b4"},
    "dark": {"surface": "#191919", "text": "#efefef", "muted": "#9c9c9c", "grid": "#333333", "ring": "#338ced", "other": "#6e6e6e"},
}


def number(value):
    return f"{value:.0f}" if value >= 100 else f"{value:.1f}" if value >= 10 else f"{value:.2f}"


def prepare(axes, title, queues, values, labelled, colors):
    """Style one panel and print each queue's value in a column on the right."""
    axes.set_title(title, loc="left", fontsize=10, fontweight="bold", color=colors["text"])
    axes.set_yticks(range(len(queues)), [QUEUES[queue] for queue in queues] if labelled else [])
    axes.set_ylim(len(queues) - 0.4, -0.6)
    axes.xaxis.set_major_locator(plt.MaxNLocator(4))
    axes.tick_params(length=0, labelsize=9, labelcolor=colors["muted"])
    axes.tick_params(axis="y", labelcolor=colors["text"])
    axes.grid(axis="x", color=colors["grid"], linewidth=0.8)
    axes.set_axisbelow(True)
    axes.set_facecolor(colors["surface"])
    axes.spines[:].set_visible(False)
    for row, (queue, value) in enumerate(zip(queues, values)):
        weight = "bold" if queue == "event-ring" else "normal"
        if labelled:
            axes.get_yticklabels()[row].set_fontweight(weight)
        axes.annotate(value, (1.02, row), xycoords=("axes fraction", "data"), va="center", fontsize=9, fontweight=weight, color=colors["text"])


def save(figure, name, theme, title, note):
    colors = THEMES[theme]
    figure.suptitle(title, x=0.01, ha="left", fontsize=13, fontweight="bold", color=colors["text"])
    figure.get_layout_engine().set(h_pad=0.08, w_pad=0.08)
    figure.supxlabel(note, x=0.01, ha="left", fontsize=9, color=colors["muted"])
    figure.savefig(HERE / "charts" / f"{name}-{theme}.svg", facecolor=colors["surface"], metadata={"Date": None})
    plt.close(figure)


def draw_boxes(rows, name, theme):
    title, measure = MEASURES[name]
    colors = THEMES[theme]
    figure, grid = plt.subplots(2, 3, figsize=(11, 5.2), layout="constrained", height_ratios=[4, 5])
    for index, (axes, (case, label, queues)) in enumerate(zip(grid.flat, CASES)):
        queues = list(queues)
        data = [[measure(r) for r in rows if (r["case"], r["queue"]) == (case, queue)] for queue in queues]
        line = {"color": colors["text"], "linewidth": 1}
        boxes = axes.boxplot(data, positions=range(len(queues)), orientation="horizontal", whis=(0, 100), widths=0.5,
                             patch_artist=True, manage_ticks=False, whiskerprops=line, capprops=line,
                             medianprops=line | {"linewidth": 1.5}, boxprops={"linewidth": 0})
        for queue, box in zip(queues, boxes["boxes"]):
            box.set_facecolor(colors["ring" if queue == "event-ring" else "other"])
        axes.set_xlim(left=0)
        prepare(axes, label, queues, [number(median(d)) for d in data], index % 3 == 0, colors)
    save(figure, name, theme, title, "Box: middle half of 20 rounds. Line and number: median. Whiskers: lowest and highest round. "
                                     "Every panel has its own scale.")


def draw_retained(theme):
    colors = THEMES[theme]
    graph, idle = {}, {}
    for line in (HERE / "memory.csv").read_text().splitlines():
        kind, queue, *sizes = line.split(",")
        if kind == "D5.graph":
            graph[queue, int(sizes[0])] = int(sizes[1]), int(sizes[2])
        else:
            idle[queue] = int(sizes[0])
    queues = list(QUEUES)
    panels = {
        "New and empty": [graph[queue, 0][0] for queue in queues],
        "Holding 16,000 elements": [graph[queue, 16000][0] for queue in queues],
        "After removing them": [graph[queue, 16000][1] for queue in queues],
        "After a 6-second wait": [idle[queue] for queue in queues],
    }
    largest = max(size for sizes in panels.values() for size in sizes) / 1000
    figure, grid = plt.subplots(1, 4, figsize=(11, 2.9), layout="constrained")
    for index, (axes, (label, sizes)) in enumerate(zip(grid, panels.items())):
        sizes = [size / 1000 for size in sizes]
        axes.barh(range(len(queues)), sizes, height=0.5, color=[colors["ring" if queue == "event-ring" else "other"] for queue in queues])
        axes.set_xlim(0, largest * 1.05)  # One scale for all panels.
        prepare(axes, label, queues, [number(size) for size in sizes], index == 0, colors)
    save(figure, "retained", theme, "Memory held by one queue in kilobytes, lower is better",
         "All panels have the same scale. Measured once per queue, without the elements themselves. The capacity of ArrayBlockingQueue is fixed at 32,768.")


def main():
    plt.rcParams["svg.hashsalt"] = "charts"  # Drawing the same data again gives the same file.
    rows = [json.loads(line) for line in (HERE / "runs.jsonl").read_text().splitlines()]
    (HERE / "charts").mkdir(exist_ok=True)
    for theme in THEMES:
        for name in MEASURES:
            draw_boxes(rows, name, theme)
        draw_retained(theme)


main()
