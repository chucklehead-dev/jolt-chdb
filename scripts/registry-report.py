"""Summarize paired chDB runs. Ratios retain the pairing within each round."""
from math import ceil
from pathlib import Path
from statistics import median, mean
import sys

root = Path(sys.argv[1])
data = {}
for i in range(1, 8):
    for provider in sys.argv[2:]:
        path = root / f"{i}-{provider}.log"
        metrics = {}
        for line in path.read_text().splitlines():
            if not line.startswith("SAMPLE "):
                continue
            _, label, ns = line.split(" ", 2)
            times = sorted(int(x) / 1e6 for x in ns.strip("[]").split())
            metrics[label] = [median(times), times[ceil(.95 * len(times)) - 1], 1000 / mean(times)]
        metrics["peak RSS MiB"] = [int(Path(str(path)+".rss").read_text().split()[1]) / 1024]
        data[i, provider] = metrics

def series(p, key, j):
    return [data[i,p][key][j] for i in range(1,8)]

base = sys.argv[2]
print("Round medians, p95 and throughput are summarized by their median over seven rounds. "
      "Changes are median paired percentages versus base. The final row shows process peak RSS "
      "in MiB and counts rounds with higher memory use.\n")
print("| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower rounds |")
print("|---|---|---:|---:|---:|---:|---:|---:|---:|")
for name, values in data[1,base].items():
    for p in sys.argv[2:]:
        samples = [series(p,name,j) for j in range(len(values))]
        ratios = [[100*(x/y-1) for x,y in zip(xs,series(base,name,j))]
                  for j,xs in enumerate(samples)]
        def cells(columns, fmt):
            return [format(median(s), fmt) for s in columns] + ["—"]*(3-len(columns))
        print("| " + " | ".join([name,p] + cells(samples,".3f") + cells(ratios,"+.1f")
                                + [str(sum(d>0 for d in ratios[0]))]) + " |")
