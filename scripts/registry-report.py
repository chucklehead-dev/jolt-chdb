"""Report seven matched rounds. Keep within-round ratios before summarizing."""
from math import ceil
from pathlib import Path
from statistics import median, mean
import sys

root = Path(sys.argv[1])
base, *others = sys.argv[2:]
data = {}
rss = {}
for i in range(1, 8):
    for provider in [base, *others]:
        path = root / f"{i}-{provider}.log"
        metrics, allocations, sizes = {}, {}, {}
        for line in path.read_text().splitlines():
            if line.startswith(("ALLOC ", "BYTES ")):
                kind, label, value = line.split()
                (sizes if kind == "BYTES" else allocations)[label] = int(value)
            if line.startswith("SAMPLE "):
                _, label, ns = line.split(" ", 2)
                times = sorted(int(x) / 1e6 for x in ns.strip("[]").split())
                ops = 1000 / mean(times)
                metrics[label] = (median(times), times[ceil(.95*len(times))-1], ops,
                                  allocations.get(label), sizes.get(label, 0)*ops/1048576)
        if not metrics or metrics.keys() != data.get((1, base), metrics).keys():
            raise ValueError(f"Missing workload in {path}")
        rss[i, provider] = int(Path(str(path)+".rss").read_text().split()[1])/1024
        data[i, provider] = metrics


def series(p, key, j):
    return [data[i, p][key][j] for i in range(1, 8)]


def change(xs, ys):
    return median(100*(x/y-1) for x, y in zip(xs, ys))


def row(*values):
    print("| " + " | ".join(map(str, values)) + " |")


print("Median of seven round summaries. Each change is the median paired percentage "
      "versus the published driver. Slower counts rounds with higher median latency. "
      "Allocation estimates include the sampling harness. MiB/s uses payload bytes.\n")
row("Workload", "Provider", "Median ms", "p95 ms", "ops/s", "Median Δ %", "p95 Δ %",
    "ops/s Δ %", "Slower", "Scheme B/op", "MiB/s")
row("---", "---", *(["---:"]*9))
for name in data[1, base]:
    for p in [base, *others]:
        ts, tails, ops, alloc, rate = [series(p, name, j) for j in range(5)]
        ratios = [change(vs, series(base, name, j)) for j, vs in enumerate([ts, tails, ops])]
        row(name, p, *(f"{median(v):.3f}" for v in [ts, tails, ops]),
            *(f"{d:+.1f}" for d in ratios),
            sum(x > y for x, y in zip(ts, series(base, name, 0))),
            median(alloc) if all(alloc) else "—", f"{median(rate):.1f}" if any(rate) else "—")
print()
row("Provider", "Median peak RSS MiB", "Paired change %")
row("---", "---:", "---:")
for p in [base, *others]:
    mem = [rss[i, p] for i in range(1, 8)]
    row(p, f"{median(mem):.1f}", f"{change(mem, [rss[i, base] for i in range(1, 8)]):+.1f}")
