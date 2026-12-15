Round medians, p95 and throughput are summarized by their median over seven rounds. Changes are median paired percentages versus base. The final row shows process peak RSS in MiB and counts rounds with higher memory use.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower rounds |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| parquet | base | 2.664 | 3.814 | 309.637 | +0.0 | +0.0 | +0.0 | 0 |
| parquet | fork | 2.969 | 4.232 | 316.228 | +0.9 | -3.7 | +0.5 | 4 |
| parquet | prototype | 2.636 | 3.557 | 259.350 | -1.8 | -7.2 | -28.0 | 2 |
| arrow | base | 2.198 | 3.327 | 445.601 | +0.0 | +0.0 | +0.0 | 0 |
| arrow | fork | 2.346 | 3.148 | 411.082 | +22.1 | +2.8 | -15.1 | 5 |
| arrow | prototype | 1.201 | 1.916 | 770.199 | -15.3 | -19.4 | +16.9 | 0 |
| insert-1000 | base | 1.406 | 2.133 | 747.376 | +0.0 | +0.0 | +0.0 | 0 |
| insert-1000 | fork | 0.742 | 1.272 | 1218.729 | -32.5 | +26.8 | +2.3 | 2 |
| insert-1000 | prototype | 0.675 | 0.883 | 1430.725 | -9.1 | +5.2 | +5.8 | 2 |
| peak RSS MiB | base | 373.027 | — | — | +0.0 | — | — | 0 |
| peak RSS MiB | fork | 372.871 | — | — | -0.1 | — | — | 2 |
| peak RSS MiB | prototype | 431.230 | — | — | +15.6 | — | — | 7 |
