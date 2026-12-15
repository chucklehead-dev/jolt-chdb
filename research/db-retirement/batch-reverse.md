Median of seven round summaries. Each change is the median paired percentage versus the fixed fork. Slower counts rounds with higher median latency. Allocation estimates include the sampling harness. MiB/s uses payload bytes.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower | Scheme B/op | MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| parallel | fork | 26.744 | 36.324 | 40.291 | +0.0 | +0.0 | +0.0 | 0 | 9434747 | — |
| parallel | up | 20.197 | 40.597 | 41.247 | -17.6 | +8.6 | -0.0 | 3 | 9246339 | — |
| read | fork | 2.095 | 4.178 | 350.468 | +0.0 | +0.0 | +0.0 | 0 | 468525 | — |
| read | up | 1.708 | 2.903 | 452.336 | -8.0 | -0.1 | +29.1 | 2 | 461358 | — |
| multi | fork | 2.147 | 3.945 | 410.650 | +0.0 | +0.0 | +0.0 | 0 | 52210 | — |
| multi | up | 1.984 | 2.974 | 467.492 | -15.8 | -7.3 | +15.8 | 3 | 51938 | — |
| reuse | fork | 9.671 | 22.350 | 80.771 | +0.0 | +0.0 | +0.0 | 0 | 205193 | — |
| reuse | up | 10.392 | 21.727 | 78.551 | -5.8 | -3.4 | -1.4 | 3 | 189758 | — |
| fresh | fork | 15.684 | 24.489 | 62.084 | +0.0 | +0.0 | +0.0 | 0 | 206546 | — |
| fresh | up | 13.809 | 22.168 | 68.842 | -2.9 | +2.1 | -0.1 | 2 | 191016 | — |

| Provider | Median peak RSS MiB | Paired change % |
| --- | ---: | ---: |
| fork | 386.1 | +0.0 |
| up | 386.9 | +0.2 |
