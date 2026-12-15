Median of seven round summaries. Each change is the median paired percentage versus the published driver. Slower counts rounds with higher median latency. Allocation estimates include the sampling harness. MiB/s uses payload bytes.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower | Scheme B/op | MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| parquet | base | 3.108 | 4.949 | 314.693 | +0.0 | +0.0 | +0.0 | 0 | 117829 | 15.9 |
| parquet | fork | 3.117 | 5.467 | 301.038 | -6.7 | +3.6 | +8.9 | 2 | 117829 | 15.2 |
| parquet | prototype | 3.366 | 5.151 | 281.377 | +0.2 | -6.1 | -8.1 | 4 | 113829 | 14.2 |
| arrow | base | 1.333 | 2.158 | 684.500 | +0.0 | +0.0 | +0.0 | 0 | 93086 | 26.4 |
| arrow | fork | 2.411 | 3.256 | 410.794 | +56.0 | +27.0 | -28.9 | 5 | 93086 | 15.9 |
| arrow | prototype | 1.460 | 2.234 | 647.106 | -1.8 | -1.0 | +0.4 | 3 | 89086 | 25.0 |
| insert-1000 | base | 0.777 | 1.630 | 1080.509 | +0.0 | +0.0 | +0.0 | 0 | 13118 | 8.2 |
| insert-1000 | fork | 1.707 | 2.381 | 579.170 | +103.0 | +5.6 | -37.7 | 4 | 13118 | 4.4 |
| insert-1000 | prototype | 0.790 | 1.086 | 1220.128 | +2.0 | -0.2 | +2.4 | 4 | 13358 | 9.3 |

| Provider | Median peak RSS MiB | Paired change % |
| --- | ---: | ---: |
| base | 372.1 | +0.0 |
| fork | 372.6 | +0.1 |
| prototype | 374.9 | +0.8 |
