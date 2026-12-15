Median of seven round summaries. Each change is the median paired percentage versus the fixed fork. Slower counts rounds with higher median latency. Allocation estimates include the sampling harness. MiB/s uses payload bytes.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower | Scheme B/op | MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| fresh | fork | 9.187 | 14.492 | 103.700 | +0.0 | +0.0 | +0.0 | 0 | 206548 | — |
| fresh | up | 9.469 | 16.084 | 101.064 | -3.6 | +13.0 | +2.1 | 3 | 191052 | — |
| reuse | fork | 14.133 | 25.434 | 64.246 | +0.0 | +0.0 | +0.0 | 0 | 205192 | — |
| reuse | up | 15.193 | 23.056 | 63.063 | +1.8 | -9.1 | +5.6 | 4 | 191408 | — |
| multi | fork | 2.597 | 4.490 | 362.975 | +0.0 | +0.0 | +0.0 | 0 | 52212 | — |
| multi | up | 3.856 | 5.505 | 259.181 | +31.9 | +37.8 | -26.3 | 6 | 51938 | — |
| read | fork | 1.453 | 2.158 | 620.426 | +0.0 | +0.0 | +0.0 | 0 | 468527 | — |
| read | up | 1.436 | 2.102 | 651.455 | +10.1 | +11.2 | -8.8 | 4 | 461382 | — |
| parallel | fork | 26.170 | 70.708 | 33.279 | +0.0 | +0.0 | +0.0 | 0 | 9421855 | — |
| parallel | up | 24.876 | 61.148 | 36.299 | -4.2 | +4.0 | +3.4 | 3 | 9233111 | — |

| Provider | Median peak RSS MiB | Paired change % |
| --- | ---: | ---: |
| fork | 386.4 | +0.0 |
| up | 386.7 | +0.3 |
