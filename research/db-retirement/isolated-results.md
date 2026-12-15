# Isolated JDBC reports

## paired / batch

Median of seven round summaries. Each change is the median paired percentage versus the published DB fork. Slower counts rounds with higher median latency. Allocation estimates include the sampling harness. MiB/s uses payload bytes.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower | Scheme B/op | MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| batch | fork | 12.345 | 17.167 | 77.353 | +0.0 | +0.0 | +0.0 | 0 | 207623 | — |
| batch | up | 12.759 | 16.627 | 76.611 | +1.5 | +8.4 | -4.3 | 5 | 192157 | — |
| batch-engine | fork | 12.686 | 14.991 | 78.690 | +0.0 | +0.0 | +0.0 | 0 | — | — |
| batch-engine | up | 12.413 | 16.024 | 79.652 | -1.4 | +6.9 | -1.2 | 3 | — | — |

| Provider | Median peak RSS MiB | Paired change % |
| --- | ---: | ---: |
| fork | 367.2 | +0.0 |
| up | 369.0 | +0.2 |

## paired / multi

Median of seven round summaries. Each change is the median paired percentage versus the published DB fork. Slower counts rounds with higher median latency. Allocation estimates include the sampling harness. MiB/s uses payload bytes.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower | Scheme B/op | MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| multi | fork | 2.531 | 4.571 | 342.654 | +0.0 | +0.0 | +0.0 | 0 | 52207 | — |
| multi | up | 2.507 | 3.638 | 385.107 | +0.0 | -9.8 | -0.1 | 4 | 51935 | — |
| multi-engine | fork | 2.417 | 3.407 | 378.820 | +0.0 | +0.0 | +0.0 | 0 | — | — |
| multi-engine | up | 2.254 | 3.306 | 402.510 | -0.5 | -3.0 | +2.3 | 3 | — | — |

| Provider | Median peak RSS MiB | Paired change % |
| --- | ---: | ---: |
| fork | 364.9 | +0.0 |
| up | 366.1 | +0.4 |

## paired / read

Median of seven round summaries. Each change is the median paired percentage versus the published DB fork. Slower counts rounds with higher median latency. Allocation estimates include the sampling harness. MiB/s uses payload bytes.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower | Scheme B/op | MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| read | fork | 1.184 | 1.809 | 773.902 | +0.0 | +0.0 | +0.0 | 0 | 67696 | — |
| read | up | 1.094 | 1.623 | 829.502 | -7.9 | -10.3 | +10.8 | 1 | 64171 | — |
| read-engine | fork | 0.899 | 1.235 | 1063.323 | +0.0 | +0.0 | +0.0 | 0 | — | — |
| read-engine | up | 0.990 | 1.297 | 963.967 | +10.4 | +7.9 | -8.7 | 4 | — | — |

| Provider | Median peak RSS MiB | Paired change % |
| --- | ---: | ---: |
| fork | 361.8 | +0.0 |
| up | 362.2 | +0.2 |

## paired / prepared

Median of seven round summaries. Each change is the median paired percentage versus the published DB fork. Slower counts rounds with higher median latency. Allocation estimates include the sampling harness. MiB/s uses payload bytes.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower | Scheme B/op | MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| prepared | fork | 0.954 | 1.387 | 974.765 | +0.0 | +0.0 | +0.0 | 0 | 34968 | — |
| prepared | up | 0.969 | 1.414 | 979.194 | -2.2 | -11.5 | +2.9 | 3 | 31843 | — |
| prepared-engine | fork | 0.773 | 1.070 | 1208.855 | +0.0 | +0.0 | +0.0 | 0 | — | — |
| prepared-engine | up | 0.789 | 1.007 | 1213.753 | +0.9 | +5.2 | -0.3 | 4 | — | — |

| Provider | Median peak RSS MiB | Paired change % |
| --- | ---: | ---: |
| fork | 361.0 | +0.0 |
| up | 361.8 | +0.3 |

## reversed / batch

Median of seven round summaries. Each change is the median paired percentage versus the published DB fork. Slower counts rounds with higher median latency. Allocation estimates include the sampling harness. MiB/s uses payload bytes.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower | Scheme B/op | MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| batch | fork | 12.802 | 24.554 | 71.860 | +0.0 | +0.0 | +0.0 | 0 | 207623 | — |
| batch | up | 11.807 | 22.004 | 72.016 | +2.8 | -5.5 | -4.3 | 5 | 192157 | — |
| batch-engine | fork | 12.565 | 20.596 | 76.753 | +0.0 | +0.0 | +0.0 | 0 | — | — |
| batch-engine | up | 14.277 | 24.673 | 64.073 | -4.6 | +2.4 | -5.6 | 3 | — | — |

| Provider | Median peak RSS MiB | Paired change % |
| --- | ---: | ---: |
| fork | 367.6 | +0.0 |
| up | 367.6 | -0.0 |

## reversed / multi

Median of seven round summaries. Each change is the median paired percentage versus the published DB fork. Slower counts rounds with higher median latency. Allocation estimates include the sampling harness. MiB/s uses payload bytes.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower | Scheme B/op | MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| multi | fork | 3.261 | 5.564 | 294.066 | +0.0 | +0.0 | +0.0 | 0 | 52207 | — |
| multi | up | 2.921 | 4.913 | 301.489 | -18.3 | -16.7 | +26.0 | 2 | 51935 | — |
| multi-engine | fork | 2.286 | 3.145 | 417.448 | +0.0 | +0.0 | +0.0 | 0 | — | — |
| multi-engine | up | 2.722 | 4.993 | 335.466 | +9.3 | +41.7 | -18.1 | 6 | — | — |

| Provider | Median peak RSS MiB | Paired change % |
| --- | ---: | ---: |
| fork | 364.5 | +0.0 |
| up | 366.0 | +0.4 |

## reversed / read

Median of seven round summaries. Each change is the median paired percentage versus the published DB fork. Slower counts rounds with higher median latency. Allocation estimates include the sampling harness. MiB/s uses payload bytes.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower | Scheme B/op | MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| read | fork | 1.173 | 1.789 | 765.524 | +0.0 | +0.0 | +0.0 | 0 | 67696 | — |
| read | up | 1.019 | 1.489 | 886.608 | -8.7 | -7.3 | +7.2 | 2 | 64173 | — |
| read-engine | fork | 0.845 | 1.219 | 1122.719 | +0.0 | +0.0 | +0.0 | 0 | — | — |
| read-engine | up | 0.872 | 1.155 | 1072.289 | -3.3 | -15.7 | +6.3 | 2 | — | — |

| Provider | Median peak RSS MiB | Paired change % |
| --- | ---: | ---: |
| fork | 362.0 | +0.0 |
| up | 361.9 | +0.1 |

## reversed / prepared

Median of seven round summaries. Each change is the median paired percentage versus the published DB fork. Slower counts rounds with higher median latency. Allocation estimates include the sampling harness. MiB/s uses payload bytes.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower | Scheme B/op | MiB/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| prepared | fork | 0.914 | 1.385 | 1009.012 | +0.0 | +0.0 | +0.0 | 0 | 34968 | — |
| prepared | up | 0.909 | 1.428 | 1014.161 | +2.6 | +5.0 | -3.6 | 4 | 31843 | — |
| prepared-engine | fork | 0.766 | 0.980 | 1261.307 | +0.0 | +0.0 | +0.0 | 0 | — | — |
| prepared-engine | up | 0.786 | 1.022 | 1242.853 | +1.2 | +7.6 | +0.4 | 4 | — | — |

| Provider | Median peak RSS MiB | Paired change % |
| --- | ---: | ---: |
| fork | 361.4 | +0.0 |
| up | 361.8 | +0.2 |
