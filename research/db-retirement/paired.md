Round medians, p95 and throughput are summarized by their median over seven rounds. Changes are median paired percentages versus base. The final row shows process peak RSS in MiB and counts rounds with higher memory use.

| Workload | Provider | Median ms | p95 ms | ops/s | Median Δ % | p95 Δ % | ops/s Δ % | Slower rounds |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| open | base | 0.137 | 0.179 | 6934.257 | +0.0 | +0.0 | +0.0 | 0 |
| open | fork | 0.142 | 0.238 | 6200.219 | +5.5 | +19.1 | -7.9 | 5 |
| open | up | 0.104 | 0.159 | 8823.116 | -25.1 | -19.9 | +28.6 | 0 |
| prepared | base | 0.817 | 1.132 | 1178.565 | +0.0 | +0.0 | +0.0 | 0 |
| prepared | fork | 0.929 | 1.471 | 935.731 | +2.2 | +30.0 | -10.2 | 6 |
| prepared | up | 0.848 | 1.176 | 1125.245 | +4.7 | +11.9 | -4.7 | 6 |
| rows-10 | base | 0.889 | 1.184 | 1098.577 | +0.0 | +0.0 | +0.0 | 0 |
| rows-10 | fork | 1.108 | 1.331 | 885.607 | +19.2 | +4.8 | -17.3 | 5 |
| rows-10 | up | 0.910 | 1.129 | 1050.203 | +5.1 | +10.4 | -6.3 | 5 |
| rows-10000 | base | 27.964 | 32.576 | 34.444 | +0.0 | +0.0 | +0.0 | 0 |
| rows-10000 | fork | 29.561 | 35.992 | 33.378 | +0.2 | +1.3 | -1.2 | 4 |
| rows-10000 | up | 28.343 | 30.288 | 35.414 | -2.7 | -9.0 | +4.9 | 2 |
| early | base | 8.642 | 10.281 | 111.845 | +0.0 | +0.0 | +0.0 | 0 |
| early | fork | 8.789 | 11.010 | 103.838 | +0.4 | +9.4 | -6.3 | 5 |
| early | up | 6.360 | 7.198 | 155.698 | -28.7 | -31.5 | +41.8 | 0 |
| batch | base | 8.914 | 10.235 | 111.452 | +0.0 | +0.0 | +0.0 | 0 |
| batch | fork | 11.456 | 14.462 | 82.338 | +2.1 | -4.7 | +2.7 | 5 |
| batch | up | 8.625 | 9.824 | 114.547 | -6.7 | -3.5 | +8.0 | 2 |
| parallel | base | 22.338 | 32.174 | 44.357 | +0.0 | +0.0 | +0.0 | 0 |
| parallel | fork | 24.404 | 32.359 | 42.019 | +17.6 | +0.6 | -7.9 | 4 |
| parallel | up | 21.220 | 31.525 | 46.211 | +8.7 | +11.4 | -1.7 | 5 |
| peak RSS MiB | base | 391.582 | — | — | +0.0 | — | — | 0 |
| peak RSS MiB | fork | 391.793 | — | — | +0.2 | — | — | 5 |
| peak RSS MiB | up | 390.285 | — | — | -0.3 | — | — | 1 |
