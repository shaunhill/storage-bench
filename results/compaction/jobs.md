Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1607 · x86_64 · Intel(R) Xeon(R) Processor @ 2.10GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

Source: 20000 rows, then 20 versions of 900 updates, 100 inserts and 50 deletes. The job processes one version per step, crashes after half, resumes from its cursor.

| Backend | Source | Steps | Change rows/step | Changes read ms | State lookup ms | Checkpoint ms | Step ms median | p95 | Reopen ms | Cursor read ms | Resumed at | Correct |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| paimon-parquet | paimon-parquet | 21 | 1952 | 280.9 | 701.2 | 1465.2 | 2497.2 | 3126.4 | 124.8 | 653.8 | 10 | pass |
| paimon-parquet-cached | paimon-parquet-cached | 21 | 1952 | 185.8 | 282.4 | 1053.4 | 1515.4 | 1706.3 | 148.1 | 550.5 | 10 | pass |
| paimon-parquet-inline | paimon-parquet-inline | 36 | 1139 | 239.8 | 285.2 | 2764.1 | 2997.3 | 7821.5 | 130.5 | 399.2 | 18 | pass |
| paimon-parquet-inline-cached | paimon-parquet-inline-cached | 36 | 1139 | 141.7 | 143.0 | 1299.9 | 1588.5 | 2579.8 | 151.3 | 531.6 | 18 | pass |
| paimon-parquet-every10 | paimon-parquet-every10 | 23 | 1783 | 251.3 | 416.1 | 1563.2 | 2195.5 | 6529.0 | 133.3 | 275.9 | 11 | pass |
| paimon-parquet-every10-cached | paimon-parquet-every10-cached | 23 | 1783 | 144.9 | 261.9 | 1095.0 | 1508.3 | 3050.3 | 163.1 | 365.8 | 11 | pass |
| paimon-vortex | paimon-vortex | 21 | 1952 | 254.5 | 671.8 | 1644.2 | 2568.6 | 3238.5 | 129.5 | 443.1 | 10 | pass |
| paimon-vortex-cached | paimon-vortex-cached | 21 | 1952 | 207.6 | 490.1 | 1228.2 | 1918.9 | 2211.4 | 158.6 | 598.9 | 10 | pass |
| paimon-vortex-inline | paimon-vortex-inline | 35 | 1171 | 250.4 | 284.9 | 2818.3 | 3064.8 | 7969.9 | 141.4 | 292.1 | 17 | pass |
| paimon-vortex-inline-cached | paimon-vortex-inline-cached | 35 | 1171 | 162.1 | 146.8 | 1456.7 | 1759.1 | 2930.7 | 157.1 | 505.3 | 17 | pass |
| paimon-vortex-every10 | paimon-vortex-every10 | 23 | 1783 | 253.2 | 375.4 | 1676.1 | 2282.2 | 6790.8 | 138.9 | 231.0 | 11 | pass |
| paimon-vortex-every10-cached | paimon-vortex-every10-cached | 23 | 1783 | 170.5 | 282.6 | 1213.1 | 1705.1 | 3699.4 | 161.1 | 372.6 | 11 | pass |

