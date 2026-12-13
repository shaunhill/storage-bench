Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1607 · x86_64 · Intel(R) Xeon(R) Processor @ 2.10GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

Each epoch upserts 1800 existing keys and inserts 200 new ones, then checkpoints.

| Backend | Epochs | Write ms median | p95 | max | PUTs/epoch | GETs/epoch | Objects before → after | MB after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| paimon-parquet-every10 | 50 | 2109.1 | 10924.9 | 15185.0 | 40.7 | 178.2 | 61 → 1161 | 11.8 |
| paimon-parquet-every10-cached | 50 | 1203.7 | 3725.4 | 4114.9 | 40.7 | 27.3 | 61 → 1161 | 11.8 |
| paimon-vortex-every10 | 50 | 2202.7 | 10364.2 | 14097.0 | 40.7 | 160.4 | 61 → 1161 | 26.4 |
| paimon-vortex-every10-cached | 50 | 1303.3 | 3998.7 | 4360.3 | 40.7 | 27.0 | 61 → 1161 | 26.4 |

| Backend | Op | Cold total ms before | after | Slowdown |
| --- | --- | --- | --- | --- |
| paimon-parquet-every10 | lookup:100 | 379.7 | 791.3 | 2.1× |
| paimon-parquet-every10-cached | lookup:100 | 450.3 | 1138.2 | 2.5× |
| paimon-vortex-every10 | lookup:100 | 333.7 | 740.5 | 2.2× |
| paimon-vortex-every10-cached | lookup:100 | 450.0 | 1166.4 | 2.6× |

