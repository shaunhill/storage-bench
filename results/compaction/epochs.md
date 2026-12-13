Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1607 · x86_64 · Intel(R) Xeon(R) Processor @ 2.10GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

Each epoch upserts 1800 existing keys and inserts 200 new ones, then checkpoints.

| Backend | Epochs | Write ms median | p95 | max | PUTs/epoch | GETs/epoch | Objects before → after | MB after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| paimon-parquet | 50 | 1914.2 | 2570.9 | 2631.9 | 37.0 | 66.0 | 41 → 1041 | 6.0 |
| paimon-parquet-cached | 50 | 1181.0 | 1194.9 | 1240.4 | 37.0 | 9.0 | 41 → 1041 | 6.0 |
| paimon-parquet-inline | 50 | 7603.7 | 12400.6 | 13027.6 | 53.5 | 349.8 | 41 → 1520 | 12.7 |
| paimon-parquet-inline-cached | 50 | 2406.4 | 2701.4 | 2764.6 | 53.5 | 36.3 | 41 → 1520 | 12.7 |
| paimon-parquet-every10 | 50 | 2075.2 | 28797.0 | 40957.0 | 40.7 | 178.2 | 61 → 1161 | 11.8 |
| paimon-parquet-every10-cached | 50 | 1187.0 | 8011.6 | 9096.9 | 40.7 | 27.3 | 61 → 1161 | 11.8 |
| paimon-vortex | 50 | 2047.3 | 2697.6 | 2788.9 | 37.0 | 66.0 | 41 → 1041 | 15.5 |
| paimon-vortex-cached | 50 | 1278.9 | 1308.2 | 1319.1 | 37.0 | 9.0 | 41 → 1041 | 15.5 |
| paimon-vortex-inline | 50 | 8086.0 | 12356.5 | 12856.4 | 52.5 | 328.5 | 41 → 1495 | 29.9 |
| paimon-vortex-inline-cached | 50 | 2589.4 | 2776.6 | 2861.5 | 52.5 | 35.9 | 41 → 1495 | 29.9 |
| paimon-vortex-every10 | 50 | 2208.6 | 26131.8 | 35962.4 | 40.7 | 160.4 | 61 → 1161 | 26.4 |
| paimon-vortex-every10-cached | 50 | 1290.2 | 8749.6 | 9430.3 | 40.7 | 27.0 | 61 → 1161 | 26.4 |

| Backend | Op | Cold total ms before | after | Slowdown |
| --- | --- | --- | --- | --- |
| paimon-parquet | lookup:100 | 356.6 | 5565.2 | 15.6× |
| paimon-parquet-cached | lookup:100 | 438.8 | 3525.7 | 8.0× |
| paimon-parquet-inline | lookup:100 | 365.9 | 1246.7 | 3.4× |
| paimon-parquet-inline-cached | lookup:100 | 430.3 | 1690.8 | 3.9× |
| paimon-parquet-every10 | lookup:100 | 361.5 | 788.4 | 2.2× |
| paimon-parquet-every10-cached | lookup:100 | 435.5 | 1136.2 | 2.6× |
| paimon-vortex | lookup:100 | 318.1 | 3125.9 | 9.8× |
| paimon-vortex-cached | lookup:100 | 436.5 | 3529.3 | 8.1× |
| paimon-vortex-inline | lookup:100 | 322.9 | 1020.7 | 3.2× |
| paimon-vortex-inline-cached | lookup:100 | 438.8 | 1704.0 | 3.9× |
| paimon-vortex-every10 | lookup:100 | 320.3 | 717.1 | 2.2× |
| paimon-vortex-every10-cached | lookup:100 | 441.4 | 1142.9 | 2.6× |

