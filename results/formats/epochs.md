Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1523 · x86_64 · Intel(R) Xeon(R) Processor @ 2.30GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

Each epoch upserts 1800 existing keys and inserts 200 new ones, then checkpoints.

| Backend | Epochs | Write ms median | p95 | max | PUTs/epoch | GETs/epoch | Objects before → after | MB after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrow-files | 50 | 638.3 | 651.8 | 667.9 | 17.0 | 2.0 | 18 → 868 | 29.8 |
| parquet-segments | 50 | 747.4 | 1282.2 | 1329.7 | 2.0 | 26.5 | 2 → 102 | 25.1 |
| arrow-state | 50 | 69.1 | 71.7 | 425.2 | 2.0 | 0.7 | 2 → 102 | 56.2 |
| paimon-parquet | 50 | 1963.2 | 2558.2 | 2635.4 | 37.0 | 66.0 | 41 → 1041 | 6.0 |
| paimon-parquet-cached | 50 | 1127.7 | 1162.7 | 1168.3 | 37.0 | 9.0 | 41 → 1041 | 6.0 |
| paimon-orc | 50 | 1937.8 | 2519.5 | 2579.7 | 37.0 | 66.0 | 41 → 1041 | 23.5 |
| paimon-orc-cached | 50 | 1077.9 | 1096.1 | 1154.0 | 37.0 | 9.0 | 41 → 1041 | 23.5 |
| paimon-avro | 50 | 1867.3 | 2456.8 | 2541.3 | 37.0 | 66.0 | 41 → 1041 | 4.2 |
| paimon-avro-cached | 50 | 1064.7 | 1098.4 | 1141.6 | 37.0 | 9.0 | 41 → 1041 | 4.2 |
| paimon-vortex | 50 | 1897.6 | 2512.7 | 2599.0 | 37.0 | 66.0 | 41 → 1041 | 15.6 |
| paimon-vortex-cached | 50 | 1127.5 | 1142.0 | 1152.3 | 37.0 | 9.0 | 41 → 1041 | 15.6 |
| slatedb | 50 | 36.5 | 37.7 | 38.3 | 1.0 | 0.4 | 17 → 100 | 51.5 |

| Backend | Op | Cold total ms before | after | Slowdown |
| --- | --- | --- | --- | --- |
| arrow-files | lookup:100 | 148.1 | 2147.2 | 14.5× |
| parquet-segments | lookup:100 | 316.1 | 1632.6 | 5.2× |
| arrow-state | lookup:100 | 283.9 | 350.5 | 1.2× |
| paimon-parquet | lookup:100 | 356.9 | 4042.9 | 11.3× |
| paimon-parquet-cached | lookup:100 | 395.8 | 2740.9 | 6.9× |
| paimon-orc | lookup:100 | 562.2 | 18723.4 | 33.3× |
| paimon-orc-cached | lookup:100 | 405.8 | 2789.4 | 6.9× |
| paimon-avro | lookup:100 | 437.3 | 2692.7 | 6.2× |
| paimon-avro-cached | lookup:100 | 525.0 | 2627.9 | 5.0× |
| paimon-vortex | lookup:100 | 298.4 | 1947.2 | 6.5× |
| paimon-vortex-cached | lookup:100 | 383.7 | 2496.0 | 6.5× |
| slatedb | lookup:100 | 906.8 | 865.7 | 1.0× |

