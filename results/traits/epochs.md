Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1523 · x86_64 · Intel(R) Xeon(R) Processor @ 2.10GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

Each epoch upserts 1800 existing keys and inserts 200 new ones, then checkpoints.

| Backend | Epochs | Write ms median | p95 | max | PUTs/epoch | GETs/epoch | Objects before → after | MB after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrow-files | 50 | 666.9 | 678.3 | 687.2 | 17.0 | 2.0 | 18 → 868 | 29.8 |
| paimon | 50 | 2121.8 | 2753.2 | 2841.2 | 37.0 | 66.0 | 41 → 1041 | 6.0 |
| paimon-cached | 50 | 1204.1 | 1252.7 | 1304.8 | 37.0 | 9.0 | 41 → 1041 | 6.0 |
| slatedb | 50 | 41.9 | 45.1 | 49.9 | 1.0 | 0.4 | 17 → 100 | 51.5 |

| Backend | Op | Cold total ms before | after | Slowdown |
| --- | --- | --- | --- | --- |
| arrow-files | lookup:100 | 156.9 | 2738.2 | 17.4× |
| paimon | lookup:100 | 397.2 | 5753.9 | 14.5× |
| paimon-cached | lookup:100 | 443.7 | 3516.8 | 7.9× |
| slatedb | lookup:100 | 1109.9 | 1071.1 | 1.0× |

