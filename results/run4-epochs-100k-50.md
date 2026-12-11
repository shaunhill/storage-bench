Each epoch upserts 1800 existing keys and inserts 200 new ones, then checkpoints.

| Backend | Epochs | Write ms median | p95 | max | PUTs/epoch | GETs/epoch | Objects before → after | MB after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrow-files | 50 | 65.2 | 66.6 | 69.8 | 2.0 | 0.0 | 17 → 67 | 25.7 |
| paimon | 50 | 5546.6 | 9177.6 | 9445.9 | 53.6 | 294.9 | 41 → 1523 | 12.2 |
| slatedb | 50 | 38.8 | 40.2 | 41.7 | 1.0 | 0.4 | 13 → 91 | 51.5 |

| Backend | Op | Cold total ms before | after | Slowdown |
| --- | --- | --- | --- | --- |
| arrow-files | scan | 87.0 | 183.6 | 2.1× |
| arrow-files | lookup:100 | 82.0 | 185.2 | 2.3× |
| paimon | scan | 985.6 | 4122.4 | 4.2× |
| paimon | lookup:100 | 1340.2 | 5253.0 | 3.9× |
| slatedb | scan | 86080.0 | 147345.6 | 1.7× |
| slatedb | lookup:100 | 1003.6 | 892.1 | 0.9× |

