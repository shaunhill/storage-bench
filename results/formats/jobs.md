Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1607 · x86_64 · Intel(R) Xeon(R) Processor @ 2.10GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

Source: 20000 rows, then 20 versions of 900 updates, 100 inserts and 50 deletes. The job processes one version per step, crashes after half, resumes from its cursor.

| Backend | Source | Steps | Change rows/step | Changes read ms | State lookup ms | Checkpoint ms | Step ms median | p95 | Reopen ms | Cursor read ms | Resumed at | Correct |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrow-files | arrow-files | 21 | 1952 | 79.5 | 425.5 | 644.4 | 1155.8 | 1958.9 | 25.3 | 91.7 | 10 | pass |
| parquet-segments | parquet-segments | 21 | 1952 | 542.5 | 332.3 | 373.4 | 1242.1 | 1690.6 | 48.7 | 319.6 | 10 | pass |
| arrow-state | parquet-segments | 21 | 1952 | 547.3 | 30.2 | 68.2 | 647.2 | 680.9 | 50.4 | 26.6 | 10 | pass |
| paimon-parquet | paimon-parquet | 21 | 1952 | 287.4 | 695.4 | 1554.3 | 2538.7 | 3182.2 | 115.2 | 667.4 | 10 | pass |
| paimon-parquet-cached | paimon-parquet-cached | 21 | 1952 | 180.3 | 281.6 | 1059.5 | 1525.1 | 1671.4 | 143.3 | 574.0 | 10 | pass |
| paimon-orc | paimon-orc | 21 | 1952 | 561.1 | 4501.5 | 1568.1 | 6628.8 | 10808.1 | 118.9 | 2806.7 | 10 | pass |
| paimon-orc-cached | paimon-orc-cached | 21 | 1952 | 187.9 | 240.3 | 1084.8 | 1515.6 | 1609.6 | 144.9 | 570.4 | 10 | pass |
| paimon-avro | paimon-avro | 21 | 1952 | 253.6 | 639.4 | 1570.0 | 2463.3 | 3143.5 | 124.0 | 447.3 | 10 | pass |
| paimon-avro-cached | paimon-avro-cached | 21 | 1952 | 182.3 | 284.7 | 1068.7 | 1539.0 | 1661.8 | 145.2 | 565.5 | 10 | pass |
| paimon-vortex | paimon-vortex | 21 | 1952 | 257.4 | 648.3 | 1676.5 | 2577.2 | 3206.3 | 122.3 | 466.5 | 10 | pass |
| paimon-vortex-cached | paimon-vortex-cached | 21 | 1952 | 188.0 | 425.9 | 1162.9 | 1782.8 | 1983.5 | 148.1 | 597.6 | 10 | pass |
| slatedb | arrow-files | 21 | 1952 | 83.2 | 5.5 | 37.8 | 127.1 | 138.6 | 845.4 | 0.1 | 10 | pass |

arrow-state: arrow-state holds keyed state only; tables are Parquet segments in the same design, so the source is parquet-segments and arrow-state holds the job's state.

slatedb: slatedb has no change feed (it keeps current values only, no versions to read changes from), so the source is arrow-files and slatedb holds the job's state.

