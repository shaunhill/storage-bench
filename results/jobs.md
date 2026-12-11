Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1523 · x86_64 · Intel(R) Xeon(R) Processor @ 2.10GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

Source: 20000 rows, then 20 versions of 900 updates, 100 inserts and 50 deletes. The job processes one version per step, crashes after half, resumes from its cursor.

| Backend | Source | Steps | Change rows/step | Changes read ms | State lookup ms | Checkpoint ms | Step ms median | p95 | Reopen ms | Cursor read ms | Resumed at | Correct |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| arrow-files | arrow-files | 21 | 1952 | 98.9 | 655.7 | 681.4 | 1421.9 | 2133.1 | 30.7 | 110.6 | 10 | pass |
| paimon | paimon | 21 | 1952 | 330.0 | 922.5 | 1654.7 | 2942.8 | 3669.2 | 125.4 | 712.0 | 10 | pass |
| paimon-cached | paimon-cached | 21 | 1952 | 208.6 | 317.2 | 1149.8 | 1666.1 | 1850.0 | 154.3 | 583.7 | 10 | pass |
| slatedb | arrow-files | 21 | 1952 | 93.9 | 7.7 | 38.9 | 140.5 | 147.7 | 894.6 | 0.1 | 10 | pass |

slatedb: slatedb has no change feed (it keeps current values only, no versions to read changes from), so the source is arrow-files and slatedb holds the job's state.

