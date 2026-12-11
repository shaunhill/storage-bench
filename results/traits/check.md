Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1523 · x86_64 · Intel(R) Xeon(R) Processor @ 2.10GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

| Backend | Case | Result | ms |
| --- | --- | --- | --- |
| arrow-files | commit, then retry with the same key | pass | 609 |
| arrow-files | commit at a stale head is refused | pass | 289 |
| arrow-files | AS OF an older version | pass | 132 |
| arrow-files | a row with weight -1 deletes its key | pass | 330 |
| arrow-files | two writers race for the same head: one wins | pass | 247 |
| arrow-files | changes between versions, with weights | pass | 79 |
| arrow-files | state: checkpoint, reopen cold, get, scan, range | pass | 852 |
| paimon | commit, then retry with the same key | pass | 1319 |
| paimon | commit at a stale head is refused | pass | 1363 |
| paimon | AS OF an older version | pass | 357 |
| paimon | a row with weight -1 deletes its key | pass | 1467 |
| paimon | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1893 |
| paimon | changes between versions, with weights | pass | 287 |
| paimon | state: checkpoint, reopen cold, get, scan, range | pass | 2813 |
| paimon-cached | commit, then retry with the same key | pass | 1148 |
| paimon-cached | commit at a stale head is refused | pass | 1162 |
| paimon-cached | AS OF an older version | pass | 128 |
| paimon-cached | a row with weight -1 deletes its key | pass | 982 |
| paimon-cached | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1533 |
| paimon-cached | changes between versions, with weights | pass | 153 |
| paimon-cached | state: checkpoint, reopen cold, get, scan, range | pass | 2440 |
| slatedb | state: checkpoint, reopen cold, get, scan, range | pass | 3909 |
