Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1607 · x86_64 · Intel(R) Xeon(R) Processor @ 2.10GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

| Backend | Case | Result | ms |
| --- | --- | --- | --- |
| arrow-files | commit, then retry with the same key | pass | 590 |
| arrow-files | commit at a stale head is refused | pass | 288 |
| arrow-files | AS OF an older version | pass | 129 |
| arrow-files | a row with weight -1 deletes its key | pass | 315 |
| arrow-files | two writers race for the same head: one wins | pass | 240 |
| arrow-files | changes between versions, with weights | pass | 82 |
| arrow-files | state: checkpoint, reopen cold, get, scan, range | pass | 840 |
| parquet-segments | commit, then retry with the same key | pass | 378 |
| parquet-segments | commit at a stale head is refused | pass | 394 |
| parquet-segments | AS OF an older version | pass | 207 |
| parquet-segments | a row with weight -1 deletes its key | pass | 455 |
| parquet-segments | two writers race for the same head: one wins | pass | 346 |
| parquet-segments | changes between versions, with weights | pass | 152 |
| parquet-segments | state: checkpoint, reopen cold, get, scan, range | pass | 786 |
| arrow-state | state: checkpoint, reopen cold, get, scan, range | pass | 330 |
| paimon-parquet | commit, then retry with the same key | pass | 1236 |
| paimon-parquet | commit at a stale head is refused | pass | 1317 |
| paimon-parquet | AS OF an older version | pass | 342 |
| paimon-parquet | a row with weight -1 deletes its key | pass | 1351 |
| paimon-parquet | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1805 |
| paimon-parquet | changes between versions, with weights | pass | 273 |
| paimon-parquet | state: checkpoint, reopen cold, get, scan, range | pass | 2675 |
| paimon-parquet-cached | commit, then retry with the same key | pass | 1128 |
| paimon-parquet-cached | commit at a stale head is refused | pass | 1081 |
| paimon-parquet-cached | AS OF an older version | pass | 124 |
| paimon-parquet-cached | a row with weight -1 deletes its key | pass | 950 |
| paimon-parquet-cached | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1467 |
| paimon-parquet-cached | changes between versions, with weights | pass | 151 |
| paimon-parquet-cached | state: checkpoint, reopen cold, get, scan, range | pass | 2290 |
| paimon-orc | commit, then retry with the same key | pass | 1399 |
| paimon-orc | commit at a stale head is refused | pass | 1317 |
| paimon-orc | AS OF an older version | pass | 1006 |
| paimon-orc | a row with weight -1 deletes its key | pass | 2326 |
| paimon-orc | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1796 |
| paimon-orc | changes between versions, with weights | pass | 479 |
| paimon-orc | state: checkpoint, reopen cold, get, scan, range | pass | 4280 |
| paimon-orc-cached | commit, then retry with the same key | pass | 1143 |
| paimon-orc-cached | commit at a stale head is refused | pass | 1090 |
| paimon-orc-cached | AS OF an older version | pass | 126 |
| paimon-orc-cached | a row with weight -1 deletes its key | pass | 950 |
| paimon-orc-cached | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1436 |
| paimon-orc-cached | changes between versions, with weights | pass | 152 |
| paimon-orc-cached | state: checkpoint, reopen cold, get, scan, range | pass | 2260 |
| paimon-avro | commit, then retry with the same key | pass | 1198 |
| paimon-avro | commit at a stale head is refused | pass | 1291 |
| paimon-avro | AS OF an older version | pass | 320 |
| paimon-avro | a row with weight -1 deletes its key | pass | 1327 |
| paimon-avro | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1793 |
| paimon-avro | changes between versions, with weights | pass | 277 |
| paimon-avro | state: checkpoint, reopen cold, get, scan, range | pass | 2597 |
| paimon-avro-cached | commit, then retry with the same key | pass | 1117 |
| paimon-avro-cached | commit at a stale head is refused | pass | 1070 |
| paimon-avro-cached | AS OF an older version | pass | 121 |
| paimon-avro-cached | a row with weight -1 deletes its key | pass | 947 |
| paimon-avro-cached | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1429 |
| paimon-avro-cached | changes between versions, with weights | pass | 149 |
| paimon-avro-cached | state: checkpoint, reopen cold, get, scan, range | pass | 2230 |
| paimon-vortex | commit, then retry with the same key | pass | 1266 |
| paimon-vortex | commit at a stale head is refused | pass | 1304 |
| paimon-vortex | AS OF an older version | pass | 318 |
| paimon-vortex | a row with weight -1 deletes its key | pass | 1326 |
| paimon-vortex | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1819 |
| paimon-vortex | changes between versions, with weights | pass | 278 |
| paimon-vortex | state: checkpoint, reopen cold, get, scan, range | pass | 2733 |
| paimon-vortex-cached | commit, then retry with the same key | pass | 1185 |
| paimon-vortex-cached | commit at a stale head is refused | pass | 1081 |
| paimon-vortex-cached | AS OF an older version | pass | 126 |
| paimon-vortex-cached | a row with weight -1 deletes its key | pass | 956 |
| paimon-vortex-cached | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1445 |
| paimon-vortex-cached | changes between versions, with weights | pass | 152 |
| paimon-vortex-cached | state: checkpoint, reopen cold, get, scan, range | pass | 2292 |
| slatedb | state: checkpoint, reopen cold, get, scan, range | pass | 3600 |
