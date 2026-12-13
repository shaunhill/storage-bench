Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1607 · x86_64 · Intel(R) Xeon(R) Processor @ 2.10GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

| Backend | Case | Result | ms |
| --- | --- | --- | --- |
| paimon-parquet | commit, then retry with the same key | pass | 1192 |
| paimon-parquet | commit at a stale head is refused | pass | 1166 |
| paimon-parquet | AS OF an older version | pass | 298 |
| paimon-parquet | a row with weight -1 deletes its key | pass | 1219 |
| paimon-parquet | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1647 |
| paimon-parquet | changes between versions, with weights | pass | 243 |
| paimon-parquet | state: checkpoint, reopen cold, get, scan, range | pass | 2500 |
| paimon-parquet-cached | commit, then retry with the same key | pass | 1177 |
| paimon-parquet-cached | commit at a stale head is refused | pass | 1099 |
| paimon-parquet-cached | AS OF an older version | pass | 123 |
| paimon-parquet-cached | a row with weight -1 deletes its key | pass | 967 |
| paimon-parquet-cached | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1479 |
| paimon-parquet-cached | changes between versions, with weights | pass | 168 |
| paimon-parquet-cached | state: checkpoint, reopen cold, get, scan, range | pass | 2364 |
| paimon-parquet-inline | commit, then retry with the same key | pass | 1326 |
| paimon-parquet-inline | commit at a stale head is refused | pass | 1339 |
| paimon-parquet-inline | AS OF an older version | pass | 291 |
| paimon-parquet-inline | a row with weight -1 deletes its key | pass | 1404 |
| paimon-parquet-inline | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1819 |
| paimon-parquet-inline | changes between versions, with weights | pass | 243 |
| paimon-parquet-inline | state: checkpoint, reopen cold, get, scan, range | pass | 2828 |
| paimon-parquet-inline-cached | commit, then retry with the same key | pass | 1268 |
| paimon-parquet-inline-cached | commit at a stale head is refused | pass | 1220 |
| paimon-parquet-inline-cached | AS OF an older version | pass | 122 |
| paimon-parquet-inline-cached | a row with weight -1 deletes its key | pass | 1061 |
| paimon-parquet-inline-cached | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1650 |
| paimon-parquet-inline-cached | changes between versions, with weights | pass | 165 |
| paimon-parquet-inline-cached | state: checkpoint, reopen cold, get, scan, range | pass | 2666 |
| paimon-parquet-every10 | commit, then retry with the same key | pass | 1172 |
| paimon-parquet-every10 | commit at a stale head is refused | pass | 1168 |
| paimon-parquet-every10 | AS OF an older version | pass | 298 |
| paimon-parquet-every10 | a row with weight -1 deletes its key | pass | 1220 |
| paimon-parquet-every10 | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1630 |
| paimon-parquet-every10 | changes between versions, with weights | pass | 240 |
| paimon-parquet-every10 | state: checkpoint, reopen cold, get, scan, range | pass | 2518 |
| paimon-parquet-every10-cached | commit, then retry with the same key | pass | 1168 |
| paimon-parquet-every10-cached | commit at a stale head is refused | pass | 1083 |
| paimon-parquet-every10-cached | AS OF an older version | pass | 120 |
| paimon-parquet-every10-cached | a row with weight -1 deletes its key | pass | 959 |
| paimon-parquet-every10-cached | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1515 |
| paimon-parquet-every10-cached | changes between versions, with weights | pass | 164 |
| paimon-parquet-every10-cached | state: checkpoint, reopen cold, get, scan, range | pass | 2369 |
| paimon-vortex | commit, then retry with the same key | pass | 1216 |
| paimon-vortex | commit at a stale head is refused | pass | 1179 |
| paimon-vortex | AS OF an older version | pass | 279 |
| paimon-vortex | a row with weight -1 deletes its key | pass | 1216 |
| paimon-vortex | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1635 |
| paimon-vortex | changes between versions, with weights | pass | 241 |
| paimon-vortex | state: checkpoint, reopen cold, get, scan, range | pass | 2539 |
| paimon-vortex-cached | commit, then retry with the same key | pass | 1276 |
| paimon-vortex-cached | commit at a stale head is refused | pass | 1095 |
| paimon-vortex-cached | AS OF an older version | pass | 125 |
| paimon-vortex-cached | a row with weight -1 deletes its key | pass | 981 |
| paimon-vortex-cached | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1485 |
| paimon-vortex-cached | changes between versions, with weights | pass | 165 |
| paimon-vortex-cached | state: checkpoint, reopen cold, get, scan, range | pass | 2444 |
| paimon-vortex-inline | commit, then retry with the same key | pass | 1402 |
| paimon-vortex-inline | commit at a stale head is refused | pass | 1348 |
| paimon-vortex-inline | AS OF an older version | pass | 281 |
| paimon-vortex-inline | a row with weight -1 deletes its key | pass | 1383 |
| paimon-vortex-inline | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1829 |
| paimon-vortex-inline | changes between versions, with weights | pass | 241 |
| paimon-vortex-inline | state: checkpoint, reopen cold, get, scan, range | pass | 2856 |
| paimon-vortex-inline-cached | commit, then retry with the same key | pass | 1349 |
| paimon-vortex-inline-cached | commit at a stale head is refused | pass | 1208 |
| paimon-vortex-inline-cached | AS OF an older version | pass | 128 |
| paimon-vortex-inline-cached | a row with weight -1 deletes its key | pass | 1083 |
| paimon-vortex-inline-cached | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1682 |
| paimon-vortex-inline-cached | changes between versions, with weights | pass | 171 |
| paimon-vortex-inline-cached | state: checkpoint, reopen cold, get, scan, range | pass | 2778 |
| paimon-vortex-every10 | commit, then retry with the same key | pass | 1230 |
| paimon-vortex-every10 | commit at a stale head is refused | pass | 1178 |
| paimon-vortex-every10 | AS OF an older version | pass | 277 |
| paimon-vortex-every10 | a row with weight -1 deletes its key | pass | 1191 |
| paimon-vortex-every10 | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1604 |
| paimon-vortex-every10 | changes between versions, with weights | pass | 238 |
| paimon-vortex-every10 | state: checkpoint, reopen cold, get, scan, range | pass | 2520 |
| paimon-vortex-every10-cached | commit, then retry with the same key | pass | 1254 |
| paimon-vortex-every10-cached | commit at a stale head is refused | pass | 1085 |
| paimon-vortex-every10-cached | AS OF an older version | pass | 127 |
| paimon-vortex-every10-cached | a row with weight -1 deletes its key | pass | 972 |
| paimon-vortex-every10-cached | two writers race for the same head: one wins | FAIL: 2 of 2 racing commits succeeded (a: Ok(4), b: Ok(5)) | 1492 |
| paimon-vortex-every10-cached | changes between versions, with weights | pass | 161 |
| paimon-vortex-every10-cached | state: checkpoint, reopen cold, get, scan, range | pass | 2403 |
