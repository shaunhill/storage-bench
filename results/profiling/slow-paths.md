Machine: container (shared host; other tenants may add noise) · Ubuntu 24.04.5 LTS · kernel 6.18.44-fc-v1607 · x86_64 · Intel(R) Xeon(R) Processor @ 2.30GHz (4 CPUs) · 16.9 GB RAM · disk 271 GB

Storage: local S3 simulator (moto) on the same machine: 20.0 ms per GET/HEAD, 30.0 ms per PUT, 20.0 ms other, 80.0 MB/s per GET (0 = unlimited)

200,000 rows, 16 key groups. Before and after ran alternating, 5 runs each (`proxy/compare.py`); medians with ranges in brackets. "Before" is the bench at `c43b20e` with paimon-rust fork `8574e72`; "after" adds the bench fixes and fork `9dd5a7e`. Rounds are sequential round trips on the critical path, from `proxy/trace_report.py`. Raw runs: `commit.jsonl`, `reads.jsonl`; the tables `compare.py` printed: `commit.md`, `reads.md`.

| Row (when measured) | Before ms | After ms | Requests before → after | What limits it | Fix, where | Size |
| --- | --- | --- | --- | --- | --- | --- |
| Paimon Parquet commit: one epoch's write, median of 10 epochs | 1,262 (1,257–1,266) | 898 (890–899) | per epoch 26 GET, 21 HEAD, 37 PUT → 25 GET, 20 HEAD, 37 PUT | Commit made 42 requests in 42 rounds. 16 were file-exists HEADs, one per bucket file, one after another (about 380 ms) | Fork: the HEADs run concurrently, as Java does ([fork PR 3](https://github.com/shaunhill/paimon-rust/pull/3)). Bench: one head lookup instead of two. Now 24 rounds | S |
| Same, bench fixes only | 1,262 (1,257–1,266) | 1,218 (1,203–1,235) | as above | as above | Bench only | S |
| Paimon Parquet commit, what is left after the fix | | 898 | 24 rounds | Manifests are read and written one at a time, and the manifest list is read twice | Library, not done | M |
| Paimon Parquet 1-key lookup: same key again, warm, no cache | 142 (141–143) | 98 (97–100) | per read 6 GET, 1 HEAD → 5 GET | Every read found the latest snapshot again (LATEST hint, HEAD probe), then re-read the manifest list and manifests | Bench: reads pin the snapshot the state opened at. Manifests are still re-read; the `-cached` backends keep them (config) | S |
| Paimon Parquet 1-key lookup: cold, open + read | 289 (282–292) | 241 (239–246) | 9 GET, 3 HEAD → 8 GET, 2 HEAD | as above | as above | S |
| Paimon Parquet 100-key lookup: cold, open + read | 354 (339–367) | 316 (304–331) | 39 GET, 3 HEAD → 38 GET, 2 HEAD | as above | as above | S |
| Paimon ORC 100-key lookup: cold, open + read | 662 (636–668) | 599 (598–612) | 151 GET → 150 GET | orc-rust reads each column stream with its own GET: 9 rounds per file, against 2 for Parquet | Not fixed. Library (orc-rust, outside the fork), or a whole-file prefetch in paimon's ORC adapter. Use Parquet or Vortex instead | M |
| parquet-segments 100-key lookup: same keys again, warm | 444 (437–447) | 82 (78–83) | per read 2 GET, 1 LIST → 1 GET, 1 LIST | Every read GETs the whole 24.8 MB segment (about 310 ms at 80 MB/s) and keeps nothing | Bench: new `parquet-segments-cached` keeps decoded segments in memory | S |
| parquet-segments 100-key lookup: cold, open + read | 510 (508–526) | 519 (501–527) | 3 GET, 2 LIST, same | The same whole-segment GET | Not fixed. Needs smaller sorted row groups and ranged reads in the modelled design | M |
| SlateDB: cold open only | 632 (607–635) | 302 (272–304) | 33 GET, 17 HEAD, 5 PUT → 11 GET, 34 HEAD, 1 PUT | A writer open fences the old writer, writes the manifest twice and starts a compactor: 24 rounds | Bench: read-only processes open a `DbReader` | S |
| SlateDB 1-key lookup: cold, open + read | 727 (702–730) | 393 (365–410) | as above | as above | as above | S |
| SlateDB 1,000-key range: cold, open + read | 1,656 (1,632–1,671) | 385 (385–392) | 106 GET → 10 GET | Default scan reads one 4 KB block per GET, one at a time | Config: `ScanOptions` 1 MB read-ahead, 8 fetches in flight | S |
| SlateDB full scan of 200,000 rows: cold, open + read | 189,462 (185,823–192,825) | 705 (675–765) | 7,558 GET → 36 GET | as above | as above | S |
| SlateDB 100-key lookup: warm, new keys, wall (one traced run) | 699 | | 103 GET in 4 rounds, 64 in flight | The simulator: moto spends about 6 ms of CPU per request, so 64 parallel GETs queue | Not a SlateDB problem. Ideal for this trace is 80 ms; trust "ideal ms" for wide fan-out | |
