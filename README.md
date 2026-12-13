# storage-bench

A small, reusable benchmark for **storage on object storage**: cold and warm reads, repeated
writes with checkpoints, and a streaming job with a cursor. Each read measurement runs in a
fresh process, opens a store that lives only in S3, does one operation and reports wall time
plus the S3 requests it made. Every report starts with the machine and storage it ran on.

It ships with these backends over the same dataset, all behind the storage traits described
below:

| Backend | File format | Compression | Layout and settings |
| --- | --- | --- | --- |
| `arrow-files` | Arrow IPC file format (`.arrow`) | none | One file per key group per commit (16 groups); a JSON manifest per version written with S3 put-if-absent; no compaction. |
| `parquet-segments` | Parquet (`.parquet`), parquet-rs 59 default writer | none (writer default) | An append-only log: one Parquet segment per commit, one JSON manifest entry per commit named by its base offset and created with put-if-absent. A commit lists the manifest and reads every entry to find a retried commit key; a read lists and reads every entry, then GETs every segment (16 at a time) and keeps the newest row per key. |
| `arrow-state` | Arrow IPC stream format (`.arrow`) | none | Keyed state only: a base file plus change files, each holding one part per key group (16), with a JSON checkpoint record listing files and part offsets. A lookup makes one ranged GET per file covering the wanted key groups, 16 at a time. A new base is written when changes pass 50% of the base's bytes or 16 change files. Decoded parts stay in memory between reads. |
| `paimon-parquet` | Parquet (`file.format=parquet`) | zstd level 1 (`file.compression` default) | paimon-rust 0.5 primary-key table, `bucket=16`, default merge engine (deduplicate), `rowkind.field` for deletes, filesystem catalog on S3, no compaction calls. |
| `paimon-orc` | ORC (`file.format=orc`) | none (the Rust ORC writer only writes uncompressed) | Same as `paimon-parquet`. |
| `paimon-avro` | Avro (`file.format=avro`) | zstd level 1 | Same as `paimon-parquet`. |
| `paimon-vortex` | Vortex 0.90 (`file.format=vortex`, paimon-rust `vortex` feature) | Vortex's own encodings (`file.compression` is ignored) | Same as `paimon-parquet`. |
| `paimon-<format>-cached` | as above | as above | Plus `local-cache.enabled=true`, `local-cache.whitelist=*`, `local-cache.max-size=1 gb`. |
| `parquet-segments-cached` | as `parquet-segments` | as `parquet-segments` | Plus decoded segments kept in memory between reads (segments never change). |
| `slatedb` | SlateDB SSTs | SlateDB default | [SlateDB](https://slatedb.io) 0.18 with default settings (block size, block cache, compaction, WAL). Writers use `Db::open`; read-only processes (`once`) use `DbReader` with a managed checkpoint, so they neither fence the writer nor run a compactor. Scans read 1 MB ahead with 8 fetches in flight (`ScanOptions`; the default is one 4 KB block per request). Keyed state only. |

## Dataset and operations

Rows are `key i64, count i64, total f64, payload utf8` (`--rows`, default 200,000; `--payload`
bytes per row, default 100), split into `--groups` key groups (default 16). Operations:

- `scan` reads every row.
- `lookup:N` fetches N random existing keys (seeded, so every backend gets the same keys).
- `range:N` reads N consecutive keys.

`--warm N` repeats the operation N more times in the same process after the cold one, with
other keys, so caches are filled; the report shows the warm median and GETs per warm op.

`epochs` is the write workload: load, measure cold reads, run `--epochs` upsert epochs
(`--updates` existing keys and `--inserts` new keys each, then a checkpoint), and measure the
same cold reads again. It reports write latency, PUTs and GETs per epoch, object count
before and after, and the read slowdown. An epoch is `State::put` then
`State::checkpoint`.

`jobs` is the streaming workload. A source table gets a base load, then versions of updates,
inserts and deletes. A job reads the changes one version at a time, looks up each changed
key's previous row in its state, keeps a running total, and checkpoints its state with its
cursor. Half-way it crashes with one version applied but not checkpointed, then a new job
reopens the state cold and resumes from the cursor. The end state must match the source.

`check` runs the storage contract as use cases (see below).

Every run checks its answer: a lookup must find all N keys, a range all N rows, and a scan
every row.

## Machine details

Every report starts with the machine and the storage it ran on: whether it is a container,
VM or local machine, OS, kernel, CPU model and count, RAM, disk size, and the simulator's
latency settings or the AWS region. `storage-bench host` prints the same as JSON, and
`all` and `epochs` write it beside their results as `<out>.host.json`. Set `BENCH_HOST_KIND`
to describe your machine in your own words (for example `"laptop, M3 Pro"`). Host names,
user names, IP addresses, paths and endpoint URLs are never recorded.

## Running locally against a simulated S3

`proxy/s3_sim.py` is a [moto](https://github.com/getmoto/moto) S3 server that counts requests
and adds latency and per-request bandwidth, so runs are repeatable and cost nothing.

```sh
python3 -m venv .venv && . .venv/bin/activate && pip install 'moto[server]' boto3
python proxy/s3_sim.py --port 9000 --get-ms 20 --put-ms 30 --other-ms 20 --mbps 80 &
python -c "import boto3; boto3.client('s3', endpoint_url='http://127.0.0.1:9000', aws_access_key_id='test', aws_secret_access_key='test', region_name='us-east-1').create_bucket(Bucket='bench')"

export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1
export AWS_ENDPOINT_URL=http://127.0.0.1:9000 BENCH_STATS_URL=http://127.0.0.1:9000 BENCH_BUCKET=bench

cargo run --release -- all --rows 200000 --reps 3 --out results.jsonl
```

`all` loads each backend once, then runs every (backend, op) pair `--reps` times, each in a new
child process, and prints a markdown table. Useful flags: `--backends arrow-files,paimon`,
`--ops scan,lookup:1,lookup:100`. Single steps: `load --backend X`, `once --backend X --op lookup:10`.

The simulator's knobs can be changed while it runs: `curl 'http://127.0.0.1:9000/__config?get_ms=30&mbps=50'`.
Counters: `/__stats`, `/__reset`.

To see where a run's time goes, set `BENCH_TRACE=1`: the bench marks each phase (open, cold op,
warm ops, each epoch's stage and commit) in the simulator's request trace, and
`python proxy/trace_report.py http://127.0.0.1:9000 --requests` prints, per phase, the
requests, the **rounds** (sequential round trips on the critical path) and the **ideal ms** (that
path at the configured latency and bandwidth alone). `/__trace?clear=1` empties the trace.
`proxy/compare.py` runs the same cases with two or more binaries, alternating, and prints one
table of medians and ranges.

moto spends a few ms of Python CPU on every request, so requests queue once more than about 16
run at once: 100 parallel GETs take about 650 ms where the ideal is 80 ms. Compare wall ms with
ideal ms before trusting a number from wide fan-out.

## Running against real S3

Leave out `AWS_ENDPOINT_URL` and `BENCH_STATS_URL` (request counts then show as empty), use
your normal credentials or profile, and point `BENCH_BUCKET` at a scratch bucket. Run it from
an instance in the bucket's region, or the numbers measure your internet link. Each backend
writes under `{--prefix}/{backend}/` and deletes that prefix before loading.

```sh
AWS_PROFILE=... AWS_REGION=eu-north-1 BENCH_BUCKET=my-scratch-bucket cargo run --release -- all
```

## The storage interfaces

`src/storage.rs` holds the traits under test, kept to what a benchmark needs (keys are
`i64`; `Filter` is all rows, these keys, or a key range; every method returns `Result`):

```rust
trait TableStore { async fn create(&self, def: &TableDef); async fn open(&self) -> Arc<dyn Table>; }
trait Table {
    async fn head(&self) -> Option<Version>;
    async fn stage(&self, rows: Vec<RecordBatch>) -> Staged;
    async fn commit(&self, staged: Vec<Staged>, expected: Option<Version>, key: CommitKey) -> Version;
    async fn plan(&self, at: ReadAt, filter: &Filter) -> Vec<Split>;
    async fn changes(&self, from: Version, to: Version) -> Vec<Split>;
    async fn read(&self, split: Split) -> Vec<RecordBatch>;
}
trait StateStore { async fn create(&self, def: &TableDef); async fn open(&self, at: Option<CheckpointRef>) -> Box<dyn State>; }
trait State {
    async fn get(&self, keys: &[i64]) -> Vec<RecordBatch>;
    async fn scan(&self) -> Vec<RecordBatch>;
    async fn range(&self, lo: i64, hi: i64) -> Vec<RecordBatch>;
    fn put(&mut self, rows: RecordBatch);
    async fn checkpoint(&mut self, epoch: u64) -> CheckpointRef;
    async fn close(self: Box<Self>);
}
```

Rules: only `commit` makes data visible; a retried `CommitKey` returns the first
commit's version; `expected = Some(v)` fails with `StorageError::Conflict` unless the
head is still `v`; rows carry an optional `__weight` column (+1 adds, -1 removes, DBSP
style). `TableState` (in `src/table_state.rs`) backs `State` with any `Table`: each
checkpoint is one commit. That is how Paimon and Arrow files serve as state; SlateDB
implements `State` directly.

| Backend | `Table` | `State` |
| --- | --- | --- |
| `arrow-files` | Arrow IPC files per key group, versioned manifest written with S3 put-if-absent | via `TableState` |
| `parquet-segments` | Append-only log of Parquet segments, one put-if-absent manifest entry per commit | via `TableState` |
| `arrow-state` | none | native: Arrow IPC base + change files with key-group parts |
| `paimon-*` | Paimon primary-key table; weights become row kinds (`rowkind.field`) | via `TableState` |
| `slatedb` | none | native, one database |

`check` runs the contract as use cases against every backend and times them: commit and
retry, a commit at a stale head, two writers racing for the same head, `AS OF` an older
version, a delete by weight, the changelog between versions, and state reopened cold.

## Adding a backend

Implement `TableStore` + `Table` (a table format) or `StateStore` + `State` (a state
store) and register it in `src/backends/mod.rs`. Use `S3Config::object_store()` for an
`object_store` client that already honours the endpoint and credentials. Heavy
dependencies go behind a cargo feature, like `paimon` and `slatedb`.

## Results so far

Current results are in [`results/formats/`](results/formats/); each file starts with the
machine and storage it ran on, and each `.jsonl` has a `.host.json` beside it. Older folders
hold earlier runs.

All of these ran on a 4-CPU cloud container (Intel Xeon @ 2.10 GHz, 16.9 GB RAM, Ubuntu 24.04)
against the S3 simulator on the same machine at 20 ms per GET, 30 ms per PUT and 80 MB/s per
GET. Read the numbers as relative. They are not real S3 latencies, the host is shared, and
backends ran one after another, not interleaved.

### Comparison

Cold rows start a fresh process. "Open + read" includes opening the table or database;
"read only" does not. Medians of 5 runs; epoch writes are medians of 50 epochs; job rows are
medians of 21 steps in one run. Reads use 200,000 rows in 16 key groups. "New key" warm reads use other keys in the same process; "same key again" repeats the cold read's keys. "No S3 latency" rows ran against the simulator with 0 ms per request and no bandwidth limit, so they show format and decode cost on their own; moto still costs a few ms per request. Formats and settings
for each column are in the table at the top of this file.

| Measurement (ms unless noted) | Arrow files | Parquet segments (current tables) | Arrow state (current state) | Paimon Parquet | Paimon Parquet + cache | Paimon ORC | Paimon ORC + cache | Paimon Avro | Paimon Avro + cache | Paimon Vortex | Paimon Vortex + cache | SlateDB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Cold open only | 25 | 49 | 49 | 120 | 142 | 118 | 142 | 121 | 141 | 116 | 138 | 606 |
| Cold 1-key lookup, read only | 100 | 472 | 61 | 200 | 244 | 385 | 286 | 205 | 268 | 171 | 239 | 100 |
| Cold 1-key lookup, open + read | 124 | 520 | 109 | 321 | 386 | 505 | 428 | 326 | 409 | 286 | 376 | 699 |
| Warm 1-key lookup, new key, read only | 99 | 448 | 57 | 200 | 100 | 382 | 144 | 198 | 122 | 167 | 100 | 28 |
| Warm 1-key lookup, same key again, read only | 97 | 445 | 1 | 173 | 73 | 381 | 74 | 199 | 94 | 168 | 71 | 0 |
| Cold 100-key lookup, read only | 145 | 466 | 446 | 254 | 295 | 542 | 348 | 507 | 507 | 203 | 271 | 729 |
| Cold 100-key lookup, open + read | 169 | 514 | 497 | 374 | 437 | 659 | 490 | 627 | 648 | 318 | 410 | 1,374 |
| Warm 100-key lookup, new keys, read only | 144 | 447 | 32 | 218 | 110 | 540 | 98 | 458 | 340 | 201 | 101 | 544 |
| Warm 100-key lookup, same keys again, read only | 143 | 449 | 30 | 222 | 110 | 530 | 97 | 468 | 322 | 200 | 100 | 0.7 |
| Cold range read of 1,000 keys, read only | 142 | 460 | 445 | 252 | 293 | 519 | 342 | 491 | 495 | 207 | 272 | 1,052 |
| Cold range read of 1,000 keys, open + read | 167 | 508 | 493 | 373 | 434 | 636 | 484 | 614 | 635 | 322 | 409 | 1,726 |
| Cold full scan of 200,000 rows, read only | 140 | 456 | 444 | 257 | 298 | 560 | 346 | 514 | 550 | 210 | 289 | not run (about 184,000 open + read earlier) |
| Cold full scan of 200,000 rows, open + read | 164 | 505 | 492 | 376 | 443 | 677 | 490 | 635 | 692 | 329 | 432 | not run |
| S3 GETs, cold 100-key lookup, open + read (count) | 17 | 3 | 2 | 39 | 23 | 151 | 39 | 23 | 23 | 23 | 23 | 152 |
| No S3 latency: cold 1-key lookup, read only | 11 | 84 | 14 | 23 | not run | 40 | not run | 38 | not run | 18 | not run | 44 |
| No S3 latency: cold 100-key lookup, read only | 54 | 78 | 74 | 88 | not run | 311 | not run | 268 | not run | 62 | not run | 591 |
| No S3 latency: cold full scan, read only | 56 | 74 | 64 | 79 | not run | 297 | not run | 255 | not run | 55 | not run | 27,160 (1 run) |
| Write + checkpoint per epoch | 638 | 747 | 69 | 1,963 | 1,128 | 1,938 | 1,078 | 1,867 | 1,065 | 1,898 | 1,128 | 36 |
| S3 PUTs per epoch (count) | 17 | 2 | 2 | 37 | 37 | 37 | 37 | 37 | 37 | 37 | 37 | 1 |
| S3 GETs per epoch (count) | 2 | 26 | 0.7 | 66 | 9 | 66 | 9 | 66 | 9 | 66 | 9 | 0.4 |
| 100k rows, cold 100-key lookup before epochs, read only | 124 | 268 | 235 | 238 | 256 | 446 | 268 | 320 | 385 | 186 | 249 | 331 |
| 100k rows, cold 100-key lookup before epochs, open + read | 148 | 316 | 284 | 357 | 396 | 562 | 406 | 437 | 525 | 298 | 384 | 907 |
| 100k rows, cold 100-key lookup after 50 epochs, read only | 2,116 | 1,579 | 297 | 3,924 | 2,602 | 18,608 | 2,651 | 2,576 | 2,491 | 1,833 | 2,358 | 290 |
| 100k rows, cold 100-key lookup after 50 epochs, open + read | 2,147 | 1,633 | 350 | 4,043 | 2,741 | 18,723 | 2,789 | 2,693 | 2,628 | 1,947 | 2,496 | 866 |
| Read one version's changes (streaming job step) | 80 | 542 | 547 (its Parquet segments source) | 287 | 180 | 561 | 188 | 254 | 182 | 257 | 188 | n/a: current values only, no versions |
| Job checkpoint (state + cursor) | 644 | 373 | 68 | 1,554 | 1,060 | 1,568 | 1,085 | 1,570 | 1,069 | 1,676 | 1,163 | 38 |
| Two writers race, one wins | pass | pass | n/a: state only | fail: both commit | fail: both commit | fail: both commit | fail: both commit | fail: both commit | fail: both commit | fail: both commit | fail: both commit | n/a: single writer |

### Paimon compaction

`paimon-rust` 0.5 skips compaction for primary-key tables that use `rowkind.field`, which every
Paimon backend here does. These runs use a fork with that fixed (`paimon-compaction` feature,
built from `paimon-rust` main plus the fix) and compare three modes:

- **no compaction**: `write-only=true` and nothing else, as stock 0.5 behaves for these tables.
- **inline**: the library default, `write-only=false`: each data commit compacts when its
  triggers fire, with `write.compaction.parallelism=4`.
- **every 10**: `write-only=true`, plus a separate compaction (plan, run the bucket tasks 4 at a
  time, commit) after every 10th commit.

Formats and other settings are as in the table at the top (Parquet zstd 1, Vortex 0.90, 16
buckets, cache `local-cache.*` as above). Reads use a freshly loaded table (one commit), so the
compaction mode barely changes them; the 50-epoch rows show the effect. Results are in
[`results/compaction/`](results/compaction/).

| Measurement (ms unless noted) | Parquet, no compaction | Parquet + cache, no compaction | Parquet, inline | Parquet + cache, inline | Parquet, every 10 | Parquet + cache, every 10 | Vortex, no compaction | Vortex + cache, no compaction | Vortex, inline | Vortex + cache, inline | Vortex, every 10 | Vortex + cache, every 10 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Fresh table (one commit, nothing to compact yet): cold open only | 139 | 161 | 138 | 162 | 138 | 160 | 136 | 162 | 142 | 161 | 139 | 164 |
| Fresh table: cold 1-key lookup, read only | 179 | 243 | 180 | 246 | 181 | 250 | 158 | 254 | 157 | 255 | 158 | 255 |
| Fresh table: cold 1-key lookup, open + read | 320 | 404 | 320 | 408 | 319 | 411 | 293 | 416 | 299 | 416 | 302 | 418 |
| Fresh table: warm 1-key lookup, new key, read only | 177 | 102 | 177 | 101 | 179 | 103 | 152 | 104 | 153 | 104 | 157 | 105 |
| Fresh table: warm 1-key lookup, same key again, read only | 150 | 74 | 149 | 74 | 151 | 75 | 153 | 76 | 154 | 75 | 156 | 74 |
| Fresh table: cold 100-key lookup, read only | 256 | 317 | 248 | 311 | 254 | 311 | 207 | 304 | 213 | 310 | 210 | 301 |
| Fresh table: cold 100-key lookup, open + read | 397 | 481 | 382 | 474 | 396 | 468 | 347 | 470 | 354 | 471 | 349 | 462 |
| Fresh table: warm 100-key lookup, new keys, read only | 210 | 121 | 207 | 116 | 210 | 115 | 203 | 125 | 208 | 124 | 208 | 122 |
| Fresh table: warm 100-key lookup, same keys again, read only | 215 | 117 | 210 | 119 | 207 | 116 | 205 | 122 | 206 | 124 | 205 | 121 |
| Fresh table: cold range read of 1,000 keys, read only | 262 | 308 | 256 | 303 | 250 | 302 | 202 | 302 | 206 | 299 | 209 | 302 |
| Fresh table: cold range read of 1,000 keys, open + read | 403 | 470 | 397 | 468 | 388 | 466 | 336 | 467 | 343 | 464 | 349 | 470 |
| Fresh table: S3 GETs, cold 100-key lookup, open + read (count) | 39 | 23 | 39 | 23 | 40 | 24 | 23 | 23 | 23 | 23 | 24 | 24 |
| During 50 epochs: write + checkpoint per epoch, median (inline includes its compaction) | 1,914 | 1,181 | 7,604 | 2,406 | 2,109 | 1,204 | 2,047 | 1,279 | 8,086 | 2,589 | 2,203 | 1,303 |
| During 50 epochs: write + checkpoint per epoch, p95 | 2,571 | 1,195 | 12,401 | 2,701 | 10,925 | 3,725 | 2,698 | 1,308 | 12,356 | 2,777 | 10,364 | 3,999 |
| During 50 epochs: write + checkpoint per epoch, max (every 10: a compaction epoch) | 2,632 | 1,240 | 13,028 | 2,765 | 15,185 | 4,115 | 2,789 | 1,319 | 12,856 | 2,862 | 14,097 | 4,360 |
| During 50 epochs: write + checkpoint per epoch, mean (all compaction cost included) | 1,902 | 1,181 | 7,441 | 2,325 | 2,934 | 1,468 | 2,042 | 1,278 | 7,485 | 2,485 | 2,931 | 1,589 |
| During 50 epochs: S3 PUTs per epoch (count) | 37 | 37 | 54 | 54 | 41 | 41 | 37 | 37 | 52 | 52 | 41 | 41 |
| During 50 epochs: S3 GETs per epoch (count) | 66 | 9 | 350 | 36 | 178 | 27 | 66 | 9 | 328 | 36 | 160 | 27 |
| 100k-row table before any epoch: cold 100-key lookup, read only | 236 | 294 | 242 | 285 | 237 | 283 | 194 | 288 | 196 | 288 | 192 | 286 |
| 100k-row table before any epoch: cold 100-key lookup, open + read | 357 | 439 | 366 | 430 | 380 | 450 | 318 | 436 | 323 | 439 | 334 | 450 |
| 100k-row table after 50 epochs (every 10 last compacted at epoch 50): cold 100-key lookup, read only | 5,444 | 3,381 | 1,124 | 1,546 | 649 | 977 | 3,002 | 3,381 | 894 | 1,551 | 594 | 997 |
| 100k-row table after 50 epochs (every 10 last compacted at epoch 50): cold 100-key lookup, open + read | 5,565 | 3,526 | 1,247 | 1,691 | 791 | 1,138 | 3,126 | 3,529 | 1,021 | 1,704 | 740 | 1,166 |
| After 50 epochs: objects stored (count; replaced files are never deleted, paimon-rust has no snapshot expiry) | 1041 | 1041 | 1520 | 1520 | 1161 | 1161 | 1041 | 1041 | 1495 | 1495 | 1161 | 1161 |
| After 50 epochs: MB stored (same reason) | 6.0 | 6.0 | 12.7 | 12.7 | 11.8 | 11.8 | 15.5 | 15.5 | 29.9 | 29.9 | 26.4 | 26.4 |
| Streaming job, 20 versions: read one version's changes | 281 | 186 | 240 | 142 | 251 | 145 | 254 | 208 | 250 | 162 | 253 | 170 |
| Streaming job, 20 versions: checkpoint state + cursor (every 10: compaction every 10th) | 1,465 | 1,053 | 2,764 | 1,300 | 1,563 | 1,095 | 1,644 | 1,228 | 2,818 | 1,457 | 1,676 | 1,213 |
| Contract check: two writers race, one wins | fail: both commit | fail: both commit | fail: both commit | fail: both commit | fail: both commit | fail: both commit | fail: both commit | fail: both commit | fail: both commit | fail: both commit | fail: both commit | fail: both commit |

- **Compaction cuts the 50-epoch 100-key lookup from 5.6 s to 0.8 s** (Parquet, every 10) and
  from 3.1 s to 0.7 s (Vortex, every 10). Inline lands between, at 1.0 to 1.2 s.
- **Inline compaction makes every commit slow**: 7.4 s per epoch on average without the cache
  (350 GETs per commit) and 2.3 s with it, against 1.9 s and 1.2 s with no compaction.
- **Every 10 keeps ordinary epochs cheap** (median 2.1 s uncached, 1.2 s cached) and pays on the
  compaction epoch (up to 15 s uncached, 4 s cached); spread over all epochs that is 2.9 s and
  1.5 s.
- **The cache slows a cold lookup after many epochs** (1.1 s against 0.8 s, every 10): in a fresh
  process the cache starts empty and filling it costs more than it saves on one read.
- **Storage keeps growing**: nothing expires old snapshots or deletes replaced files, so objects
  and bytes rise with compaction. Snapshot expiry is not part of these runs.
- **Racing writers still both commit**: the fork build used here carries the compaction fix only,
  not the public conditional commit.

### Slow paths

[`results/profiling/`](results/profiling/) traces the cases that looked slower than 20 ms per
request explains, says what limits each, and measures the fixes before and after.

### What each backend can do

Each row is a use case the harness exercises end to end (`check` and `jobs`). "Not
possible" says why. The Paimon row holds for all four file formats, cached or not.

| Use case | arrow-files | parquet-segments | arrow-state | paimon-* | slatedb |
| --- | --- | --- | --- | --- | --- |
| Point lookups | yes | yes; reads every segment | yes; one ranged GET per file | yes | yes |
| Key range read | yes; reads every key group | yes; reads every segment | yes; reads every key group | yes; reads every bucket | yes; native ordered scan |
| Atomic commit, retry with the same key | yes | yes | not applicable: no `Table` | yes | not applicable: no `Table` |
| Commit at a stale head is refused | yes | yes | not applicable | yes, but the check is not atomic | not applicable |
| Two writers race, exactly one wins | yes (put-if-absent) | yes (put-if-absent on the entry's base offset) | not applicable: one writer per state | **fails**: both commits land. `paimon-rust` 0.5 keeps its atomic "commit if latest" call private | single writer by design (not exercised) |
| `AS OF` an older version | yes | yes | yes: open at a checkpoint | yes (`scan.snapshot-id`) | not wired up: this backend refuses `open(Some(..))` |
| Delete by weight -1 | yes | yes | yes | yes (row kind -D) | yes |
| Change feed between versions | yes | yes: the segments after a version | **not possible**: state holds current values; its job reads changes from Parquet segments | yes (incremental delta scan) | **not possible**: current values only, no versions |
| Job state with checkpoints, cursor resume after a crash | yes | yes | yes | yes | yes |

### What the numbers show

- **The current state format wins where it reads little or nothing.** `arrow-state` checkpoints
  in 69 ms with 2 PUTs because it writes one change file and one small record and reads nothing
  first; the real design also fences that commit with one conditional write in its control plane,
  which this backend leaves out. A cold 1-key lookup is one ranged GET of one key group's part.
  A cold 100-key lookup reads the whole 27 MB base (446 ms), slower than `arrow-files` and Paimon.
  Repeated keys answer in about 1 ms from its in-memory decoded parts, like a worker's state cache.
- **The current table format reads every segment for every lookup.** `parquet-segments` has no
  key pruning, and each commit lists the manifest and reads every entry to check its commit key,
  so commit GETs grow with history (26 per epoch in this run).
- **Vortex is the fastest Paimon format, but requests hide it.** With no S3 latency, Vortex decodes
  a 100-key lookup in 62 ms against 88 for Parquet, 268 for Avro and 311 for ORC. At 20 ms per
  request the gap shrinks, and with the cache Parquet and Vortex make the same 23 GETs and land
  within 10%. ORC's Rust reader makes 151 GETs for a 100-key lookup against 23 to 39 for the
  others, and with no cache an ORC lookup after 50 epochs takes 18.7 s. Avro writes the smallest
  files (4.2 MB against 6.0 for Parquet, 15.6 for Vortex, 23.5 for ORC after 50 epochs).
- **The cache matters more than the format.** With the cache, Parquet, ORC and Vortex answer warm
  100-key lookups in about 100 ms with 1 GET (Avro in about 330 ms, decoding dominates); the cache
  costs about 20 ms more to open and up to 70 ms more on the first cold read, except for ORC, where
  it cuts a 100-key lookup from 151 GETs to 39, and every
  format writes an epoch in about 1.1 s instead of about 1.9 s.
- **Without compaction the table formats decay** (see "Paimon compaction" for Paimon with it). After 50 epochs a 100-key lookup is
  5 to 33 times slower on `arrow-files`, `parquet-segments` and every Paimon variant. SlateDB and
  `arrow-state` stay within 1.2×.

### Caveats

- Simulator only: moto adds its own overhead per request; latency and bandwidth are simulated.
- Paimon is untuned: 16 fixed buckets, default file sizes, default compaction triggers, no snapshot
  expiry; the main comparison runs without compaction (see "Paimon compaction").
- SlateDB runs on defaults, apart from the scan read-ahead and a `DbReader` for read-only processes
  (rows above were measured before those changes: a writer for reads, one block per request).
- `parquet-segments` and `arrow-state` follow one existing design's storage code: the layout,
  the commit and compaction rules and the request pattern. They leave out column statistics,
  segment merging (`OPTIMIZE`) and reuse of exchange files as state changes.
- One dataset shape (i64 key, 100-byte payload).
