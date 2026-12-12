# storage-bench

A small, reusable benchmark for **storage on object storage**: cold and warm reads, repeated
writes with checkpoints, and a streaming job with a cursor. Each read measurement runs in a
fresh process, opens a store that lives only in S3, does one operation and reports wall time
plus the S3 requests it made. Every report starts with the machine and storage it ran on.

It ships with four backends over the same dataset, all behind the storage traits described
below:

| Backend | Layout |
| --- | --- |
| `arrow-files` | One Arrow IPC file per key group plus a JSON index. The baseline: no format, whole-file GETs. |
| `paimon` | An Apache Paimon primary-key table (filesystem catalog) via [`paimon-rust`](https://crates.io/crates/paimon) 0.5. |
| `paimon-cached` | The same, with `paimon-rust`'s own local block cache on for every file type (in memory, 1 GB). |
| `slatedb` | A [SlateDB](https://slatedb.io) key-value store (LSM on object storage) 0.18. |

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
| `paimon` | Paimon primary-key table; weights become row kinds (`rowkind.field`) | via `TableState` |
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

Current results are in [`results/traits/`](results/traits/); each file starts with the machine
and storage it ran on, and each `.jsonl` has a `.host.json` beside it. Files directly in
`results/` predate the traits and are kept for history.

All runs so far are on a 4-CPU cloud container (Intel Xeon @ 2.10 GHz, 16.9 GB RAM,
Ubuntu 24.04) against the S3 simulator on the same machine at 20 ms per GET, 30 ms per PUT
and 80 MB/s per GET. Read the numbers as relative. They are not real S3 latencies, the host is
shared, and backends ran one after another, not interleaved.

### Comparison

Cold rows start a fresh process; "open + read" includes opening the table or database, "read only" does not. Medians of 5 runs; epoch writes are medians of 50 epochs; job rows are medians of 21 steps in one run. Sources: `results/traits/`.

| Measurement (ms unless noted; simulated S3, 20 ms per request, 4-CPU cloud container) | Arrow files | Paimon | Paimon + cache | SlateDB |
| --- | --- | --- | --- | --- |
| Cold open only | 29 | 127 | 152 | 668 |
| Cold 1-key lookup, read only | 106 | 210 | 261 | 109 |
| Cold 1-key lookup, open + read | 136 | 336 | 414 | 777 |
| Warm 1-key lookup, read only (already open) | 106 | 205 | 105 | 31 |
| Cold 100-key lookup, read only | 170 | 289 | 327 | 837 |
| Cold 100-key lookup, open + read | 200 | 419 | 481 | 1,547 |
| Warm 100-key lookup, read only (already open) | 169 | 239 | 127 | 690 |
| Cold range read of 1,000 keys, read only | 165 | 289 | 317 | 1,139 |
| Cold range read of 1,000 keys, open + read | 194 | 413 | 466 | 1,923 |
| Cold full scan of 200,000 rows, read only | 149 | 286 | 304 | not run: about 184,000 open + read in an earlier run |
| Cold full scan of 200,000 rows, open + read | 177 | 408 | 453 | not run |
| S3 GETs, cold 100-key lookup, open + read (count) | 17 | 39 | 23 | 150 |
| Write + checkpoint per epoch | 667 | 2,122 | 1,204 | 42 |
| S3 PUTs per epoch (count) | 17 | 37 | 37 | 1 |
| 100k rows, cold 100-key lookup before epochs, read only | 131 | 271 | 294 | 468 |
| 100k rows, cold 100-key lookup before epochs, open + read | 157 | 397 | 444 | 1,110 |
| 100k rows, cold 100-key lookup after 50 epochs, read only | 2,705 | 5,629 | 3,365 | 406 |
| 100k rows, cold 100-key lookup after 50 epochs, open + read | 2,738 | 5,754 | 3,517 | 1,071 |
| Read one version's changes (streaming job step) | 99 | 330 | 209 | n/a: keeps current values only, no versions |
| Job checkpoint (state + cursor) | 681 | 1,655 | 1,150 | 39 |
| Two writers race, one wins | pass | fail: both commit (atomic check is private in paimon-rust 0.5) | fail: same | n/a: single writer by design |

### What each backend can do

Each row is a use case the harness exercises end to end (`check` and `jobs`). "Not
possible" says why.

| Use case | arrow-files | paimon / paimon-cached | slatedb |
| --- | --- | --- | --- |
| Point lookups | yes | yes | yes |
| Key range read | yes; reads every key group | yes; reads every bucket | yes; native ordered scan |
| Full scan | yes | yes | yes, but slow on defaults (see below) |
| Atomic commit, retry with the same key | yes | yes | not applicable: no `Table` |
| Commit at a stale head is refused | yes | yes, but the check is not atomic | not applicable |
| Two writers race, exactly one wins | yes (S3 put-if-absent) | **fails**: both commits land. `paimon-rust` 0.5 keeps its atomic "commit if latest" call private | single writer by design; a newer writer fences the old one (not exercised here) |
| `AS OF` an older version | yes | yes (`scan.snapshot-id`) | not wired up: SlateDB has checkpoints and a reader, but this backend refuses `open(Some(..))` |
| Delete by weight -1 | yes | yes (row kind -D) | yes |
| Change feed between versions (streaming source) | yes | yes (incremental delta scan) | **not possible**: SlateDB keeps current values only, so there are no versions to read changes from |
| Job state with checkpoints, cursor resume after a crash | yes | yes | yes |

### Streaming job with a cursor (`jobs`)

20,000 source rows, then 20 versions of 900 updates, 100 inserts and 50 deletes. The job
reads one version's changes per step, applies them to keyed state, checkpoints state and
cursor together, crashes after half the steps and resumes from its cursor. Every backend
produced the right final state. SlateDB has no change feed, so its job reads changes from
`arrow-files` and keeps only its state in SlateDB. One run per backend, so these are single
measurements of 21 steps each, not repeated runs.

| Backend | Step ms (median) | Step p95 | Read changes ms | State lookup ms | Checkpoint ms | Reopen ms |
| --- | --- | --- | --- | --- | --- | --- |
| arrow-files | 1,422 | 2,133 | 99 | 656 | 681 | 31 |
| paimon | 2,943 | 3,669 | 330 | 923 | 1,655 | 125 |
| paimon-cached | 1,666 | 1,850 | 209 | 317 | 1,150 | 154 |
| slatedb | 141 | 148 | 94 | 7.7 | 39 | 895 |

SlateDB is the fast state store once open: a checkpoint is one PUT. Using a table format as
state costs a commit per checkpoint and a planned read per lookup.

### Reads (`all`, 200,000 rows, 16 key groups)

5 cold runs per cell, each in a fresh process, then 5 warm repeats in the same process.
Totals are open + operation. The slowest cold run stayed within 10% of the median in every
cell except SlateDB lookups (up to 12%).

| Op | arrow-files | paimon | paimon-cached | slatedb |
| --- | --- | --- | --- | --- |
| lookup:1, cold / warm ms | 136 / 106 | 336 / 205 | 414 / 105 | 777 / 31 |
| lookup:100 | 200 / 169 | 419 / 239 | 481 / 127 | 1,547 / 690 |
| lookup:1000 | 196 / 165 | 416 / 242 | 478 / 132 | 6,804 / 3,758 |
| range:1000 | 194 / 159 | 413 / 236 | 466 / 122 | 1,923 / 1,106 |
| scan | 177 / 149 | 408 / 226 | 453 / 111 | not run (minutes on defaults) |
| Cold GETs for lookup:100 | 17 | 39 | 23 | 150 |

What the requests show:

- **Paimon reads splits in parallel now.** `TableState` reads 32 splits at a time; before
  the traits, `paimon-rust` read one file after another and lookup:100 took 1.3 s.
- **The Paimon cache works on warm reads.** paimon-cached drops to about 1 GET per warm
  operation and is the fastest warm reader for 100 keys or more. Cold, it costs about 25 ms
  more to open.
- **Neither table format prunes multi-key lookups.** 100 keys touch every key group or bucket,
  so lookup:100, lookup:1000, range:1000 and scan cost the same. Only lookup:1 prunes.
- **SlateDB is one GET per key that misses its cache.** Its open is 670–780 ms (the backend
  opens a writer and replays the WAL), and lookup:1000 makes about 1,000 GETs in sequence.
  Its warm single-key lookup is the fastest of all at 31 ms.

### Writes over 50 epochs (`epochs`, 100,000 rows)

Each epoch upserts 1,800 existing keys, inserts 200 new ones and checkpoints. Write times
are over the 50 epochs of one run; the lookups are 5 cold runs before and after.

| Backend | Write ms (median) | p95 | PUTs / GETs per epoch | Objects before → after | lookup:100 cold ms before → after |
| --- | --- | --- | --- | --- | --- |
| arrow-files | 667 | 678 | 17 / 2 | 18 → 868 | 157 → 2,738 |
| paimon | 2,122 | 2,753 | 37 / 66 | 41 → 1,041 | 397 → 5,754 |
| paimon-cached | 1,204 | 1,253 | 37 / 9 | 41 → 1,041 | 444 → 3,517 |
| slatedb | 42 | 45 | 1 / 0.4 | 17 → 100 | 1,110 → 1,071 |

- **The table formats never compact here, so reads decay.** `arrow-files` writes one file per key group per
  epoch, and Paimon adds 20 files per epoch; after 50 epochs a 100-key lookup reads hundreds
  of small files. `paimon-rust` 0.5 has a separate compaction API that this benchmark does not
  call yet.
- **Paimon's write time grows without the cache** from 1.3 s at epoch 1 to 2.8 s at epoch 50
  (66 GETs per commit; growing metadata reads are the likely cause, not yet confirmed). With the
  cache it stays flat at about 1.2 s.
- **SlateDB stays flat**: one PUT per checkpoint, and a 100-key lookup costs the same
  after 50 epochs.

### Caveats

- Simulator only: moto adds its own overhead per request; latency and bandwidth are simulated.
- Paimon is untuned: no compaction during writes, 16 fixed buckets, default file sizes.
- SlateDB runs on defaults: block size, cache and prefetch are untuned, and the backend opens a
  writer even for reads.
- One dataset shape (i64 key, 100-byte payload).
- Next: a real S3 run on a stated machine, Paimon compaction every K epochs, SlateDB's
  read-only `DbReader`, and key pruning for multi-key lookups.
