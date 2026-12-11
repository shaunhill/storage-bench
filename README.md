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
`i64`; a filter is "these keys" or "this key range"):

```rust
trait TableStore { async fn create(&self, def: &TableDef); async fn open(&self) -> Arc<dyn Table>; }
trait Table {
    async fn head(&self) -> Option<Version>;
    async fn stage(&self, rows: Vec<RecordBatch>) -> Staged;                  // files, not visible
    async fn commit(&self, staged: Vec<Staged>, expected: Option<Version>, key: CommitKey) -> Version;
    async fn plan(&self, at: ReadAt, keys: Option<&[i64]>) -> Vec<Split>;     // AS OF
    async fn changes(&self, from: Version, to: Version) -> Vec<Split>;         // with weights
    async fn read(&self, split: Split) -> Vec<RecordBatch>;
}
trait StateStore { async fn create(&self, def: &TableDef); async fn open(&self, at: Option<CheckpointRef>) -> Box<dyn State>; }
trait State {
    async fn get(&self, keys: &[i64]) -> Vec<RecordBatch>;
    async fn scan(&self) -> Vec<RecordBatch>;
    fn put(&mut self, rows: RecordBatch);                                      // buffered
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

Tables are in [`results/`](results/). Both runs are on the simulator, so treat the numbers as
relative, not as real S3 latencies. Medians of total cold time (open + operation):

| Op | arrow-files | paimon | slatedb |
| --- | --- | --- | --- |
| lookup:1 (200k rows, 20 ms/request) | 49 ms | 270 ms | 703 ms |
| lookup:100 | 90 ms | 1,284 ms | 1,231 ms |
| lookup:1000 | 88 ms | 1,291 ms | 5,365 ms |
| scan | 86 ms | 965 ms | 184 s |

What the requests show:

- **Paimon reads files one after another.** 54 GETs take about 1.2 s, roughly one request
  latency each, while `arrow-files` issues its 17 GETs in parallel. Paimon reads far fewer bytes
  (5.8 MB against 25.6 MB) because it prunes by bucket and reads column chunks; parallel split
  reads would close most of the gap.
- **SlateDB's cold open costs about 600 ms** (manifest, WAL replay, ~30 requests) because the
  backend opens a writer. A read-only `DbReader` and a block cache are the obvious next tests.
  Its scan with default settings makes thousands of small sequential GETs.
- **Whole-file GETs win while files are small.** With 80 MB/s per request and 500k rows
  (`results/run2-…`), arrow-files rises to 110–190 ms and would keep growing with data size;
  Paimon's byte count grows more slowly.

Warm reads (`results/run3-*`, 200k rows, medians, cold / warm):

| Op | arrow-files | paimon | slatedb |
| --- | --- | --- | --- |
| lookup:1 | 70 / 46 ms | 276 / 208 ms | 658 / 28 ms |
| lookup:100 | 101 / 73 ms | 1,394 / 909 ms | 1,416 / 482 ms |
| lookup:1000 | 96 / 71 ms | 1,384 / 912 ms | 5,154 / 3,011 ms |
| scan | 108 / 79 ms | 1,053 / 566 ms | not run (184 s cold) |

`paimon-rust` has no read cache, so warm lookups still make 8 to 37 GETs. SlateDB's block
cache makes a repeated single-key lookup cheap, but random keys still cost about one GET each.

Write workload (`results/run4-*`, 100k rows, 50 epochs of 1,800 updates and 200 inserts):

| | arrow-files | paimon | slatedb |
| --- | --- | --- | --- |
| Write per epoch (median) | 65 ms | 5.5 s (0.8 s at epoch 1, 9.4 s at 50) | 39 ms |
| PUTs / GETs per epoch | 2 / 0 | 54 / 295 | 1 / 0.4 |
| Objects before → after | 17 → 67 | 41 → 1,523 | 13 → 91 |
| lookup:100 before → after | 82 → 185 ms | 1.3 → 5.3 s | 1.0 → 0.9 s |
| scan before → after | 87 → 184 ms | 1.0 → 4.1 s | 86 → 147 s |

The Paimon writer here never compacts (`paimon-rust` 0.5 has a separate compaction API that
this benchmark does not call yet), so files and write time grow every epoch.

Caveats: moto adds its own overhead per request; latency and bandwidth are simulated; SlateDB
and Paimon run with default settings; only one dataset shape is tested.
