# storage-bench

A small, reusable benchmark for **cold reads from object storage**. Each measurement runs in a
fresh process, opens a store that lives only in S3, does one operation and reports wall time
plus the S3 requests it made. It answers questions like "how long does a point lookup take
from a cold start?" and "how many GETs does a full scan cost?" for different storage layouts.

It ships with three backends over the same dataset:

| Backend | Layout |
| --- | --- |
| `arrow-files` | One Arrow IPC file per key group plus a JSON index. The baseline: no format, whole-file GETs. |
| `paimon` | An Apache Paimon primary-key table (filesystem catalog) via [`paimon-rust`](https://crates.io/crates/paimon) 0.5. |
| `slatedb` | A [SlateDB](https://slatedb.io) key-value store (LSM on object storage) 0.18. |

## Dataset and operations

Rows are `key i64, count i64, total f64, payload utf8` (`--rows`, default 200,000; `--payload`
bytes per row, default 100), split into `--groups` key groups (default 16). Operations:

- `scan` reads every row.
- `lookup:N` fetches N random existing keys (seeded, so every backend gets the same keys).

Every run checks its answer: a lookup must find all N keys and a scan must return every row.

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

## Adding a backend

Implement two traits in `src/backend.rs` and register the name in `src/backends/mod.rs`:

```rust
#[async_trait] pub trait Backend: Send + Sync {
    async fn load(&self, ds: &Dataset) -> Result<()>;          // write the dataset
    async fn open(&self) -> Result<Box<dyn Opened>>;          // cold open, timed as open_ms
}
#[async_trait] pub trait Opened: Send + Sync {
    async fn lookup(&self, keys: &[i64]) -> Result<u64>;      // rows found
    async fn scan(&self) -> Result<u64>;                      // rows read
}
```

Use `S3Config::object_store()` for an `object_store` client that already honours the endpoint
and credentials. Heavy dependencies go behind a cargo feature, like `paimon` and `slatedb`.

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

Caveats: moto adds its own overhead per request; latency and bandwidth are simulated; SlateDB
and Paimon run with default settings; only one dataset shape is tested.
