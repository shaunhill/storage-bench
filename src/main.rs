#[cfg(all(feature = "paimon-compaction", not(feature = "paimon")))]
extern crate paimon_fork as paimon;

mod backends;
mod check;
mod dataset;
mod host;
mod jobs;
mod s3;
mod storage;
mod table_state;

use std::time::Instant;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};

use dataset::Dataset;
use s3::S3Config;

#[derive(Parser)]
#[command(about = "Cold-read benchmark for storage engines on S3")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// List the backends compiled in.
    Backends,
    /// Write the dataset with one backend.
    Load(Common),
    /// One cold measurement in this process: open, then one operation.
    Once {
        #[command(flatten)]
        common: Common,
        /// `scan`, or `lookup:<n>` for n random keys.
        #[arg(long)]
        op: String,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        /// Rows a scan must return; default `--rows`.
        #[arg(long)]
        expect_rows: Option<u64>,
        /// After the cold op, run it this many times in the same process with new keys,
        /// then this many times with the cold op's keys, and report both medians.
        #[arg(long, default_value_t = 0)]
        warm: u32,
    },
    /// Use-case checks of the storage contract (commit retry, fencing, AS OF, deletes,
    /// changes, reopen) on every backend, with timings.
    Check {
        #[arg(long, default_value = "")]
        backends: String,
        #[arg(long, default_value = "check")]
        prefix: String,
    },
    /// A streaming job with a cursor on each backend: changes in, state lookups,
    /// checkpoints, a crash half-way and a resume; checked against the source.
    Jobs {
        #[arg(long, default_value = "")]
        backends: String,
        #[arg(long, default_value_t = 20_000)]
        rows: u64,
        #[arg(long, default_value_t = 20)]
        epochs: u64,
        #[arg(long, default_value_t = 900)]
        updates: usize,
        #[arg(long, default_value_t = 100)]
        inserts: usize,
        #[arg(long, default_value_t = 50)]
        deletes: usize,
        #[arg(long, default_value = "jobs")]
        prefix: String,
        #[arg(long)]
        out: Option<String>,
    },
    /// Print the machine and storage description that reports include.
    Host,
    /// Per backend: load, cold reads, `epochs` upsert epochs with a checkpoint each,
    /// then the same cold reads again.
    Epochs {
        #[command(flatten)]
        common: Common,
        #[arg(long, default_value = "")]
        backends: String,
        #[arg(long, default_value_t = 50)]
        epochs: u64,
        /// Existing keys updated per epoch.
        #[arg(long, default_value_t = 1800)]
        updates: usize,
        /// New keys inserted per epoch.
        #[arg(long, default_value_t = 200)]
        inserts: usize,
        #[arg(long, default_value = "scan,lookup:100")]
        ops: String,
        #[arg(long, default_value_t = 2)]
        reps: u64,
        #[arg(long)]
        out: Option<String>,
    },
    /// Load every backend, then run every op `reps` times, each in a fresh process.
    All {
        #[command(flatten)]
        common: Common,
        /// Comma-separated backends; empty means all.
        #[arg(long, default_value = "")]
        backends: String,
        #[arg(long, default_value = "scan,lookup:1,lookup:100,lookup:1000,range:1000")]
        ops: String,
        #[arg(long, default_value_t = 5)]
        reps: u64,
        /// Write results as JSON lines here too.
        #[arg(long)]
        out: Option<String>,
        /// Warm repeats per measurement (see `once --warm`).
        #[arg(long, default_value_t = 0)]
        warm: u32,
    },
}

#[derive(clap::Args, Clone)]
struct Common {
    #[arg(long, default_value = "arrow-files")]
    backend: String,
    #[arg(long, default_value_t = 200_000)]
    rows: u64,
    /// Bytes of the string payload column per row.
    #[arg(long, default_value_t = 100)]
    payload: usize,
    /// Number of key groups (files, buckets) the data is split into.
    #[arg(long, default_value_t = 16)]
    groups: u32,
    /// Prefix under the bucket, so runs do not collide.
    #[arg(long, default_value = "bench")]
    prefix: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct Measurement {
    backend: String,
    op: String,
    rows: u64,
    open_ms: f64,
    op_ms: f64,
    total_ms: f64,
    rows_returned: u64,
    requests: Option<s3::Stats>,
    #[serde(default)]
    warm_ms: Option<f64>,
    #[serde(default)]
    warm_requests: Option<s3::Stats>,
    #[serde(default)]
    warm_reps: u32,
    #[serde(default)]
    repeat_ms: Option<f64>,
    #[serde(default)]
    repeat_requests: Option<s3::Stats>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let s3 = S3Config::from_env()?;
    match cli.cmd {
        Cmd::Backends => {
            for b in backends::names() {
                println!("{b}");
            }
        }
        Cmd::Load(c) => load(&s3, &c).await?,
        Cmd::Once { common, op, seed, expect_rows, warm } => {
            let m = once(&s3, &common, &op, seed, expect_rows, warm).await?;
            println!("{}", serde_json::to_string(&m)?);
        }
        Cmd::All { common, backends: list, ops, reps, out, warm } => {
            all(&s3, &common, &list, &ops, reps, out.as_deref(), warm).await?
        }
        Cmd::Check { backends: list, prefix } => {
            println!("{}", host::describe(&s3).await.markdown());
            check::run(&s3, &list, &prefix).await?
        }
        Cmd::Host => println!("{}", serde_json::to_string_pretty(&host::describe(&s3).await)?),
        Cmd::Jobs { backends: list, rows, epochs, updates, inserts, deletes, prefix, out } => {
            let names: Vec<String> = if list.is_empty() {
                backends::names().iter().map(|s| s.to_string()).collect()
            } else {
                list.split(',').map(str::to_string).collect()
            };
            let ds = Dataset { rows, payload: 100, groups: 16 };
            let mut reports = vec![];
            for name in &names {
                eprintln!("jobs: {name}");
                reports.push(jobs::run_one(&s3, name, &prefix, &ds, epochs, updates, inserts, deletes).await?);
            }
            let host = host::describe(&s3).await;
            if let Some(path) = out {
                std::fs::write(path, serde_json::to_string_pretty(&serde_json::json!({"host": host, "jobs": reports}))?)?;
            }
            println!("{}\n{}", host.markdown(), jobs::markdown(&reports, epochs, updates, inserts, deletes, rows));
        }
        Cmd::Epochs { common, backends: list, epochs: n, updates, inserts, ops, reps, out } => {
            epochs::run(&s3, &common, &list, n, updates, inserts, &ops, reps, out.as_deref()).await?
        }
    }
    Ok(())
}

fn dataset(c: &Common) -> Dataset {
    Dataset { rows: c.rows, payload: c.payload, groups: c.groups }
}

async fn load(s3: &S3Config, c: &Common) -> Result<()> {
    let b = backends::state(&c.backend, s3, &format!("{}/{}", c.prefix, c.backend))?;
    let ds = dataset(c);
    s3.reset_stats().await;
    let t = Instant::now();
    async {
        b.create(&ds.table_def()).await?;
        let mut st = b.open(None).await?;
        for g in 0..ds.groups {
            for batch in ds.group_batches(g) {
                st.put(batch);
            }
        }
        st.checkpoint(0).await?;
        st.close().await
    }
    .await
    .with_context(|| format!("load {}", c.backend))?;
    let ms = t.elapsed().as_secs_f64() * 1000.0;
    let stats = s3.stats().await;
    eprintln!("loaded {} rows into {} in {ms:.0} ms; requests {:?}", ds.rows, c.backend, stats);
    Ok(())
}

async fn once(
    s3: &S3Config,
    c: &Common,
    op: &str,
    seed: u64,
    expect_rows: Option<u64>,
    warm: u32,
) -> Result<Measurement> {
    let b = backends::state(&c.backend, s3, &format!("{}/{}", c.prefix, c.backend))?;
    let ds = dataset(c);
    let expected = expect_rows.unwrap_or(ds.rows);
    s3.reset_stats().await;
    s3.mark(&format!("{} open", c.backend)).await;
    let t0 = Instant::now();
    let opened = b.open_reader().await.context("open")?;
    let open_ms = t0.elapsed().as_secs_f64() * 1000.0;
    s3.mark(&format!("{} {op} cold", c.backend)).await;
    let t1 = Instant::now();
    let rows_returned = run_op(opened.as_ref(), &ds, &c.backend, op, seed, expected).await?;
    let op_ms = t1.elapsed().as_secs_f64() * 1000.0;
    let requests = s3.stats().await;

    let mut warm_times = vec![];
    s3.reset_stats().await;
    for i in 0..warm {
        s3.mark(&format!("{} {op} warm new keys", c.backend)).await;
        let t = Instant::now();
        run_op(opened.as_ref(), &ds, &c.backend, op, seed * 1000 + 1 + i as u64, expected).await?;
        warm_times.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let warm_requests = if warm > 0 { s3.stats().await } else { None };
    warm_times.sort_by(|a, b| a.partial_cmp(b).unwrap());

    let mut repeat_times = vec![];
    s3.reset_stats().await;
    for _ in 0..warm {
        s3.mark(&format!("{} {op} warm same keys", c.backend)).await;
        let t = Instant::now();
        run_op(opened.as_ref(), &ds, &c.backend, op, seed, expected).await?;
        repeat_times.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let repeat_requests = if warm > 0 { s3.stats().await } else { None };
    repeat_times.sort_by(|a, b| a.partial_cmp(b).unwrap());
    Ok(Measurement {
        backend: c.backend.clone(),
        op: op.to_string(),
        rows: ds.rows,
        open_ms,
        op_ms,
        total_ms: open_ms + op_ms,
        rows_returned,
        requests,
        warm_ms: warm_times.get(warm_times.len() / 2).copied(),
        warm_requests,
        warm_reps: warm,
        repeat_ms: repeat_times.get(repeat_times.len() / 2).copied(),
        repeat_requests,
    })
}

async fn run_op(
    opened: &dyn storage::State,
    ds: &Dataset,
    backend: &str,
    op: &str,
    seed: u64,
    expected: u64,
) -> Result<u64> {
    if op == "scan" {
        let n = storage::rows(&opened.scan().await?);
        if n != expected {
            bail!("{backend}: scanned {n} rows, expected {expected}");
        }
        Ok(n)
    } else if let Some(n) = op.strip_prefix("range:") {
        let n: i64 = n.parse()?;
        let lo = (seed as i64 * 7919) % (ds.rows as i64 - n).max(1);
        let found = storage::rows(&opened.range(lo, lo + n).await?);
        if found != n as u64 {
            bail!("{backend}: range of {n} keys returned {found}");
        }
        Ok(found)
    } else if let Some(n) = op.strip_prefix("lookup:") {
        let keys = ds.random_keys(n.parse()?, seed);
        let found = storage::rows(&opened.get(&keys).await?);
        if found != keys.len() as u64 {
            bail!("{backend}: looked up {} keys, found {found}", keys.len());
        }
        Ok(found)
    } else {
        bail!("unknown op {op}")
    }
}

async fn all(
    s3: &S3Config,
    c: &Common,
    list: &str,
    ops: &str,
    reps: u64,
    out: Option<&str>,
    warm: u32,
) -> Result<()> {
    let names: Vec<String> = if list.is_empty() {
        backends::names().iter().map(|s| s.to_string()).collect()
    } else {
        list.split(',').map(str::to_string).collect()
    };
    let exe = std::env::current_exe()?;
    let mut results: Vec<Measurement> = Vec::new();
    for name in &names {
        let mut cc = c.clone();
        cc.backend = name.clone();
        load(s3, &cc).await?;
        for op in ops.split(',') {
            for rep in 0..reps {
                results.push(cold(&exe, c, name, op, rep + 1, None, warm).await?);
            }
        }
    }
    if let Some(path) = out {
        let lines: Vec<String> = results.iter().map(|m| serde_json::to_string(m).unwrap()).collect();
        std::fs::write(path, lines.join("\n") + "\n")?;
    }
    let host = host::describe(s3).await;
    if let Some(path) = out {
        std::fs::write(format!("{path}.host.json"), serde_json::to_string_pretty(&host)?)?;
    }
    println!("{}\n{}", host.markdown(), report::markdown(&results));
    Ok(())
}

async fn cold(
    exe: &std::path::Path,
    c: &Common,
    name: &str,
    op: &str,
    seed: u64,
    expect_rows: Option<u64>,
    warm: u32,
) -> Result<Measurement> {
    let mut cmd = tokio::process::Command::new(exe);
    cmd.args(["once", "--backend", name, "--op", op])
        .args(["--rows", &c.rows.to_string(), "--payload", &c.payload.to_string()])
        .args(["--groups", &c.groups.to_string(), "--prefix", &c.prefix])
        .args(["--seed", &seed.to_string(), "--warm", &warm.to_string()]);
    if let Some(n) = expect_rows {
        cmd.args(["--expect-rows", &n.to_string()]);
    }
    let o = cmd.output().await?;
    if !o.status.success() {
        bail!("{name} {op}: {}", String::from_utf8_lossy(&o.stderr));
    }
    let m: Measurement = serde_json::from_slice(&o.stdout)?;
    eprintln!("{name:12} {op:12} open {:8.1} ms  op {:8.1} ms  warm {:?}", m.open_ms, m.op_ms, m.warm_ms);
    Ok(m)
}

mod epochs {
    use super::*;
    use futures::TryStreamExt;
    use object_store::ObjectStore;

    #[derive(Serialize, Debug, Clone)]
    pub struct EpochStat {
        pub backend: String,
        pub epoch: u64,
        pub ms: f64,
        pub requests: Option<s3::Stats>,
    }

    #[derive(Serialize, Debug, Clone)]
    pub struct ReadChange {
        pub op: String,
        pub before_ms: f64,
        pub after_ms: f64,
    }

    #[derive(Serialize, Debug, Clone)]
    pub struct Summary {
        pub backend: String,
        pub epochs: u64,
        pub write_ms_median: f64,
        pub write_ms_p95: f64,
        pub write_ms_max: f64,
        pub puts_per_epoch: Option<f64>,
        pub gets_per_epoch: Option<f64>,
        pub objects_before: usize,
        pub objects_after: usize,
        pub mb_after: f64,
        pub reads: Vec<ReadChange>,
    }

    async fn objects(s3: &S3Config, prefix: &str) -> Result<(usize, u64)> {
        let store = s3.object_store()?;
        let p = object_store::path::Path::from(prefix);
        let all: Vec<_> = store.list(Some(&p)).try_collect().await?;
        Ok((all.len(), all.iter().map(|o| o.size).sum()))
    }

    fn quantile(mut v: Vec<f64>, q: f64) -> f64 {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        v[((v.len() - 1) as f64 * q).round() as usize]
    }

    async fn reads(exe: &std::path::Path, c: &Common, name: &str, ops: &str, reps: u64, rows: u64) -> Result<Vec<(String, f64)>> {
        let mut out = vec![];
        for op in ops.split(',') {
            let mut t = vec![];
            for rep in 0..reps {
                t.push(cold(exe, c, name, op, rep + 1, Some(rows), 0).await?.total_ms);
            }
            out.push((op.to_string(), quantile(t, 0.5)));
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn run(
        s3: &S3Config,
        c: &Common,
        list: &str,
        n: u64,
        updates: usize,
        inserts: usize,
        ops: &str,
        reps: u64,
        out: Option<&str>,
    ) -> Result<()> {
        let names: Vec<String> = if list.is_empty() {
            backends::names().iter().map(|s| s.to_string()).collect()
        } else {
            list.split(',').map(str::to_string).collect()
        };
        let exe = std::env::current_exe()?;
        let ds = dataset(c);
        let mut stats = vec![];
        let mut summaries = vec![];
        for name in &names {
            let mut cc = c.clone();
            cc.backend = name.clone();
            let prefix = format!("{}/{}", c.prefix, name);
            load(s3, &cc).await?;
            let (objects_before, _) = objects(s3, &prefix).await?;
            let before = reads(&exe, &cc, name, ops, reps, ds.rows).await?;

            let backend = backends::state(name, s3, &prefix)?;
            let mut writer = backend.open(None).await.context("open for writing")?;
            let mut mine = vec![];
            for e in 1..=n {
                let rows = ds.epoch_batch(&ds.epoch_keys(e, updates, inserts), e);
                s3.reset_stats().await;
                s3.mark(&format!("{name} epoch {e}")).await;
                let t = Instant::now();
                writer.put(rows);
                writer.checkpoint(e).await.with_context(|| format!("{name} epoch {e}"))?;
                let ms = t.elapsed().as_secs_f64() * 1000.0;
                let st = EpochStat { backend: name.clone(), epoch: e, ms, requests: s3.stats().await };
                if e % 10 == 0 || e == 1 {
                    eprintln!("{name:12} epoch {e:4} {ms:8.1} ms {:?}", st.requests.as_ref().map(|r| r.put));
                }
                mine.push(st);
            }
            writer.close().await?;
            let (objects_after, bytes_after) = objects(s3, &prefix).await?;
            let after = reads(&exe, &cc, name, ops, reps, ds.rows + n * inserts as u64).await?;

            let ms: Vec<f64> = mine.iter().map(|s| s.ms).collect();
            let per = |f: fn(&s3::Stats) -> u64| -> Option<f64> {
                let v: Option<Vec<u64>> = mine.iter().map(|s| s.requests.as_ref().map(f)).collect();
                v.map(|v| v.iter().sum::<u64>() as f64 / v.len() as f64)
            };
            summaries.push(Summary {
                backend: name.clone(),
                epochs: n,
                write_ms_median: quantile(ms.clone(), 0.5),
                write_ms_p95: quantile(ms.clone(), 0.95),
                write_ms_max: quantile(ms, 1.0),
                puts_per_epoch: per(|r| r.put),
                gets_per_epoch: per(|r| r.get),
                objects_before,
                objects_after,
                mb_after: bytes_after as f64 / 1e6,
                reads: before
                    .into_iter()
                    .zip(after)
                    .map(|((op, before_ms), (_, after_ms))| ReadChange { op, before_ms, after_ms })
                    .collect(),
            });
            stats.extend(mine);
        }
        if let Some(path) = out {
            let mut lines: Vec<String> = stats.iter().map(|m| serde_json::to_string(m).unwrap()).collect();
            lines.extend(summaries.iter().map(|m| serde_json::to_string(m).unwrap()));
            std::fs::write(path, lines.join("\n") + "\n")?;
        }
        let host = host::describe(s3).await;
        if let Some(path) = out {
            std::fs::write(format!("{path}.host.json"), serde_json::to_string_pretty(&host)?)?;
        }
        println!("{}\n{}", host.markdown(), markdown(&summaries, updates, inserts));
        Ok(())
    }

    fn markdown(s: &[Summary], updates: usize, inserts: usize) -> String {
        let f = |v: Option<f64>| v.map(|v| format!("{v:.1}")).unwrap_or("n/a".into());
        let mut out = format!(
            "Each epoch upserts {updates} existing keys and inserts {inserts} new ones, then checkpoints.\n\n| Backend | Epochs | Write ms median | p95 | max | PUTs/epoch | GETs/epoch | Objects before → after | MB after |\n| --- | --- | --- | --- | --- | --- | --- | --- | --- |\n"
        );
        for m in s {
            out += &format!(
                "| {} | {} | {:.1} | {:.1} | {:.1} | {} | {} | {} → {} | {:.1} |\n",
                m.backend, m.epochs, m.write_ms_median, m.write_ms_p95, m.write_ms_max,
                f(m.puts_per_epoch), f(m.gets_per_epoch), m.objects_before, m.objects_after, m.mb_after
            );
        }
        out += "\n| Backend | Op | Cold total ms before | after | Slowdown |\n| --- | --- | --- | --- | --- |\n";
        for m in s {
            for ReadChange { op, before_ms: b, after_ms: a } in &m.reads {
                out += &format!("| {} | {op} | {b:.1} | {a:.1} | {:.1}× |\n", m.backend, a / b);
            }
        }
        out
    }
}

mod report {
    use super::Measurement;
    use std::collections::BTreeMap;

    fn median(mut v: Vec<f64>) -> f64 {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        v[v.len() / 2]
    }

    fn warm_cells(
        ms: &[&Measurement],
        time: impl Fn(&Measurement) -> Option<f64>,
        requests: impl Fn(&Measurement) -> Option<&crate::s3::Stats>,
    ) -> (String, String) {
        let times: Vec<f64> = ms.iter().filter_map(|m| time(m)).collect();
        if times.is_empty() {
            return ("n/a".into(), "n/a".into());
        }
        let gets: Vec<f64> =
            ms.iter().filter_map(|m| requests(m).map(|r| r.get as f64 / m.warm_reps.max(1) as f64)).collect();
        let g = if gets.is_empty() { "n/a".into() } else { format!("{:.1}", median(gets)) };
        (format!("{:.1}", median(times)), g)
    }

    pub fn markdown(results: &[Measurement]) -> String {
        let mut groups: BTreeMap<(String, String), Vec<&Measurement>> = BTreeMap::new();
        for m in results {
            groups.entry((m.op.clone(), m.backend.clone())).or_default().push(m);
        }
        let mut s = String::from(
            "| Op | Backend | Open ms (median) | Op ms (median) | Total ms (median) | Total ms (max) | GETs | HEADs | LISTs | MB read | Warm, new keys ms (median) | Warm, new keys GETs/op | Warm, same keys ms (median) | Warm, same keys GETs/op |\n| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n",
        );
        for ((op, backend), ms) in groups {
            let open = median(ms.iter().map(|m| m.open_ms).collect());
            let opm = median(ms.iter().map(|m| m.op_ms).collect());
            let tot = median(ms.iter().map(|m| m.total_ms).collect());
            let max = ms.iter().map(|m| m.total_ms).fold(0.0, f64::max);
            let (g, h, l, mb) = match &ms[0].requests {
                Some(r) => (r.get.to_string(), r.head.to_string(), r.list.to_string(), format!("{:.1}", r.get_bytes as f64 / 1e6)),
                None => ("n/a".into(), "n/a".into(), "n/a".into(), "n/a".into()),
            };
            let (wms, wg) = warm_cells(&ms, |m| m.warm_ms, |m| m.warm_requests.as_ref());
            let (rms, rg) = warm_cells(&ms, |m| m.repeat_ms, |m| m.repeat_requests.as_ref());
            s += &format!("| {op} | {backend} | {open:.1} | {opm:.1} | {tot:.1} | {max:.1} | {g} | {h} | {l} | {mb} | {wms} | {wg} | {rms} | {rg} |\n");
        }
        s
    }
}
