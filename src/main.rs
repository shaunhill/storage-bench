//! storage-bench: compare storage engines on cold reads from S3-compatible storage.
//!
//! Every backend stores the same keyed dataset and answers the same three questions
//! from a fresh process (empty caches): open, look up N random keys, scan everything.
//! See README.md for how to run it and how to add a backend.

mod backend;
mod backends;
mod dataset;
mod s3;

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
    },
    /// Load every backend, then run every op `reps` times, each in a fresh process.
    All {
        #[command(flatten)]
        common: Common,
        /// Comma-separated backends; empty means all.
        #[arg(long, default_value = "")]
        backends: String,
        #[arg(long, default_value = "scan,lookup:1,lookup:100,lookup:1000")]
        ops: String,
        #[arg(long, default_value_t = 5)]
        reps: u64,
        /// Write results as JSON lines here too.
        #[arg(long)]
        out: Option<String>,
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
        Cmd::Once { common, op, seed } => {
            let m = once(&s3, &common, &op, seed).await?;
            println!("{}", serde_json::to_string(&m)?);
        }
        Cmd::All { common, backends: list, ops, reps, out } => {
            all(&s3, &common, &list, &ops, reps, out.as_deref()).await?
        }
    }
    Ok(())
}

fn dataset(c: &Common) -> Dataset {
    Dataset { rows: c.rows, payload: c.payload, groups: c.groups }
}

async fn load(s3: &S3Config, c: &Common) -> Result<()> {
    let b = backends::make(&c.backend, s3, &format!("{}/{}", c.prefix, c.backend))?;
    let ds = dataset(c);
    s3.reset_stats().await;
    let t = Instant::now();
    b.load(&ds).await.with_context(|| format!("load {}", c.backend))?;
    let ms = t.elapsed().as_secs_f64() * 1000.0;
    let stats = s3.stats().await;
    eprintln!("loaded {} rows into {} in {ms:.0} ms; requests {:?}", ds.rows, c.backend, stats);
    Ok(())
}

async fn once(s3: &S3Config, c: &Common, op: &str, seed: u64) -> Result<Measurement> {
    let b = backends::make(&c.backend, s3, &format!("{}/{}", c.prefix, c.backend))?;
    let ds = dataset(c);
    s3.reset_stats().await;
    let t0 = Instant::now();
    let opened = b.open().await.context("open")?;
    let open_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let t1 = Instant::now();
    let rows_returned = if op == "scan" {
        opened.scan().await?
    } else if let Some(n) = op.strip_prefix("lookup:") {
        let keys = ds.random_keys(n.parse()?, seed);
        let found = opened.lookup(&keys).await?;
        if found != keys.len() as u64 {
            bail!("{}: looked up {} keys, found {found}", c.backend, keys.len());
        }
        found
    } else {
        bail!("unknown op {op}")
    };
    let op_ms = t1.elapsed().as_secs_f64() * 1000.0;
    if op == "scan" && rows_returned != ds.rows {
        bail!("{}: scanned {rows_returned} rows, expected {}", c.backend, ds.rows);
    }
    Ok(Measurement {
        backend: c.backend.clone(),
        op: op.to_string(),
        rows: ds.rows,
        open_ms,
        op_ms,
        total_ms: open_ms + op_ms,
        rows_returned,
        requests: s3.stats().await,
    })
}

async fn all(
    s3: &S3Config,
    c: &Common,
    list: &str,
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
    let mut results: Vec<Measurement> = Vec::new();
    for name in &names {
        let mut cc = c.clone();
        cc.backend = name.clone();
        load(s3, &cc).await?;
        for op in ops.split(',') {
            for rep in 0..reps {
                // A fresh process per measurement: nothing cached in memory.
                let o = tokio::process::Command::new(&exe)
                    .args(["once", "--backend", name, "--op", op])
                    .args(["--rows", &c.rows.to_string(), "--payload", &c.payload.to_string()])
                    .args(["--groups", &c.groups.to_string(), "--prefix", &c.prefix])
                    .args(["--seed", &(rep + 1).to_string()])
                    .output()
                    .await?;
                if !o.status.success() {
                    bail!("{name} {op}: {}", String::from_utf8_lossy(&o.stderr));
                }
                let m: Measurement = serde_json::from_slice(&o.stdout)?;
                eprintln!("{name:12} {op:12} open {:8.1} ms  op {:8.1} ms", m.open_ms, m.op_ms);
                results.push(m);
            }
        }
    }
    if let Some(path) = out {
        let lines: Vec<String> = results.iter().map(|m| serde_json::to_string(m).unwrap()).collect();
        std::fs::write(path, lines.join("\n") + "\n")?;
    }
    println!("{}", report::markdown(&results));
    Ok(())
}

mod report {
    use super::Measurement;
    use std::collections::BTreeMap;

    fn median(mut v: Vec<f64>) -> f64 {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        v[v.len() / 2]
    }

    pub fn markdown(results: &[Measurement]) -> String {
        let mut groups: BTreeMap<(String, String), Vec<&Measurement>> = BTreeMap::new();
        for m in results {
            groups.entry((m.op.clone(), m.backend.clone())).or_default().push(m);
        }
        let mut s = String::from(
            "| Op | Backend | Open ms (median) | Op ms (median) | Total ms (median) | Total ms (max) | GETs | HEADs | LISTs | MB read |\n| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n",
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
            s += &format!("| {op} | {backend} | {open:.1} | {opm:.1} | {tot:.1} | {max:.1} | {g} | {h} | {l} | {mb} |\n");
        }
        s
    }
}
