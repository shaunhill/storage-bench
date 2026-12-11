//! Use-case checks of the storage contract in `storage.rs`, run against every backend.
//! Each check prints pass or fail and how long it took, so the same cases double as
//! small benchmarks of commit, AS OF, delete and changelog paths.

use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{bail, ensure, Result};
use arrow_array::{cast::AsArray, types::Int64Type, Int64Array, RecordBatch};

use crate::dataset::Dataset;
use crate::s3::S3Config;
use crate::storage::{rows, with_weight, CommitKey, Filter, ReadAt, StorageError, Table, WEIGHT};
use crate::table_state::read_all;
use crate::{backends, storage};

const ROWS: u64 = 2_000;

struct Outcome {
    backend: String,
    case: &'static str,
    ok: Result<()>,
    ms: f64,
}

async fn time(backend: &str, case: &'static str, f: impl Future<Output = Result<()>>) -> Outcome {
    let t = Instant::now();
    let ok = f.await;
    Outcome { backend: backend.to_string(), case, ok, ms: t.elapsed().as_secs_f64() * 1000.0 }
}

fn key(writer: &str, seq: u64) -> CommitKey {
    CommitKey { writer: writer.into(), seq }
}

fn counts_of(batches: &[RecordBatch], k: i64) -> Vec<i64> {
    let mut out = vec![];
    for b in batches {
        let keys = b.column(0).as_primitive::<Int64Type>();
        let counts = b.column(1).as_primitive::<Int64Type>();
        for i in 0..b.num_rows() {
            if keys.value(i) == k {
                out.push(counts.value(i));
            }
        }
    }
    out
}

async fn get(t: &dyn Table, at: ReadAt, keys: &[i64]) -> Result<Vec<RecordBatch>> {
    read_all(t, t.plan(at, &Filter::Keys(keys.to_vec())).await?).await
}

fn removal(ds: &Dataset, k: i64) -> RecordBatch {
    let b = with_weight(&ds.batch(&[k]));
    let i = b.schema().index_of(WEIGHT).unwrap();
    let mut cols = b.columns().to_vec();
    cols[i] = Arc::new(Int64Array::from(vec![-1i64]));
    RecordBatch::try_new(b.schema(), cols).unwrap()
}

async fn table_cases(name: &str, s3: &S3Config, prefix: &str, out: &mut Vec<Outcome>) -> Result<()> {
    let Some(store) = backends::table(name, s3, prefix)? else { return Ok(()) };
    let ds = Dataset { rows: ROWS, payload: 100, groups: 4 };
    store.create(&ds.table_def()).await?;
    let t = store.open().await?;
    let all: Vec<i64> = (0..ROWS as i64).collect();
    let mut v1 = 0;

    out.push(
        time(name, "commit, then retry with the same key", async {
            let s = t.stage(vec![ds.batch(&all)]).await?;
            v1 = t.commit(vec![s], None, key("w1", 1)).await?;
            let again = t.stage(vec![ds.batch(&all)]).await?;
            let v = t.commit(vec![again], None, key("w1", 1)).await?;
            ensure!(v == v1, "retry gave version {v}, first commit {v1}");
            ensure!(t.head().await? == Some(v1), "retry moved the head");
            ensure!(rows(&read_all(t.as_ref(), t.plan(ReadAt::Latest, &Filter::All).await?).await?) == ROWS, "row count");
            Ok(())
        })
        .await,
    );
    let mut v2 = 0;
    out.push(
        time(name, "commit at a stale head is refused", async {
            let s = t.stage(vec![ds.epoch_batch(&[0], 99)]).await?;
            v2 = t.commit(vec![s], Some(v1), key("w1", 2)).await?;
            let late = t.stage(vec![ds.epoch_batch(&[0], 7)]).await?;
            match t.commit(vec![late], Some(v1), key("w2", 1)).await {
                Err(e) if e.downcast_ref::<StorageError>().is_some() => {}
                Err(e) => bail!("expected a conflict, got {e}"),
                Ok(v) => bail!("stale commit succeeded as version {v}"),
            }
            ensure!(t.head().await? == Some(v2), "head moved");
            Ok(())
        })
        .await,
    );
    out.push(
        time(name, "AS OF an older version", async {
            ensure!(counts_of(&get(t.as_ref(), ReadAt::Version(v1), &[0]).await?, 0) == vec![0], "old value at v1");
            ensure!(counts_of(&get(t.as_ref(), ReadAt::Latest, &[0]).await?, 0) == vec![99], "new value at head");
            Ok(())
        })
        .await,
    );
    let mut v3 = 0;
    out.push(
        time(name, "a row with weight -1 deletes its key", async {
            let s = t.stage(vec![removal(&ds, 1)]).await?;
            v3 = t.commit(vec![s], Some(v2), key("w1", 3)).await?;
            ensure!(counts_of(&get(t.as_ref(), ReadAt::Latest, &[1]).await?, 1).is_empty(), "key 1 still there");
            let n = rows(&read_all(t.as_ref(), t.plan(ReadAt::Latest, &Filter::All).await?).await?);
            ensure!(n == ROWS - 1, "scan returned {n} rows");
            Ok(())
        })
        .await,
    );
    out.push(
        time(name, "two writers race for the same head: one wins", async {
            let head = t.head().await?;
            let a = t.stage(vec![ds.epoch_batch(&[2], 1)]).await?;
            let b = t.stage(vec![ds.epoch_batch(&[2], 2)]).await?;
            let (ra, rb) = tokio::join!(
                t.commit(vec![a], head, key("racer-a", 1)),
                t.commit(vec![b], head, key("racer-b", 1))
            );
            let wins = [ra.is_ok(), rb.is_ok()].iter().filter(|w| **w).count();
            ensure!(wins == 1, "{wins} of 2 racing commits succeeded (a: {:?}, b: {:?})", ra.map_err(|e| e.to_string()), rb.map_err(|e| e.to_string()));
            Ok(())
        })
        .await,
    );
    out.push(
        time(name, "changes between versions, with weights", async {
            let batches = read_all(t.as_ref(), t.changes(v1, v3).await?).await?;
            let mut seen: Vec<(i64, i64)> = vec![];
            for b in &batches {
                let w = storage::weights(b);
                for (i, k) in b.column(0).as_primitive::<Int64Type>().values().iter().enumerate() {
                    seen.push((*k, w[i]));
                }
            }
            seen.sort();
            ensure!(seen == vec![(0, 1), (1, -1)], "changes were {seen:?}");
            Ok(())
        })
        .await,
    );
    Ok(())
}

async fn state_cases(name: &str, s3: &S3Config, prefix: &str, out: &mut Vec<Outcome>) -> Result<()> {
    let store = backends::state(name, s3, prefix)?;
    let ds = Dataset { rows: ROWS, payload: 100, groups: 4 };
    store.create(&ds.table_def()).await?;
    out.push(
        time(name, "state: checkpoint, reopen cold, get, scan, range", async {
            let mut st = store.open(None).await?;
            st.put(ds.batch(&(0..ROWS as i64).collect::<Vec<_>>()));
            st.checkpoint(1).await?;
            st.put(ds.epoch_batch(&[5], 42));
            st.put(removal(&ds, 6));
            st.checkpoint(2).await?;
            st.close().await?;
            let st = store.open(None).await?;
            ensure!(counts_of(&st.get(&[5]).await?, 5) == vec![42], "update lost");
            ensure!(rows(&st.get(&[6]).await?) == 0, "delete lost");
            ensure!(rows(&st.scan().await?) == ROWS - 1, "scan count");
            ensure!(rows(&st.range(100, 200).await?) == 100, "range 100..200");
            st.close().await
        })
        .await,
    );
    Ok(())
}

pub async fn run(s3: &S3Config, list: &str, prefix: &str) -> Result<()> {
    let names: Vec<String> = if list.is_empty() {
        backends::names().iter().map(|s| s.to_string()).collect()
    } else {
        list.split(',').map(str::to_string).collect()
    };
    let mut out = vec![];
    for name in &names {
        let p = format!("{prefix}/{name}");
        table_cases(name, s3, &format!("{p}/table"), &mut out).await?;
        state_cases(name, s3, &format!("{p}/state"), &mut out).await?;
    }
    println!("| Backend | Case | Result | ms |\n| --- | --- | --- | --- |");
    let mut failed = 0;
    for o in &out {
        let r = match &o.ok {
            Ok(()) => "pass".to_string(),
            Err(e) => {
                failed += 1;
                format!("FAIL: {}", format!("{e:#}").replace('|', "/"))
            }
        };
        println!("| {} | {} | {} | {:.0} |", o.backend, o.case, r, o.ms);
    }
    if failed > 0 {
        bail!("{failed} checks failed");
    }
    Ok(())
}
