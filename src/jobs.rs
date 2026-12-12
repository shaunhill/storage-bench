use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{ensure, Context, Result};
use arrow_array::{cast::AsArray, types::{Float64Type, Int64Type}, Float64Array, Int64Array, RecordBatch, StringArray};
use serde::Serialize;

use crate::dataset::Dataset;
use crate::s3::S3Config;
use crate::storage::{rows, weights, without_weight, CommitKey, Filter, ReadAt, State, Table, Version, WEIGHT};
use crate::table_state::read_all;
use crate::backends;

const CURSOR: i64 = -1;

#[derive(Serialize, Debug, Clone, Default)]
pub struct JobReport {
    pub backend: String,
    pub source: String,
    pub source_note: String,
    pub steps: usize,
    pub change_rows_per_step: f64,
    pub changes_ms_median: f64,
    pub lookup_ms_median: f64,
    pub checkpoint_ms_median: f64,
    pub step_ms_median: f64,
    pub step_ms_p95: f64,
    pub restart_open_ms: f64,
    pub restart_cursor_ms: f64,
    pub resumed_at: u64,
    pub correct: String,
}

fn q(mut v: Vec<f64>, p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() - 1) as f64 * p).round() as usize]
}

/// The job's position and result, stored in its state as the row with key `CURSOR`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Cursor {
    version: Version,
    total: f64,
}

impl Cursor {
    fn row(&self) -> RecordBatch {
        RecordBatch::try_new(
            Dataset::schema(),
            vec![
                Arc::new(Int64Array::from(vec![CURSOR])),
                Arc::new(Int64Array::from(vec![self.version as i64])),
                Arc::new(Float64Array::from(vec![self.total])),
                Arc::new(StringArray::from(vec!["cursor"])),
            ],
        )
        .unwrap()
    }

    async fn load(st: &dyn State) -> Result<Self> {
        for b in st.get(&[CURSOR]).await? {
            if b.num_rows() > 0 {
                return Ok(Cursor {
                    version: b.column(1).as_primitive::<Int64Type>().value(0) as Version,
                    total: b.column(2).as_primitive::<Float64Type>().value(0),
                });
            }
        }
        Ok(Cursor::default())
    }
}

struct Step {
    changes_ms: f64,
    lookup_ms: f64,
    checkpoint_ms: f64,
    total_ms: f64,
    rows: u64,
}

/// Put the next source version's rows and the advanced cursor into `st`, without a
/// checkpoint.
async fn apply(src: &dyn Table, st: &mut dyn State, cursor: Cursor) -> Result<(Cursor, Step)> {
    let next = cursor.version + 1;
    let t0 = Instant::now();
    let changes = read_all(src, src.changes(cursor.version, next).await?).await?;
    let changes_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let mut latest: HashMap<i64, (usize, usize, i64)> = HashMap::new();
    for (bi, b) in changes.iter().enumerate() {
        let w = weights(b);
        for (ri, k) in b.column(0).as_primitive::<Int64Type>().values().iter().enumerate() {
            latest.insert(*k, (bi, ri, w[ri]));
        }
    }
    let keys: Vec<i64> = latest.keys().copied().collect();
    let t1 = Instant::now();
    let old = st.get(&keys).await?;
    let lookup_ms = t1.elapsed().as_secs_f64() * 1000.0;
    let mut total = cursor.total;
    for b in &old {
        total -= b.column(1).as_primitive::<Int64Type>().values().iter().map(|c| *c as f64).sum::<f64>();
    }
    for (bi, ri, w) in latest.values() {
        if *w > 0 {
            total += changes[*bi].column(1).as_primitive::<Int64Type>().value(*ri) as f64;
        }
    }
    for b in &changes {
        st.put(b.clone());
    }
    let advanced = Cursor { version: next, total };
    st.put(advanced.row());
    let step = Step { changes_ms, lookup_ms, checkpoint_ms: 0.0, total_ms: t0.elapsed().as_secs_f64() * 1000.0, rows: rows(&changes) };
    Ok((advanced, step))
}

/// Apply and checkpoint versions until the cursor reaches `until`.
async fn run_until(src: &dyn Table, st: &mut dyn State, mut cursor: Cursor, until: Version, steps: &mut Vec<Step>) -> Result<Cursor> {
    while cursor.version < until {
        let (next, mut step) = apply(src, st, cursor).await?;
        let t = Instant::now();
        st.checkpoint(next.version).await?;
        step.checkpoint_ms = t.elapsed().as_secs_f64() * 1000.0;
        step.total_ms += step.checkpoint_ms;
        steps.push(step);
        cursor = next;
    }
    Ok(cursor)
}

fn removals(ds: &Dataset, keys: &[i64]) -> RecordBatch {
    let b = crate::storage::with_weight(&ds.batch(keys));
    let i = b.schema().index_of(WEIGHT).unwrap();
    let mut cols = b.columns().to_vec();
    cols[i] = Arc::new(Int64Array::from(vec![-1i64; keys.len()]));
    RecordBatch::try_new(b.schema(), cols).unwrap()
}

/// A base load, then one version per epoch of updates, inserts and deletes.
async fn load_source(src: &dyn Table, ds: &Dataset, epochs: u64, updates: usize, inserts: usize, deletes: usize) -> Result<Version> {
    let all: Vec<i64> = (0..ds.rows as i64).collect();
    let s = src.stage(vec![ds.batch(&all)]).await?;
    let mut head = src.commit(vec![s], None, CommitKey { writer: "loader".into(), seq: 1 }).await?;
    for e in 1..=epochs {
        let mut keys = ds.epoch_keys(e, updates + deletes, inserts);
        let gone: Vec<i64> = keys.drain(..deletes).collect();
        let mut batches = vec![ds.epoch_batch(&keys, e)];
        if !gone.is_empty() {
            batches.push(removals(ds, &gone));
        }
        let s = src.stage(batches).await?;
        head = src.commit(vec![s], Some(head), CommitKey { writer: "loader".into(), seq: e + 1 }).await?;
    }
    Ok(head)
}

fn counts(bs: &[RecordBatch], keep: &[i64]) -> HashMap<i64, i64> {
    let mut m = HashMap::new();
    for b in bs {
        let b = without_weight(b);
        let ks = b.column(0).as_primitive::<Int64Type>();
        let cs = b.column(1).as_primitive::<Int64Type>();
        for i in 0..b.num_rows() {
            if keep.contains(&ks.value(i)) {
                m.insert(ks.value(i), cs.value(i));
            }
        }
    }
    m
}

/// The state must equal the source at `head`: rows, total and a sample of values.
async fn verify(src: &dyn Table, st: &dyn State, ds: &Dataset, head: Version) -> Result<()> {
    let truth = read_all(src, src.plan(ReadAt::Latest, &Filter::All).await?).await?;
    let truth_total: f64 = truth.iter().flat_map(|b| b.column(1).as_primitive::<Int64Type>().values().to_vec()).map(|c| c as f64).sum();
    let state_rows = rows(&st.scan().await?) - 1;
    let end = Cursor::load(st).await?;
    ensure!(end.version == head, "cursor {}, head {head}", end.version);
    ensure!(state_rows == rows(&truth), "state has {state_rows} rows, source {}", rows(&truth));
    ensure!((end.total - truth_total).abs() < 0.5, "total {}, source {truth_total}", end.total);
    let probe = ds.random_keys(100, 7);
    let theirs = read_all(src, src.plan(ReadAt::Latest, &Filter::Keys(probe.clone())).await?).await?;
    ensure!(counts(&st.get(&probe).await?, &probe) == counts(&theirs, &probe), "probed rows differ");
    Ok(())
}

pub async fn run_one(s3: &S3Config, name: &str, prefix: &str, ds: &Dataset, epochs: u64, updates: usize, inserts: usize, deletes: usize) -> Result<JobReport> {
    let (src_name, note) = match backends::table(name, s3, &format!("{prefix}/{name}/source"))? {
        Some(_) => (name.to_string(), String::new()),
        None => (
            "arrow-files".to_string(),
            format!("{name} has no change feed (it keeps current values only, no versions to read changes from), so the source is arrow-files and {name} holds the job's state"),
        ),
    };
    let src_store = backends::table(&src_name, s3, &format!("{prefix}/{name}/source"))?.unwrap();
    src_store.create(&ds.table_def()).await?;
    let src = src_store.open().await?;
    let head = load_source(src.as_ref(), ds, epochs, updates, inserts, deletes).await?;

    let store = backends::state(name, s3, &format!("{prefix}/{name}/state"))?;
    store.create(&ds.table_def()).await?;
    let crash_after = head / 2;
    let mut steps = vec![];
    {
        let mut st = store.open(None).await?;
        let start = Cursor::load(st.as_ref()).await?;
        let cursor = run_until(src.as_ref(), st.as_mut(), start, crash_after, &mut steps).await?;
        let _lost_in_crash = apply(src.as_ref(), st.as_mut(), cursor).await?;
    }
    let t = Instant::now();
    let mut st = store.open(None).await.context("reopen after crash")?;
    let restart_open_ms = t.elapsed().as_secs_f64() * 1000.0;
    let t = Instant::now();
    let resumed = Cursor::load(st.as_ref()).await?;
    let restart_cursor_ms = t.elapsed().as_secs_f64() * 1000.0;
    run_until(src.as_ref(), st.as_mut(), resumed, head, &mut steps).await?;

    let correct = async {
        ensure!(resumed.version == crash_after, "resumed at version {}, last checkpoint was {crash_after}", resumed.version);
        verify(src.as_ref(), st.as_ref(), ds, head).await
    }
    .await;
    let ms = |f: fn(&Step) -> f64| steps.iter().map(f).collect::<Vec<_>>();
    Ok(JobReport {
        backend: name.into(),
        source: src_name,
        source_note: note,
        steps: steps.len(),
        change_rows_per_step: steps.iter().map(|s| s.rows as f64).sum::<f64>() / steps.len() as f64,
        changes_ms_median: q(ms(|s| s.changes_ms), 0.5),
        lookup_ms_median: q(ms(|s| s.lookup_ms), 0.5),
        checkpoint_ms_median: q(ms(|s| s.checkpoint_ms), 0.5),
        step_ms_median: q(ms(|s| s.total_ms), 0.5),
        step_ms_p95: q(ms(|s| s.total_ms), 0.95),
        restart_open_ms,
        restart_cursor_ms,
        resumed_at: resumed.version,
        correct: match correct {
            Ok(()) => "pass".into(),
            Err(e) => format!("FAIL: {e}"),
        },
    })
}

pub fn markdown(rs: &[JobReport], epochs: u64, updates: usize, inserts: usize, deletes: usize, rows: u64) -> String {
    let mut s = format!(
        "Source: {rows} rows, then {epochs} versions of {updates} updates, {inserts} inserts and {deletes} deletes. The job processes one version per step, crashes after half, resumes from its cursor.\n\n| Backend | Source | Steps | Change rows/step | Changes read ms | State lookup ms | Checkpoint ms | Step ms median | p95 | Reopen ms | Cursor read ms | Resumed at | Correct |\n| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n"
    );
    for r in rs {
        s += &format!(
            "| {} | {} | {} | {:.0} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {} | {} |\n",
            r.backend, r.source, r.steps, r.change_rows_per_step, r.changes_ms_median, r.lookup_ms_median, r.checkpoint_ms_median,
            r.step_ms_median, r.step_ms_p95, r.restart_open_ms, r.restart_cursor_ms, r.resumed_at, r.correct.replace('|', "/")
        );
    }
    for r in rs.iter().filter(|r| !r.source_note.is_empty()) {
        s += &format!("\n{}: {}.\n", r.backend, r.source_note);
    }
    s
}
