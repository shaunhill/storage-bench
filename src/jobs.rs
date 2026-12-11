//! A streaming job with a cursor, end to end, on each backend:
//!
//! 1. A source table gets a base load, then epochs of updates, inserts and deletes,
//!    one commit (version) each.
//! 2. The job reads the source's changes one version at a time (`Table::changes`),
//!    looks up the previous row of each changed key in its state (`State::get`),
//!    keeps a running total of `count` over the current rows, writes the new rows,
//!    and checkpoints the state together with its cursor (the last version done).
//! 3. Half-way it "crashes": it buffers one more step and drops the state without a
//!    checkpoint. A new job opens the state cold, reads the cursor and resumes.
//! 4. At the end the total and the rows must match a scan of the source: nothing lost,
//!    nothing counted twice.
//!
//! A backend that has no change feed (SlateDB) cannot be the source: its job reads
//! from an Arrow-files source instead, and the report says so.

use std::collections::HashMap;
use std::time::Instant;

use anyhow::{ensure, Context, Result};
use arrow_array::{cast::AsArray, types::{Float64Type, Int64Type}, Float64Array, Int64Array, RecordBatch, StringArray};
use serde::Serialize;

use crate::dataset::Dataset;
use crate::s3::S3Config;
use crate::storage::{rows, weights, without_weight, CommitKey, Filter, ReadAt, State, Table, WEIGHT};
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

/// The cursor row: count = last version done, total = running total.
fn cursor_row(version: u64, total: f64) -> RecordBatch {
    RecordBatch::try_new(
        Dataset::schema(),
        vec![
            std::sync::Arc::new(Int64Array::from(vec![CURSOR])),
            std::sync::Arc::new(Int64Array::from(vec![version as i64])),
            std::sync::Arc::new(Float64Array::from(vec![total])),
            std::sync::Arc::new(StringArray::from(vec!["cursor"])),
        ],
    )
    .unwrap()
}

async fn read_cursor(st: &dyn State) -> Result<(u64, f64)> {
    for b in st.get(&[CURSOR]).await? {
        if b.num_rows() > 0 {
            let v = b.column(1).as_primitive::<Int64Type>().value(0) as u64;
            let t = b.column(2).as_primitive::<Float64Type>().value(0);
            return Ok((v, t));
        }
    }
    Ok((0, 0.0))
}

struct Step {
    changes_ms: f64,
    lookup_ms: f64,
    checkpoint_ms: f64,
    total_ms: f64,
    rows: u64,
}

/// Process version `next` of the source into the state. With `commit` false, buffer
/// the work and stop before the checkpoint (a crash).
async fn step(src: &dyn Table, st: &mut dyn State, next: u64, total: &mut f64, commit: bool) -> Result<Step> {
    let t0 = Instant::now();
    let changes = read_all(src, src.changes(next - 1, next).await?).await?;
    let changes_ms = t0.elapsed().as_secs_f64() * 1000.0;
    // Newest change per key within the version (a version has one row per key here).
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
    for b in &old {
        for c in b.column(1).as_primitive::<Int64Type>().values() {
            *total -= *c as f64;
        }
    }
    for (_, (bi, ri, w)) in &latest {
        if *w > 0 {
            *total += changes[*bi].column(1).as_primitive::<Int64Type>().value(*ri) as f64;
        }
    }
    for b in &changes {
        st.put(b.clone());
    }
    st.put(cursor_row(next, *total));
    let mut checkpoint_ms = 0.0;
    if commit {
        let t2 = Instant::now();
        st.checkpoint(next).await?;
        checkpoint_ms = t2.elapsed().as_secs_f64() * 1000.0;
    }
    Ok(Step { changes_ms, lookup_ms, checkpoint_ms, total_ms: t0.elapsed().as_secs_f64() * 1000.0, rows: rows(&changes) })
}

fn removals(ds: &Dataset, keys: &[i64]) -> RecordBatch {
    let b = crate::storage::with_weight(&ds.batch(keys));
    let i = b.schema().index_of(WEIGHT).unwrap();
    let mut cols = b.columns().to_vec();
    cols[i] = std::sync::Arc::new(Int64Array::from(vec![-1i64; keys.len()]));
    RecordBatch::try_new(b.schema(), cols).unwrap()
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

    // Source: base load, then epochs.
    let all: Vec<i64> = (0..ds.rows as i64).collect();
    let mut head = None;
    let s = src.stage(vec![ds.batch(&all)]).await?;
    head = Some(src.commit(vec![s], head, CommitKey { writer: "loader".into(), seq: 1 }).await?);
    for e in 1..=epochs {
        let mut keys = ds.epoch_keys(e, updates + deletes, inserts);
        let gone: Vec<i64> = keys.drain(..deletes).collect();
        let mut batches = vec![ds.epoch_batch(&keys, e)];
        if !gone.is_empty() {
            batches.push(removals(ds, &gone));
        }
        let s = src.stage(batches).await?;
        head = Some(src.commit(vec![s], head, CommitKey { writer: "loader".into(), seq: e + 1 }).await?);
    }
    let head = head.unwrap();

    // The job, with a crash half-way.
    let store = backends::state(name, s3, &format!("{prefix}/{name}/state"))?;
    store.create(&ds.table_def()).await?;
    let crash_after = head / 2;
    let mut steps = vec![];
    {
        let mut st = store.open(None).await?;
        let (mut cursor, mut total) = read_cursor(st.as_ref()).await?;
        while cursor < crash_after {
            steps.push(step(src.as_ref(), st.as_mut(), cursor + 1, &mut total, true).await?);
            cursor += 1;
        }
        // Crash: work for the next version is buffered, never checkpointed.
        step(src.as_ref(), st.as_mut(), cursor + 1, &mut total, false).await?;
        drop(st);
    }
    let t = Instant::now();
    let mut st = store.open(None).await.context("reopen after crash")?;
    let restart_open_ms = t.elapsed().as_secs_f64() * 1000.0;
    let t = Instant::now();
    let (mut cursor, mut total) = read_cursor(st.as_ref()).await?;
    let restart_cursor_ms = t.elapsed().as_secs_f64() * 1000.0;
    let resumed_at = cursor;
    while cursor < head {
        steps.push(step(src.as_ref(), st.as_mut(), cursor + 1, &mut total, true).await?);
        cursor += 1;
    }

    // Check against the source.
    let truth = read_all(src.as_ref(), src.plan(ReadAt::Latest, &Filter::All).await?).await?;
    let truth_rows = rows(&truth);
    let truth_total: f64 = truth.iter().flat_map(|b| b.column(1).as_primitive::<Int64Type>().values().to_vec()).map(|c| c as f64).sum();
    let state_rows = rows(&st.scan().await?) - 1;
    let (end_cursor, end_total) = read_cursor(st.as_ref()).await?;
    let probe = ds.random_keys(100, 7);
    let mine = st.get(&probe).await?;
    let theirs = read_all(src.as_ref(), src.plan(ReadAt::Latest, &Filter::Keys(probe.clone())).await?).await?;
    let as_map = |bs: &[RecordBatch]| -> HashMap<i64, i64> {
        let mut m = HashMap::new();
        for b in bs {
            let b = without_weight(b);
            let ks = b.column(0).as_primitive::<Int64Type>();
            let cs = b.column(1).as_primitive::<Int64Type>();
            for i in 0..b.num_rows() {
                if probe.contains(&ks.value(i)) {
                    m.insert(ks.value(i), cs.value(i));
                }
            }
        }
        m
    };
    let correct = (|| -> Result<()> {
        ensure!(resumed_at == crash_after, "resumed at version {resumed_at}, last checkpoint was {crash_after}");
        ensure!(end_cursor == head, "cursor {end_cursor}, head {head}");
        ensure!(state_rows == truth_rows, "state has {state_rows} rows, source {truth_rows}");
        ensure!((end_total - truth_total).abs() < 0.5, "total {end_total}, source {truth_total}");
        ensure!(as_map(&mine) == as_map(&theirs), "probed rows differ");
        Ok(())
    })();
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
        resumed_at,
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
