//! The storage interfaces under test. They follow the proposal in the spruit
//! architecture doc ("Storage interfaces: a proposal to agree"), cut down to what a
//! benchmark needs: keys are `i64`, a filter is "these keys", and the opaque
//! `Staged` and `Split` values belong to the implementation that made them.
//!
//! Rules every implementation keeps:
//! - Only `Table::commit` makes data visible. A version is a number that grows by one
//!   per commit.
//! - A commit whose `CommitKey` the table already holds changes nothing and returns
//!   the version of the first commit (a retry finds its first attempt).
//! - A commit with `expected = Some(v)` fails with `StorageError::Conflict` unless the
//!   head is still `v` (fencing: a writer that read the head and worked on it commits
//!   only if nobody committed in between).
//! - Rows carry an optional `__weight` column, DBSP style: +1 adds a row, -1 removes it.
//!   No column means +1 for every row. Reads of a keyed table return the merged rows
//!   (newest row per key, deleted keys gone) without the column; `changes` returns the
//!   committed rows with their weights.

use std::any::Any;
use std::sync::Arc;

use anyhow::Result;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

pub const WEIGHT: &str = "__weight";

pub type Version = u64;

/// Who committed, and which of their commits this is. `seq` grows per writer.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CommitKey {
    pub writer: String,
    pub seq: u64,
}

#[derive(Clone, Copy, Debug)]
pub enum ReadAt {
    Latest,
    Version(Version),
}

/// Which rows a read wants, by key.
#[derive(Clone, Debug)]
pub enum Filter {
    All,
    Keys(Vec<i64>),
    /// `lo <= key < hi`.
    Range(i64, i64),
}

impl Filter {
    pub fn keeps(&self, k: i64) -> bool {
        match self {
            Filter::All => true,
            Filter::Keys(ks) => ks.contains(&k),
            Filter::Range(lo, hi) => *lo <= k && k < *hi,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("commit conflict: expected head {expected:?}, found {found:?}")]
    Conflict { expected: Option<Version>, found: Option<Version> },
}

/// Files written by `stage`, not yet visible.
pub struct Staged(pub Box<dyn Any + Send + Sync>);
/// One unit of parallel read work.
pub struct Split(pub Box<dyn Any + Send + Sync>);

/// A keyed table definition. The key column is `key` (i64).
#[derive(Clone, Debug)]
pub struct TableDef {
    pub schema: SchemaRef,
    /// Key groups: Paimon buckets, file groups.
    pub buckets: u32,
}

/// Creates and opens tables. One table per store location in this benchmark.
#[async_trait]
pub trait TableStore: Send + Sync {
    /// Create the table empty, replacing anything at its location.
    async fn create(&self, def: &TableDef) -> Result<()>;
    async fn open(&self) -> Result<Arc<dyn Table>>;
}

#[async_trait]
pub trait Table: Send + Sync {
    async fn head(&self) -> Result<Option<Version>>;
    /// Write files. Nothing is visible yet.
    async fn stage(&self, rows: Vec<RecordBatch>) -> Result<Staged>;
    async fn commit(&self, staged: Vec<Staged>, expected: Option<Version>, key: CommitKey) -> Result<Version>;
    /// Read work for the table at a version. Splits may hold rows the filter drops;
    /// callers filter again.
    async fn plan(&self, at: ReadAt, filter: &Filter) -> Result<Vec<Split>>;
    /// The rows committed after `from` up to `to`, with weights.
    async fn changes(&self, from: Version, to: Version) -> Result<Vec<Split>>;
    async fn read(&self, split: Split) -> Result<Vec<RecordBatch>>;
}

/// A reference to a durable checkpoint, published with a task's commit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointRef(pub String);

/// Keyed operator state at one location.
#[async_trait]
pub trait StateStore: Send + Sync {
    /// Create the state empty, replacing anything there.
    async fn create(&self, def: &TableDef) -> Result<()>;
    /// Open from cold, at the latest checkpoint or at `at`.
    async fn open(&self, at: Option<CheckpointRef>) -> Result<Box<dyn State>>;
}

#[async_trait]
pub trait State: Send + Sync {
    /// The current rows of these keys (missing keys are absent).
    async fn get(&self, keys: &[i64]) -> Result<Vec<RecordBatch>>;
    /// Every current row.
    async fn scan(&self) -> Result<Vec<RecordBatch>>;
    /// The current rows with `lo <= key < hi`.
    async fn range(&self, lo: i64, hi: i64) -> Result<Vec<RecordBatch>>;
    /// Buffer rows (with an optional weight column) until the next checkpoint.
    fn put(&mut self, rows: RecordBatch);
    /// Make every put durable.
    async fn checkpoint(&mut self, epoch: u64) -> Result<CheckpointRef>;
    async fn close(self: Box<Self>) -> Result<()>;
}

pub fn rows(batches: &[RecordBatch]) -> u64 {
    batches.iter().map(|b| b.num_rows() as u64).sum()
}

/// The weight of each row: the `__weight` column, or +1.
pub fn weights(batch: &RecordBatch) -> Vec<i64> {
    match batch.column_by_name(WEIGHT) {
        Some(c) => c.as_any().downcast_ref::<Int64Array>().expect("i64 weight").values().to_vec(),
        None => vec![1; batch.num_rows()],
    }
}

/// The batch without its weight column.
pub fn without_weight(batch: &RecordBatch) -> RecordBatch {
    match batch.schema().index_of(WEIGHT) {
        Ok(i) => {
            let mut b = batch.clone();
            b.remove_column(i);
            b
        }
        Err(_) => batch.clone(),
    }
}

/// The batch with a weight column (+1 where it had none).
pub fn with_weight(batch: &RecordBatch) -> RecordBatch {
    if batch.schema().index_of(WEIGHT).is_ok() {
        return batch.clone();
    }
    let mut fields: Vec<Field> = batch.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new(WEIGHT, DataType::Int64, false));
    let mut cols = batch.columns().to_vec();
    cols.push(Arc::new(Int64Array::from(vec![1i64; batch.num_rows()])));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).expect("valid batch")
}
