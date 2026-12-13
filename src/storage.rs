//! Rules every implementation keeps:
//! - `Staged` and `Split` values go back only to the implementation that made them.
//! - Only `Table::commit` makes data visible. Each commit raises the version by one.
//! - A commit whose `CommitKey` the table already holds changes nothing and returns
//!   the version of that first commit.
//! - A commit with `expected = Some(v)` fails with `StorageError::Conflict` unless the
//!   head is still `v`.
//! - Rows carry an optional `__weight` column: +1 adds a row, -1 removes it, no column
//!   means +1. Reads return the merged rows (newest row per key, deleted keys gone)
//!   without the column; `changes` returns the committed rows with their weights.

use std::any::Any;
use std::sync::Arc;

use anyhow::Result;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

pub const WEIGHT: &str = "__weight";

pub type Version = u64;

/// `seq` grows per writer.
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

#[derive(Clone, Debug)]
pub enum Filter {
    All,
    Keys(Vec<i64>),
    /// `lo <= key < hi`.
    Range(i64, i64),
}

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("commit conflict: expected head {expected:?}, found {found:?}")]
    Conflict { expected: Option<Version>, found: Option<Version> },
}

pub struct Staged(pub Box<dyn Any + Send + Sync>);
pub struct Split(pub Box<dyn Any + Send + Sync>);

/// The key column is `key` (i64).
#[derive(Clone, Debug)]
pub struct TableDef {
    pub key_groups: u32,
}

#[async_trait]
pub trait TableStore: Send + Sync {
    /// Create the table empty, replacing anything at its location.
    async fn create(&self, def: &TableDef) -> Result<()>;
    async fn open(&self) -> Result<Arc<dyn Table>>;
}

#[async_trait]
pub trait Table: Send + Sync {
    async fn head(&self) -> Result<Option<Version>>;
    async fn stage(&self, rows: Vec<RecordBatch>) -> Result<Staged>;
    async fn commit(&self, staged: Vec<Staged>, expected: Option<Version>, key: CommitKey) -> Result<Version>;
    /// Splits may hold rows the filter drops; callers filter again.
    async fn plan(&self, at: ReadAt, filter: &Filter) -> Result<Vec<Split>>;
    /// The rows of the commits after `from`, up to and including `to`.
    async fn changes(&self, from: Version, to: Version) -> Result<Vec<Split>>;
    async fn read(&self, split: Split) -> Result<Vec<RecordBatch>>;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointRef(pub String);

#[async_trait]
pub trait StateStore: Send + Sync {
    /// Create the state empty, replacing anything there.
    async fn create(&self, def: &TableDef) -> Result<()>;
    /// Open at checkpoint `at`, or at the latest when `None`.
    async fn open(&self, at: Option<CheckpointRef>) -> Result<Box<dyn State>>;
    /// Open the latest state for reading only, beside a writer that may still be running.
    async fn open_reader(&self) -> Result<Box<dyn State>> {
        self.open(None).await
    }
}

#[async_trait]
pub trait State: Send + Sync {
    /// The current rows of these keys (missing keys are absent).
    async fn get(&self, keys: &[i64]) -> Result<Vec<RecordBatch>>;
    async fn scan(&self) -> Result<Vec<RecordBatch>>;
    /// `lo <= key < hi`.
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

pub fn weights(batch: &RecordBatch) -> Vec<i64> {
    match batch.column_by_name(WEIGHT) {
        Some(c) => c.as_any().downcast_ref::<Int64Array>().expect("i64 weight").values().to_vec(),
        None => vec![1; batch.num_rows()],
    }
}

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
