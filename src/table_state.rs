//! Keyed state kept in a table: `get` and `scan` read the table, `put` buffers rows,
//! and each `checkpoint` is one commit. This is how Paimon (or plain files) would back
//! operator state without a separate store.

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::Result;
use arrow_array::{cast::AsArray, types::Int64Type, RecordBatch};
use arrow_select::filter::filter_record_batch;
use async_trait::async_trait;
use futures::{stream, StreamExt, TryStreamExt};

use crate::storage::{CheckpointRef, CommitKey, Filter, ReadAt, State, StateStore, Table, TableDef, TableStore, Version};

/// Splits read at once.
pub const READS_IN_FLIGHT: usize = 32;

pub struct TableState<S: TableStore> {
    pub store: S,
    pub writer: String,
}

#[async_trait]
impl<S: TableStore> StateStore for TableState<S> {
    async fn create(&self, def: &TableDef) -> Result<()> {
        self.store.create(def).await
    }

    async fn open(&self, at: Option<CheckpointRef>) -> Result<Box<dyn State>> {
        let table = self.store.open().await?;
        let read_at = match &at {
            Some(r) => ReadAt::Version(r.0.parse()?),
            None => ReadAt::Latest,
        };
        let head = match at {
            Some(r) => Some(r.0.parse()?),
            None => table.head().await?,
        };
        Ok(Box::new(OpenTableState { table, read_at, head, buffer: vec![], writer: self.writer.clone() }))
    }
}

struct OpenTableState {
    table: Arc<dyn Table>,
    read_at: ReadAt,
    head: Option<Version>,
    buffer: Vec<RecordBatch>,
    writer: String,
}

impl OpenTableState {
    /// Plan, read and drop the rows `keep` rejects (a split can hold other keys).
    async fn read(&self, filter: &Filter, keep: impl Fn(i64) -> bool) -> Result<Vec<RecordBatch>> {
        let splits = self.table.plan(self.read_at, filter).await?;
        let batches = read_all(self.table.as_ref(), splits).await?;
        batches
            .iter()
            .map(|b| {
                let mask = b.column(0).as_primitive::<Int64Type>().iter().map(|k| k.map(&keep)).collect();
                Ok(filter_record_batch(b, &mask)?)
            })
            .collect()
    }
}

pub async fn read_all(table: &dyn Table, splits: Vec<crate::storage::Split>) -> Result<Vec<RecordBatch>> {
    let parts: Vec<Vec<RecordBatch>> = stream::iter(splits)
        .map(|s| table.read(s))
        .buffer_unordered(READS_IN_FLIGHT)
        .try_collect()
        .await?;
    Ok(parts.into_iter().flatten().collect())
}

#[async_trait]
impl State for OpenTableState {
    async fn get(&self, keys: &[i64]) -> Result<Vec<RecordBatch>> {
        let wanted: HashSet<i64> = keys.iter().copied().collect();
        self.read(&Filter::Keys(keys.to_vec()), |k| wanted.contains(&k)).await
    }

    async fn scan(&self) -> Result<Vec<RecordBatch>> {
        let splits = self.table.plan(self.read_at, &Filter::All).await?;
        read_all(self.table.as_ref(), splits).await
    }

    async fn range(&self, lo: i64, hi: i64) -> Result<Vec<RecordBatch>> {
        self.read(&Filter::Range(lo, hi), |k| lo <= k && k < hi).await
    }

    fn put(&mut self, rows: RecordBatch) {
        self.buffer.push(rows);
    }

    async fn checkpoint(&mut self, epoch: u64) -> Result<CheckpointRef> {
        let rows = std::mem::take(&mut self.buffer);
        let staged = self.table.stage(rows).await?;
        let key = CommitKey { writer: self.writer.clone(), seq: epoch };
        let v = self.table.commit(vec![staged], self.head, key).await?;
        self.head = Some(v);
        self.read_at = ReadAt::Latest;
        Ok(CheckpointRef(v.to_string()))
    }

    async fn close(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}
