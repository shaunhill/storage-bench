//! SlateDB: an embedded LSM key-value store whose files live in the bucket. It
//! implements `State` only: it is a state store, not a table format.
//! Key = the 8-byte big-endian key; value = count, total (little-endian), payload.
//! `open` opens the database as its writer, as the worker that owns the state would;
//! SlateDB fences an older writer itself. A checkpoint is a WAL flush. Opening at an
//! older checkpoint is not implemented here (SlateDB has checkpoints and a reader for
//! them; the benchmark always opens the latest state).

use std::sync::Arc;

use anyhow::Result;
use arrow_array::{
    cast::AsArray,
    types::{Float64Type, Int64Type},
    Float64Array, Int64Array, RecordBatch, StringArray,
};
use async_trait::async_trait;
use futures::{stream, StreamExt, TryStreamExt};
use slatedb::{object_store::ObjectStore, Db, WriteBatch};

use crate::dataset::Dataset;
use crate::s3::S3Config;
use crate::storage::{weights, CheckpointRef, State, StateStore, TableDef};

pub struct SlateKv {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl SlateKv {
    pub fn new(s3: &S3Config, prefix: &str) -> Result<Self> {
        Ok(Self { store: s3.object_store()?, prefix: prefix.to_string() })
    }
}

#[async_trait]
impl StateStore for SlateKv {
    async fn create(&self, _def: &TableDef) -> Result<()> {
        super::clear(self.store.as_ref(), &self.prefix).await?;
        let db = Db::open(self.prefix.clone(), self.store.clone()).await?;
        db.close().await?;
        Ok(())
    }

    async fn open(&self, _at: Option<CheckpointRef>) -> Result<Box<dyn State>> {
        let db = Db::open(self.prefix.clone(), self.store.clone()).await?;
        Ok(Box::new(OpenKv { db: Arc::new(db), buffer: vec![] }))
    }
}

struct OpenKv {
    db: Arc<Db>,
    buffer: Vec<RecordBatch>,
}

fn encode(count: i64, total: f64, payload: &str) -> Vec<u8> {
    let mut v = Vec::with_capacity(16 + payload.len());
    v.extend_from_slice(&count.to_le_bytes());
    v.extend_from_slice(&total.to_le_bytes());
    v.extend_from_slice(payload.as_bytes());
    v
}

/// Rows from (key, value) pairs.
fn decode(rows: Vec<(i64, bytes::Bytes)>) -> Result<RecordBatch> {
    let keys = Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let counts = Int64Array::from(rows.iter().map(|r| i64::from_le_bytes(r.1[0..8].try_into().unwrap())).collect::<Vec<_>>());
    let totals = Float64Array::from(rows.iter().map(|r| f64::from_le_bytes(r.1[8..16].try_into().unwrap())).collect::<Vec<_>>());
    let payloads: StringArray = rows.iter().map(|r| Some(String::from_utf8_lossy(&r.1[16..]).into_owned())).collect();
    Ok(RecordBatch::try_new(
        Dataset::schema(),
        vec![Arc::new(keys), Arc::new(counts), Arc::new(totals), Arc::new(payloads)],
    )?)
}

impl OpenKv {
    async fn scan_keys<R>(&self, range: R) -> Result<Vec<RecordBatch>>
    where
        R: slatedb::ByteRangeBounds + Send,
    {
        let mut it = self.db.scan(range).await?;
        let mut out = vec![];
        let mut rows = vec![];
        while let Some(kv) = it.next().await? {
            let key = i64::from_be_bytes(kv.key[..8].try_into()?);
            rows.push((key, kv.value));
            if rows.len() == 8192 {
                out.push(decode(std::mem::take(&mut rows))?);
            }
        }
        out.push(decode(rows)?);
        Ok(out)
    }
}

#[async_trait]
impl State for OpenKv {
    async fn get(&self, keys: &[i64]) -> Result<Vec<RecordBatch>> {
        let found: Vec<Option<(i64, bytes::Bytes)>> = stream::iter(keys.to_vec())
            .map(|k| {
                let db = self.db.clone();
                async move { Ok::<_, anyhow::Error>(db.get(k.to_be_bytes()).await?.map(|v| (k, v))) }
            })
            .buffer_unordered(64)
            .try_collect()
            .await?;
        Ok(vec![decode(found.into_iter().flatten().collect())?])
    }

    async fn scan(&self) -> Result<Vec<RecordBatch>> {
        self.scan_keys(..).await
    }

    async fn range(&self, lo: i64, hi: i64) -> Result<Vec<RecordBatch>> {
        // Big-endian i64 bytes sort like the numbers for keys >= 0.
        self.scan_keys(lo.to_be_bytes().to_vec()..hi.to_be_bytes().to_vec()).await
    }

    fn put(&mut self, rows: RecordBatch) {
        self.buffer.push(rows);
    }

    async fn checkpoint(&mut self, epoch: u64) -> Result<CheckpointRef> {
        let mut wb = WriteBatch::new();
        for batch in std::mem::take(&mut self.buffer) {
            let w = weights(&batch);
            let keys = batch.column(0).as_primitive::<Int64Type>();
            let counts = batch.column(1).as_primitive::<Int64Type>();
            let totals = batch.column(2).as_primitive::<Float64Type>();
            let payloads = batch.column(3).as_string::<i32>();
            for i in 0..batch.num_rows() {
                let key = keys.value(i).to_be_bytes();
                if w[i] > 0 {
                    wb.put(key, encode(counts.value(i), totals.value(i), payloads.value(i)));
                } else {
                    wb.delete(key);
                }
            }
        }
        self.db.write(wb).await?;
        self.db.flush().await?;
        Ok(CheckpointRef(epoch.to_string()))
    }

    async fn close(self: Box<Self>) -> Result<()> {
        self.db.close().await?;
        Ok(())
    }
}
