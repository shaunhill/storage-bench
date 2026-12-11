//! SlateDB: an embedded LSM key-value store whose files live in the bucket.
//! Key = the 8-byte big-endian key; value = count, total, payload.
//! `open` opens the database as a writer, as a worker that owns the state would.

use std::sync::Arc;

use anyhow::Result;
use arrow_array::{cast::AsArray, types::{Float64Type, Int64Type}};
use async_trait::async_trait;
use futures::{stream, StreamExt, TryStreamExt};
use slatedb::{object_store::ObjectStore, Db, WriteBatch};

use crate::backend::{Backend, Opened, Writer};
use crate::dataset::Dataset;
use crate::s3::S3Config;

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
impl Backend for SlateKv {
    async fn load(&self, ds: &Dataset) -> Result<()> {
        super::clear(self.store.as_ref(), &self.prefix).await?;
        let db = Db::open(self.prefix.clone(), self.store.clone()).await?;
        for g in 0..ds.groups {
            for batch in ds.group_batches(g) {
                db.write(write_batch(&batch)).await?;
            }
        }
        db.flush().await?;
        db.close().await?;
        Ok(())
    }

    async fn open(&self) -> Result<Box<dyn Opened>> {
        let db = Db::open(self.prefix.clone(), self.store.clone()).await?;
        Ok(Box::new(OpenKv { db: Arc::new(db) }))
    }

    async fn writer(&self) -> Result<Box<dyn Writer>> {
        let db = Db::open(self.prefix.clone(), self.store.clone()).await?;
        Ok(Box::new(KvWriter { db }))
    }
}

fn write_batch(batch: &arrow_array::RecordBatch) -> WriteBatch {
    let keys = batch.column(0).as_primitive::<Int64Type>();
    let counts = batch.column(1).as_primitive::<Int64Type>();
    let totals = batch.column(2).as_primitive::<Float64Type>();
    let payloads = batch.column(3).as_string::<i32>();
    let mut wb = WriteBatch::new();
    for i in 0..batch.num_rows() {
        let mut v = Vec::with_capacity(16 + payloads.value(i).len());
        v.extend_from_slice(&counts.value(i).to_le_bytes());
        v.extend_from_slice(&totals.value(i).to_le_bytes());
        v.extend_from_slice(payloads.value(i).as_bytes());
        wb.put(keys.value(i).to_be_bytes(), v);
    }
    wb
}

/// Keeps the database open across epochs; an epoch ends with a WAL flush, which
/// makes it durable in the bucket.
struct KvWriter {
    db: Db,
}

#[async_trait]
impl Writer for KvWriter {
    async fn epoch(&mut self, _epoch: u64, rows: arrow_array::RecordBatch) -> Result<()> {
        self.db.write(write_batch(&rows)).await?;
        self.db.flush().await?;
        Ok(())
    }
    async fn close(self: Box<Self>) -> Result<()> {
        self.db.close().await?;
        Ok(())
    }
}

struct OpenKv {
    db: Arc<Db>,
}

#[async_trait]
impl Opened for OpenKv {
    async fn lookup(&self, keys: &[i64]) -> Result<u64> {
        let found: Vec<bool> = stream::iter(keys.to_vec())
            .map(|k| {
                let db = self.db.clone();
                async move { Ok::<_, anyhow::Error>(db.get(k.to_be_bytes()).await?.is_some()) }
            })
            .buffer_unordered(64)
            .try_collect()
            .await?;
        Ok(found.into_iter().filter(|f| *f).count() as u64)
    }

    async fn scan(&self) -> Result<u64> {
        let mut it = self.db.scan(..).await?;
        let mut n = 0;
        while it.next().await?.is_some() {
            n += 1;
        }
        Ok(n)
    }
}
