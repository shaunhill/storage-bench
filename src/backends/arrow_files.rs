//! Baseline: one Arrow IPC file per key group, plus a small index object that names
//! the files (the way a commit record names them). A lookup reads every file whose
//! group holds a wanted key, whole. This mirrors restoring checkpoint files.
//!
//! Epochs write one delta file each and rewrite the index (the commit). Nothing
//! compacts the deltas, so reads after many epochs read every delta: that is the
//! cost a store without compaction pays.

use std::collections::{BTreeSet, HashSet};
use std::io::Cursor;
use std::sync::Arc;

use anyhow::Result;
use arrow_array::{cast::AsArray, types::Int64Type, RecordBatch};
use arrow_ipc::{reader::FileReader, writer::FileWriter};
use async_trait::async_trait;
use futures::{stream, StreamExt, TryStreamExt};
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutPayload};

use crate::backend::{Backend, Opened, Writer};
use crate::dataset::Dataset;
use crate::s3::S3Config;

pub struct ArrowFiles {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl ArrowFiles {
    pub fn new(s3: &S3Config, prefix: &str) -> Result<Self> {
        Ok(Self { store: s3.object_store()?, prefix: prefix.to_string() })
    }
}

fn encode(batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut w = FileWriter::try_new(&mut buf, &Dataset::schema())?;
    for b in batches {
        w.write(b)?;
    }
    w.finish()?;
    drop(w);
    Ok(buf)
}

#[async_trait]
impl Backend for ArrowFiles {
    async fn load(&self, ds: &Dataset) -> Result<()> {
        super::clear(self.store.as_ref(), &self.prefix).await?;
        let mut index = Vec::new();
        for g in 0..ds.groups {
            let path = format!("{}/group-{g:05}.arrow", self.prefix);
            let bytes = encode(&ds.group_batches(g))?;
            self.store.put(&Path::from(path.clone()), PutPayload::from(bytes)).await?;
            index.push(path);
        }
        let index = Index { groups: ds.groups, files: index, deltas: vec![] };
        index.put(self.store.as_ref(), &self.prefix).await
    }

    async fn open(&self) -> Result<Box<dyn Opened>> {
        let index = Index::get(self.store.as_ref(), &self.prefix).await?;
        Ok(Box::new(OpenFiles { store: self.store.clone(), index }))
    }

    async fn writer(&self) -> Result<Box<dyn Writer>> {
        let index = Index::get(self.store.as_ref(), &self.prefix).await?;
        Ok(Box::new(DeltaWriter { store: self.store.clone(), prefix: self.prefix.clone(), index }))
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Index {
    groups: u32,
    files: Vec<String>,
    deltas: Vec<String>,
}

impl Index {
    async fn get(store: &dyn ObjectStore, prefix: &str) -> Result<Self> {
        let bytes = store.get(&Path::from(format!("{prefix}/index.json"))).await?.bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }
    async fn put(&self, store: &dyn ObjectStore, prefix: &str) -> Result<()> {
        let bytes = serde_json::to_vec(self)?;
        store.put(&Path::from(format!("{prefix}/index.json")), bytes.into()).await?;
        Ok(())
    }
}

struct DeltaWriter {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    index: Index,
}

#[async_trait]
impl Writer for DeltaWriter {
    async fn epoch(&mut self, epoch: u64, rows: RecordBatch) -> Result<()> {
        let path = format!("{}/delta-{epoch:08}.arrow", self.prefix);
        self.store.put(&Path::from(path.clone()), PutPayload::from(encode(&[rows])?)).await?;
        self.index.deltas.push(path);
        self.index.put(self.store.as_ref(), &self.prefix).await
    }
    async fn close(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

struct OpenFiles {
    store: Arc<dyn ObjectStore>,
    index: Index,
}

impl OpenFiles {
    /// Read files whole, 32 at a time.
    async fn read(&self, which: Vec<String>) -> Result<Vec<RecordBatch>> {
        let parts: Vec<Vec<RecordBatch>> = stream::iter(which)
            .map(|path| {
                let store = self.store.clone();
                let path = Path::from(path);
                async move {
                    let bytes = store.get(&path).await?.bytes().await?;
                    let r = FileReader::try_new(Cursor::new(bytes), None)?;
                    Ok::<_, anyhow::Error>(r.collect::<Result<Vec<_>, _>>()?)
                }
            })
            .buffer_unordered(32)
            .try_collect()
            .await?;
        Ok(parts.into_iter().flatten().collect())
    }
}

#[async_trait]
impl Opened for OpenFiles {
    async fn lookup(&self, keys: &[i64]) -> Result<u64> {
        let groups: BTreeSet<usize> =
            keys.iter().map(|k| (*k as u64 % self.index.groups as u64) as usize).collect();
        let wanted: HashSet<i64> = keys.iter().copied().collect();
        // A key's newest row can be in any delta, so every delta is read.
        let mut files: Vec<String> = groups.into_iter().map(|g| self.index.files[g].clone()).collect();
        files.extend(self.index.deltas.iter().cloned());
        let batches = self.read(files).await?;
        Ok(distinct_keys(&batches, |k| wanted.contains(&k)))
    }

    async fn scan(&self) -> Result<u64> {
        let mut files = self.index.files.clone();
        files.extend(self.index.deltas.iter().cloned());
        let batches = self.read(files).await?;
        Ok(distinct_keys(&batches, |_| true))
    }
}

/// Rows after the newest row of each key wins: the distinct keys that pass `keep`.
fn distinct_keys(batches: &[RecordBatch], keep: impl Fn(i64) -> bool) -> u64 {
    let mut seen = HashSet::new();
    for b in batches {
        for k in b.column(0).as_primitive::<Int64Type>().values().iter() {
            if keep(*k) {
                seen.insert(*k);
            }
        }
    }
    seen.len() as u64
}
