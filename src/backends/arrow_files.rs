//! Baseline: one Arrow IPC file per key group, plus a small index object that names
//! the files (the way a commit record names them). A lookup reads every file whose
//! group holds a wanted key, whole. This mirrors restoring checkpoint files.

use std::collections::{BTreeSet, HashSet};
use std::io::Cursor;
use std::sync::Arc;

use anyhow::Result;
use arrow_array::{cast::AsArray, types::Int64Type, RecordBatch};
use arrow_ipc::{reader::FileReader, writer::FileWriter};
use async_trait::async_trait;
use futures::{stream, StreamExt, TryStreamExt};
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutPayload};

use crate::backend::{Backend, Opened};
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
        let idx = serde_json::to_vec(&serde_json::json!({"groups": ds.groups, "files": index}))?;
        self.store.put(&Path::from(format!("{}/index.json", self.prefix)), idx.into()).await?;
        Ok(())
    }

    async fn open(&self) -> Result<Box<dyn Opened>> {
        let idx = self.store.get(&Path::from(format!("{}/index.json", self.prefix))).await?.bytes().await?;
        let v: serde_json::Value = serde_json::from_slice(&idx)?;
        let files = v["files"].as_array().unwrap().iter().map(|f| f.as_str().unwrap().to_string()).collect();
        Ok(Box::new(OpenFiles { store: self.store.clone(), groups: v["groups"].as_u64().unwrap() as u32, files }))
    }
}

struct OpenFiles {
    store: Arc<dyn ObjectStore>,
    groups: u32,
    files: Vec<String>,
}

impl OpenFiles {
    async fn read(&self, which: Vec<usize>) -> Result<Vec<RecordBatch>> {
        let parts: Vec<Vec<RecordBatch>> = stream::iter(which)
            .map(|i| {
                let store = self.store.clone();
                let path = Path::from(self.files[i].clone());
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
        let groups: BTreeSet<usize> = keys.iter().map(|k| (*k as u64 % self.groups as u64) as usize).collect();
        let wanted: HashSet<i64> = keys.iter().copied().collect();
        let batches = self.read(groups.into_iter().collect()).await?;
        Ok(batches
            .iter()
            .map(|b| b.column(0).as_primitive::<Int64Type>().values().iter().filter(|k| wanted.contains(k)).count() as u64)
            .sum())
    }

    async fn scan(&self) -> Result<u64> {
        let batches = self.read((0..self.files.len()).collect()).await?;
        Ok(batches.iter().map(|b| b.num_rows() as u64).sum())
    }
}
