//! Plain Arrow IPC files with a versioned manifest: the simplest `Table`.
//!
//! - `stage` writes one file per key group (bucket) with a `__weight` column.
//! - `commit` writes manifest `v/<version>.json` with put-if-absent (S3 conditional
//!   write), so two writers cannot both commit the same version: that is the fencing.
//!   The manifest records each writer's last commit key, so a retry is found.
//! - A read of a key group fetches its files whole and merges them: the newest row of
//!   a key wins, and a row with weight -1 removes the key. Nothing compacts, so every
//!   commit adds files that later reads must merge.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Cursor;
use std::sync::Arc;

use anyhow::{bail, Result};
use arrow_array::{cast::AsArray, types::Int64Type, RecordBatch, UInt32Array};
use arrow_ipc::{reader::FileReader, writer::FileWriter};
use arrow_select::{concat::concat_batches, filter::filter_record_batch, take::take_record_batch};
use async_trait::async_trait;
use futures::{stream, StreamExt, TryStreamExt};
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use serde::{Deserialize, Serialize};

use crate::s3::S3Config;
use crate::storage::{
    with_weight, without_weight, weights, CommitKey, Filter, ReadAt, Split, Staged, StorageError, Table, TableDef,
    TableStore, Version,
};

#[derive(Clone)]
pub struct ArrowFiles {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl ArrowFiles {
    pub fn new(s3: &S3Config, prefix: &str) -> Result<Self> {
        Ok(Self { store: s3.object_store()?, prefix: prefix.to_string() })
    }
}

#[derive(Serialize, Deserialize, Clone)]
struct Manifest {
    version: Version,
    buckets: u32,
    /// Per bucket, its files oldest first.
    files: Vec<Vec<String>>,
    /// Files this version added, as (bucket, path).
    added: Vec<(u32, String)>,
    /// Per writer: its last commit's seq and version.
    commits: BTreeMap<String, (u64, Version)>,
}

fn encode(batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let schema = batches[0].schema();
    let mut w = FileWriter::try_new(&mut buf, &schema)?;
    for b in batches {
        w.write(b)?;
    }
    w.finish()?;
    drop(w);
    Ok(buf)
}

#[async_trait]
impl TableStore for ArrowFiles {
    async fn create(&self, def: &TableDef) -> Result<()> {
        super::clear(self.store.as_ref(), &self.prefix).await?;
        let m = Manifest {
            version: 0,
            buckets: def.buckets,
            files: vec![vec![]; def.buckets as usize],
            added: vec![],
            commits: BTreeMap::new(),
        };
        self.put_manifest(&m).await?;
        Ok(())
    }

    async fn open(&self) -> Result<Arc<dyn Table>> {
        Ok(Arc::new(self.clone()))
    }
}

enum ArrowSplit {
    /// A key group's files, oldest first: read merged.
    Merge(Vec<String>),
    /// One file of a commit: read as written, with weights.
    Raw(String),
}

impl ArrowFiles {
    fn manifest_path(&self, v: Version) -> Path {
        Path::from(format!("{}/v/{v:020}.json", self.prefix))
    }

    /// False if the version exists already.
    async fn put_manifest(&self, m: &Manifest) -> Result<bool> {
        let opts = PutOptions { mode: PutMode::Create, ..Default::default() };
        match self.store.put_opts(&self.manifest_path(m.version), PutPayload::from(serde_json::to_vec(m)?), opts).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) | Err(object_store::Error::Precondition { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    async fn manifest(&self, v: Version) -> Result<Manifest> {
        let bytes = self.store.get(&self.manifest_path(v)).await?.bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    async fn head_version(&self) -> Result<Version> {
        let p = Path::from(format!("{}/v", self.prefix));
        let all: Vec<_> = self.store.list(Some(&p)).try_collect().await?;
        all.iter()
            .filter_map(|o| o.location.filename()?.strip_suffix(".json")?.parse().ok())
            .max()
            .ok_or_else(|| anyhow::anyhow!("no table at {}", self.prefix))
    }

    async fn at(&self, at: ReadAt) -> Result<Manifest> {
        let v = match at {
            ReadAt::Latest => self.head_version().await?,
            ReadAt::Version(v) => v,
        };
        self.manifest(v).await
    }

    async fn fetch(&self, paths: Vec<String>) -> Result<Vec<Vec<RecordBatch>>> {
        stream::iter(paths)
            .map(|p| {
                let store = self.store.clone();
                async move {
                    let bytes = store.get(&Path::from(p)).await?.bytes().await?;
                    let r = FileReader::try_new(Cursor::new(bytes), None)?;
                    Ok::<_, anyhow::Error>(r.collect::<Result<Vec<_>, _>>()?)
                }
            })
            .buffered(16)
            .try_collect()
            .await
    }
}

/// Newest row per key wins; weight -1 removes the key.
fn merge(files: Vec<Vec<RecordBatch>>) -> Result<Vec<RecordBatch>> {
    let batches: Vec<RecordBatch> = files.into_iter().flatten().collect();
    let mut latest: HashMap<i64, (usize, u32)> = HashMap::new();
    for (bi, b) in batches.iter().enumerate() {
        let w = weights(b);
        for (ri, k) in b.column(0).as_primitive::<Int64Type>().values().iter().enumerate() {
            if w[ri] > 0 {
                latest.insert(*k, (bi, ri as u32));
            } else {
                latest.remove(k);
            }
        }
    }
    let mut per: BTreeMap<usize, Vec<u32>> = BTreeMap::new();
    for (bi, ri) in latest.into_values() {
        per.entry(bi).or_default().push(ri);
    }
    per.into_iter()
        .map(|(bi, rows)| Ok(without_weight(&take_record_batch(&batches[bi], &UInt32Array::from(rows))?)))
        .collect()
}

#[async_trait]
impl Table for ArrowFiles {
    async fn head(&self) -> Result<Option<Version>> {
        Ok(Some(self.head_version().await?).filter(|v| *v > 0))
    }

    async fn stage(&self, rows: Vec<RecordBatch>) -> Result<Staged> {
        let buckets = self.manifest(0).await?.buckets;
        let rows: Vec<RecordBatch> = rows.iter().map(with_weight).collect();
        let mut written = vec![];
        if rows.is_empty() {
            return Ok(Staged(Box::new(written)));
        }
        let all = concat_batches(&rows[0].schema(), &rows)?;
        let keys = all.column(0).as_primitive::<Int64Type>();
        for g in 0..buckets {
            let mask = keys.iter().map(|k| k.map(|k| (k as u64 % buckets as u64) as u32 == g)).collect();
            let part = filter_record_batch(&all, &mask)?;
            if part.num_rows() == 0 {
                continue;
            }
            let path = format!("{}/d/{}.arrow", self.prefix, uuid::Uuid::new_v4());
            self.store.put(&Path::from(path.clone()), PutPayload::from(encode(&[part])?)).await?;
            written.push((g, path));
        }
        Ok(Staged(Box::new(written)))
    }

    async fn commit(&self, staged: Vec<Staged>, expected: Option<Version>, key: CommitKey) -> Result<Version> {
        let added: Vec<(u32, String)> = staged
            .into_iter()
            .flat_map(|s| *s.0.downcast::<Vec<(u32, String)>>().expect("arrow-files staged"))
            .collect();
        loop {
            let cur = self.at(ReadAt::Latest).await?;
            if let Some((seq, v)) = cur.commits.get(&key.writer) {
                if *seq == key.seq {
                    return Ok(*v);
                }
                if *seq > key.seq {
                    bail!("writer {} already committed seq {seq} > {}", key.writer, key.seq);
                }
            }
            let found = Some(cur.version).filter(|v| *v > 0);
            if expected.is_some() && expected != found {
                return Err(StorageError::Conflict { expected, found }.into());
            }
            let mut next = cur.clone();
            next.version = cur.version + 1;
            for (g, p) in &added {
                next.files[*g as usize].push(p.clone());
            }
            next.added = added.clone();
            next.commits.insert(key.writer.clone(), (key.seq, next.version));
            if self.put_manifest(&next).await? {
                return Ok(next.version);
            }
            if expected.is_some() {
                return Err(StorageError::Conflict { expected, found: Some(next.version) }.into());
            }
        }
    }

    async fn plan(&self, at: ReadAt, filter: &Filter) -> Result<Vec<Split>> {
        let m = self.at(at).await?;
        // Keys are spread over groups by hash, so only a key list prunes groups.
        let groups: BTreeSet<u32> = match filter {
            Filter::Keys(k) => k.iter().map(|k| (*k as u64 % m.buckets as u64) as u32).collect(),
            _ => (0..m.buckets).collect(),
        };
        Ok(groups
            .into_iter()
            .filter(|g| !m.files[*g as usize].is_empty())
            .map(|g| Split(Box::new(ArrowSplit::Merge(m.files[g as usize].clone()))))
            .collect())
    }

    async fn changes(&self, from: Version, to: Version) -> Result<Vec<Split>> {
        let mut out = vec![];
        for v in from + 1..=to {
            for (_, p) in self.manifest(v).await?.added {
                out.push(Split(Box::new(ArrowSplit::Raw(p))));
            }
        }
        Ok(out)
    }

    async fn read(&self, split: Split) -> Result<Vec<RecordBatch>> {
        match *split.0.downcast::<ArrowSplit>().expect("arrow-files split") {
            ArrowSplit::Merge(files) => merge(self.fetch(files).await?),
            ArrowSplit::Raw(file) => Ok(self.fetch(vec![file]).await?.into_iter().flatten().collect()),
        }
    }
}
