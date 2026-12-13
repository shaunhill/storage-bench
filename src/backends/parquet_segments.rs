use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use arrow_array::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};
use serde::{Deserialize, Serialize};

use super::arrow_files::merge;
use crate::s3::S3Config;
use crate::storage::{
    with_weight, CommitKey, Filter, ReadAt, Split, Staged, StorageError, Table, TableDef, TableStore, Version,
};

pub const READS_IN_FLIGHT: usize = 16;

/// An append-only log of Parquet segments. Each commit is one JSON manifest entry
/// named by its base offset and created with S3 put-if-absent.
#[derive(Clone)]
pub struct ParquetSegments {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    /// Decoded segments by path; segments never change once written. `None` reads every time.
    cache: Option<Arc<Mutex<HashMap<String, Vec<RecordBatch>>>>>,
}

impl ParquetSegments {
    pub fn new(s3: &S3Config, prefix: &str) -> Result<Self> {
        Ok(Self { store: s3.object_store()?, prefix: prefix.to_string(), cache: None })
    }

    pub fn cached(mut self) -> Self {
        self.cache = Some(Arc::default());
        self
    }
}

#[derive(Serialize, Deserialize, Clone)]
struct Part {
    path: String,
    records: u64,
    bytes: u64,
}

#[derive(Serialize, Deserialize, Clone)]
struct Segment {
    base_offset: u64,
    last_offset: u64,
    version: Version,
    parts: Vec<Part>,
    key: Option<CommitKey>,
}

impl Segment {
    fn next_offset(&self) -> u64 {
        self.last_offset + 1
    }
}

enum SegmentSplit {
    Merge(Vec<String>),
    Raw(Vec<String>),
}

enum Created {
    Committed,
    Taken(Segment),
}

impl ParquetSegments {
    fn manifest_dir(&self) -> Path {
        Path::from(format!("{}/manifest/p=0", self.prefix))
    }

    fn entry_path(&self, base_offset: u64) -> Path {
        self.manifest_dir().join(format!("{base_offset:020}.json"))
    }

    async fn base_offsets(&self) -> Result<Vec<u64>> {
        let objects: Vec<_> = self.store.list(Some(&self.manifest_dir())).try_collect().await?;
        let mut bases: Vec<u64> =
            objects.iter().filter_map(|o| o.location.filename()?.strip_suffix(".json")?.parse().ok()).collect();
        bases.sort_unstable();
        Ok(bases)
    }

    async fn entry(&self, base_offset: u64) -> Result<Segment> {
        let bytes = self.store.get(&self.entry_path(base_offset)).await?.bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    async fn head_segment(&self) -> Result<Option<Segment>> {
        match self.base_offsets().await?.last() {
            Some(&base) => Ok(Some(self.entry(base).await?)),
            None => Ok(None),
        }
    }

    /// One LIST, then one GET per entry, one after another.
    async fn segments(&self) -> Result<Vec<Segment>> {
        let mut out = vec![];
        for base in self.base_offsets().await? {
            out.push(self.entry(base).await?);
        }
        Ok(out)
    }

    async fn create(&self, entry: &Segment) -> Result<Created> {
        let opts = PutOptions { mode: PutMode::Create, ..Default::default() };
        let json = PutPayload::from(serde_json::to_vec(entry)?);
        match self.store.put_opts(&self.entry_path(entry.base_offset), json, opts).await {
            Ok(_) => Ok(Created::Committed),
            Err(object_store::Error::AlreadyExists { .. }) | Err(object_store::Error::Precondition { .. }) => {
                Ok(Created::Taken(self.entry(entry.base_offset).await?))
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn fetch(&self, paths: Vec<String>) -> Result<Vec<Vec<RecordBatch>>> {
        stream::iter(paths)
            .map(|p| {
                let store = self.store.clone();
                let cache = self.cache.clone();
                async move {
                    if let Some(hit) = cache.as_ref().and_then(|c| c.lock().unwrap().get(&p).cloned()) {
                        return Ok(hit);
                    }
                    let bytes: Bytes = store.get(&Path::from(p.as_str())).await?.bytes().await?;
                    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?.build()?;
                    let batches = reader.collect::<Result<Vec<_>, _>>()?;
                    if let Some(c) = &cache {
                        c.lock().unwrap().insert(p, batches.clone());
                    }
                    Ok::<_, anyhow::Error>(batches)
                }
            })
            .buffered(READS_IN_FLIGHT)
            .try_collect()
            .await
    }

    async fn committed_with(&self, head: &Segment, key: &CommitKey) -> Result<Option<Version>> {
        Ok(self
            .segments()
            .await?
            .into_iter()
            .take_while(|s| s.base_offset <= head.base_offset)
            .find(|s| s.key.as_ref() == Some(key))
            .map(|s| s.version))
    }
}

fn to_parquet(batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let mut file = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut file, batches[0].schema(), None)?;
    for b in batches {
        writer.write(b)?;
    }
    writer.close()?;
    Ok(file)
}

#[async_trait]
impl TableStore for ParquetSegments {
    async fn create(&self, _def: &TableDef) -> Result<()> {
        super::clear(self.store.as_ref(), &self.prefix).await
    }

    async fn open(&self) -> Result<Arc<dyn Table>> {
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait]
impl Table for ParquetSegments {
    async fn head(&self) -> Result<Option<Version>> {
        Ok(self.head_segment().await?.map(|s| s.version))
    }

    async fn stage(&self, rows: Vec<RecordBatch>) -> Result<Staged> {
        let rows: Vec<RecordBatch> = rows.iter().map(with_weight).filter(|b| b.num_rows() > 0).collect();
        if rows.is_empty() {
            return Ok(Staged(Box::new(None::<Part>)));
        }
        let file = to_parquet(&rows)?;
        let path = format!("{}/streams/p=0/{}.parquet", self.prefix, uuid::Uuid::new_v4().simple());
        let part = Part { path: path.clone(), records: crate::storage::rows(&rows), bytes: file.len() as u64 };
        self.store.put(&Path::from(path), PutPayload::from(file)).await?;
        Ok(Staged(Box::new(Some(part))))
    }

    async fn commit(&self, staged: Vec<Staged>, expected: Option<Version>, key: CommitKey) -> Result<Version> {
        let parts: Vec<Part> =
            staged.into_iter().filter_map(|s| *s.0.downcast::<Option<Part>>().expect("parquet-segments staged")).collect();
        let records: u64 = parts.iter().map(|p| p.records).sum();
        anyhow::ensure!(records > 0, "a commit needs at least 1 record");
        loop {
            let head = self.head_segment().await?;
            if let Some(h) = &head {
                if let Some(v) = self.committed_with(h, &key).await? {
                    return Ok(v);
                }
            }
            let found = head.as_ref().map(|h| h.version);
            if expected.is_some() && expected != found {
                return Err(StorageError::Conflict { expected, found }.into());
            }
            let base_offset = head.as_ref().map_or(0, Segment::next_offset);
            let entry = Segment {
                base_offset,
                last_offset: base_offset + records - 1,
                version: found.unwrap_or(0) + 1,
                parts: parts.clone(),
                key: Some(key.clone()),
            };
            match self.create(&entry).await? {
                Created::Committed => return Ok(entry.version),
                Created::Taken(other) if other.key.as_ref() == Some(&key) => return Ok(other.version),
                Created::Taken(other) if expected.is_some() => {
                    return Err(StorageError::Conflict { expected, found: Some(other.version) }.into())
                }
                Created::Taken(_) => continue,
            }
        }
    }

    async fn plan(&self, at: ReadAt, _filter: &Filter) -> Result<Vec<Split>> {
        let segments = self.segments().await?;
        let upto = match at {
            ReadAt::Latest => Version::MAX,
            ReadAt::Version(v) => v,
        };
        let paths: Vec<String> =
            segments.iter().filter(|s| s.version <= upto).flat_map(|s| s.parts.iter().map(|p| p.path.clone())).collect();
        if paths.is_empty() {
            return Ok(vec![]);
        }
        Ok(vec![Split(Box::new(SegmentSplit::Merge(paths)))])
    }

    async fn changes(&self, from: Version, to: Version) -> Result<Vec<Split>> {
        Ok(self
            .segments()
            .await?
            .into_iter()
            .filter(|s| s.version > from && s.version <= to)
            .map(|s| Split(Box::new(SegmentSplit::Raw(s.parts.into_iter().map(|p| p.path).collect()))))
            .collect())
    }

    async fn read(&self, split: Split) -> Result<Vec<RecordBatch>> {
        match *split.0.downcast::<SegmentSplit>().expect("parquet-segments split") {
            SegmentSplit::Merge(paths) => merge(self.fetch(paths).await?),
            SegmentSplit::Raw(paths) => Ok(self.fetch(paths).await?.into_iter().flatten().collect()),
        }
    }
}
