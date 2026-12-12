use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use arrow_array::{cast::AsArray, types::Int64Type, RecordBatch};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_select::{concat::concat_batches, filter::filter_record_batch};
use async_trait::async_trait;
use futures::{stream, StreamExt, TryStreamExt};
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutPayload};
use serde::{Deserialize, Serialize};

use super::arrow_files::{group_of, merge};
use crate::s3::S3Config;
use crate::storage::{with_weight, CheckpointRef, State, StateStore, TableDef};

pub const READS_IN_FLIGHT: usize = 16;
/// A new base once the change files hold more than this share of the base's bytes.
pub const COMPACT_FRACTION: f64 = 0.5;
pub const MAX_CHANGE_FILES: usize = 16;

/// Keyed state as Arrow IPC stream files: a base plus change files, each holding one
/// part per key group, with a checkpoint record that lists the files and part offsets.
pub struct ArrowState {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl ArrowState {
    pub fn new(s3: &S3Config, prefix: &str) -> Result<Self> {
        Ok(Self { store: s3.object_store()?, prefix: prefix.to_string() })
    }
}

#[derive(Serialize, Deserialize, Clone)]
struct StateFile {
    path: String,
    base: bool,
    bytes: u64,
    /// (key group, offset, length), in key-group order.
    parts: Vec<(u32, u64, u64)>,
}

#[derive(Serialize, Deserialize, Clone)]
struct Checkpoint {
    epoch: u64,
    key_groups: u32,
    files: Vec<StateFile>,
}

fn checkpoint_path(prefix: &str, epoch: u64) -> Path {
    Path::from(format!("{prefix}/checkpoint/{epoch:020}.json"))
}

async fn put_checkpoint(store: &dyn ObjectStore, prefix: &str, cp: &Checkpoint) -> Result<()> {
    store.put(&checkpoint_path(prefix, cp.epoch), PutPayload::from(serde_json::to_vec(cp)?)).await?;
    Ok(())
}

#[async_trait]
impl StateStore for ArrowState {
    async fn create(&self, def: &TableDef) -> Result<()> {
        super::clear(self.store.as_ref(), &self.prefix).await?;
        let cp = Checkpoint { epoch: 0, key_groups: def.key_groups, files: vec![] };
        put_checkpoint(self.store.as_ref(), &self.prefix, &cp).await
    }

    async fn open(&self, at: Option<CheckpointRef>) -> Result<Box<dyn State>> {
        let epoch = match at {
            Some(r) => r.0.parse()?,
            None => {
                let dir = Path::from(format!("{}/checkpoint", self.prefix));
                let all: Vec<_> = self.store.list(Some(&dir)).try_collect().await?;
                all.iter()
                    .filter_map(|o| o.location.filename()?.strip_suffix(".json")?.parse().ok())
                    .max()
                    .ok_or_else(|| anyhow::anyhow!("no state at {}", self.prefix))?
            }
        };
        let bytes = self.store.get(&checkpoint_path(&self.prefix, epoch)).await?.bytes().await?;
        Ok(Box::new(OpenArrowState {
            store: self.store.clone(),
            prefix: self.prefix.clone(),
            cp: serde_json::from_slice(&bytes)?,
            buffer: vec![],
            decoded: Mutex::new(HashMap::new()),
        }))
    }
}

/// `decoded` keeps parts between reads, as a worker keeps state between tasks; a
/// state file never changes, so a (path, key group) entry stays valid.
struct OpenArrowState {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    cp: Checkpoint,
    buffer: Vec<RecordBatch>,
    decoded: Mutex<HashMap<(String, u32), Vec<RecordBatch>>>,
}

fn to_arrow_stream(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut w = StreamWriter::try_new(Vec::new(), &batch.schema())?;
    w.write(batch)?;
    Ok(w.into_inner()?)
}

fn from_arrow_stream(bytes: &[u8]) -> Result<Vec<RecordBatch>> {
    Ok(StreamReader::try_new(bytes, None)?.collect::<Result<Vec<_>, _>>()?)
}

impl OpenArrowState {
    async fn read_groups(&self, groups: &BTreeSet<u32>) -> Result<Vec<Vec<RecordBatch>>> {
        let reads: Vec<_> = self
            .cp
            .files
            .iter()
            .map(|f| {
                let wanted: Vec<(u32, u64, u64)> = f.parts.iter().copied().filter(|p| groups.contains(&p.0)).collect();
                let cached: Option<Vec<RecordBatch>> = {
                    let decoded = self.decoded.lock().expect("decoded parts");
                    wanted.iter().map(|p| decoded.get(&(f.path.clone(), p.0)).cloned()).collect::<Option<Vec<_>>>().map(
                        |parts| parts.into_iter().flatten().collect(),
                    )
                };
                let store = self.store.clone();
                let path = f.path.clone();
                async move {
                    if let Some(batches) = cached {
                        return Ok::<_, anyhow::Error>((path, vec![], batches));
                    }
                    let (Some(first), Some(last)) = (wanted.first(), wanted.last()) else {
                        return Ok((path, vec![], vec![]));
                    };
                    let start = first.1;
                    let bytes = store.get_range(&Path::from(path.clone()), start..last.1 + last.2).await?;
                    let mut parts = vec![];
                    for (group, offset, len) in &wanted {
                        let from = (offset - start) as usize;
                        parts.push((*group, from_arrow_stream(&bytes[from..from + *len as usize])?));
                    }
                    let batches = parts.iter().flat_map(|p| p.1.clone()).collect();
                    Ok((path, parts, batches))
                }
            })
            .collect();
        let files: Vec<_> = stream::iter(reads).buffered(READS_IN_FLIGHT).try_collect().await?;
        let mut decoded = self.decoded.lock().expect("decoded parts");
        Ok(files
            .into_iter()
            .map(|(path, parts, batches)| {
                for (group, b) in parts {
                    decoded.insert((path.clone(), group), b);
                }
                batches
            })
            .collect())
    }

    async fn read(&self, groups: BTreeSet<u32>, keep: impl Fn(i64) -> bool) -> Result<Vec<RecordBatch>> {
        let merged = merge(self.read_groups(&groups).await?)?;
        merged
            .iter()
            .map(|b| {
                let mask = b.column(0).as_primitive::<Int64Type>().iter().map(|k| k.map(&keep)).collect();
                Ok(filter_record_batch(b, &mask)?)
            })
            .collect()
    }

    fn all_groups(&self) -> BTreeSet<u32> {
        (0..self.cp.key_groups).collect()
    }

    fn needs_base(&self, new_bytes: u64) -> bool {
        let base: u64 = self.cp.files.iter().filter(|f| f.base).map(|f| f.bytes).sum();
        let changes: Vec<&StateFile> = self.cp.files.iter().filter(|f| !f.base).collect();
        let change_bytes: u64 = changes.iter().map(|f| f.bytes).sum();
        base == 0
            || (change_bytes + new_bytes) as f64 > base as f64 * COMPACT_FRACTION
            || changes.len() + 1 > MAX_CHANGE_FILES
    }

    fn encode(&self, rows: &RecordBatch) -> Result<(Vec<u8>, Vec<(u32, u64, u64)>)> {
        let keys = rows.column(0).as_primitive::<Int64Type>();
        let mut file = vec![];
        let mut parts = vec![];
        for g in 0..self.cp.key_groups {
            let mask = keys.iter().map(|k| k.map(|k| group_of(k, self.cp.key_groups) == g)).collect();
            let part = filter_record_batch(rows, &mask)?;
            if part.num_rows() == 0 {
                continue;
            }
            let bytes = to_arrow_stream(&part)?;
            parts.push((g, file.len() as u64, bytes.len() as u64));
            file.extend(bytes);
        }
        Ok((file, parts))
    }

    async fn write(&self, file: Vec<u8>, parts: Vec<(u32, u64, u64)>, base: bool, epoch: u64) -> Result<StateFile> {
        let path = format!("{}/state/e{epoch}-{}.arrow", self.prefix, uuid::Uuid::new_v4().simple());
        let bytes = file.len() as u64;
        self.store.put(&Path::from(path.clone()), PutPayload::from(file)).await?;
        Ok(StateFile { path, base, bytes, parts })
    }
}

#[async_trait]
impl State for OpenArrowState {
    async fn get(&self, keys: &[i64]) -> Result<Vec<RecordBatch>> {
        let wanted: std::collections::HashSet<i64> = keys.iter().copied().collect();
        let groups = keys.iter().map(|k| group_of(*k, self.cp.key_groups)).collect();
        self.read(groups, |k| wanted.contains(&k)).await
    }

    async fn scan(&self) -> Result<Vec<RecordBatch>> {
        self.read(self.all_groups(), |_| true).await
    }

    async fn range(&self, lo: i64, hi: i64) -> Result<Vec<RecordBatch>> {
        self.read(self.all_groups(), |k| lo <= k && k < hi).await
    }

    fn put(&mut self, rows: RecordBatch) {
        self.buffer.push(with_weight(&rows));
    }

    async fn checkpoint(&mut self, epoch: u64) -> Result<CheckpointRef> {
        let buffered = std::mem::take(&mut self.buffer);
        if let Some(first) = buffered.first() {
            let changes = concat_batches(&first.schema(), &buffered)?;
            let (file, parts) = self.encode(&changes)?;
            if self.needs_base(file.len() as u64) {
                let mut all = self.read_groups(&self.all_groups()).await?;
                all.push(vec![changes]);
                let current = merge(all)?;
                let rows: Vec<RecordBatch> = current.iter().map(with_weight).collect();
                let base = concat_batches(&rows.first().map_or(first.schema(), |r| r.schema()), &rows)?;
                let (file, parts) = self.encode(&base)?;
                self.cp.files = vec![self.write(file, parts, true, epoch).await?];
            } else {
                let f = self.write(file, parts, false, epoch).await?;
                self.cp.files.push(f);
            }
        }
        self.cp.epoch = epoch;
        put_checkpoint(self.store.as_ref(), &self.prefix, &self.cp).await?;
        Ok(CheckpointRef(epoch.to_string()))
    }

    async fn close(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}
