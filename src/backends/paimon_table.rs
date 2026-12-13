use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowType, Field, Schema as ArrowSchema};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use paimon::catalog::Identifier;
use paimon::spec::{BigIntType, CommitKind, DataType, Datum, DoubleType, PredicateBuilder, Schema, VarCharType};
use paimon::table::{DataSplit, IncrementalScanMode};
use paimon::{Catalog, CatalogFactory, CatalogOptions, Options};

use crate::s3::S3Config;
use crate::storage::{weights, CommitKey, Filter, ReadAt, Split, Staged, StorageError, Table, TableDef, TableStore, Version, WEIGHT};

const KIND: &str = "__kind";

pub struct PaimonTable {
    options: Vec<(String, String)>,
    table_options: Vec<(String, String)>,
    compact_every: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
pub enum Compaction {
    /// The library's default: compaction runs inside each data commit when its triggers fire.
    Inline,
    /// `write-only=true`; a separate compaction runs after every `k`th commit.
    Every(u64),
    Off,
}

impl PaimonTable {
    /// `cache` is paimon-rust's `local-cache.whitelist`: `meta`, `data`, `global-index` or `*`.
    pub fn with_cache(mut self, cache: &str) -> Self {
        let t = &mut self;
        t.options.push(("local-cache.enabled".into(), "true".into()));
        t.options.push(("local-cache.whitelist".into(), cache.into()));
        t.options.push(("local-cache.max-size".into(), "1 gb".into()));
        self
    }

    pub fn new(s3: &S3Config, prefix: &str) -> Self {
        let mut o = vec![
            ("warehouse".to_string(), format!("s3://{}/{}", s3.bucket, prefix)),
            ("s3.region".to_string(), s3.region.clone()),
        ];
        if let Some(e) = &s3.endpoint {
            o.push(("s3.endpoint".into(), e.clone()));
            o.push(("s3.path-style-access".into(), "true".into()));
        }
        if let Some(k) = &s3.access_key {
            o.push(("s3.access-key".into(), k.clone()));
        }
        if let Some(k) = &s3.secret_key {
            o.push(("s3.secret-key".into(), k.clone()));
        }
        if let Some(k) = &s3.session_token {
            o.push(("s3.session-token".into(), k.clone()));
        }
        Self { options: o, table_options: vec![], compact_every: None }
    }

    pub fn with_compaction(mut self, c: Compaction) -> Self {
        match c {
            Compaction::Inline => {}
            Compaction::Every(k) => {
                self.table_options.push(("write-only".into(), "true".into()));
                self.compact_every = Some(k);
            }
            Compaction::Off => self.table_options.push(("write-only".into(), "true".into())),
        }
        self
    }

    pub fn with_format(mut self, format: &str, compression: &str) -> Self {
        self.table_options.push(("file.format".into(), format.into()));
        self.table_options.push(("file.compression".into(), compression.into()));
        self
    }

    async fn catalog(&self) -> Result<Arc<dyn Catalog>> {
        let mut options = Options::new();
        for (k, v) in &self.options {
            if k == "warehouse" {
                options.set(CatalogOptions::WAREHOUSE, v.clone());
            } else {
                options.set(k.clone(), v.clone());
            }
        }
        Ok(CatalogFactory::create(options).await?)
    }
}

fn ident() -> Identifier {
    Identifier::new("bench", "kv")
}

#[async_trait]
impl TableStore for PaimonTable {
    async fn create(&self, def: &TableDef) -> Result<()> {
        let catalog = self.catalog().await?;
        catalog.create_database("bench", true, HashMap::new()).await?;
        let _ = catalog.drop_table(&ident(), true).await;
        let mut schema = Schema::builder()
            .column("key", DataType::BigInt(BigIntType::with_nullable(false)))
            .column("count", DataType::BigInt(BigIntType::new()))
            .column("total", DataType::Double(DoubleType::new()))
            .column("payload", DataType::VarChar(VarCharType::string_type()))
            .column(KIND, DataType::VarChar(VarCharType::string_type()))
            .primary_key(["key"])
            .option("bucket", def.key_groups.to_string())
            .option("rowkind.field", KIND);
        for (k, v) in &self.table_options {
            schema = schema.option(k, v);
        }
        let schema = schema.build()?;
        catalog.create_table(&ident(), schema, false).await?;
        Ok(())
    }

    async fn open(&self) -> Result<Arc<dyn Table>> {
        let table = self.catalog().await?.get_table(&ident()).await?;
        Ok(Arc::new(OpenTable { table, compact_every: self.compact_every }))
    }
}

struct OpenTable {
    table: paimon::table::Table,
    compact_every: Option<u64>,
}

enum PaimonSplit {
    Merged(DataSplit),
    Delta(DataSplit),
}

// Paimon reads row kinds (`+I`, `-D`) from the column named by `rowkind.field`.
fn to_paimon(batch: &RecordBatch) -> Result<RecordBatch> {
    let kinds: StringArray = weights(batch).iter().map(|w| Some(if *w > 0 { "+I" } else { "-D" })).collect();
    let base = crate::storage::without_weight(batch);
    let mut fields: Vec<Field> = base.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new(KIND, ArrowType::Utf8, true));
    let mut cols = base.columns().to_vec();
    cols.push(Arc::new(kinds));
    Ok(RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), cols)?)
}

fn from_paimon(batch: &RecordBatch, weighted: bool) -> Result<RecordBatch> {
    let Ok(i) = batch.schema().index_of(KIND) else { return Ok(batch.clone()) };
    let mut b = batch.clone();
    let kinds = b.remove_column(i);
    if !weighted {
        return Ok(b);
    }
    let kinds = kinds.as_any().downcast_ref::<StringArray>().expect("utf8 kind");
    let w: Int64Array = (0..kinds.len())
        .map(|r| Some(if kinds.is_null(r) || kinds.value(r).starts_with('+') { 1 } else { -1 }))
        .collect();
    let mut fields: Vec<Field> = b.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new(WEIGHT, ArrowType::Int64, false));
    let mut cols = b.columns().to_vec();
    cols.push(Arc::new(w));
    Ok(RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), cols)?)
}

impl OpenTable {
    async fn latest(&self) -> Result<Option<Version>> {
        Ok(self.table.snapshot_manager().get_latest_snapshot_id().await?.map(|v| v as Version))
    }

    /// The head, and whether the newest data snapshot under any compaction snapshots is this key's.
    async fn head_made_by(&self, key: &CommitKey) -> Result<(Option<Version>, bool)> {
        let snapshots = self.table.snapshot_manager();
        let Some(head) = snapshots.get_latest_snapshot().await? else { return Ok((None, false)) };
        let mut s = head.clone();
        while matches!(s.commit_kind(), CommitKind::COMPACT) && s.id() > 1 {
            s = snapshots.get_snapshot(s.id() - 1).await?;
        }
        Ok((Some(head.id() as Version), s.commit_user() == key.writer && s.commit_identifier() == key.seq as i64))
    }

    async fn compact(&self) -> Result<()> {
        let builder = self.table.new_compact_builder();
        let plan = builder.new_planner()?.plan().await?;
        if plan.tasks().is_empty() {
            return Ok(());
        }
        let executor = builder.new_executor()?;
        let parallelism = self.table.schema().core_options().write_compaction_parallelism()?;
        let runs: Vec<_> = plan.tasks().iter().map(|task| executor.execute(task)).collect();
        let results = futures::stream::iter(runs)
            .buffer_unordered(parallelism)
            .try_collect()
            .await?;
        builder.new_commit()?.commit_compact(results).await?;
        Ok(())
    }
}

#[async_trait]
impl Table for OpenTable {
    async fn head(&self) -> Result<Option<Version>> {
        self.latest().await
    }

    async fn stage(&self, rows: Vec<RecordBatch>) -> Result<Staged> {
        let builder = self.table.new_write_builder();
        let mut writer = builder.new_write()?;
        for b in &rows {
            writer.write_arrow_batch(&to_paimon(b)?).await?;
        }
        Ok(Staged(Box::new(writer.prepare_commit().await?)))
    }

    async fn commit(&self, staged: Vec<Staged>, expected: Option<Version>, key: CommitKey) -> Result<Version> {
        let (found, mine) = self.head_made_by(&key).await?;
        if let (Some(v), true) = (found, mine) {
            return Ok(v);
        }
        // paimon-rust 0.5 keeps `commit_if_latest_snapshot` crate-private, so a commit racing this check is not caught.
        if expected.is_some() && found != expected {
            return Err(StorageError::Conflict { expected, found }.into());
        }
        let msgs = staged
            .into_iter()
            .flat_map(|s| *s.0.downcast::<Vec<paimon::table::CommitMessage>>().expect("paimon staged"))
            .collect();
        let builder = self.table.new_write_builder().with_commit_user(key.writer.clone())?;
        builder.new_commit().filter_and_commit_with_identifier(msgs, key.seq as i64).await?;
        if self.compact_every.is_some_and(|k| key.seq % k == 0) {
            self.compact().await?;
        }
        match self.head_made_by(&key).await? {
            (Some(v), true) => Ok(v),
            _ => anyhow::bail!("commit {key:?} is not the newest snapshot: another writer committed after it"),
        }
    }

    async fn plan(&self, at: ReadAt, filter: &Filter) -> Result<Vec<Split>> {
        let table = match at {
            ReadAt::Latest => self.table.clone(),
            ReadAt::Version(v) => self.table.copy_with_options(HashMap::from([("scan.snapshot-id".into(), v.to_string())])),
        };
        let mut rb = table.new_read_builder();
        let pb = PredicateBuilder::new(table.schema().fields());
        match filter {
            Filter::All => {}
            Filter::Keys(keys) => {
                rb.with_filter(pb.is_in("key", keys.iter().map(|k| Datum::Long(*k)).collect())?);
            }
            Filter::Range(lo, hi) => {
                rb.with_filter(pb.between("key", Datum::Long(*lo), Datum::Long(hi - 1))?);
            }
        }
        let plan = rb.new_scan().plan().await?;
        Ok(plan.splits().iter().map(|s| Split(Box::new(PaimonSplit::Merged(s.clone())))).collect())
    }

    async fn changes(&self, from: Version, to: Version) -> Result<Vec<Split>> {
        let rb = self.table.new_read_builder();
        let plan = rb.new_incremental_scan(IncrementalScanMode::Delta, from as i64, to as i64).plan_combined().await?;
        Ok(plan.splits().iter().map(|s| Split(Box::new(PaimonSplit::Delta(s.clone())))).collect())
    }

    async fn read(&self, split: Split) -> Result<Vec<RecordBatch>> {
        let rb = self.table.new_read_builder();
        let read = rb.new_read()?;
        let (split, weighted) = match *split.0.downcast::<PaimonSplit>().expect("paimon split") {
            PaimonSplit::Merged(s) => (s, false),
            PaimonSplit::Delta(s) => (s, true),
        };
        let batches: Vec<RecordBatch> = read.to_arrow(&[split])?.try_collect().await?;
        batches.iter().map(|b| from_paimon(b, weighted)).collect()
    }
}
