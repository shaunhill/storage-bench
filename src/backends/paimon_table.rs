//! Apache Paimon primary-key table through `paimon-rust`, with a filesystem catalog on
//! the bucket. Buckets are the dataset's key groups.
//!
//! - Weights become Paimon row kinds through `rowkind.field = __kind` (+I or -D).
//! - `commit` uses `filter_and_commit_with_identifier`: commit user = writer,
//!   identifier = seq, so a retry is filtered out. The expected-head check runs just
//!   before the commit; `paimon-rust` 0.5 keeps its atomic version
//!   (`commit_if_latest_snapshot`) crate-private, so a race between the check and the
//!   commit is not caught here.
//! - `plan` at a version reads with `scan.snapshot-id`; `changes` is an incremental
//!   delta scan. Splits are read one per call, so callers can read them in parallel.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowType, Field, Schema as ArrowSchema};
use async_trait::async_trait;
use futures::TryStreamExt;
use paimon::catalog::Identifier;
use paimon::spec::{BigIntType, DataType, Datum, DoubleType, PredicateBuilder, Schema, VarCharType};
use paimon::table::{DataSplit, IncrementalScanMode};
use paimon::{Catalog, CatalogFactory, CatalogOptions, Options};

use crate::s3::S3Config;
use crate::storage::{weights, CommitKey, Filter, ReadAt, Split, Staged, StorageError, Table, TableDef, TableStore, Version, WEIGHT};

const KIND: &str = "__kind";

pub struct PaimonTable {
    options: Vec<(String, String)>,
}

impl PaimonTable {
    /// `cache`: turn on paimon-rust's own local block cache (in memory) for these file
    /// types (`local-cache.whitelist`: `meta`, `data`, `global-index` or `*`).
    pub fn with_cache(s3: &S3Config, prefix: &str, cache: &str) -> Self {
        let mut t = Self::new(s3, prefix);
        t.options.push(("local-cache.enabled".into(), "true".into()));
        t.options.push(("local-cache.whitelist".into(), cache.into()));
        t.options.push(("local-cache.max-size".into(), "1 gb".into()));
        t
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
        Self { options: o }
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
        let schema = Schema::builder()
            .column("key", DataType::BigInt(BigIntType::with_nullable(false)))
            .column("count", DataType::BigInt(BigIntType::new()))
            .column("total", DataType::Double(DoubleType::new()))
            .column("payload", DataType::VarChar(VarCharType::string_type()))
            .column(KIND, DataType::VarChar(VarCharType::string_type()))
            .primary_key(["key"])
            .option("bucket", def.buckets.to_string())
            .option("rowkind.field", KIND)
            .build()?;
        catalog.create_table(&ident(), schema, false).await?;
        Ok(())
    }

    async fn open(&self) -> Result<Arc<dyn Table>> {
        let table = self.catalog().await?.get_table(&ident()).await?;
        Ok(Arc::new(OpenTable { table }))
    }
}

struct OpenTable {
    table: paimon::table::Table,
}

enum PaimonSplit {
    Merged(DataSplit),
    Delta(DataSplit),
}

/// Our weight column becomes the `__kind` column Paimon reads row kinds from.
fn to_paimon(batch: &RecordBatch) -> Result<RecordBatch> {
    let kinds: StringArray = weights(batch).iter().map(|w| Some(if *w > 0 { "+I" } else { "-D" })).collect();
    let base = crate::storage::without_weight(batch);
    let mut fields: Vec<Field> = base.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new(KIND, ArrowType::Utf8, true));
    let mut cols = base.columns().to_vec();
    cols.push(Arc::new(kinds));
    Ok(RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), cols)?)
}

/// Drop `__kind`; keep it as a weight when `weighted`.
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

    /// The version of the newest snapshot, if `key` made it.
    async fn made_by(&self, key: &CommitKey) -> Result<Option<Version>> {
        Ok(self
            .table
            .snapshot_manager()
            .get_latest_snapshot()
            .await?
            .filter(|s| s.commit_user() == key.writer && s.commit_identifier() == key.seq as i64)
            .map(|s| s.id() as Version))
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
        if let Some(v) = self.made_by(&key).await? {
            return Ok(v);
        }
        if expected.is_some() {
            let found = self.latest().await?;
            if found != expected {
                return Err(StorageError::Conflict { expected, found }.into());
            }
        }
        let msgs = staged
            .into_iter()
            .flat_map(|s| *s.0.downcast::<Vec<paimon::table::CommitMessage>>().expect("paimon staged"))
            .collect();
        let builder = self.table.new_write_builder().with_commit_user(key.writer.clone())?;
        builder.new_commit().filter_and_commit_with_identifier(msgs, key.seq as i64).await?;
        match self.made_by(&key).await? {
            Some(v) => Ok(v),
            None => anyhow::bail!("commit {key:?} is not the newest snapshot: another writer committed after it"),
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
