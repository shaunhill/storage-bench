//! Apache Paimon primary-key table through paimon-rust, with a filesystem catalog
//! on the bucket. Fixed buckets = the dataset's key groups. A lookup is a scan with
//! `key IN (...)`, which Paimon prunes by bucket and file statistics.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use futures::TryStreamExt;
use paimon::catalog::Identifier;
use paimon::spec::{BigIntType, DataType, Datum, DoubleType, PredicateBuilder, Schema, VarCharType};
use paimon::{Catalog, CatalogFactory, CatalogOptions, Options};

use crate::backend::{Backend, Opened, Writer};
use crate::dataset::Dataset;
use crate::s3::S3Config;

pub struct PaimonTable {
    options: Vec<(String, String)>,
}

impl PaimonTable {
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
impl Backend for PaimonTable {
    async fn load(&self, ds: &Dataset) -> Result<()> {
        let catalog = self.catalog().await?;
        catalog.create_database("bench", true, HashMap::new()).await?;
        let _ = catalog.drop_table(&ident(), true).await;
        let schema = Schema::builder()
            .column("key", DataType::BigInt(BigIntType::with_nullable(false)))
            .column("count", DataType::BigInt(BigIntType::new()))
            .column("total", DataType::Double(DoubleType::new()))
            .column("payload", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["key"])
            .option("bucket", ds.groups.to_string())
            .build()?;
        catalog.create_table(&ident(), schema, false).await?;
        let table = catalog.get_table(&ident()).await?;
        let builder = table.new_write_builder();
        let mut writer = builder.new_write()?;
        for g in 0..ds.groups {
            for b in ds.group_batches(g) {
                writer.write_arrow_batch(&b).await?;
            }
        }
        let msgs = writer.prepare_commit().await?;
        builder.new_commit().commit(msgs).await?;
        Ok(())
    }

    async fn open(&self) -> Result<Box<dyn Opened>> {
        let catalog = self.catalog().await?;
        let table = catalog.get_table(&ident()).await?;
        Ok(Box::new(OpenTable { table }))
    }

    async fn writer(&self) -> Result<Box<dyn Writer>> {
        let catalog = self.catalog().await?;
        let table = catalog.get_table(&ident()).await?;
        Ok(Box::new(TableWriter { table }))
    }
}

/// One Paimon commit (snapshot) per epoch. The default merge engine keeps the
/// newest row of each primary key.
struct TableWriter {
    table: paimon::table::Table,
}

#[async_trait]
impl Writer for TableWriter {
    async fn epoch(&mut self, _epoch: u64, rows: arrow_array::RecordBatch) -> Result<()> {
        let builder = self.table.new_write_builder();
        let mut writer = builder.new_write()?;
        writer.write_arrow_batch(&rows).await?;
        let msgs = writer.prepare_commit().await?;
        builder.new_commit().commit(msgs).await?;
        Ok(())
    }
    async fn close(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

struct OpenTable {
    table: paimon::table::Table,
}

impl OpenTable {
    async fn read(&self, filter: Option<paimon::spec::Predicate>) -> Result<u64> {
        let mut rb = self.table.new_read_builder();
        if let Some(f) = filter {
            rb.with_filter(f);
        }
        let plan = rb.new_scan().plan().await?;
        let read = rb.new_read()?;
        let batches: Vec<_> = read.to_arrow(plan.splits())?.try_collect().await?;
        Ok(batches.iter().map(|b| b.num_rows() as u64).sum())
    }
}

#[async_trait]
impl Opened for OpenTable {
    async fn lookup(&self, keys: &[i64]) -> Result<u64> {
        let pb = PredicateBuilder::new(self.table.schema().fields());
        let f = pb.is_in("key", keys.iter().map(|k| Datum::Long(*k)).collect())?;
        self.read(Some(f)).await
    }

    async fn scan(&self) -> Result<u64> {
        self.read(None).await
    }
}
