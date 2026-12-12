pub mod arrow_files;
pub mod arrow_state;
pub mod parquet_segments;
#[cfg(feature = "paimon")]
pub mod paimon_table;
#[cfg(feature = "slatedb")]
pub mod slatedb_kv;

use anyhow::{bail, Result};
use object_store::ObjectStoreExt;

use crate::s3::S3Config;
use crate::storage::{StateStore, TableStore};
use crate::table_state::TableState;

pub fn names() -> Vec<&'static str> {
    let mut v = vec!["arrow-files", "parquet-segments", "arrow-state"];
    #[cfg(feature = "paimon")]
    v.extend(["paimon-parquet", "paimon-parquet-cached", "paimon-orc", "paimon-orc-cached", "paimon-avro", "paimon-avro-cached"]);
    #[cfg(feature = "vortex")]
    v.extend(["paimon-vortex", "paimon-vortex-cached"]);
    #[cfg(feature = "slatedb")]
    v.push("slatedb");
    v
}

pub fn state(name: &str, s3: &S3Config, prefix: &str) -> Result<Box<dyn StateStore>> {
    let writer = "bench".to_string();
    Ok(match name {
        "arrow-files" => Box::new(TableState { store: arrow_files::ArrowFiles::new(s3, prefix)?, writer }),
        "parquet-segments" => Box::new(TableState { store: parquet_segments::ParquetSegments::new(s3, prefix)?, writer }),
        "arrow-state" => Box::new(arrow_state::ArrowState::new(s3, prefix)?),
        #[cfg(feature = "paimon")]
        p if p.starts_with("paimon-") => Box::new(TableState { store: paimon(p, s3, prefix)?, writer }),
        #[cfg(feature = "slatedb")]
        "slatedb" => Box::new(slatedb_kv::SlateKv::new(s3, prefix)?),
        other => bail!("unknown backend {other}; known: {:?}", names()),
    })
}

pub fn table(name: &str, s3: &S3Config, prefix: &str) -> Result<Option<Box<dyn TableStore>>> {
    Ok(match name {
        "arrow-files" => Some(Box::new(arrow_files::ArrowFiles::new(s3, prefix)?)),
        "parquet-segments" => Some(Box::new(parquet_segments::ParquetSegments::new(s3, prefix)?)),
        #[cfg(feature = "paimon")]
        p if p.starts_with("paimon-") => Some(Box::new(paimon(p, s3, prefix)?)),
        _ => None,
    })
}

/// `paimon-<format>[-cached]`, with paimon-rust 0.5's default compression where it can write one.
#[cfg(feature = "paimon")]
fn paimon(name: &str, s3: &S3Config, prefix: &str) -> Result<paimon_table::PaimonTable> {
    let rest = name.trim_start_matches("paimon-");
    let (format, cached) = match rest.strip_suffix("-cached") {
        Some(f) => (f, true),
        None => (rest, false),
    };
    let compression = match format {
        "parquet" | "avro" => "zstd",
        "orc" | "vortex" => "none",
        other => bail!("unknown paimon format {other}"),
    };
    let t = paimon_table::PaimonTable::new(s3, prefix).with_format(format, compression);
    Ok(if cached { t.with_cache("*") } else { t })
}

pub fn source_for(state_only: &str) -> (&'static str, &'static str) {
    match state_only {
        "arrow-state" => ("parquet-segments", "holds keyed state only; tables are Parquet segments in the same design"),
        _ => ("arrow-files", "has no change feed (it keeps current values only, no versions to read changes from)"),
    }
}

pub async fn clear(store: &dyn object_store::ObjectStore, prefix: &str) -> Result<()> {
    use futures::TryStreamExt;
    let p = object_store::path::Path::from(prefix);
    let objects: Vec<_> = store.list(Some(&p)).try_collect().await?;
    for o in objects {
        store.delete(&o.location).await?;
    }
    Ok(())
}
