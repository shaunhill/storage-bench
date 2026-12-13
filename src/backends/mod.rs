pub mod arrow_files;
pub mod arrow_state;
pub mod parquet_segments;
#[cfg(feature = "paimon-api")]
pub mod paimon_table;
#[cfg(feature = "slatedb")]
pub mod slatedb_kv;

use anyhow::{bail, Result};
use object_store::ObjectStoreExt;

use crate::s3::S3Config;
use crate::storage::{StateStore, TableStore};
use crate::table_state::TableState;

pub fn names() -> Vec<&'static str> {
    let mut v = vec!["arrow-files", "parquet-segments", "parquet-segments-cached", "arrow-state"];
    #[cfg(feature = "paimon-api")]
    v.extend(["paimon-parquet", "paimon-parquet-cached", "paimon-orc", "paimon-orc-cached", "paimon-avro", "paimon-avro-cached"]);
    #[cfg(feature = "paimon-compaction")]
    v.extend([
        "paimon-parquet-inline",
        "paimon-parquet-inline-cached",
        "paimon-parquet-every10",
        "paimon-parquet-every10-cached",
        "paimon-vortex-inline",
        "paimon-vortex-inline-cached",
        "paimon-vortex-every10",
        "paimon-vortex-every10-cached",
    ]);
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
        "parquet-segments-cached" => {
            Box::new(TableState { store: parquet_segments::ParquetSegments::new(s3, prefix)?.cached(), writer })
        }
        "arrow-state" => Box::new(arrow_state::ArrowState::new(s3, prefix)?),
        #[cfg(feature = "paimon-api")]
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
        "parquet-segments-cached" => Some(Box::new(parquet_segments::ParquetSegments::new(s3, prefix)?.cached())),
        #[cfg(feature = "paimon-api")]
        p if p.starts_with("paimon-") => Some(Box::new(paimon(p, s3, prefix)?)),
        _ => None,
    })
}

/// `paimon-<format>[-inline|-every<k>][-cached]`; no suffix means no compaction.
#[cfg(feature = "paimon-api")]
fn paimon(name: &str, s3: &S3Config, prefix: &str) -> Result<paimon_table::PaimonTable> {
    let rest = name.trim_start_matches("paimon-");
    let (rest, cached) = match rest.strip_suffix("-cached") {
        Some(f) => (f, true),
        None => (rest, false),
    };
    let (format, compaction) = match rest.split_once('-') {
        None => (rest, paimon_table::Compaction::Off),
        Some((f, "inline")) => (f, paimon_table::Compaction::Inline),
        Some((f, every)) => match every.strip_prefix("every").and_then(|k| k.parse().ok()) {
            Some(k) => (f, paimon_table::Compaction::Every(k)),
            None => bail!("unknown paimon compaction {every}"),
        },
    };
    let compression = match format {
        "parquet" | "avro" => "zstd",
        "orc" | "vortex" => "none",
        other => bail!("unknown paimon format {other}"),
    };
    let t = paimon_table::PaimonTable::new(s3, prefix).with_format(format, compression).with_compaction(compaction);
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
