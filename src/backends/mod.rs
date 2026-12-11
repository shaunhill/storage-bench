//! Backends. To add one: write a module with a type that implements
//! `crate::storage::TableStore` (a table format) or `crate::storage::StateStore` (a
//! state store), then add it to `names`, `state` and, for a table, `table`.

pub mod arrow_files;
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
    let mut v = vec!["arrow-files"];
    #[cfg(feature = "paimon")]
    v.push("paimon");
    #[cfg(feature = "paimon")]
    v.push("paimon-cached");
    #[cfg(feature = "slatedb")]
    v.push("slatedb");
    v
}

/// The backend as keyed state. A table format backs state through `TableState`.
/// `prefix` is this backend's own directory in the bucket.
pub fn state(name: &str, s3: &S3Config, prefix: &str) -> Result<Box<dyn StateStore>> {
    let writer = "bench".to_string();
    Ok(match name {
        "arrow-files" => Box::new(TableState { store: arrow_files::ArrowFiles::new(s3, prefix)?, writer }),
        #[cfg(feature = "paimon")]
        "paimon" => Box::new(TableState { store: paimon_table::PaimonTable::new(s3, prefix), writer }),
        #[cfg(feature = "paimon")]
        "paimon-cached" => Box::new(TableState { store: paimon_table::PaimonTable::with_cache(s3, prefix, "*"), writer }),
        #[cfg(feature = "slatedb")]
        "slatedb" => Box::new(slatedb_kv::SlateKv::new(s3, prefix)?),
        other => bail!("unknown backend {other}; known: {:?}", names()),
    })
}

/// The backend as a table, if it is a table format.
pub fn table(name: &str, s3: &S3Config, prefix: &str) -> Result<Option<Box<dyn TableStore>>> {
    Ok(match name {
        "arrow-files" => Some(Box::new(arrow_files::ArrowFiles::new(s3, prefix)?)),
        #[cfg(feature = "paimon")]
        "paimon" => Some(Box::new(paimon_table::PaimonTable::new(s3, prefix))),
        #[cfg(feature = "paimon")]
        "paimon-cached" => Some(Box::new(paimon_table::PaimonTable::with_cache(s3, prefix, "*"))),
        _ => None,
    })
}

/// Delete everything under `prefix`.
pub async fn clear(store: &dyn object_store::ObjectStore, prefix: &str) -> Result<()> {
    use futures::TryStreamExt;
    let p = object_store::path::Path::from(prefix);
    let objects: Vec<_> = store.list(Some(&p)).try_collect().await?;
    for o in objects {
        store.delete(&o.location).await?;
    }
    Ok(())
}
