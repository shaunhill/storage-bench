//! Backends. To add one: write a module with a type that implements
//! `crate::backend::Backend`, then add a line to `names` and `make`.

pub mod arrow_files;
#[cfg(feature = "paimon")]
pub mod paimon_table;
#[cfg(feature = "slatedb")]
pub mod slatedb_kv;

use anyhow::{bail, Result};
use object_store::ObjectStoreExt;

use crate::backend::Backend;
use crate::s3::S3Config;

pub fn names() -> Vec<&'static str> {
    let mut v = vec!["arrow-files"];
    #[cfg(feature = "paimon")]
    v.push("paimon");
    #[cfg(feature = "slatedb")]
    v.push("slatedb");
    v
}

/// `prefix` is this backend's own directory in the bucket.
pub fn make(name: &str, s3: &S3Config, prefix: &str) -> Result<Box<dyn Backend>> {
    Ok(match name {
        "arrow-files" => Box::new(arrow_files::ArrowFiles::new(s3, prefix)?),
        #[cfg(feature = "paimon")]
        "paimon" => Box::new(paimon_table::PaimonTable::new(s3, prefix)),
        #[cfg(feature = "slatedb")]
        "slatedb" => Box::new(slatedb_kv::SlateKv::new(s3, prefix)?),
        other => bail!("unknown backend {other}; known: {:?}", names()),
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
