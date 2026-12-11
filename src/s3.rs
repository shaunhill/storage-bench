//! Where the bucket is, and the request counters of the local S3 simulator.
//!
//! Environment:
//!   BENCH_BUCKET              bucket name (required)
//!   AWS_REGION                region (default us-east-1)
//!   AWS_ENDPOINT_URL          S3-compatible endpoint; unset means real AWS S3
//!   AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN
//!   BENCH_STATS_URL           the simulator's base URL for /__stats; unset means none

use std::sync::Arc;

use anyhow::{Context, Result};
use object_store::aws::AmazonS3Builder;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug)]
pub struct S3Config {
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    pub session_token: Option<String>,
    stats_url: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Stats {
    #[serde(rename = "GET")]
    pub get: u64,
    #[serde(rename = "PUT")]
    pub put: u64,
    #[serde(rename = "HEAD")]
    pub head: u64,
    #[serde(rename = "LIST")]
    pub list: u64,
    #[serde(rename = "DELETE")]
    pub delete: u64,
    #[serde(rename = "POST")]
    pub post: u64,
    pub get_bytes: u64,
}

impl S3Config {
    pub fn from_env() -> Result<Self> {
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        Ok(Self {
            bucket: var("BENCH_BUCKET").context("set BENCH_BUCKET")?,
            region: var("AWS_REGION").unwrap_or_else(|| "us-east-1".into()),
            endpoint: var("AWS_ENDPOINT_URL"),
            access_key: var("AWS_ACCESS_KEY_ID"),
            secret_key: var("AWS_SECRET_ACCESS_KEY"),
            session_token: var("AWS_SESSION_TOKEN"),
            stats_url: var("BENCH_STATS_URL"),
        })
    }

    /// An object_store client for this bucket, for backends that use object_store.
    pub fn object_store(&self) -> Result<Arc<dyn object_store::ObjectStore>> {
        let mut b = AmazonS3Builder::from_env().with_bucket_name(&self.bucket).with_region(&self.region);
        if let Some(e) = &self.endpoint {
            b = b.with_endpoint(e).with_allow_http(true).with_virtual_hosted_style_request(false);
        }
        Ok(Arc::new(b.build()?))
    }

    pub async fn reset_stats(&self) {
        if let Some(u) = &self.stats_url {
            let _ = reqwest::Client::new().post(format!("{u}/__reset")).send().await;
        }
    }

    pub async fn stats(&self) -> Option<Stats> {
        let u = self.stats_url.as_ref()?;
        reqwest::get(format!("{u}/__stats")).await.ok()?.json().await.ok()
    }
}
