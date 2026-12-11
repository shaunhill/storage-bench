//! The two traits a backend implements. Keep them small: that is what makes the
//! benchmark reusable for something new.

use anyhow::Result;
use async_trait::async_trait;

use arrow_array::RecordBatch;

use crate::dataset::Dataset;

/// A storage engine under test, bound to one location in the bucket.
#[async_trait]
pub trait Backend: Send + Sync {
    /// Write the whole dataset, replacing anything already there, and make it durable.
    async fn load(&self, ds: &Dataset) -> Result<()>;
    /// Open the stored data from cold: no state from an earlier process.
    async fn open(&self) -> Result<Box<dyn Opened>>;
    /// Open the stored data for writing epochs, as a streaming worker that owns it would.
    async fn writer(&self) -> Result<Box<dyn Writer>>;
}

/// Writes one epoch at a time: upsert rows by key (the newest row of a key wins),
/// then make the epoch durable, the way a worker checkpoints at an epoch boundary.
#[async_trait]
pub trait Writer: Send {
    async fn epoch(&mut self, epoch: u64, rows: RecordBatch) -> Result<()>;
    async fn close(self: Box<Self>) -> Result<()>;
}

/// Stored data after `open`.
#[async_trait]
pub trait Opened: Send + Sync {
    /// Return how many of `keys` were found. Each key exists exactly once.
    async fn lookup(&self, keys: &[i64]) -> Result<u64>;
    /// Read every row; return the row count.
    async fn scan(&self) -> Result<u64>;
}
