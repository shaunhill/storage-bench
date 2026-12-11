//! The keyed dataset every backend stores: the shape of operator state or a
//! materialized view keyed by an id.
//!
//! Columns: `key` i64 (unique, 0..rows), `count` i64, `total` f64, `payload` utf8.
//! Rows are assigned to `groups` key groups by `key % groups`.

use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use rand::{rngs::StdRng, seq::index::sample, SeedableRng};

pub const BATCH_ROWS: u64 = 8192;

#[derive(Clone, Debug)]
pub struct Dataset {
    pub rows: u64,
    pub payload: usize,
    pub groups: u32,
}

impl Dataset {
    pub fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("count", DataType::Int64, false),
            Field::new("total", DataType::Float64, false),
            Field::new("payload", DataType::Utf8, false),
        ]))
    }

    pub fn payload_for(&self, key: i64) -> String {
        let s = format!("{key:020}-");
        s.repeat(self.payload / s.len() + 1)[..self.payload].to_string()
    }

    pub fn table_def(&self) -> crate::storage::TableDef {
        crate::storage::TableDef { schema: Self::schema(), buckets: self.groups }
    }

    /// The rows of one key group, in batches of up to BATCH_ROWS rows.
    pub fn group_batches(&self, group: u32) -> Vec<RecordBatch> {
        let keys: Vec<i64> = (group as i64..self.rows as i64).step_by(self.groups as usize).collect();
        keys.chunks(BATCH_ROWS as usize).map(|k| self.batch(k)).collect()
    }

    pub fn batch(&self, keys: &[i64]) -> RecordBatch {
        self.batch_with_count(keys, |k| k % 1000)
    }

    /// The rows written by epoch `epoch` of an upsert run: `count` is the epoch.
    pub fn epoch_batch(&self, keys: &[i64], epoch: u64) -> RecordBatch {
        self.batch_with_count(keys, |_| epoch as i64)
    }

    fn batch_with_count(&self, keys: &[i64], count: impl Fn(i64) -> i64) -> RecordBatch {
        RecordBatch::try_new(
            Self::schema(),
            vec![
                Arc::new(Int64Array::from(keys.to_vec())),
                Arc::new(Int64Array::from(keys.iter().map(|k| count(*k)).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(keys.iter().map(|k| *k as f64 * 0.5).collect::<Vec<_>>())),
                Arc::new(StringArray::from(keys.iter().map(|k| self.payload_for(*k)).collect::<Vec<_>>())),
            ],
        )
        .expect("valid batch")
    }

    /// The keys of epoch `epoch` (from 1) of an upsert run: `updates` distinct existing
    /// keys, then `inserts` new keys after every key written before.
    pub fn epoch_keys(&self, epoch: u64, updates: usize, inserts: usize) -> Vec<i64> {
        let mut keys = self.random_keys(updates, 1_000_000 + epoch);
        let first = self.rows as i64 + (epoch as i64 - 1) * inserts as i64;
        keys.extend(first..first + inserts as i64);
        keys
    }

    /// n distinct random keys, the same for a given seed.
    pub fn random_keys(&self, n: usize, seed: u64) -> Vec<i64> {
        let mut rng = StdRng::seed_from_u64(seed);
        sample(&mut rng, self.rows as usize, n.min(self.rows as usize))
            .into_iter()
            .map(|i| i as i64)
            .collect()
    }
}
