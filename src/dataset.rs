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

    /// The rows of one key group, in batches of up to BATCH_ROWS rows.
    pub fn group_batches(&self, group: u32) -> Vec<RecordBatch> {
        let keys: Vec<i64> = (group as i64..self.rows as i64).step_by(self.groups as usize).collect();
        keys.chunks(BATCH_ROWS as usize).map(|k| self.batch(k)).collect()
    }

    pub fn batch(&self, keys: &[i64]) -> RecordBatch {
        RecordBatch::try_new(
            Self::schema(),
            vec![
                Arc::new(Int64Array::from(keys.to_vec())),
                Arc::new(Int64Array::from(keys.iter().map(|k| k % 1000).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(keys.iter().map(|k| *k as f64 * 0.5).collect::<Vec<_>>())),
                Arc::new(StringArray::from(keys.iter().map(|k| self.payload_for(*k)).collect::<Vec<_>>())),
            ],
        )
        .expect("valid batch")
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
