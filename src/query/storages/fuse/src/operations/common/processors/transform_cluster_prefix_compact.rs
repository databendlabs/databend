// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockThresholds;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::BlockCompactBuilder;
use databend_common_pipeline_transforms::BlockCompactMeta;

use crate::statistics::MIN_PURE_CLUSTER_PREFIX_ROWS;

/// Minimum total rows before a write stream emits separate per-prefix blocks.
/// Tiny writes stay coalesced into a single block just like `BlockCompactBuilder`.
const MIN_BUCKET_SPLIT_ROWS: usize = 1024;

/// Minimum rows in a flushed tail bucket for it to stay isolated as a pure prefix block.
/// Matches `MIN_PURE_CLUSTER_PREFIX_ROWS` so every emitted pure block is preserved by
/// segment packing and compaction boundaries.
const MIN_PURE_BUCKET_ROWS: usize = MIN_PURE_CLUSTER_PREFIX_ROWS as usize;

/// Per-block distinct-key circuit breaker. Exceeding this trips high-cardinality bypass
/// before allocating or scattering rows (e.g. `CLUSTER BY (id)`).
const MAX_BLOCK_DISTINCT_KEYS: usize = 128;

/// Global distinct-key circuit breaker across blocks in one write stream.
const MAX_OPEN_BUCKETS: usize = 256;

/// Maximum number of pure tail buckets emitted on finish; strictly below the default
/// `auto_compaction_imperfect_blocks_threshold` (25).
const MAX_TAIL_BUCKETS: usize = 16;

/// Hard upper bound on total buffered bytes across all open buckets.
const MAX_BUFFERED_BYTES_CAP: usize = 512 * 1024 * 1024;

#[derive(Default)]
struct BucketBuffer {
    blocks: Vec<DataBlock>,
    rows: usize,
    bytes: usize,
}

/// Adaptive block compactor that buckets incoming rows by their evaluated leading linear
/// cluster key (for example `DATE_TRUNC(MONTH, dt)` in `CLUSTER BY (DATE_TRUNC(MONTH, dt), id)`),
/// emitting pure-prefix blocks for low-cardinality prefixes while transparently falling back to
/// `BlockCompactBuilder` for tiny writes or high-cardinality keys.
pub struct ClusterPrefixCompactBuilder {
    thresholds: BlockThresholds,
    key_offset: usize,
    num_data_columns: usize,
    max_buffered_bytes: usize,
    max_buffered_rows: usize,

    buckets: HashMap<Scalar, BucketBuffer>,
    total_buffered_bytes: usize,
    total_buffered_rows: usize,
    total_seen_rows: usize,
    flushed_any_bucket: bool,

    bypass_bucketing: bool,
    fallback_builder: BlockCompactBuilder,
}

impl ClusterPrefixCompactBuilder {
    pub fn new(thresholds: BlockThresholds, key_offset: usize, num_data_columns: usize) -> Self {
        let min_bytes = thresholds.min_bytes_per_block.max(1);
        let max_buffered_bytes = min_bytes
            .saturating_mul(4)
            .clamp(min_bytes, MAX_BUFFERED_BYTES_CAP);
        let max_buffered_rows = thresholds
            .min_rows_per_block
            .saturating_mul(4)
            .max(thresholds.max_rows_per_block.max(1));

        Self {
            thresholds,
            key_offset,
            num_data_columns,
            max_buffered_bytes,
            max_buffered_rows,
            buckets: HashMap::new(),
            total_buffered_bytes: 0,
            total_buffered_rows: 0,
            total_seen_rows: 0,
            flushed_any_bucket: false,
            bypass_bucketing: false,
            fallback_builder: BlockCompactBuilder::new(thresholds),
        }
    }

    fn estimate_bytes(&self, block: &DataBlock) -> usize {
        block.estimate_block_size(self.num_data_columns.min(block.num_columns()))
    }

    fn emit_bucket(bucket: BucketBuffer, thresholds: &BlockThresholds) -> Option<DataBlock> {
        if bucket.blocks.is_empty() {
            return None;
        }
        let meta = if !thresholds.check_for_compact(bucket.rows, bucket.bytes) {
            let block_num = thresholds.calc_compact_block_num(bucket.rows, bucket.bytes);
            BlockCompactMeta::Split {
                blocks: bucket.blocks,
                block_num,
            }
        } else if bucket.blocks.len() == 1 {
            BlockCompactMeta::NoChange(bucket.blocks)
        } else {
            BlockCompactMeta::Concat(bucket.blocks)
        };
        Some(DataBlock::empty_with_meta(Box::new(meta)))
    }

    fn push_to_bucket(&mut self, key: Scalar, block: DataBlock, out: &mut Vec<DataBlock>) {
        let rows = block.num_rows();
        if rows == 0 {
            return;
        }
        let bytes = self.estimate_bytes(&block);

        if !self.thresholds.check_for_compact(rows, bytes) {
            let block_num = self.thresholds.calc_compact_block_num(rows, bytes);
            out.push(DataBlock::empty_with_meta(Box::new(
                BlockCompactMeta::Split {
                    blocks: vec![block],
                    block_num,
                },
            )));
            self.flushed_any_bucket = true;
            return;
        }
        if self.thresholds.check_large_enough(rows, bytes) {
            out.push(DataBlock::empty_with_meta(Box::new(
                BlockCompactMeta::NoChange(vec![block]),
            )));
            self.flushed_any_bucket = true;
            return;
        }

        let bucket = self.buckets.entry(key.clone()).or_default();
        bucket.rows += rows;
        bucket.bytes += bytes;
        bucket.blocks.push(block);
        self.total_buffered_rows += rows;
        self.total_buffered_bytes += bytes;

        if self
            .thresholds
            .check_large_enough(bucket.rows, bucket.bytes)
        {
            if let Some(full) = self.buckets.remove(&key) {
                self.total_buffered_rows -= full.rows;
                self.total_buffered_bytes -= full.bytes;
                if let Some(emitted) = Self::emit_bucket(full, &self.thresholds) {
                    out.push(emitted);
                    self.flushed_any_bucket = true;
                }
            }
        }
    }

    fn switch_to_fallback(&mut self, out: &mut Vec<DataBlock>) -> Result<()> {
        self.bypass_bucketing = true;
        self.total_buffered_rows = 0;
        self.total_buffered_bytes = 0;

        let mut drained: Vec<(Scalar, BucketBuffer)> = self.buckets.drain().collect();
        drained.sort_by(|a, b| a.0.as_ref().cmp(&b.0.as_ref()));
        for (_, bucket) in drained {
            if !self.thresholds.check_for_compact(bucket.rows, bucket.bytes)
                || self
                    .thresholds
                    .check_large_enough(bucket.rows, bucket.bytes)
            {
                if let Some(emitted) = Self::emit_bucket(bucket, &self.thresholds) {
                    out.push(emitted);
                }
            } else {
                for block in bucket.blocks {
                    out.extend(self.fallback_builder.transform(block)?);
                }
            }
        }
        Ok(())
    }

    fn enforce_limits(&mut self, out: &mut Vec<DataBlock>) -> Result<()> {
        if self.buckets.len() > MAX_OPEN_BUCKETS {
            return self.switch_to_fallback(out);
        }

        while (self.total_buffered_bytes > self.max_buffered_bytes
            || self.total_buffered_rows > self.max_buffered_rows)
            && !self.buckets.is_empty()
        {
            let largest_key = self
                .buckets
                .iter()
                .max_by_key(|(_, b)| (b.bytes, b.rows))
                .map(|(k, _)| k.clone());
            let Some(key) = largest_key else {
                break;
            };
            if let Some(bucket) = self.buckets.remove(&key) {
                self.total_buffered_rows -= bucket.rows;
                self.total_buffered_bytes -= bucket.bytes;
                if let Some(emitted) = Self::emit_bucket(bucket, &self.thresholds) {
                    out.push(emitted);
                    self.flushed_any_bucket = true;
                }
            }
        }
        Ok(())
    }
}

impl AccumulatingTransform for ClusterPrefixCompactBuilder {
    const NAME: &'static str = "ClusterPrefixCompactBuilder";

    fn transform(&mut self, data: DataBlock) -> Result<Vec<DataBlock>> {
        let num_rows = data.num_rows();
        if num_rows == 0 {
            return Ok(vec![]);
        }
        self.total_seen_rows += num_rows;

        if self.bypass_bucketing {
            return self.fallback_builder.transform(data);
        }

        if self.key_offset >= data.num_columns() {
            return Err(ErrorCode::Internal(format!(
                "cluster prefix key offset {} out of range for block with {} columns",
                self.key_offset,
                data.num_columns()
            )));
        }

        let mut out = Vec::new();
        match data.get_by_offset(self.key_offset) {
            BlockEntry::Const(scalar, _, _) => {
                let key = scalar.clone();
                self.push_to_bucket(key, data, &mut out);
                self.enforce_limits(&mut out)?;
                Ok(out)
            }
            BlockEntry::Column(column) => {
                let mut local_map: HashMap<ScalarRef<'_>, u32> = HashMap::with_capacity(16);
                let mut local_keys: Vec<Scalar> = Vec::with_capacity(16);
                let mut row_bucket_ids: Vec<u32> = Vec::with_capacity(num_rows);
                let mut high_cardinality = false;

                for row in 0..num_rows {
                    let Some(val) = column.index(row) else {
                        return Err(ErrorCode::Internal(format!(
                            "row index {row} out of range for cluster prefix column"
                        )));
                    };
                    if let Some(&bucket_id) = local_map.get(&val) {
                        row_bucket_ids.push(bucket_id);
                    } else {
                        if local_keys.len() >= MAX_BLOCK_DISTINCT_KEYS {
                            high_cardinality = true;
                            break;
                        }
                        let bucket_id = local_keys.len() as u32;
                        local_keys.push(val.to_owned());
                        local_map.insert(val, bucket_id);
                        row_bucket_ids.push(bucket_id);
                    }
                }
                drop(local_map);

                if high_cardinality {
                    self.switch_to_fallback(&mut out)?;
                    out.extend(self.fallback_builder.transform(data)?);
                    return Ok(out);
                }

                if local_keys.len() == 1 {
                    let key = local_keys.pop().unwrap();
                    self.push_to_bucket(key, data, &mut out);
                } else {
                    let scattered = data.scatter(&row_bucket_ids, local_keys.len())?;
                    for (key, sub_block) in local_keys.into_iter().zip(scattered) {
                        self.push_to_bucket(key, sub_block, &mut out);
                    }
                }

                self.enforce_limits(&mut out)?;
                Ok(out)
            }
        }
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if self.bypass_bucketing {
            return self.fallback_builder.on_finish(output);
        }
        if self.buckets.is_empty() {
            return Ok(vec![]);
        }

        self.total_buffered_rows = 0;
        self.total_buffered_bytes = 0;
        let mut entries: Vec<(Scalar, BucketBuffer)> = self.buckets.drain().collect();

        if !self.flushed_any_bucket && self.total_seen_rows < MIN_BUCKET_SPLIT_ROWS {
            entries.sort_by(|a, b| a.0.as_ref().cmp(&b.0.as_ref()));
            let mut out = Vec::new();
            for (_, bucket) in entries {
                for block in bucket.blocks {
                    out.extend(self.fallback_builder.transform(block)?);
                }
            }
            out.extend(self.fallback_builder.on_finish(output)?);
            return Ok(out);
        }

        let mut pure_entries = Vec::new();
        let mut tail_entries = Vec::new();
        for entry in entries {
            if entry.1.rows >= MIN_PURE_BUCKET_ROWS {
                pure_entries.push(entry);
            } else {
                tail_entries.push(entry);
            }
        }

        if pure_entries.len() > MAX_TAIL_BUCKETS {
            pure_entries.sort_by(|a, b| {
                (b.1.bytes, b.1.rows)
                    .cmp(&(a.1.bytes, a.1.rows))
                    .then_with(|| b.0.as_ref().cmp(&a.0.as_ref()))
            });
            tail_entries.extend(pure_entries.split_off(MAX_TAIL_BUCKETS));
        }

        pure_entries.sort_by(|a, b| a.0.as_ref().cmp(&b.0.as_ref()));
        let mut out = Vec::with_capacity(pure_entries.len() + 1);
        for (_, bucket) in pure_entries {
            if let Some(emitted) = Self::emit_bucket(bucket, &self.thresholds) {
                out.push(emitted);
            }
        }

        if !tail_entries.is_empty() {
            tail_entries.sort_by(|a, b| a.0.as_ref().cmp(&b.0.as_ref()));
            let mut tail_builder = BlockCompactBuilder::new(self.thresholds);
            for (_, bucket) in tail_entries {
                for block in bucket.blocks {
                    out.extend(tail_builder.transform(block)?);
                }
            }
            out.extend(tail_builder.on_finish(output)?);
        }

        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::BlockMetaInfoDowncast;
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int32Type;
    use databend_common_pipeline_transforms::BlockMetaTransform;
    use databend_common_pipeline_transforms::TransformCompactBlock;

    use super::*;

    fn materialize(wrapped: Vec<DataBlock>) -> Result<Vec<DataBlock>> {
        let mut out = Vec::new();
        for mut blk in wrapped {
            let meta = BlockCompactMeta::downcast_from(blk.take_meta().unwrap()).unwrap();
            out.extend(TransformCompactBlock.transform(meta)?);
        }
        Ok(out)
    }

    fn distinct_keys(block: &DataBlock, col: usize) -> Vec<Scalar> {
        let mut keys = Vec::new();
        let entry = block.get_by_offset(col);
        for r in 0..block.num_rows() {
            let k = match entry {
                BlockEntry::Const(s, _, _) => s.clone(),
                BlockEntry::Column(c) => c.index(r).unwrap().to_owned(),
            };
            if !keys.contains(&k) {
                keys.push(k);
            }
        }
        keys
    }

    #[test]
    fn test_buckets_multi_prefix_and_coalesces_tiny_tail() -> Result<()> {
        let thresholds = BlockThresholds::new(100_000, 100 * 1024 * 1024, 16 * 1024 * 1024, 1000);
        let mut builder = ClusterPrefixCompactBuilder::new(thresholds, 0, 2);

        // 2 pure months (>= 64 rows each) + 5 tiny historical months (4 rows each), total > 1024.
        let mut keys = Vec::new();
        let mut vals = Vec::new();
        for i in 0..600 {
            keys.push(202604);
            vals.push(i);
            keys.push(202603);
            vals.push(i);
        }
        for m in 202501..202506 {
            for j in 0..4 {
                keys.push(m);
                vals.push(j);
            }
        }
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(keys),
            Int32Type::from_data(vals),
        ]);

        let mut emitted = builder.transform(block)?;
        emitted.extend(builder.on_finish(true)?);
        let blocks = materialize(emitted)?;

        // Expect 2 pure blocks (202603, 202604) + 1 coalesced tail block (20 rows).
        assert_eq!(blocks.len(), 3);
        let total_rows: usize = blocks.iter().map(DataBlock::num_rows).sum();
        assert_eq!(total_rows, 1220);

        let pure_blocks: Vec<&DataBlock> = blocks
            .iter()
            .filter(|b| distinct_keys(b, 0).len() == 1)
            .collect();
        assert_eq!(pure_blocks.len(), 2);
        assert_eq!(pure_blocks[0].num_rows(), 600);
        assert_eq!(pure_blocks[1].num_rows(), 600);
        Ok(())
    }

    #[test]
    fn test_tiny_batch_stays_single_block() -> Result<()> {
        let thresholds = BlockThresholds::new(100_000, 100 * 1024 * 1024, 16 * 1024 * 1024, 1000);
        let mut builder = ClusterPrefixCompactBuilder::new(thresholds, 0, 2);
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 2, 3, 1, 2, 3]),
            Int32Type::from_data(vec![10, 20, 30, 40, 50, 60]),
        ]);
        let mut emitted = builder.transform(block)?;
        emitted.extend(builder.on_finish(true)?);
        let blocks = materialize(emitted)?;
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].num_rows(), 6);
        Ok(())
    }

    #[test]
    fn test_high_cardinality_trips_bypass() -> Result<()> {
        let thresholds = BlockThresholds::new(100_000, 100 * 1024 * 1024, 16 * 1024 * 1024, 1000);
        let mut builder = ClusterPrefixCompactBuilder::new(thresholds, 0, 2);
        let keys: Vec<i32> = (0..2000).collect();
        let vals: Vec<i32> = (0..2000).collect();
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(keys),
            Int32Type::from_data(vals),
        ]);
        let mut emitted = builder.transform(block)?;
        assert!(builder.bypass_bucketing);
        emitted.extend(builder.on_finish(true)?);
        let blocks = materialize(emitted)?;
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].num_rows(), 2000);
        Ok(())
    }
}
