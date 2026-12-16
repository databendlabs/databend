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

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_catalog::plan::split_prefix;
use databend_common_catalog::plan::split_row_id;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_pipeline::basic::Exchange;

/// Partitions data blocks by block_id extracted from the `_row_id` column.
///
/// This ensures that rows belonging to the same physical block are routed
/// to the same downstream processor, reducing duplicate block reads
/// in the RowFetch stage of MERGE INTO.
///
/// When `split_row_id_offset` is set (post-`MutationSplit` interleaved ports),
/// matched rows (non-null split column) are routed strictly to even partitions
/// `2 * (block_id % m)` and unmatched rows (null split column) strictly to odd
/// partitions `2 * (block_id % m) + 1`, preserving `MutationSplit` port parity
/// while restoring per-block locality.
pub struct BlockIdPartitionExchange {
    row_id_col_offset: usize,
    split_row_id_offset: Option<usize>,
    /// Incrementing counter used by `partition()` to spread NULL row_ids
    /// (unmatched rows in MixedMatched) evenly across partitions.
    null_counter: AtomicU64,
}

impl BlockIdPartitionExchange {
    pub fn create(row_id_col_offset: usize) -> Self {
        Self {
            row_id_col_offset,
            split_row_id_offset: None,
            null_counter: AtomicU64::new(0),
        }
    }

    pub fn create_branched(row_id_col_offset: usize, split_row_id_offset: usize) -> Self {
        Self {
            row_id_col_offset,
            split_row_id_offset: Some(split_row_id_offset),
            null_counter: AtomicU64::new(0),
        }
    }

    #[inline(always)]
    fn partition_index(row_id: u64, n: usize) -> u16 {
        let (seg_id, block_id) = split_prefix(split_row_id(row_id).0);
        // `prefix = (seg_id << NUM_BLOCK_ID_BITS) | block_id`, so raw `prefix % n` drops `seg_id`
        // whenever `n` is a power of two <= 2^NUM_BLOCK_ID_BITS (routing every 1-block segment to
        // lane 0). Multiplying `seg_id` by a prime coprime to every `1 <= n <= u16::MAX` spreads
        // multi-segment blocks evenly across all lanes while preserving per-block locality.
        let mixed = seg_id.wrapping_mul(2_654_435_789).wrapping_add(block_id);
        (mixed % n as u64) as u16
    }

    fn fill_base_partitions(&self, data_block: &DataBlock, m: usize, out: &mut Vec<u16>) {
        let entry = &data_block.columns()[self.row_id_col_offset];
        match entry.data_type() {
            DataType::Number(NumberDataType::UInt64) => {
                let col = entry
                    .to_column()
                    .into_number()
                    .unwrap()
                    .into_u_int64()
                    .unwrap();
                for row_id in col.iter() {
                    out.push(Self::partition_index(*row_id, m));
                }
            }
            DataType::Nullable(inner)
                if matches!(inner.as_ref(), DataType::Number(NumberDataType::UInt64)) =>
            {
                let col = entry.to_column();
                let nullable = col.into_nullable().unwrap();
                let (column, validity) = nullable.destructure();
                let row_ids = column.into_number().unwrap().into_u_int64().unwrap();
                for (row_id, is_valid) in row_ids.iter().zip(validity.iter()) {
                    if is_valid {
                        out.push(Self::partition_index(*row_id, m));
                    } else {
                        let counter = self.null_counter.fetch_add(1, Ordering::Relaxed);
                        out.push((counter % m as u64) as u16);
                    }
                }
            }
            _ => unreachable!(
                "Row id column should be UInt64 or Nullable(UInt64) for block_id partition"
            ),
        }
    }
}

impl Exchange for BlockIdPartitionExchange {
    const NAME: &'static str = "BlockIdPartition";
    const SKIP_EMPTY_DATA_BLOCK: bool = true;
    const MAX_LANE_BUFFER_BYTES: usize = 8 * 1024 * 1024;
    const MAX_TOTAL_BUFFER_BYTES: usize = 16 * 1024 * 1024;

    fn partition(&self, data_block: DataBlock, n: usize) -> Result<Vec<DataBlock>> {
        let num_rows = data_block.num_rows();
        let mut indices: Vec<u16> = Vec::with_capacity(num_rows);

        if let Some(split_offset) = self.split_row_id_offset
            && n >= 2
            && n.is_multiple_of(2)
        {
            let m = n / 2;
            self.fill_base_partitions(&data_block, m, &mut indices);
            let split_entry = &data_block.columns()[split_offset];
            match split_entry.data_type() {
                DataType::Number(NumberDataType::UInt64) => {
                    for p in indices.iter_mut() {
                        *p *= 2;
                    }
                }
                DataType::Nullable(inner)
                    if matches!(inner.as_ref(), DataType::Number(NumberDataType::UInt64)) =>
                {
                    let col = split_entry.to_column();
                    let nullable = col.into_nullable().unwrap();
                    let (_, validity) = nullable.destructure();
                    for (p, is_valid) in indices.iter_mut().zip(validity.iter()) {
                        *p = *p * 2 + u16::from(!is_valid);
                    }
                }
                _ => unreachable!(
                    "Split row id column should be UInt64 or Nullable(UInt64) for branched block_id partition"
                ),
            }
        } else {
            self.fill_base_partitions(&data_block, n, &mut indices);
        }

        DataBlock::scatter(&data_block, &indices, n)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::compute_row_id_prefix;
    use databend_common_expression::FromData;
    use databend_common_expression::types::UInt64Type;

    use super::*;

    #[test]
    fn test_branched_block_id_partition_preserves_parity_and_locality() -> Result<()> {
        let b0 = compute_row_id_prefix(0, 0) << 31;
        let b1 = compute_row_id_prefix(0, 1) << 31;
        let b2 = compute_row_id_prefix(0, 2) << 31;
        // col 0 = src._row_id, col 1 = target._row_id (nullable: Some => matched, None => unmatched)
        let block = DataBlock::new_from_columns(vec![
            UInt64Type::from_data(vec![b0 | 1, b1 | 2, b2 | 3, b0 | 4, b1 | 5]),
            UInt64Type::from_opt_data(vec![Some(10), Some(20), None, None, Some(30)]),
        ]);
        let exchange = BlockIdPartitionExchange::create_branched(0, 1);
        let parts = exchange.partition(block, 4)?; // 2 even + 2 odd lanes
        assert_eq!(parts.len(), 4);
        // Matched rows (non-null col 1) only land on even lanes (0, 2): b0->0, b1->2, b1->2
        assert_eq!(parts[0].num_rows(), 1);
        assert_eq!(parts[2].num_rows(), 2);
        // Unmatched rows (null col 1) only land on odd lanes (1, 3): b2->(0*2+1)=1, b0->(0*2+1)=1
        assert_eq!(parts[1].num_rows(), 2);
        assert_eq!(parts[3].num_rows(), 0);
        Ok(())
    }

    #[test]
    fn test_multi_segment_single_block_spreads_across_power_of_two_lanes() -> Result<()> {
        // 16 distinct 1-block segments (`block_id == 0`) must distribute 1-to-1 across all 16
        // lanes rather than colliding onto lane 0 via `(seg_id << NUM_BLOCK_ID_BITS) % 16 == 0`.
        let row_ids: Vec<u64> = (0..16_u64)
            .map(|seg| (compute_row_id_prefix(seg, 0) << 31) | 1)
            .collect();
        let block = DataBlock::new_from_columns(vec![UInt64Type::from_data(row_ids)]);
        let exchange = BlockIdPartitionExchange::create(0);
        let parts = exchange.partition(block, 16)?;
        assert_eq!(parts.len(), 16);
        for (lane, part) in parts.iter().enumerate() {
            assert_eq!(part.num_rows(), 1, "lane {lane} should receive 1 segment");
        }
        Ok(())
    }
}
