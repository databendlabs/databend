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

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::LimitType;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::SortCompare;
use databend_common_expression::visitor::ValueVisitor;
use databend_common_pipeline_transforms::AccumulatingTransform;

use super::KeyColumn;
use super::PartitionTopN;
use super::group_order;
use crate::physical_plans::WindowPartitionTopNFunc;

/// The kept rows are compacted again once they reach this many rows and grow by half
/// since the last compaction.
const MIN_COMPACT_ROWS: usize = 256 * 1024;

/// The kept rows of a stream are bounded by this many bytes: past it, after a
/// compaction, they are given out and the stream keeps pruning what comes after.
const MAX_KEPT_BYTES: usize = 16 * 1024 * 1024;

/// Pruning stops when this many input rows have kept more than
/// [`BYPASS_KEEP_PERCENT`] of them: the partitions are too many for one stream to
/// see more than `top` rows of each.
const PROBE_ROWS: usize = 1024 * 1024;
const BYPASS_KEEP_PERCENT: usize = 80;

/// Keeps, of the rows one input stream sees, only those that rank within `top` of their
/// partition among them, for a window filtered by `row_number`, `rank` or `dense_rank`.
///
/// A row ranked beyond `top` among some rows of its partition is ranked beyond `top`
/// among all of them, so dropping it does not change the result. Each block is ranked
/// on its own as it arrives, by grouping its rows by partition with a hash table and
/// finding the first `top` of each, see `group_order`, or else by sorting only its key
/// columns, and only its kept rows are copied. The kept rows are ranked together again as they grow, so a
/// stream holds about `top` rows per partition it has seen, and at most
/// [`MAX_KEPT_BYTES`]: past it the kept rows go on. When few rows are dropped,
/// as with many more partitions than rows per stream, the rows pass through as they
/// are.
pub struct TransformWindowTopNCompact {
    sort_desc: Vec<SortColumnDescription>,
    /// The sort key columns, in the order of `sort_desc`.
    key_columns: Vec<usize>,
    num_partition_keys: usize,
    top: usize,
    func: WindowPartitionTopNFunc,

    kept: Vec<DataBlock>,
    kept_rows: usize,
    kept_bytes: usize,
    compacted_rows: usize,
    input_rows: usize,
    /// The kept rows given out before the input ended.
    given_rows: usize,
    bypass: bool,
}

impl TransformWindowTopNCompact {
    pub fn new(
        sort_desc: Vec<SortColumnDescription>,
        num_partition_keys: usize,
        top: usize,
        func: WindowPartitionTopNFunc,
    ) -> Self {
        let key_columns = sort_desc.iter().map(|desc| desc.offset).collect();
        Self {
            sort_desc,
            key_columns,
            num_partition_keys,
            top,
            func,
            kept: Vec::new(),
            kept_rows: 0,
            kept_bytes: 0,
            compacted_rows: 0,
            input_rows: 0,
            given_rows: 0,
            bypass: false,
        }
    }

    /// The rows of `block` within `top` of their partition among its rows, in order.
    fn prune(&self, block: DataBlock) -> Result<DataBlock> {
        let rows = block.num_rows();
        if rows <= self.top {
            return Ok(block);
        }
        if let Some(kept) = self.hash_top(&block) {
            if kept.len() == rows {
                return Ok(block);
            }
            return block.take(kept.as_slice());
        }
        let keys = DataBlock::new(
            self.key_columns
                .iter()
                .map(|&c| block.get_by_offset(c).clone())
                .collect(),
            rows,
        );
        let key_desc = self
            .sort_desc
            .iter()
            .enumerate()
            .map(|(position, desc)| SortColumnDescription {
                offset: position,
                ..desc.clone()
            })
            .collect::<Vec<_>>();
        let mut sort = SortCompare::new(key_desc, rows, LimitType::None);
        for position in 0..self.key_columns.len() {
            sort.visit_value(keys.get_by_offset(position).value())?;
            sort.increment_column_index();
        }
        let permutation = sort.take_permutation();
        let sorted_keys = keys.take(permutation.as_slice())?;

        let positions = (0..self.key_columns.len()).collect::<Vec<_>>();
        let mut top_n = PartitionTopN::new(
            positions[..self.num_partition_keys].to_vec(),
            positions[self.num_partition_keys..].to_vec(),
            self.top,
            self.func,
        );
        let kept = match top_n.keep_rows(&sorted_keys) {
            Some(keep) => permutation
                .iter()
                .zip(keep.iter())
                .filter_map(|(&row, kept)| kept.then_some(row))
                .collect::<Vec<_>>(),
            None => permutation,
        };
        block.take(kept.as_slice())
    }

    /// The rows of `block` within `top` of their partition among its rows, found by
    /// grouping them by partition, when the key columns have typed views.
    fn hash_top(&self, block: &DataBlock) -> Option<Vec<u32>> {
        let mut columns = self
            .sort_desc
            .iter()
            .map(|desc| KeyColumn::create(block.get_by_offset(desc.offset)))
            .collect::<Option<Vec<_>>>()?;
        let order_by = columns
            .split_off(self.num_partition_keys)
            .into_iter()
            .zip(self.sort_desc[self.num_partition_keys..].iter().cloned())
            .collect::<Vec<_>>();
        let grouped = group_order(
            block.num_rows(),
            &columns,
            &order_by,
            Some(self.func),
            Some(self.top),
        );
        let mut kept = grouped.order;
        // In the order of the block, which reads its columns in order.
        kept.sort_unstable();
        Some(kept)
    }

    fn compact(&mut self) -> Result<()> {
        let kept = std::mem::take(&mut self.kept);
        let block = DataBlock::concat(&kept)?;
        drop(kept);
        let block = self.prune(block)?;
        self.kept_rows = block.num_rows();
        self.kept_bytes = block.memory_size();
        self.compacted_rows = self.kept_rows;
        self.kept.push(block);
        Ok(())
    }
}

impl AccumulatingTransform for TransformWindowTopNCompact {
    const NAME: &'static str = "TransformWindowTopNCompact";

    fn transform(&mut self, block: DataBlock) -> Result<Vec<DataBlock>> {
        if block.is_empty() {
            return Ok(vec![]);
        }
        if self.bypass {
            return Ok(vec![block]);
        }
        self.input_rows += block.num_rows();
        let block = self.prune(block)?;
        self.kept_rows += block.num_rows();
        self.kept_bytes += block.memory_size();
        self.kept.push(block);

        if (self.kept_rows >= MIN_COMPACT_ROWS && self.kept_rows >= self.compacted_rows * 3 / 2)
            || self.kept_bytes >= MAX_KEPT_BYTES
        {
            self.compact()?;
            if self.kept_bytes >= MAX_KEPT_BYTES / 2 {
                // Too many partitions to hold `top` rows of each here: give the kept
                // rows out, where they can spill, and keep pruning.
                self.given_rows += self.kept_rows;
                self.kept_rows = 0;
                self.kept_bytes = 0;
                self.compacted_rows = 0;
                return Ok(std::mem::take(&mut self.kept));
            }
        }
        if self.input_rows >= PROBE_ROWS
            && (self.given_rows + self.kept_rows) * 100 > self.input_rows * BYPASS_KEEP_PERCENT
        {
            // Pruning keeps most rows: give them out and let the rest pass.
            self.bypass = true;
            self.kept_rows = 0;
            self.kept_bytes = 0;
            return Ok(std::mem::take(&mut self.kept));
        }
        Ok(vec![])
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if !output {
            return Ok(vec![]);
        }
        // The kept blocks were ranked one at a time: rank them together once more.
        if !self.bypass && self.kept.len() > 1 {
            self.compact()?;
        }
        Ok(std::mem::take(&mut self.kept))
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int32Type;

    use super::*;

    fn ints(blocks: &[DataBlock], offset: usize) -> Vec<i32> {
        blocks
            .iter()
            .flat_map(|block| {
                (0..block.num_rows()).map(move |i| {
                    *block
                        .get_by_offset(offset)
                        .index(i)
                        .unwrap()
                        .as_number()
                        .unwrap()
                        .as_int32()
                        .unwrap()
                })
            })
            .collect()
    }

    fn desc() -> Vec<SortColumnDescription> {
        vec![
            SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            },
            SortColumnDescription {
                offset: 1,
                asc: false,
                nulls_first: false,
            },
        ]
    }

    /// Of many blocks of few partitions, a stream keeps exactly the top rows of each.
    #[test]
    fn test_keeps_top_rows_of_each_partition() -> Result<()> {
        let mut compact =
            TransformWindowTopNCompact::new(desc(), 1, 2, WindowPartitionTopNFunc::RowNumber);
        let mut out = Vec::new();
        for b in 0..40 {
            let block = DataBlock::new_from_columns(vec![
                Int32Type::from_data((0..10000).map(|i| i % 10).collect::<Vec<_>>()),
                Int32Type::from_data((0..10000).map(|i| b * 10000 + i).collect::<Vec<_>>()),
            ]);
            out.extend(compact.transform(block)?);
        }
        assert!(out.is_empty());
        out.extend(compact.on_finish(true)?);
        let mut kept = ints(&out, 0)
            .into_iter()
            .zip(ints(&out, 1))
            .collect::<Vec<_>>();
        kept.sort();
        // Each partition `p` keeps its two largest orders: 399990 + p and 399980 + p.
        let expected = (0..10)
            .flat_map(|p| [(p, 399980 + p), (p, 399990 + p)])
            .collect::<Vec<_>>();
        assert_eq!(kept, expected);
        Ok(())
    }

    /// Ties in rank keep all their rows.
    #[test]
    fn test_rank_keeps_ties() -> Result<()> {
        let mut compact =
            TransformWindowTopNCompact::new(desc(), 1, 1, WindowPartitionTopNFunc::Rank);
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 1, 1, 2, 2]),
            Int32Type::from_data(vec![5, 9, 9, 3, 1]),
        ]);
        assert!(compact.transform(block)?.is_empty());
        let out = compact.on_finish(true)?;
        let mut kept = ints(&out, 0)
            .into_iter()
            .zip(ints(&out, 1))
            .collect::<Vec<_>>();
        kept.sort();
        assert_eq!(kept, vec![(1, 9), (1, 9), (2, 3)]);
        Ok(())
    }

    /// When pruning keeps most rows, the rows pass through.
    #[test]
    fn test_bypass_when_few_rows_drop() -> Result<()> {
        let mut compact =
            TransformWindowTopNCompact::new(desc(), 1, 1, WindowPartitionTopNFunc::RowNumber);
        let mut rows = 0;
        let mut passed = 0;
        for b in 0..40 {
            let block = DataBlock::new_from_columns(vec![
                Int32Type::from_data((0..65536).map(|i| b * 65536 + i).collect::<Vec<_>>()),
                Int32Type::from_data((0..65536).collect::<Vec<_>>()),
            ]);
            rows += block.num_rows();
            passed += compact
                .transform(block)?
                .iter()
                .map(DataBlock::num_rows)
                .sum::<usize>();
        }
        passed += compact
            .on_finish(true)?
            .iter()
            .map(DataBlock::num_rows)
            .sum::<usize>();
        assert!(compact.bypass);
        assert_eq!(passed, rows);
        Ok(())
    }
}
