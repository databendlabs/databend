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

//! The key merge of the ordered inputs and the cut of its lineage into output blocks.

use std::ops::Range;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockIndex;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::UInt32Type;
use databend_common_pipeline_transforms::sorts::core::LoserTreeMerger;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::Rows;
use databend_common_pipeline_transforms::sorts::core::RowsTypeVisitor;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::SortedStream;
use databend_common_pipeline_transforms::sorts::core::select_row_type;

/// Rows of one lineage block the key merge emits.
const LINEAGE_BATCH_ROWS: usize = 65536;

/// The output blocks of a task: the source `(run, row)` of every output row in output order,
/// the lineage range of every output block, and the rows every output takes of every run.
pub(super) struct LineagePlan {
    pub(super) lineage: Vec<BlockIndex>,
    pub(super) ranges: Vec<Range<usize>>,
    /// See [`output_bounds`].
    pub(super) bounds: Vec<Vec<u32>>,
}

/// Merges the cluster keys of the ordered `runs` into the lineage and cuts it into output
/// blocks. `row_bytes` estimates the bytes of a row of each run.
pub(super) fn plan_lineage(
    keys: SortKeyDescription,
    enable_fixed_rows: bool,
    runs: &[DataBlock],
    row_bytes: &[f64],
    thresholds: &BlockThresholds,
) -> Result<LineagePlan> {
    if u32::try_from(runs.len()).is_err() {
        return Err(ErrorCode::Internal("too many recluster runs"));
    }
    let mut merge = LineageMerge { keys, runs };
    let lineage = select_row_type(&mut merge, enable_fixed_rows)?;
    let ranges = plan_output_ranges(&lineage, row_bytes, thresholds);
    let bounds = output_bounds(&lineage, &ranges, runs.len());
    Ok(LineagePlan {
        lineage,
        ranges,
        bounds,
    })
}

/// One ordered run handed to the key merge once: the positions of its rows and their keys.
struct RunStream {
    run: Option<(DataBlock, Column)>,
}

impl SortedStream for RunStream {
    fn next(&mut self) -> Result<(Option<(DataBlock, Column)>, bool)> {
        Ok((self.run.take(), false))
    }
}

/// Merges the keys of the runs into the `(run, row)` of every output row, in output order.
struct LineageMerge<'a> {
    keys: SortKeyDescription,
    runs: &'a [DataBlock],
}

impl RowsTypeVisitor for LineageMerge<'_> {
    type Result = Result<Vec<BlockIndex>>;

    fn sort_key_desc(&self) -> SortKeyDescription {
        self.keys.clone()
    }

    fn visit_type<R>(&mut self) -> Self::Result
    where
        R: Rows + 'static,
        R::Converter: Send + 'static,
    {
        let converter = R::Converter::new(self.keys.clone())?;
        let total_rows = self.runs.iter().map(DataBlock::num_rows).sum::<usize>();
        let mut streams = Vec::with_capacity(self.runs.len().max(2));
        for (run, block) in self.runs.iter().enumerate() {
            let rows = converter.convert(block)?;
            if rows.len() != block.num_rows() {
                return Err(ErrorCode::Internal("recluster run key count mismatch"));
            }
            // The read emits slices of ordered blocks; a run out of order would be merged
            // into the wrong place silently, so check it at one comparison per row.
            for row in 1..rows.len() {
                if rows.row(row - 1) > rows.row(row) {
                    return Err(ErrorCode::Internal("recluster input run is not ordered"));
                }
            }
            let num_rows = u32::try_from(block.num_rows())
                .map_err(|_| ErrorCode::Internal("recluster run exceeds u32 rows"))?;
            let positions = DataBlock::new_from_columns(vec![
                UInt32Type::from_data(vec![run as u32; block.num_rows()]),
                UInt32Type::from_data((0..num_rows).collect::<Vec<_>>()),
            ]);
            streams.push(RunStream {
                run: Some((positions, rows.to_column())),
            });
        }
        // A merger needs two streams; an empty one pads a single run.
        while streams.len() < 2 {
            streams.push(RunStream { run: None });
        }

        let mut merger = LoserTreeMerger::<R, RunStream>::new(streams, LINEAGE_BATCH_ROWS, None);
        let mut lineage = Vec::with_capacity(total_rows);
        while let Some(block) = merger.next_block()? {
            let runs = block.get_by_offset(0).to_column();
            let rows = block.get_by_offset(1).to_column();
            let (
                Column::Number(NumberColumn::UInt32(runs)),
                Column::Number(NumberColumn::UInt32(rows)),
            ) = (runs, rows)
            else {
                return Err(ErrorCode::Internal("invalid recluster lineage columns"));
            };
            lineage.extend(runs.iter().copied().zip(rows.iter().copied()));
        }
        if !merger.is_finished() || lineage.len() != total_rows {
            return Err(ErrorCode::Internal(format!(
                "recluster lineage covers {} of {} rows",
                lineage.len(),
                total_rows
            )));
        }
        Ok(lineage)
    }
}

/// Cut the lineage into output blocks of about even size.
///
/// The block count follows the compact rule for the task's rows and estimated bytes. The
/// dimension that sets the count is split evenly; the other one only caps a block at the
/// size the thresholds judge too large, so rows of uneven width do not cut blocks short.
/// Bytes are estimated per source row from the average row of its run, since only the keys
/// are merged. A small tail joins the block before it.
fn plan_output_ranges(
    lineage: &[BlockIndex],
    row_bytes: &[f64],
    thresholds: &BlockThresholds,
) -> Vec<Range<usize>> {
    let total_rows = lineage.len();
    if total_rows == 0 {
        return vec![];
    }
    let total_bytes = lineage
        .iter()
        .map(|(run, _)| row_bytes[*run as usize])
        .sum::<f64>();
    let outputs = thresholds
        .calc_compact_block_num(total_rows, total_bytes as usize)
        .clamp(1, total_rows);
    let rows_share = total_rows.div_ceil(outputs);
    let bytes_share = total_bytes / outputs as f64;
    let rows_cap = thresholds.min_rows_per_block.saturating_mul(2).max(1);
    let bytes_cap = thresholds.max_bytes_per_block.max(1) as f64;
    let (rows_limit, bytes_limit) = if rows_share as f64 / rows_cap as f64 > bytes_share / bytes_cap
    {
        (rows_share, bytes_cap)
    } else {
        (rows_cap, bytes_share)
    };

    let mut ranges = Vec::with_capacity(outputs + 1);
    let mut start = 0;
    let mut bytes = 0.0;
    for (index, (run, _)) in lineage.iter().enumerate() {
        bytes += row_bytes[*run as usize];
        if index + 1 - start >= rows_limit || bytes >= bytes_limit {
            ranges.push(start..index + 1);
            start = index + 1;
            bytes = 0.0;
        }
    }
    if start < total_rows {
        let small = (total_rows - start) * 2 < rows_limit && bytes * 2.0 < bytes_limit;
        match ranges.last_mut() {
            Some(last) if small => last.end = total_rows,
            _ => ranges.push(start..total_rows),
        }
    }
    ranges
}

/// The first row of every run in every output: `bounds[run][j]` for output `j`, and
/// `bounds[run][outputs]` the rows of the run. Rows of a run stay in order across the outputs,
/// so output `j` takes rows `bounds[run][j]..bounds[run][j + 1]` of the run.
fn output_bounds(lineage: &[BlockIndex], ranges: &[Range<usize>], runs: usize) -> Vec<Vec<u32>> {
    let mut rows = vec![0u32; runs];
    let mut bounds = vec![Vec::with_capacity(ranges.len() + 1); runs];
    for range in ranges {
        for (run, bound) in bounds.iter_mut().enumerate() {
            bound.push(rows[run]);
        }
        for (run, _) in &lineage[range.clone()] {
            rows[*run as usize] += 1;
        }
    }
    for (run, bound) in bounds.iter_mut().enumerate() {
        bound.push(rows[run]);
    }
    bounds
}

#[cfg(test)]
mod tests {
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchemaRef;
    use databend_common_expression::DataSchemaRefExt;
    use databend_common_expression::SortColumnDescription;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;

    use super::*;

    fn schema() -> DataSchemaRef {
        DataSchemaRefExt::create(vec![
            DataField::new("k", DataType::Number(NumberDataType::Int32)),
            DataField::new("p", DataType::String),
        ])
    }

    fn keys(enable_fixed_rows: bool) -> SortKeyDescription {
        let desc = vec![SortColumnDescription {
            offset: 0,
            asc: true,
            nulls_first: false,
        }];
        SortKeyDescription::new(desc.into(), schema(), enable_fixed_rows).unwrap()
    }

    fn run(keys: &[i32], payloads: &[&str]) -> DataBlock {
        DataBlock::new_from_columns(vec![
            Int32Type::from_data(keys.to_vec()),
            StringType::from_data(payloads.to_vec()),
        ])
    }

    fn merge(runs: &[DataBlock], enable_fixed_rows: bool) -> Result<Vec<BlockIndex>> {
        let mut merge = LineageMerge {
            keys: keys(enable_fixed_rows),
            runs,
        };
        select_row_type(&mut merge, enable_fixed_rows)
    }

    #[test]
    fn test_lineage_merge_interleaved_runs() -> Result<()> {
        for enable_fixed_rows in [false, true] {
            let runs = vec![
                run(&[1, 3, 5], &["a", "c1", "e"]),
                run(&[2, 3, 6], &["b", "c2", "f"]),
                run(&[4], &["d"]),
            ];
            let lineage = merge(&runs, enable_fixed_rows)?;
            assert_eq!(lineage.len(), 7);
            let block = DataBlock::take_blocks(&runs, &lineage);
            assert_eq!(
                block.get_by_offset(0).to_column(),
                Int32Type::from_data(vec![1, 2, 3, 3, 4, 5, 6])
            );
            let mut sources = lineage.clone();
            sources.sort_unstable();
            sources.dedup();
            assert_eq!(sources.len(), 7);
        }
        Ok(())
    }

    #[test]
    fn test_lineage_merge_single_run_and_unordered_run() -> Result<()> {
        let lineage = merge(&[run(&[1, 2], &["a", "b"])], false)?;
        assert_eq!(lineage, vec![(0, 0), (0, 1)]);

        let error = merge(&[run(&[2, 1], &["b", "a"]), run(&[3], &["c"])], false).unwrap_err();
        assert!(error.message().contains("not ordered"));
        Ok(())
    }

    #[test]
    fn test_plan_output_ranges_even_and_tail() {
        // bytes_per_block = 1000, min_bytes = 800, max_rows = 100, min_rows = 80.
        let thresholds = BlockThresholds::new(100, 1000, 1000, 10);
        let lineage = (0..1000).map(|row| (0, row)).collect::<Vec<_>>();
        let ranges = plan_output_ranges(&lineage, &[10.0], &thresholds);
        assert_eq!(ranges.len(), 10);
        assert!(ranges.iter().all(|range| range.len() == 100));
        assert_eq!(ranges.last().unwrap().end, 1000);

        // Wide rows close blocks by bytes; the one-row tail joins the last block.
        let thresholds = BlockThresholds::new(1000, 1000, 1000, 10);
        let mut lineage = (0..20).map(|row| (0, row)).collect::<Vec<_>>();
        lineage.extend((0..5).map(|row| (1, row)));
        let ranges = plan_output_ranges(&lineage, &[100.0, 1.0], &thresholds);
        assert_eq!(ranges, vec![0..11, 11..25]);

        // Bytes set the count, so a run of narrow rows does not close a block by rows.
        let mut lineage = (0..100).map(|row| (0, row)).collect::<Vec<_>>();
        lineage.extend((0..20).map(|row| (1, row)));
        let ranges = plan_output_ranges(&lineage, &[1.0, 100.0], &thresholds);
        assert_eq!(ranges, vec![0..110, 110..120]);

        assert!(plan_output_ranges(&[], &[], &thresholds).is_empty());

        // A task below the thresholds stays one block.
        let lineage = (0..10).map(|row| (0, row)).collect::<Vec<_>>();
        let ranges = plan_output_ranges(&lineage, &[1.0], &thresholds);
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0], 0..10);
    }

    #[test]
    fn test_plan_lineage_bounds() -> Result<()> {
        let thresholds = BlockThresholds::new(2, 1, 1, 10);
        let runs = vec![
            run(&[1, 4, 7, 10], &["a", "d", "g", "j"]),
            run(&[2, 5, 8], &["b", "e", "h"]),
            run(&[3, 6, 9], &["c", "f", "i"]),
        ];
        let plan = plan_lineage(keys(false), false, &runs, &[1.0, 1.0, 1.0], &thresholds)?;
        assert!(plan.ranges.len() > 1);
        assert_eq!(plan.ranges.last().unwrap().end, 10);
        for (run, bounds) in plan.bounds.iter().enumerate() {
            assert_eq!(bounds.len(), plan.ranges.len() + 1);
            assert_eq!(bounds[0], 0);
            assert_eq!(*bounds.last().unwrap() as usize, runs[run].num_rows());
            assert!(bounds.windows(2).all(|pair| pair[0] <= pair[1]));
        }
        // Output `j` takes rows `bounds[run][j]..bounds[run][j + 1]` of every run, in order.
        for (j, range) in plan.ranges.iter().enumerate() {
            let mut next = plan
                .bounds
                .iter()
                .map(|bounds| bounds[j])
                .collect::<Vec<_>>();
            for (run, row) in &plan.lineage[range.clone()] {
                assert_eq!(*row, next[*run as usize]);
                next[*run as usize] += 1;
            }
            for (run, bounds) in plan.bounds.iter().enumerate() {
                assert_eq!(next[run], bounds[j + 1]);
            }
        }
        Ok(())
    }
}
