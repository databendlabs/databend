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

use ahash::AHashMap;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::types::MutableBitmap;
use databend_common_pipeline_transforms::AccumulatingTransform;

use crate::operations::merge_into::mutator::BlockPatchTask;
use crate::operations::merge_into::mutator::InPlaceUpdateSpec;
use crate::operations::merge_into::mutator::multiple_source_rows_matched;
use crate::operations::merge_into::mutator::row_ids;
use crate::operations::merge_into::mutator::row_offsets;
use crate::operations::merge_into::mutator::split_runs;

/// How [`TransformBlockTaskPacker`] handles the rows that match one target row more than once.
#[derive(Debug, Default)]
pub(crate) enum PackDedupMode {
    /// Every row goes into the task: a conditional first clause may take some of the rows of
    /// a target row and not others.
    #[default]
    PassThrough,
    /// `UPDATE ... FROM` with `error_on_nondeterministic_update = 0`: each target row is reduced
    /// to one row as its rows arrive, see [`merge_any_per_column`].
    AnyPerColumn(Vec<usize>),
    /// The first clause is an unconditional UPDATE: it takes every row, and a second row of a
    /// target row fails with error 1135, as in `BlockPatch`.
    ErrorOnDuplicate,
    /// The first clause is an unconditional DELETE: it takes every row, and deleting a row twice
    /// is idempotent, so the first row of each target row is kept.
    DeduplicateFirst,
}

impl PackDedupMode {
    fn of(spec: &InPlaceUpdateSpec) -> Self {
        if let Some(any_columns) = &spec.any_columns {
            return Self::AnyPerColumn(any_columns.clone());
        }
        match spec.matched.first() {
            Some((None, Some(_))) => Self::ErrorOnDuplicate,
            Some((None, None)) => Self::DeduplicateFirst,
            _ => Self::PassThrough,
        }
    }
}

/// Packs payload blocks sorted by `_row_id`, at position 0, into one [`BlockPatchTask`] per
/// target block: the rows of a target block are consecutive, in one or more blocks.
///
/// Except with [`PackDedupMode::PassThrough`], a task holds at most one row per row of its
/// target block, however many source rows match one.
#[derive(Default)]
pub struct TransformBlockTaskPacker {
    mode: PackDedupMode,
    task: Option<BlockPatchTask>,
    /// With `AnyPerColumn`: the last target row of `task` seen so far, reduced to one row. The
    /// next run may hold more of its rows.
    pending: Option<DataBlock>,
    /// With `ErrorOnDuplicate` and `DeduplicateFirst`: the `_row_id` of the last row of `task`
    /// seen so far. The next run may hold more of its rows.
    last_row_id: Option<u64>,
}

impl TransformBlockTaskPacker {
    pub fn create(spec: &InPlaceUpdateSpec) -> Self {
        Self::new(PackDedupMode::of(spec))
    }

    pub(crate) fn new(mode: PackDedupMode) -> Self {
        Self {
            mode,
            task: None,
            pending: None,
            last_row_id: None,
        }
    }

    /// Adds `run`, rows of the target block of the current task, to the task.
    fn push_run(&mut self, run: DataBlock) -> Result<()> {
        let task = self.task.as_mut().unwrap();
        match &self.mode {
            PackDedupMode::PassThrough => task.runs.push(run),
            PackDedupMode::AnyPerColumn(any_columns) => {
                let run = match self.pending.take() {
                    Some(pending) => DataBlock::concat(&[pending, run])?,
                    None => run,
                };
                let merged = merge_any_per_column(&run, any_columns)?;
                let last = merged.num_rows() - 1;
                if last > 0 {
                    task.runs.push(merged.slice(0..last));
                }
                self.pending = Some(merged.slice(last..merged.num_rows()));
            }
            PackDedupMode::ErrorOnDuplicate => {
                for row_id in row_ids(&run, 0).iter() {
                    if self.last_row_id.replace(*row_id) == Some(*row_id) {
                        return Err(multiple_source_rows_matched());
                    }
                }
                task.runs.push(run);
            }
            PackDedupMode::DeduplicateFirst => {
                let row_ids = row_ids(&run, 0);
                // Allocated at the first duplicate row only.
                let mut keep: Option<MutableBitmap> = None;
                for (row, row_id) in row_ids.iter().enumerate() {
                    let duplicate = self.last_row_id.replace(*row_id) == Some(*row_id);
                    if duplicate && keep.is_none() {
                        let mut bitmap = MutableBitmap::with_capacity(row_ids.len());
                        bitmap.extend_constant(row, true);
                        keep = Some(bitmap);
                    }
                    if let Some(bitmap) = &mut keep {
                        bitmap.push(!duplicate);
                    }
                }
                let run = match keep {
                    None => run,
                    Some(bitmap) if bitmap.null_count() == bitmap.len() => return Ok(()),
                    Some(bitmap) => run.filter_with_bitmap(&bitmap.into())?,
                };
                task.runs.push(run);
            }
        }
        Ok(())
    }

    /// The current task, with its pending row.
    fn take_task(&mut self) -> Option<BlockPatchTask> {
        self.last_row_id = None;
        let mut task = self.task.take()?;
        task.runs.extend(self.pending.take());
        Some(task)
    }
}

impl AccumulatingTransform for TransformBlockTaskPacker {
    const NAME: &'static str = "BlockTaskPacker";

    fn transform(&mut self, data: DataBlock) -> Result<Vec<DataBlock>> {
        let mut tasks = Vec::new();
        for (prefix, run) in split_runs(&data) {
            if self.task.as_ref().is_none_or(|task| task.prefix != prefix) {
                tasks.extend(self.take_task().map(into_block));
                self.task = Some(BlockPatchTask {
                    prefix,
                    runs: vec![],
                });
            }
            self.push_run(run)?;
        }
        Ok(tasks)
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        Ok(match self.take_task() {
            Some(task) if output => vec![into_block(task)],
            _ => vec![],
        })
    }
}

fn into_block(task: BlockPatchTask) -> DataBlock {
    DataBlock::empty_with_meta(Box::new(task))
}

/// One row per target row of `block`: each column in `any_columns` takes the first non-NULL
/// value among the rows of that target row, or NULL if there is none; other columns take the
/// first row.
fn merge_any_per_column(block: &DataBlock, any_columns: &[usize]) -> Result<DataBlock> {
    let offsets = row_offsets(block, 0);
    let mut groups = AHashMap::<u32, usize>::with_capacity(offsets.len());
    let mut first_rows = Vec::new();
    let mut group_of_row = Vec::with_capacity(offsets.len());
    for (row, offset) in offsets.iter().enumerate() {
        let group = *groups.entry(*offset).or_insert_with(|| {
            first_rows.push(row as u32);
            first_rows.len() - 1
        });
        group_of_row.push(group);
    }

    let mut entries = block
        .columns()
        .iter()
        .map(|entry| entry.take(first_rows.as_slice()))
        .collect::<Result<Vec<_>>>()?;
    for column_index in any_columns {
        let column = block.get_by_offset(*column_index).to_column();
        let (_, Some(validity)) = column.validity() else {
            // No row is NULL, or every row is: the first row is the result.
            continue;
        };
        let mut rows = first_rows.clone();
        let mut found = vec![false; first_rows.len()];
        for (row, group) in group_of_row.iter().enumerate() {
            if !found[*group] && validity.get_bit(row) {
                found[*group] = true;
                rows[*group] = row as u32;
            }
        }
        entries[*column_index] = BlockEntry::from(column).take(rows.as_slice())?;
    }
    Ok(DataBlock::new(entries, first_rows.len()))
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::compute_row_id;
    use databend_common_exception::ErrorCode;
    use databend_common_expression::FromData;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NullableType;
    use databend_common_expression::types::UInt64Type;
    use itertools::Itertools;

    use super::*;

    fn rows(rows: &[(u64, u64)]) -> DataBlock {
        let row_ids = rows
            .iter()
            .map(|(prefix, offset)| compute_row_id(*prefix, *offset))
            .collect::<Vec<_>>();
        DataBlock::new_from_columns(vec![UInt64Type::from_data(row_ids)])
    }

    fn tasks(blocks: Vec<DataBlock>) -> Vec<(u64, Vec<usize>)> {
        blocks
            .into_iter()
            .map(|block| {
                let task = BlockPatchTask::try_from(block).unwrap();
                (
                    task.prefix,
                    task.runs.iter().map(|run| run.num_rows()).collect(),
                )
            })
            .collect()
    }

    #[test]
    fn test_packs_consecutive_prefixes_across_blocks() -> Result<()> {
        let mut packer = TransformBlockTaskPacker::default();
        assert!(packer.transform(rows(&[(1, 0), (1, 1)]))?.is_empty());
        // Prefix 1 goes on into the second block, then 2 starts and goes on into the third.
        let emitted = packer.transform(rows(&[(1, 2), (2, 0)]))?;
        assert_eq!(tasks(emitted), vec![(1, vec![2, 1])]);
        let emitted = packer.transform(rows(&[(2, 1), (3, 0), (3, 1)]))?;
        assert_eq!(tasks(emitted), vec![(2, vec![1, 1])]);
        assert!(packer.transform(rows(&[]))?.is_empty());
        assert_eq!(tasks(packer.on_finish(true)?), vec![(3, vec![2])]);
        assert!(packer.on_finish(true)?.is_empty());

        // A finished output takes no task.
        let mut packer = TransformBlockTaskPacker::default();
        packer.transform(rows(&[(4, 0)]))?;
        assert!(packer.on_finish(false)?.is_empty());
        Ok(())
    }

    /// A payload row: ((prefix, offset), x, y).
    type PayloadRow = ((u64, u64), Option<i32>, Option<i32>);

    /// Payload rows (_row_id, x, y) for `UPDATE ... FROM` with `any_columns` [1, 2].
    fn payload(rows: &[PayloadRow]) -> DataBlock {
        let row_ids = rows
            .iter()
            .map(|((prefix, offset), _, _)| compute_row_id(*prefix, *offset))
            .collect::<Vec<_>>();
        DataBlock::new_from_columns(vec![
            UInt64Type::from_data(row_ids),
            Int32Type::from_opt_data(rows.iter().map(|(_, x, _)| *x).collect()),
            Int32Type::from_opt_data(rows.iter().map(|(_, _, y)| *y).collect()),
        ])
    }

    /// A task row: (offset, x, y).
    type Row = (u64, Option<i32>, Option<i32>);

    /// The rows of each task: (offset, x, y).
    fn task_rows(blocks: Vec<DataBlock>) -> Vec<(u64, Vec<Row>)> {
        let values = |block: &DataBlock, index: usize| {
            let column = block.get_by_offset(index).to_column();
            NullableType::<Int32Type>::try_downcast_column(&column)
                .unwrap()
                .iter()
                .collect_vec()
        };
        blocks
            .into_iter()
            .map(|block| {
                let task = BlockPatchTask::try_from(block).unwrap();
                let block = DataBlock::concat(&task.runs).unwrap();
                let offsets = row_offsets(&block, 0).into_iter().map(u64::from);
                let rows = offsets
                    .zip(values(&block, 1))
                    .zip(values(&block, 2))
                    .map(|((offset, x), y)| (offset, x, y))
                    .collect();
                (task.prefix, rows)
            })
            .collect()
    }

    fn buffered_rows(packer: &TransformBlockTaskPacker) -> usize {
        let task = packer.task.as_ref().unwrap();
        let pending = packer
            .pending
            .as_ref()
            .map_or(0, |pending| pending.num_rows());
        task.runs.iter().map(|run| run.num_rows()).sum::<usize>() + pending
    }

    #[test]
    fn test_any_columns_across_runs() -> Result<()> {
        // 12 source rows match target row (7, 3), in 3 runs: x is first non-NULL in the
        // second run, y in the third.
        let hot = (7, 3);
        let mut packer = TransformBlockTaskPacker::new(PackDedupMode::AnyPerColumn(vec![1, 2]));
        assert!(
            packer
                .transform(payload(&[(hot, None, None); 4]))?
                .is_empty()
        );
        assert_eq!(buffered_rows(&packer), 1);
        let mut run = vec![(hot, None, None); 4];
        run[1].1 = Some(21);
        run[2].1 = Some(22);
        assert!(packer.transform(payload(&run))?.is_empty());
        assert_eq!(buffered_rows(&packer), 1);
        let mut run = vec![(hot, Some(23), None); 4];
        run[2].2 = Some(51);
        run[3].2 = Some(52);
        assert!(packer.transform(payload(&run))?.is_empty());
        assert_eq!(buffered_rows(&packer), 1);
        let tasks = task_rows(packer.on_finish(true)?);
        assert_eq!(tasks, vec![(7, vec![(3, Some(21), Some(51))])]);

        // Several target rows, one going on into the next block, then the next target block.
        let mut packer = TransformBlockTaskPacker::new(PackDedupMode::AnyPerColumn(vec![1, 2]));
        let first = packer.transform(payload(&[
            ((7, 0), None, Some(1)),
            ((7, 0), Some(2), Some(3)),
            ((7, 1), None, None),
        ]))?;
        assert!(first.is_empty());
        let second = packer.transform(payload(&[
            ((7, 1), Some(11), None),
            ((7, 1), Some(12), Some(13)),
            ((8, 0), Some(4), None),
            ((8, 0), None, Some(5)),
        ]))?;
        assert_eq!(task_rows(second), vec![(7, vec![
            (0, Some(2), Some(1)),
            (1, Some(11), Some(13))
        ])]);
        assert_eq!(task_rows(packer.on_finish(true)?), vec![(8, vec![(
            0,
            Some(4),
            Some(5)
        )])]);
        Ok(())
    }

    /// The target rows of each run of each task: (prefix, offsets per run).
    fn task_offsets(blocks: Vec<DataBlock>) -> Vec<(u64, Vec<Vec<u32>>)> {
        blocks
            .into_iter()
            .map(|block| {
                let task = BlockPatchTask::try_from(block).unwrap();
                let runs = task.runs.iter().map(|run| row_offsets(run, 0)).collect();
                (task.prefix, runs)
            })
            .collect()
    }

    fn is_multiple_source_rows_matched(result: Result<Vec<DataBlock>>) -> bool {
        result.is_err_and(|error| error.code() == ErrorCode::MULTIPLE_SOURCE_ROWS_MATCHED)
    }

    #[test]
    fn test_error_on_duplicate() -> Result<()> {
        // Distinct target rows pass whole, across blocks and target blocks.
        let mut packer = TransformBlockTaskPacker::new(PackDedupMode::ErrorOnDuplicate);
        assert!(packer.transform(rows(&[(7, 1), (7, 3)]))?.is_empty());
        let emitted = packer.transform(rows(&[(7, 4), (8, 3)]))?;
        assert_eq!(tasks(emitted), vec![(7, vec![2, 1])]);
        assert_eq!(tasks(packer.on_finish(true)?), vec![(8, vec![1])]);

        // A second row of a target row fails at once, in the same block or the next one.
        let mut packer = TransformBlockTaskPacker::new(PackDedupMode::ErrorOnDuplicate);
        let result = packer.transform(rows(&[(7, 2), (7, 3), (7, 3)]));
        assert!(is_multiple_source_rows_matched(result));
        let mut packer = TransformBlockTaskPacker::new(PackDedupMode::ErrorOnDuplicate);
        assert!(packer.transform(rows(&[(7, 2), (7, 3)]))?.is_empty());
        let result = packer.transform(rows(&[(7, 3), (7, 4)]));
        assert!(is_multiple_source_rows_matched(result));

        // A finished output forgets the last target row.
        let mut packer = TransformBlockTaskPacker::new(PackDedupMode::ErrorOnDuplicate);
        assert!(packer.transform(rows(&[(7, 3)]))?.is_empty());
        assert!(packer.on_finish(false)?.is_empty());
        assert!(packer.transform(rows(&[(7, 3)]))?.is_empty());
        Ok(())
    }

    #[test]
    fn test_deduplicate_first() -> Result<()> {
        // 12 source rows match target row (7, 3), in 3 runs: the task holds one row.
        let hot = (7, 3);
        let mut packer = TransformBlockTaskPacker::new(PackDedupMode::DeduplicateFirst);
        for _ in 0..3 {
            assert!(packer.transform(rows(&[hot; 4]))?.is_empty());
            assert_eq!(buffered_rows(&packer), 1);
        }
        assert_eq!(task_offsets(packer.on_finish(true)?), vec![(7, vec![
            vec![3]
        ])]);

        // Several target rows, one going on into the next block, then the next target block.
        let mut packer = TransformBlockTaskPacker::new(PackDedupMode::DeduplicateFirst);
        assert!(
            packer
                .transform(rows(&[(7, 0), (7, 0), (7, 1)]))?
                .is_empty()
        );
        let emitted = packer.transform(rows(&[(7, 1), (7, 2), (7, 2), (8, 0), (8, 0)]))?;
        assert_eq!(task_offsets(emitted), vec![(7, vec![vec![0, 1], vec![2]])]);
        assert_eq!(task_offsets(packer.on_finish(true)?), vec![(8, vec![
            vec![0]
        ])]);
        Ok(())
    }
}
