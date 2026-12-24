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

//! Input layout, key-only merge into row lineage, and output block range planning.

use std::ops::Range;

use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Partitions;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockIndex;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::UInt32Type;
use databend_common_pipeline_transforms::sorts::core::LoserTreeMerger;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::Rows;
use databend_common_pipeline_transforms::sorts::core::RowsTypeVisitor;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::SortedStream;
use databend_common_pipeline_transforms::sorts::core::select_row_type;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::io::BlockReader;
use databend_storages_common_table_meta::meta::Compression;

const LINEAGE_BATCH_ROWS: usize = 65536;

/// Error marker for runtime lineage-gather assumptions that should fall back to range shuffle.
pub const RECLUSTER_LINEAGE_FALLBACK: &str = "RECLUSTER_LINEAGE_FALLBACK";

/// One Parquet leaf chunk in an input block.
pub(super) struct LeafChunk {
    pub(super) column_id: ColumnId,
    pub(super) file: usize,
    pub(super) offset: u64,
    pub(super) len: u64,
    pub(super) compression: Compression,
    pub(super) repeated: bool,
}

/// One ordered input block (run) of the task.
pub(super) struct RunInput {
    pub(super) part: PartInfoPtr,
    /// Original index in the task's `Partitions` (including any zero-row parts).
    pub(super) part_idx: u32,
    pub(super) files: Vec<String>,
    pub(super) rows: usize,
    pub(super) fields: Vec<Vec<LeafChunk>>,
    pub(super) bytes: usize,
}

/// Input runs with rows and the fields needed to compute cluster keys.
pub(super) struct TaskInput {
    pub(super) runs: Vec<RunInput>,
    pub(super) key_fields: Vec<usize>,
}

impl TaskInput {
    pub(super) fn try_create_from_parts(
        parts: &Partitions,
        total_bytes: usize,
        total_compressed: usize,
        reader: &BlockReader,
        num_fields: usize,
        key_fields: Vec<usize>,
    ) -> Result<Self> {
        let leaves: Vec<_> = (0..num_fields).map(|f| reader.field_leaves(f)).collect();
        let expansion = match total_compressed {
            0 => 1.0,
            c => total_bytes as f64 / c as f64,
        };
        if u32::try_from(parts.len()).is_err() {
            return Err(ErrorCode::Internal(
                "recluster task too large for a lineage",
            ));
        }
        let mut runs = Vec::with_capacity(parts.len());
        for (part_idx, part_ptr) in parts.partitions.iter().enumerate() {
            let part = FuseBlockPartInfo::from_part(part_ptr)?;
            if part.nums_rows == 0 {
                continue;
            }
            let files = part.data_files();
            let mut fields = Vec::with_capacity(num_fields);
            let mut stored = 0u64;
            for field_leaves in &leaves {
                let mut chunks = Vec::with_capacity(field_leaves.len());
                for &(column_id, repeated) in field_leaves {
                    let Some((file, meta)) = files
                        .iter()
                        .enumerate()
                        .find_map(|(i, f)| Some((i, f.col_metas.get(&column_id)?)))
                    else {
                        continue;
                    };
                    let (offset, len) = meta.offset_length();
                    stored += len;
                    chunks.push(LeafChunk {
                        column_id,
                        file,
                        offset,
                        len,
                        compression: files[file].compression,
                        repeated,
                    });
                }
                if !chunks.is_empty() && chunks.len() != field_leaves.len() {
                    return Err(ErrorCode::Internal(format!(
                        "{RECLUSTER_LINEAGE_FALLBACK}: recluster input block {} stores {} of {} leaves of a field",
                        part.location,
                        chunks.len(),
                        field_leaves.len()
                    )));
                }
                fields.push(chunks);
            }
            runs.push(RunInput {
                part: part_ptr.clone(),
                part_idx: part_idx as u32,
                files: files.iter().map(|f| f.location.to_string()).collect(),
                rows: part.nums_rows,
                fields,
                bytes: (stored as f64 * expansion) as usize,
            });
        }
        if u32::try_from(runs.len()).is_err() || runs.iter().any(|r| u32::try_from(r.rows).is_err())
        {
            return Err(ErrorCode::Internal(
                "recluster task too large for a lineage",
            ));
        }
        Ok(Self { runs, key_fields })
    }
}

/// Sparse non-decreasing per-output row bounds (`0..=outputs`) for a single input run.
///
/// Stores `(output, end_row)` only for outputs where the run contributes at least one row
/// (`end_row` strictly increases). Total entries across all runs are at most `lineage.len()`,
/// avoiding an `O(runs * outputs)` dense matrix allocation when small blocks produce many outputs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RunBounds {
    outputs: u32,
    spans: Vec<(u32, u32)>,
}

impl RunBounds {
    #[cfg(test)]
    pub(super) fn from_dense(dense: &[u32]) -> Self {
        let outputs = dense.len().saturating_sub(1) as u32;
        let mut spans = Vec::new();
        for (o, w) in dense.windows(2).enumerate() {
            if w[1] > w[0] {
                spans.push((o as u32, w[1]));
            }
        }
        Self { outputs, spans }
    }

    /// Value of `bounds[index]` (`0 <= index <= outputs`), one past the last row taken before `index`.
    #[inline]
    pub(super) fn at(&self, index: usize) -> u32 {
        let pos = self
            .spans
            .partition_point(|&(out, _)| (out as usize) < index);
        if pos == 0 { 0 } else { self.spans[pos - 1].1 }
    }

    /// `(bounds[output], bounds[output + 1])` for `output < outputs`.
    #[inline]
    pub(super) fn range(&self, output: usize) -> (usize, usize) {
        let pos = self
            .spans
            .partition_point(|&(out, _)| (out as usize) < output);
        let start = if pos == 0 {
            0
        } else {
            self.spans[pos - 1].1 as usize
        };
        let end = match self.spans.get(pos) {
            Some(&(out, end)) if out as usize == output => end as usize,
            _ => start,
        };
        (start, end)
    }

    /// Output index (`0..outputs`) whose span contains `row`.
    #[inline]
    pub(super) fn output_of(&self, row: usize) -> usize {
        let pos = self
            .spans
            .partition_point(|&(_, end)| (end as usize) <= row);
        match self.spans.get(pos) {
            Some(&(out, _)) => out as usize,
            None => (self.outputs as usize).saturating_sub(1),
        }
    }

    /// Active `(output, end_row)` spans with `end_row > ready`.
    #[inline]
    pub(super) fn spans_after(&self, ready: usize) -> &[(u32, u32)] {
        let lo = self
            .spans
            .partition_point(|&(_, end)| (end as usize) <= ready);
        &self.spans[lo..]
    }

    /// Active `(output, end_row)` spans with `old_ready < end_row <= new_ready`.
    #[inline]
    pub(super) fn spans_between(&self, old_ready: usize, new_ready: usize) -> &[(u32, u32)] {
        let lo = self
            .spans
            .partition_point(|&(_, end)| (end as usize) <= old_ready);
        let hi = self
            .spans
            .partition_point(|&(_, end)| (end as usize) <= new_ready);
        &self.spans[lo..hi]
    }
}

/// Output plan: source `(run, row)` for every output row, output ranges, and per-run row bounds.
pub(super) struct LineagePlan {
    /// (run, row in the run). [`plan_lineage`] numbers the rows as stored in the run;
    /// [`LineagePlan::number_alive_rows`] renumbers them among the unexpired rows. Read
    /// bounds use the stored rows.
    pub(super) lineage: Vec<BlockIndex>,
    pub(super) ranges: Vec<Range<usize>>,
    /// `bounds[run].range(j)` are the rows of `run` that output `j` spans.
    /// Expired rows in between belong to no output.
    pub(super) bounds: Vec<RunBounds>,
    /// Per-run survival masks. `None` means all rows survive.
    pub(super) alive: Vec<Option<Bitmap>>,
}

impl LineagePlan {
    /// The rows the plan leaves out because they expired.
    pub(super) fn expired_rows(&self) -> u64 {
        self.alive
            .iter()
            .flatten()
            .map(|a| a.null_count() as u64)
            .sum()
    }

    /// Renumbers each row by its position among the unexpired rows of its run, the order in
    /// which every field is compacted. All fields and outputs, including outputs gathered
    /// concurrently from the same slot, share these numbers.
    pub(super) fn number_alive_rows(&mut self) {
        if self.alive.iter().all(Option::is_none) {
            return;
        }
        let mut next = vec![0u32; self.alive.len()];
        for (run, row) in &mut self.lineage {
            let pos = &mut next[*run as usize];
            *row = *pos;
            *pos += 1;
        }
    }
}

pub(super) fn plan_lineage(
    keys: SortKeyDescription,
    enable_fixed_rows: bool,
    runs: &[DataBlock],
    alive: Vec<Option<Bitmap>>,
    row_bytes: &[f64],
    thresholds: &BlockThresholds,
) -> Result<LineagePlan> {
    if u32::try_from(runs.len()).is_err() {
        return Err(ErrorCode::Internal("too many recluster runs"));
    }
    if alive.len() != runs.len()
        || alive
            .iter()
            .zip(runs)
            .any(|(alive, run)| alive.as_ref().is_some_and(|a| a.len() != run.num_rows()))
    {
        return Err(ErrorCode::Internal(
            "recluster alive rows do not match the runs",
        ));
    }
    let mut merge = LineageMerge {
        keys,
        runs,
        alive: &alive,
    };
    let lineage = select_row_type(&mut merge, enable_fixed_rows)?;
    let ranges = plan_output_ranges(&lineage, row_bytes, thresholds);
    if u32::try_from(ranges.len()).is_err() {
        return Err(ErrorCode::Internal("too many recluster outputs"));
    }
    let bounds = output_bounds(&lineage, &ranges, runs.len());
    Ok(LineagePlan {
        lineage,
        ranges,
        bounds,
        alive,
    })
}

struct RunStream(Option<(DataBlock, Column)>);

impl SortedStream for RunStream {
    fn next(&mut self) -> Result<(Option<(DataBlock, Column)>, bool)> {
        Ok((self.0.take(), false))
    }
}

struct LineageMerge<'a> {
    keys: SortKeyDescription,
    runs: &'a [DataBlock],
    /// The rows of each run to keep, see [`LineagePlan::alive`].
    alive: &'a [Option<Bitmap>],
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
        let total_rows: usize = self.runs.iter().map(DataBlock::num_rows).sum();
        let mut streams = Vec::with_capacity(self.runs.len().max(2));
        for (run, block) in self.runs.iter().enumerate() {
            let rows = converter.convert(block)?;
            if rows.len() != block.num_rows() {
                return Err(ErrorCode::Internal("recluster run key count mismatch"));
            }
            for r in 1..rows.len() {
                if rows.row(r - 1) > rows.row(r) {
                    return Err(ErrorCode::Internal(format!(
                        "{RECLUSTER_LINEAGE_FALLBACK}: recluster input run is not ordered"
                    )));
                }
            }
            let n = u32::try_from(block.num_rows())
                .map_err(|_| ErrorCode::Internal("recluster run exceeds u32 rows"))?;
            let pos = DataBlock::new_from_columns(vec![
                UInt32Type::from_data(vec![run as u32; block.num_rows()]),
                UInt32Type::from_data((0..n).collect::<Vec<_>>()),
            ]);
            streams.push(RunStream(Some((pos, rows.to_column()))));
        }
        while streams.len() < 2 {
            streams.push(RunStream(None));
        }
        let mut merger = LoserTreeMerger::<R, RunStream>::new(streams, LINEAGE_BATCH_ROWS, None);
        let alive = self.alive;
        let filter = alive.iter().any(Option::is_some);
        let alive_rows: usize = self
            .runs
            .iter()
            .zip(alive)
            .map(|(run, alive)| alive.as_ref().map_or(run.num_rows(), Bitmap::true_count))
            .sum();
        let mut lineage = Vec::with_capacity(alive_rows);
        let mut merged_rows = 0;
        while let Some(block) = merger.next_block()? {
            let (
                Column::Number(NumberColumn::UInt32(runs)),
                Column::Number(NumberColumn::UInt32(rows)),
            ) = (
                block.get_by_offset(0).to_column(),
                block.get_by_offset(1).to_column(),
            )
            else {
                return Err(ErrorCode::Internal("invalid recluster lineage columns"));
            };
            merged_rows += runs.len();
            let merged = runs.iter().copied().zip(rows.iter().copied());
            // Every row is merged, as the count below checks, but the expired rows are left
            // out of the lineage. The rows left keep their row numbers in the run.
            if filter {
                lineage.extend(merged.filter(|&(run, row)| {
                    alive[run as usize]
                        .as_ref()
                        .is_none_or(|alive| alive.get_bit(row as usize))
                }));
            } else {
                lineage.extend(merged);
            }
        }
        if !merger.is_finished() || merged_rows != total_rows {
            return Err(ErrorCode::Internal(format!(
                "recluster lineage covers {merged_rows} of {total_rows} rows"
            )));
        }
        Ok(lineage)
    }
}

fn plan_output_ranges(
    lineage: &[BlockIndex],
    row_bytes: &[f64],
    thresholds: &BlockThresholds,
) -> Vec<Range<usize>> {
    let total_rows = lineage.len();
    if total_rows == 0 {
        return vec![];
    }
    let total_bytes: f64 = lineage.iter().map(|&(r, _)| row_bytes[r as usize]).sum();
    if !thresholds.check_too_large(total_rows, total_bytes as usize) {
        return std::iter::once(0..total_rows).collect();
    }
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
    let (mut start, mut bytes) = (0usize, 0.0);
    for (idx, &(run, _)) in lineage.iter().enumerate() {
        bytes += row_bytes[run as usize];
        if idx + 1 - start >= rows_limit || bytes >= bytes_limit {
            ranges.push(start..idx + 1);
            (start, bytes) = (idx + 1, 0.0);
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

fn output_bounds(lineage: &[BlockIndex], ranges: &[Range<usize>], runs: usize) -> Vec<RunBounds> {
    // Pre-count distinct outputs touched per run so every `spans` vector allocates exact capacity
    // (`sum(capacity) <= lineage.len()`), avoiding `O(runs * outputs)` dense matrix allocation.
    let outputs = ranges.len() as u32;
    let mut counts = vec![0usize; runs];
    let mut last_out = vec![u32::MAX; runs];
    for (out_idx, range) in ranges.iter().enumerate() {
        let out = out_idx as u32;
        for &(run, _) in &lineage[range.clone()] {
            let r = run as usize;
            if last_out[r] != out {
                last_out[r] = out;
                counts[r] += 1;
            }
        }
    }
    let mut bounds: Vec<RunBounds> = counts
        .into_iter()
        .map(|c| RunBounds {
            outputs,
            spans: Vec::with_capacity(c),
        })
        .collect();
    for (out_idx, range) in ranges.iter().enumerate() {
        let out = out_idx as u32;
        for &(run, row) in &lineage[range.clone()] {
            let spans = &mut bounds[run as usize].spans;
            let end = row + 1;
            match spans.last_mut() {
                Some(last) if last.0 == out => last.1 = end,
                _ => spans.push((out, end)),
            }
        }
    }
    bounds
}

#[cfg(test)]
mod tests {
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchemaRefExt;
    use databend_common_expression::SortColumnDescription;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;

    use super::*;

    fn keys(fixed: bool) -> SortKeyDescription {
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("k", DataType::Number(NumberDataType::Int32)),
            DataField::new("p", DataType::String),
        ]);
        let desc = vec![SortColumnDescription {
            offset: 0,
            asc: true,
            nulls_first: false,
        }];
        SortKeyDescription::new(desc.into(), schema, fixed).unwrap()
    }

    fn run(ks: &[i32], ps: &[&str]) -> DataBlock {
        DataBlock::new_from_columns(vec![
            Int32Type::from_data(ks.to_vec()),
            StringType::from_data(ps.to_vec()),
        ])
    }

    #[test]
    fn test_lineage_merge_and_bounds() -> Result<()> {
        for fixed in [false, true] {
            let runs = vec![
                run(&[1, 3, 5], &["a", "c1", "e"]),
                run(&[2, 3, 6], &["b", "c2", "f"]),
                run(&[4], &["d"]),
            ];
            let plan = plan_lineage(
                keys(fixed),
                fixed,
                &runs,
                vec![None; 3],
                &[1.0, 1.0, 1.0],
                &BlockThresholds::new(2, 1, 1, 10),
            )?;
            let block = DataBlock::take_blocks(&runs, &plan.lineage);
            assert_eq!(
                block.get_by_offset(0).to_column(),
                Int32Type::from_data(vec![1, 2, 3, 3, 4, 5, 6])
            );
            for (j, range) in plan.ranges.iter().enumerate() {
                let mut next: Vec<u32> = plan.bounds.iter().map(|b| b.at(j)).collect();
                for &(r, row) in &plan.lineage[range.clone()] {
                    assert_eq!(row, next[r as usize]);
                    next[r as usize] += 1;
                }
                for (r, b) in plan.bounds.iter().enumerate() {
                    assert_eq!(next[r], b.at(j + 1));
                }
            }
        }
        // Single run & unordered rejection.
        let mut m = LineageMerge {
            keys: keys(false),
            runs: &[run(&[1, 2], &["a", "b"])],
            alive: &[None],
        };
        assert_eq!(select_row_type(&mut m, false)?, vec![(0, 0), (0, 1)]);
        let mut bad = LineageMerge {
            keys: keys(false),
            runs: &[run(&[2, 1], &["b", "a"]), run(&[3], &["c"])],
            alive: &[None, None],
        };
        let bad_err = select_row_type(&mut bad, false).unwrap_err();
        assert!(
            bad_err.message().contains(RECLUSTER_LINEAGE_FALLBACK)
                && bad_err.message().contains("not ordered")
        );
        Ok(())
    }

    #[test]
    fn test_lineage_drops_expired_rows() -> Result<()> {
        let thresholds = BlockThresholds::new(2, 1, 1, 10);
        for fixed in [false, true] {
            let runs = vec![
                run(&[1, 3, 5, 7], &["a", "c", "e", "g"]),
                run(&[2, 4, 6], &["b", "d", "f"]),
                run(&[8], &["h"]),
                run(&[0, 9], &["z", "i"]),
            ];
            // Run 0 loses its first and a middle row, run 1 its last row, run 2 all its
            // rows; run 3 keeps every row.
            let alive = vec![
                Some(Bitmap::from_iter([false, true, false, true])),
                Some(Bitmap::from_iter([true, true, false])),
                Some(Bitmap::from_iter([false])),
                None,
            ];
            let mut plan = plan_lineage(keys(fixed), fixed, &runs, alive, &[1.0; 4], &thresholds)?;
            // The rows keep their numbers in the runs until renumbered.
            let physical = [(3, 0), (1, 0), (0, 1), (1, 1), (0, 3), (3, 1)];
            assert_eq!(plan.lineage, physical);
            assert_eq!(plan.expired_rows(), 4);
            assert_eq!(plan.ranges.last().map(|r| r.end), Some(6));
            // Each output spans the rows of a run from the previous output's last row to
            // its own last row, expired rows included.
            for (run, bounds) in plan.bounds.iter().enumerate() {
                assert_eq!(bounds.outputs as usize, plan.ranges.len());
                assert_eq!(bounds.at(0), 0);
                for (j, range) in plan.ranges.iter().enumerate() {
                    let rows: Vec<u32> = physical[range.clone()]
                        .iter()
                        .filter(|(r, _)| *r as usize == run)
                        .map(|(_, row)| *row)
                        .collect();
                    match rows.last() {
                        Some(last) => {
                            assert!(rows[0] >= bounds.at(j));
                            assert_eq!(bounds.at(j + 1), last + 1);
                        }
                        None => assert_eq!(bounds.at(j + 1), bounds.at(j)),
                    }
                }
            }
            let total_cap: usize = plan.bounds.iter().map(|b| b.spans.capacity()).sum();
            assert!(total_cap <= plan.lineage.len());
            let last: Vec<u32> = plan
                .bounds
                .iter()
                .map(|b| b.at(plan.ranges.len()))
                .collect();
            assert_eq!(last, vec![4, 2, 0, 2]);
            plan.number_alive_rows();
            assert_eq!(plan.lineage, vec![
                (3, 0),
                (1, 0),
                (0, 0),
                (1, 1),
                (0, 1),
                (3, 1)
            ]);
        }

        let runs = [run(&[1], &["a"]), run(&[2], &["b"])];
        let expired = || Some(Bitmap::from_iter([false]));
        let plan = plan_lineage(
            keys(false),
            false,
            &runs,
            vec![expired(), expired()],
            &[1.0; 2],
            &thresholds,
        )?;
        assert!(plan.lineage.is_empty() && plan.ranges.is_empty());
        let short = vec![Some(Bitmap::from_iter([true, true])), None];
        assert!(plan_lineage(keys(false), false, &runs, short, &[1.0; 2], &thresholds).is_err());
        Ok(())
    }

    #[test]
    fn test_plan_output_ranges_even_and_tail() {
        let t = BlockThresholds::new(100, 1000, 1000, 10);
        let lin: Vec<_> = (0..1000).map(|r| (0, r)).collect();
        let ranges = plan_output_ranges(&lin, &[10.0], &t);
        assert_eq!(ranges.len(), 10);
        assert!(ranges.iter().all(|r| r.len() == 100));

        let t2 = BlockThresholds::new(1000, 1000, 1000, 10);
        let lin2: Vec<_> = (0..20)
            .map(|r| (0, r))
            .chain((0..5).map(|r| (1, r)))
            .collect();
        assert_eq!(plan_output_ranges(&lin2, &[100.0, 1.0], &t2), vec![
            0..11,
            11..25
        ]);
        let lin3: Vec<_> = (0..100)
            .map(|r| (0, r))
            .chain((0..20).map(|r| (1, r)))
            .collect();
        assert_eq!(plan_output_ranges(&lin3, &[1.0, 100.0], &t2), vec![
            0..110,
            110..120
        ]);
        assert!(plan_output_ranges(&[], &[], &t2).is_empty());
        assert_eq!(plan_output_ranges(&lin[..10], &[1.0], &t2), vec![0..10]);

        // Match OrderedBlockCompactBuilder::create_output_data when total_rows == 2 * min_rows_per_block
        // (`!thresholds.check_too_large`), e.g. `row_per_block = 2` (`min_rows_per_block = 2`) with 4 rows.
        let t_small = BlockThresholds::new(2, 1000, 1000, 10);
        let one_block = 0..4;
        let got = plan_output_ranges(&lin[..4], &[4.0], &t_small);
        assert_eq!(got, vec![one_block]);
        assert_eq!(plan_output_ranges(&lin[..5], &[4.0], &t_small).len(), 2);
    }
}
