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

use std::sync::Arc;

use databend_common_catalog::merge_into_join::MergeIntoJoinType;
use databend_common_catalog::plan::BlockMetaOptions;
use databend_common_catalog::plan::InternalColumnMeta;
use databend_common_catalog::plan::gen_mutation_stream_meta;
use databend_common_catalog::table_context::TableContext;
use databend_common_column::bitmap::utils::SlicesIterator;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoPtr;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::F32;
use databend_storages_common_pruner::IndexMatches;
use roaring::RoaringTreemap;

use crate::FuseBlockPartInfo;
use crate::operations::BlockMetaIndex;

/// Offsets of the rows selected by a block's row selection, for the internal
/// columns (`_row_id` and the others) of the rows read. The selection is by runs
/// of set bits: a TopN query selects a few rows out of a block of hundreds of
/// thousands, and a test of every bit would cost more than reading the rows.
pub fn selected_row_offsets(selection: &Bitmap) -> RoaringTreemap {
    // The slices are in order and apart, so the offsets are appended in order.
    RoaringTreemap::from_sorted_iter(
        SlicesIterator::new(selection).flat_map(|(start, len)| start as u64..(start + len) as u64),
    )
    .unwrap()
}

pub fn need_reserve_block_info(ctx: Arc<dyn TableContext>, table_idx: usize) -> (bool, bool) {
    let merge_into_join = ctx.get_merge_into_join();
    (
        matches!(
            merge_into_join.merge_into_join_type,
            MergeIntoJoinType::Left
        ) && merge_into_join.target_tbl_idx == table_idx,
        merge_into_join.is_distributed,
    )
}

pub(crate) fn add_data_block_meta(
    block: DataBlock,
    fuse_part: &FuseBlockPartInfo,
    offsets: Option<RoaringTreemap>,
    base_block_ids: Option<Scalar>,
    block_meta_options: &BlockMetaOptions,
) -> Result<DataBlock> {
    // for merge into target build
    let mut meta: Option<BlockMetaInfoPtr> =
        if block_meta_options.reserve_block_index && fuse_part.block_meta_index.is_some() {
            let block_meta_index = fuse_part.block_meta_index.as_ref().unwrap();
            Some(Box::new(BlockMetaIndex {
                segment_idx: block_meta_index.segment_idx,
                block_idx: block_meta_index.block_id,
            }))
        } else {
            None
        };

    if block_meta_options.update_stream_columns {
        // Fill `BlockMetaInfoPtr` if update stream columns
        let stream_meta = gen_mutation_stream_meta(meta, &fuse_part.location)?;
        meta = Some(Box::new(stream_meta));
    }

    if block_meta_options.query_internal_columns {
        // Fill `BlockMetaInfoPtr` if query internal columns
        let block_meta = fuse_part.block_meta_index().unwrap();

        let (matched_rows, matched_scores) = match &block_meta.inverted_index_matches {
            Some(matches) => {
                let (rows, scores) = output_matches(matches, offsets.as_ref());
                (Some(rows), scores)
            }
            None => (None, None),
        };
        let vector_scores = block_meta
            .vector_index_matches
            .as_ref()
            .map(|matches| vector_output_scores(matches, offsets.as_ref(), fuse_part.nums_rows))
            .transpose()?
            .flatten();

        let internal_column_meta = InternalColumnMeta {
            segment_idx: block_meta.segment_idx,
            block_id: block_meta.block_id,
            block_location: block_meta.block_location.clone(),
            segment_location: block_meta.segment_location.clone(),
            snapshot_location: block_meta.snapshot_location.clone(),
            offsets,
            base_block_ids,
            inner: meta,
            matched_rows,
            matched_scores,
            vector_scores,
        };
        meta = Some(Box::new(internal_column_meta));
    }
    block.add_meta(meta)
}

/// The matches of an index among the rows the scan outputs, as positions in the
/// output with their scores. The output rows are `offsets` (the rows left by
/// filters and by `BlockMetaIndex::selected_rows`) or, without them, every row
/// of the block.
fn output_matches(
    matches: &IndexMatches,
    offsets: Option<&RoaringTreemap>,
) -> (Vec<usize>, Option<Vec<F32>>) {
    debug_assert!(
        matches
            .scores
            .as_ref()
            .is_none_or(|scores| scores.len() == matches.rows.len())
    );
    let Some(offsets) = offsets else {
        let rows = matches.rows.iter().map(|row| *row as usize).collect();
        return (rows, matches.scores.clone());
    };
    let mut rows = Vec::with_capacity(matches.rows.len());
    let mut scores = matches
        .scores
        .as_ref()
        .map(|scores| Vec::with_capacity(scores.len()));
    for (pos, output_pos) in output_positions(&matches.rows, offsets)
        .into_iter()
        .enumerate()
    {
        if output_pos == NOT_OUTPUT {
            continue;
        }
        rows.push(output_pos as usize);
        if let (Some(scores), Some(matched_scores)) = (&mut scores, &matches.scores) {
            scores.push(matched_scores[pos]);
        }
    }
    (rows, scores)
}

/// The position of a row that the scan does not output.
const NOT_OUTPUT: u32 = u32::MAX;

/// The position of each of `rows` among the output rows `offsets`, or
/// `NOT_OUTPUT`.
fn output_positions(rows: &[u32], offsets: &RoaringTreemap) -> Vec<u32> {
    let span = offsets.max().map_or(0, |max| max as usize + 1);
    // A `rank` counts the bits of the bitmap up to the row. That is cheaper than
    // a table of the positions for a few rows, as in a TopK, but far more
    // expensive for the many rows of a common term.
    if rows.len() < span / 256 {
        return rows
            .iter()
            .map(|row| {
                let row = u64::from(*row);
                if offsets.contains(row) {
                    // `rank` counts the output rows up to and including `row`.
                    (offsets.rank(row) - 1) as u32
                } else {
                    NOT_OUTPUT
                }
            })
            .collect();
    }
    let mut positions = vec![NOT_OUTPUT; span];
    for (pos, row) in offsets.iter().enumerate() {
        positions[row as usize] = pos as u32;
    }
    rows.iter()
        .map(|row| positions.get(*row as usize).copied().unwrap_or(NOT_OUTPUT))
        .collect()
}

/// The vector score of each row the scan outputs, in order: the rows of
/// `offsets` or, without them, the `block_rows` rows of the block. The scan
/// outputs only the rows the vector index scored (rows with a NULL vector are
/// not output, see `VectorIndexPruner::prune`), so an output row without a
/// score is an error.
fn vector_output_scores(
    matches: &IndexMatches,
    offsets: Option<&RoaringTreemap>,
    block_rows: usize,
) -> Result<Option<Vec<F32>>> {
    let Some(scores) = matches.scores.as_ref() else {
        return Ok(None);
    };
    debug_assert_eq!(scores.len(), matches.rows.len());
    let scored = matches
        .rows
        .iter()
        .zip(scores)
        .map(|(row, score)| (*row, *score));

    // `None` for an output row without a score.
    let output: Vec<Option<F32>> = match offsets {
        None => by_row(scored, block_rows),
        Some(offsets) if matches.rows.len() <= offsets.len() as usize => {
            // Few scored rows, as in a TopN: place each one at its rank in the output.
            let mut output = vec![None; offsets.len() as usize];
            for (pos, score) in output_positions(&matches.rows, offsets)
                .into_iter()
                .zip(scores)
            {
                if pos != NOT_OUTPUT {
                    output[pos as usize] = Some(*score);
                }
            }
            output
        }
        Some(offsets) => {
            // Few output rows out of a block scored in full: look each one up by row.
            let block_scores = by_row(scored, block_rows);
            offsets
                .iter()
                .map(|row| block_scores.get(row as usize).copied().flatten())
                .collect()
        }
    };
    output
        .into_iter()
        .map(|score| score.ok_or_else(|| ErrorCode::Internal("vector index scored no output row")))
        .collect::<Result<_>>()
        .map(Some)
}

/// The score of each of the `block_rows` rows of a block, from the `scored` rows.
fn by_row(scored: impl Iterator<Item = (u32, F32)>, block_rows: usize) -> Vec<Option<F32>> {
    let mut output = vec![None; block_rows];
    for (row, score) in scored {
        if let Some(slot) = output.get_mut(row as usize) {
            *slot = Some(score);
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scores(values: &[f32]) -> Vec<F32> {
        values.iter().map(|&v| F32::from(v)).collect()
    }

    #[test]
    fn test_output_matches() {
        let matches = IndexMatches {
            rows: vec![5, 1, 3],
            scores: Some(scores(&[0.9, 0.5, 0.1])),
            rows_only: true,
        };
        // Every row of the block is output: the matches keep their row numbers.
        assert_eq!(
            output_matches(&matches, None),
            (vec![5, 1, 3], Some(scores(&[0.9, 0.5, 0.1])))
        );
        // Only the matched rows are output: each match is at its rank among them.
        let offsets = RoaringTreemap::from_iter([1u64, 3, 5]);
        assert_eq!(
            output_matches(&matches, Some(&offsets)),
            (vec![2, 0, 1], Some(scores(&[0.9, 0.5, 0.1])))
        );
        // A filter dropped row 1 and kept the unmatched row 0.
        let offsets = RoaringTreemap::from_iter([0u64, 3, 5]);
        assert_eq!(
            output_matches(&matches, Some(&offsets)),
            (vec![2, 1], Some(scores(&[0.9, 0.1])))
        );
        let unscored = IndexMatches {
            scores: None,
            ..matches
        };
        assert_eq!(
            output_matches(&unscored, Some(&offsets)),
            (vec![2, 1], None)
        );
    }

    #[test]
    fn test_output_positions() {
        // Rows 0, 3, 6, .. 2997 are output.
        let offsets = RoaringTreemap::from_iter((0..1000u64).map(|row| row * 3));
        // A few rows are ranked, many rows are looked up in a table: both give
        // the same positions, also for rows that are not output or past the end.
        let few = [2997u32, 1, 0, 3000];
        assert_eq!(output_positions(&few, &offsets), vec![
            999, NOT_OUTPUT, 0, NOT_OUTPUT
        ]);
        let many = (0..4000u32).rev().collect::<Vec<_>>();
        let expected = many
            .iter()
            .map(|row| {
                if *row % 3 == 0 && *row < 3000 {
                    *row / 3
                } else {
                    NOT_OUTPUT
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(output_positions(&many, &offsets), expected);
        assert_eq!(output_positions(&[0, 5], &RoaringTreemap::new()), vec![
            NOT_OUTPUT, NOT_OUTPUT
        ]);
    }

    #[test]
    fn test_vector_output_scores() -> Result<()> {
        // A TopN: a few scored rows of a block of 6.
        let topn = IndexMatches {
            rows: vec![3, 1],
            scores: Some(scores(&[0.3, 0.1])),
            rows_only: true,
        };
        // The output rows are the scored rows, in row order, possibly fewer.
        let offsets = RoaringTreemap::from_iter([1u64, 3]);
        assert_eq!(
            vector_output_scores(&topn, Some(&offsets), 6)?,
            Some(scores(&[0.1, 0.3]))
        );
        let offsets = RoaringTreemap::from_iter([3u64]);
        assert_eq!(
            vector_output_scores(&topn, Some(&offsets), 6)?,
            Some(scores(&[0.3]))
        );
        // An output row without a score.
        let offsets = RoaringTreemap::from_iter([0u64, 1]);
        assert!(vector_output_scores(&topn, Some(&offsets), 6).is_err());
        assert!(vector_output_scores(&topn, None, 6).is_err());

        // A block scored in full: every row is output.
        let all = IndexMatches {
            rows: vec![0, 1, 2, 3],
            scores: Some(scores(&[0.0, 0.1, 0.2, 0.3])),
            rows_only: true,
        };
        assert_eq!(
            vector_output_scores(&all, None, 4)?,
            Some(scores(&[0.0, 0.1, 0.2, 0.3]))
        );
        // A filter left fewer rows than the block has scores.
        let offsets = RoaringTreemap::from_iter([2u64, 3]);
        assert_eq!(
            vector_output_scores(&all, Some(&offsets), 4)?,
            Some(scores(&[0.2, 0.3]))
        );

        let unscored = IndexMatches {
            scores: None,
            ..all
        };
        assert_eq!(vector_output_scores(&unscored, None, 4)?, None);
        Ok(())
    }
}
