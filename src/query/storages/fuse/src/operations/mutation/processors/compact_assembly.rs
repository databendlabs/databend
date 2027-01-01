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

use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::BlockSize;
use databend_common_expression::BlockThresholds;
use databend_common_expression::DataBlock;
use databend_common_expression::LimitType;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::SortCompare;
use databend_common_expression::local_block_meta_serde;
use databend_common_expression::visitor::ValueVisitor;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_storages_common_index::SourceRows;
use databend_storages_common_table_meta::meta::BlockMeta;

use crate::operations::ClusterStatsGenType;
use crate::operations::ReclusterIndexInput;
use crate::operations::SerializeBlock;
use crate::operations::SerializeDataMeta;
use crate::operations::common::BlockMetaIndex;
use crate::operations::mutation::processors::CompactIndexMerger;
use crate::operations::mutation::processors::CompactIndexTarget;

/// The rows of a compaction task, its sources concatenated in order, on their way to
/// [`TransformCompactAssembly`].
#[derive(Debug)]
pub struct CompactAssemblyMeta {
    pub outputs: Vec<BlockMetaIndex>,
    pub virtual_column_layout: Option<VirtualColumnLayout>,
    /// The source blocks in order, for the merge of their inverted indexes. Empty when the
    /// TTL removed rows, as the merge maps every source row: the outputs are indexed again.
    pub sources: Vec<Arc<BlockMeta>>,
}

local_block_meta_serde!(CompactAssemblyMeta);
#[typetag::serde(name = "compact_assembly")]
impl databend_common_expression::BlockMetaInfo for CompactAssemblyMeta {}

/// Puts the rows of a compaction task in the layout order of the table, sorted by
/// `sort_desc`, and cuts them evenly into the blocks the task writes.
pub struct TransformCompactAssembly {
    sort_desc: Arc<[SortColumnDescription]>,
    thresholds: BlockThresholds,
    /// Columns the layout appends to the table columns, dropped before serialization.
    extra_key_num: usize,
    index_merger: Option<Arc<CompactIndexMerger>>,
}

impl TransformCompactAssembly {
    pub fn new(
        sort_desc: Arc<[SortColumnDescription]>,
        thresholds: BlockThresholds,
        extra_key_num: usize,
        index_merger: Option<Arc<CompactIndexMerger>>,
    ) -> Self {
        Self {
            sort_desc,
            thresholds,
            extra_key_num,
            index_merger,
        }
    }

    /// `block` in layout order, and the permutation that took it there unless it was. The
    /// sort is the one of `DataBlock::sort_with_type`, which also gives the permutation and
    /// does not keep the order of rows with equal keys.
    fn sorted_with_permutation(&self, block: DataBlock) -> Result<(DataBlock, Option<Vec<u32>>)> {
        let num_rows = block.num_rows();
        if self.sort_desc.is_empty() || num_rows <= 1 {
            return Ok((block, None));
        }
        let mut sort_compare = SortCompare::new(self.sort_desc.to_vec(), num_rows, LimitType::None);
        for desc in self.sort_desc.iter() {
            sort_compare.visit_value(block.get_by_offset(desc.offset).value())?;
            sort_compare.increment_column_index();
        }
        let permutation = sort_compare.take_permutation();
        if permutation
            .iter()
            .enumerate()
            .all(|(i, &row)| row as usize == i)
        {
            return Ok((block, None));
        }
        let sorted = DataBlock::take(&block, permutation.as_slice())?;
        Ok((sorted, Some(permutation)))
    }

    /// The row ranges of the blocks the task writes: even in the dimension that decides
    /// their number, rows or estimated bytes, never more than the outputs planned.
    ///
    /// A cut by bytes falls at row boundaries, so with wide rows a block may fall short of
    /// a full one; the task then writes one block fewer, until every block is full or one
    /// is left, rather than leave a block that the next compaction takes again.
    fn ranges(&self, block: &DataBlock, meta: &CompactAssemblyMeta) -> Vec<(usize, usize)> {
        let rows = block.num_rows();
        if meta.outputs.len() == 1 {
            return vec![(0, rows)];
        }
        let columns = block.num_columns() - self.extra_key_num;
        let bytes = block.estimate_block_size(columns);
        let (pieces, by_bytes) = self
            .thresholds
            .compact_split(BlockSize::new(rows, bytes, 0));
        let mut pieces = pieces.min(meta.outputs.len()).max(1);
        if !by_bytes || pieces == 1 {
            return (0..pieces)
                .map(|i| (rows * i / pieces, rows * (i + 1) / pieces))
                .collect();
        }
        let cut = ByteCut::new(block, columns);
        loop {
            let ranges = cut.ranges(pieces);
            let full = ranges.iter().all(|&(start, end)| {
                self.thresholds
                    .is_full(BlockSize::new(end - start, cut.bytes(start, end), 0))
            });
            if full || pieces == 1 {
                return ranges;
            }
            pieces -= 1;
        }
    }

    /// Cuts `block`, in layout order, evenly into the blocks of the task. `permutation`
    /// took the concatenated sources to `block`.
    fn cut(
        &self,
        block: DataBlock,
        meta: &CompactAssemblyMeta,
        permutation: Option<&[u32]>,
    ) -> Result<Vec<DataBlock>> {
        let rows = block.num_rows();
        let ranges = self.ranges(&block, meta);
        let merge = match self
            .index_merger
            .as_ref()
            .filter(|_| !meta.sources.is_empty())
        {
            Some(merger) => {
                let source_rows: Vec<usize> = meta
                    .sources
                    .iter()
                    .map(|source| source.row_count as usize)
                    .collect();
                if rows != source_rows.iter().sum::<usize>() {
                    return Err(ErrorCode::Internal(
                        "compact task rows differ from its sources",
                    ));
                }
                merger.try_start(&meta.sources, || {
                    piece_lineage(&source_rows, permutation, &ranges)
                })?
            }
            None => None,
        };
        ranges
            .into_iter()
            .enumerate()
            .map(|(i, (start, end))| {
                let piece = block.slice(start..end);
                let serialize = serialize_block(meta, i);
                match &merge {
                    Some(merge) => piece.add_meta(Some(Box::new(ReclusterIndexInput {
                        rows: merge.output_rows(i),
                        output_row: start as u64,
                        merged_names: merge.merged_names().to_vec(),
                        compact: Some(CompactIndexTarget {
                            merge: merge.clone(),
                            serialize,
                        }),
                    }))),
                    None => {
                        piece.add_meta(Some(Box::new(SerializeDataMeta::SerializeBlock(serialize))))
                    }
                }
            })
            .collect()
    }
}

fn serialize_block(meta: &CompactAssemblyMeta, piece: usize) -> SerializeBlock {
    SerializeBlock::create_with_virtual_layout(
        meta.outputs[piece].clone(),
        ClusterStatsGenType::Generally,
        0,
        0,
        meta.virtual_column_layout.clone(),
    )
}

/// Rows of a chunk whose estimated bytes are summed up front, to find the chunk a cut
/// falls in; the cut is then found to the row within it.
const BYTE_CUT_CHUNK_ROWS: usize = 1024;

/// The estimated bytes of the rows of a block, the estimate the writer records, summed by
/// chunks of [`BYTE_CUT_CHUNK_ROWS`] rows to cut the block by bytes.
struct ByteCut<'a> {
    block: &'a DataBlock,
    columns: usize,
    /// prefix[c]: estimated bytes of the chunks before chunk c.
    prefix: Vec<usize>,
}

impl<'a> ByteCut<'a> {
    fn new(block: &'a DataBlock, columns: usize) -> Self {
        let mut cut = ByteCut {
            block,
            columns,
            prefix: vec![0],
        };
        let rows = block.num_rows();
        for start in (0..rows).step_by(BYTE_CUT_CHUNK_ROWS) {
            let end = (start + BYTE_CUT_CHUNK_ROWS).min(rows);
            let bytes = cut.bytes(start, end);
            cut.prefix.push(cut.prefix[cut.prefix.len() - 1] + bytes);
        }
        cut
    }

    /// Estimated bytes of the first `columns` columns of rows `start..end`.
    fn bytes(&self, start: usize, end: usize) -> usize {
        self.block
            .slice(start..end)
            .estimate_block_size(self.columns)
    }

    /// The row ranges of `pieces` blocks, `pieces` at least 1 and at most the rows, that
    /// each hold about the same estimated bytes. A cut falls at the first row where the
    /// bytes before it reach their share, so a block falls short of its share by less than
    /// one row.
    fn ranges(&self, pieces: usize) -> Vec<(usize, usize)> {
        let rows = self.block.num_rows();
        let prefix = &self.prefix;
        let total = prefix[prefix.len() - 1];
        let mut bounds = vec![0];
        for i in 1..pieces {
            let goal = (total as u128 * i as u128 / pieces as u128) as usize;
            // The chunk the bytes reach `goal` in, then the row within it.
            let chunk = prefix
                .partition_point(|&bytes| bytes < goal)
                .saturating_sub(1);
            let chunk_start = chunk * BYTE_CUT_CHUNK_ROWS;
            let chunk_end = (chunk_start + BYTE_CUT_CHUNK_ROWS).min(rows);
            let (mut low, mut high) = (chunk_start, chunk_end);
            while low < high {
                let mid = (low + high) / 2;
                if prefix[chunk] + self.bytes(chunk_start, mid) < goal {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            // Each block keeps at least one row.
            let previous = bounds[bounds.len() - 1];
            bounds.push(low.clamp(previous + 1, rows - (pieces - i)));
        }
        bounds.push(rows);
        bounds.windows(2).map(|pair| (pair[0], pair[1])).collect()
    }
}

/// Where the rows of each output, the ranges `ranges` of the sorted rows, come from: row
/// `i` of the sorted rows is row `permutation[i]` of the sources concatenated, whose rows
/// are `source_rows`.
fn piece_lineage(
    source_rows: &[usize],
    permutation: Option<&[u32]>,
    ranges: &[(usize, usize)],
) -> Vec<Arc<Vec<SourceRows>>> {
    let mut starts = Vec::with_capacity(source_rows.len());
    let mut start = 0;
    for &rows in source_rows {
        starts.push(start);
        start += rows;
    }
    ranges
        .iter()
        .map(|&(begin, end)| {
            let mut runs: Vec<SourceRows> = Vec::new();
            for i in begin..end {
                let row = permutation.map_or(i, |p| p[i] as usize);
                let source = starts.partition_point(|&s| s <= row) - 1;
                let local = (row - starts[source]) as u32;
                match runs.last_mut() {
                    Some(last) if last.source == source as u32 && last.rows.end == local => {
                        last.rows.end += 1;
                    }
                    _ => runs.push(SourceRows {
                        source: source as u32,
                        rows: local..local + 1,
                    }),
                }
            }
            Arc::new(runs)
        })
        .collect()
}

impl AccumulatingTransform for TransformCompactAssembly {
    const NAME: &'static str = "TransformCompactAssembly";

    fn transform(&mut self, mut data: DataBlock) -> Result<Vec<DataBlock>> {
        if data
            .get_meta()
            .and_then(CompactAssemblyMeta::downcast_ref_from)
            .is_none()
        {
            return Ok(vec![data]);
        }
        let meta = CompactAssemblyMeta::downcast_from(data.take_meta().unwrap())
            .ok_or_else(|| ErrorCode::Internal("invalid compact assembly meta"))?;
        if meta.outputs.is_empty() {
            return Err(ErrorCode::Internal("compact task without outputs"));
        }

        let (block, permutation) = self.sorted_with_permutation(data)?;
        self.cut(block, &meta, permutation.as_deref())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::types::StringType;

    use super::ByteCut;

    fn strings(widths: impl Iterator<Item = usize>) -> DataBlock {
        let values: Vec<String> = widths.map(|width| "x".repeat(width)).collect();
        DataBlock::new_from_columns(vec![StringType::from_data(values)])
    }

    #[test]
    fn test_byte_cut_holds_even_bytes() {
        // 3000 narrow rows, then 1000 rows 100 times as wide: an even cut by rows would
        // leave the first block with a sliver of the bytes.
        let block = strings((0..4000).map(|i| if i < 3000 { 10 } else { 1000 }));
        let cut = ByteCut::new(&block, 1);
        let total = block.estimate_block_size(1);
        let widest = cut.bytes(3999, 4000);
        for pieces in [1, 2, 3, 7] {
            let ranges = cut.ranges(pieces);
            assert_eq!(ranges.len(), pieces);
            assert_eq!(ranges[0].0, 0);
            assert_eq!(ranges[pieces - 1].1, 4000);
            for pair in ranges.windows(2) {
                assert_eq!(pair[0].1, pair[1].0);
            }
            for &(start, end) in &ranges {
                assert!(start < end);
                assert!(
                    cut.bytes(start, end) + widest >= total / pieces,
                    "{pieces}: {start}..{end}"
                );
            }
        }
    }
}
