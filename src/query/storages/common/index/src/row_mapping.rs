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

use std::io;
use std::ops::Range;
use std::sync::Arc;

use crate::index_common::invalid_input as invalid;

/// Consecutive rows of one source, in the order they appear in an output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceRows {
    pub source: u32,
    pub rows: Range<u32>,
}

const UNASSIGNED: u32 = u32::MAX;

/// Where every row of one source goes, see [`RowMapping::destination`].
struct SourceMap {
    dest_ord: Vec<u32>,
    dest_row: Vec<u32>,
    /// Set when every row of this source lands in a single output.
    single_output: Option<u32>,
    /// Sparse `(dest_ord, row_count)` sorted by `dest_ord` (only outputs with `row_count > 0`).
    rows_per_output: Vec<(u32, u32)>,
    /// Rows that some output keeps.
    kept_rows: u32,
}

/// Task-level source row to output row mapping of a recluster task, shared by every stage of
/// an index merge and independent of the index kind.
///
/// Built once from the lineage of every output; read concurrently by the unit mergers and the
/// output writers.
pub struct RowMapping {
    sources: Vec<SourceMap>,
    /// Lineage of every output in output row order, kept for the row-ordered
    /// passes (fieldnorms, fast fields) that walk an output from its first row.
    outputs: Vec<Arc<Vec<SourceRows>>>,
    output_rows: Vec<u32>,
}

impl RowMapping {
    /// `source_rows[s]` is the row count of source `s`; `outputs[k]` lists where the rows of
    /// output `k` come from, in output row order. Every source row must be assigned exactly
    /// once.
    pub fn build(
        source_rows: &[u32],
        outputs: impl IntoIterator<Item = impl Into<Arc<Vec<SourceRows>>>>,
    ) -> io::Result<Self> {
        Self::build_with_removed(source_rows, outputs, 0)
    }

    /// Like [`Self::build`], but permits exactly `removed_rows` unmapped source rows.
    /// Only the count is checked. Renumbering after filtering can silently map index
    /// entries to the wrong rows, so callers must use original source row numbers.
    pub fn build_with_removed(
        source_rows: &[u32],
        outputs: impl IntoIterator<Item = impl Into<Arc<Vec<SourceRows>>>>,
        removed_rows: u64,
    ) -> io::Result<Self> {
        let outputs: Vec<Arc<Vec<SourceRows>>> = outputs.into_iter().map(Into::into).collect();
        if outputs.len() > u32::MAX as usize {
            return Err(invalid(format!(
                "{} outputs, at most {}",
                outputs.len(),
                u32::MAX
            )));
        }
        let mut sources = source_rows
            .iter()
            .map(|&rows| SourceMap {
                dest_ord: vec![UNASSIGNED; rows as usize],
                dest_row: vec![UNASSIGNED; rows as usize],
                single_output: None,
                rows_per_output: Vec::new(),
                kept_rows: 0,
            })
            .collect::<Vec<_>>();
        let mut output_rows = Vec::with_capacity(outputs.len());
        for (dest_ord, lineage) in outputs.iter().enumerate() {
            let dest_ord_u32 = dest_ord as u32;
            let mut dest_row = 0u32;
            for origin in lineage.iter() {
                if origin.rows.start >= origin.rows.end {
                    return Err(invalid("index merge source range is empty or inverted"));
                }
                let map = sources
                    .get_mut(origin.source as usize)
                    .ok_or_else(|| invalid(format!("unknown source {}", origin.source)))?;
                if origin.rows.end as usize > map.dest_row.len() {
                    return Err(invalid(format!(
                        "rows {:?} exceed source {} with {} rows",
                        origin.rows,
                        origin.source,
                        map.dest_row.len()
                    )));
                }
                for row in origin.rows.clone() {
                    let slot = &mut map.dest_row[row as usize];
                    if *slot != UNASSIGNED {
                        return Err(invalid(format!(
                            "source {} row {row} assigned twice",
                            origin.source
                        )));
                    }
                    *slot = dest_row;
                    map.dest_ord[row as usize] = dest_ord_u32;
                    dest_row = dest_row
                        .checked_add(1)
                        .ok_or_else(|| invalid("output doc count exceeds UInt32"))?;
                }
                let count = origin.rows.end - origin.rows.start;
                map.kept_rows += count;
                if let Some((last_ord, last_count)) = map.rows_per_output.last_mut()
                    && *last_ord == dest_ord_u32
                {
                    *last_count += count;
                } else {
                    map.rows_per_output.push((dest_ord_u32, count));
                }
            }
            output_rows.push(dest_row);
        }
        let unassigned: u64 = sources
            .iter()
            .map(|map| u64::from(map.dest_row.len() as u32 - map.kept_rows))
            .sum();
        if unassigned != removed_rows {
            return Err(invalid(format!(
                "{unassigned} source rows are assigned to no output, but {removed_rows} were removed"
            )));
        }
        for map in sources.iter_mut() {
            if map.rows_per_output.len() == 1
                && map.rows_per_output[0].1 as usize == map.dest_row.len()
            {
                map.single_output = Some(map.rows_per_output[0].0);
            }
        }
        Ok(Self {
            sources,
            outputs,
            output_rows,
        })
    }

    pub fn num_sources(&self) -> usize {
        self.sources.len()
    }

    pub fn num_outputs(&self) -> usize {
        self.outputs.len()
    }

    pub fn source_rows(&self, source: usize) -> u32 {
        self.sources[source].dest_row.len() as u32
    }

    pub fn output_rows(&self, output: usize) -> u32 {
        self.output_rows[output]
    }

    /// Output ordinal and row within it of a source row, or `(u32::MAX, u32::MAX)` if no output
    /// keeps the row. No output has ordinal `u32::MAX`, so a removed row matches no output.
    #[inline]
    pub fn destination(&self, source: usize, row: u32) -> (u32, u32) {
        let map = &self.sources[source];
        (map.dest_ord[row as usize], map.dest_row[row as usize])
    }

    /// Rows of `source` that some output keeps.
    #[inline]
    pub fn kept_rows(&self, source: usize) -> u32 {
        self.sources[source].kept_rows
    }

    /// The output receiving all original rows of `source`, or `None` if any were
    /// removed, the rows were split across outputs, or the source was empty.
    #[inline]
    pub fn single_output(&self, source: usize) -> Option<usize> {
        self.sources[source].single_output.map(|o| o as usize)
    }

    /// Whether every row of `source` lands in output `dest_ord`.
    #[inline]
    pub fn fully_in(&self, source: usize, dest_ord: usize) -> bool {
        let map = &self.sources[source];
        map.dest_row.is_empty() || map.single_output == Some(dest_ord as u32)
    }

    /// Rows of `source` that land in output `dest_ord`.
    pub fn rows_in(&self, source: usize, dest_ord: usize) -> u32 {
        let target = dest_ord as u32;
        let entries = &self.sources[source].rows_per_output;
        match entries.binary_search_by_key(&target, |&(ord, _)| ord) {
            Ok(idx) => entries[idx].1,
            Err(_) => 0,
        }
    }

    /// Whether any row of `source` lands in `outputs`.
    #[inline]
    pub fn has_rows_in_range(&self, source: usize, outputs: Range<usize>) -> bool {
        if outputs.start >= outputs.end {
            return false;
        }
        let start = u32::try_from(outputs.start).unwrap_or(u32::MAX);
        let end = u32::try_from(outputs.end).unwrap_or(u32::MAX);
        let entries = &self.sources[source].rows_per_output;
        let idx = entries.partition_point(|&(ord, _)| ord < start);
        entries.get(idx).is_some_and(|&(ord, _)| ord < end)
    }

    /// Lineage ranges of `output` in output row order.
    pub fn output_lineage(&self, output: usize) -> &[SourceRows] {
        &self.outputs[output]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(source: u32, range: Range<u32>) -> SourceRows {
        SourceRows {
            source,
            rows: range,
        }
    }

    #[test]
    fn test_mapping_assigns_every_row_once() {
        let mapping = RowMapping::build(&[5, 3], vec![
            vec![rows(0, 0..2), rows(1, 0..1), rows(0, 2..3)],
            vec![rows(1, 1..3), rows(0, 3..5)],
        ])
        .unwrap();
        assert_eq!(mapping.num_outputs(), 2);
        assert_eq!(mapping.output_rows(0), 4);
        assert_eq!(mapping.output_rows(1), 4);
        assert_eq!(mapping.destination(0, 0), (0, 0));
        assert_eq!(mapping.destination(0, 1), (0, 1));
        assert_eq!(mapping.destination(1, 0), (0, 2));
        assert_eq!(mapping.destination(0, 2), (0, 3));
        assert_eq!(mapping.destination(1, 1), (1, 0));
        assert_eq!(mapping.destination(0, 4), (1, 3));
        assert!(!mapping.fully_in(0, 0));
        assert_eq!(mapping.rows_in(0, 0), 3);
        assert_eq!(mapping.rows_in(0, 1), 2);
        assert_eq!(mapping.output_lineage(1), &[rows(1, 1..3), rows(0, 3..5)]);
    }

    #[test]
    fn test_mapping_rejects_incomplete_or_duplicate_lineage() {
        assert!(RowMapping::build(&[2], vec![vec![rows(0, 0..1)]]).is_err());
        assert!(RowMapping::build(&[2], vec![vec![rows(0, 0..2), rows(0, 1..2)]]).is_err());
        assert!(RowMapping::build(&[2], vec![vec![rows(0, 0..3)]]).is_err());
        assert!(RowMapping::build(&[2], vec![vec![rows(1, 0..1)]]).is_err());
        assert!(RowMapping::build(&[2], vec![vec![rows(0, 1..1), rows(0, 0..2)]]).is_err());
        let fully = RowMapping::build(&[2], vec![vec![rows(0, 0..2)]]).unwrap();
        assert!(fully.fully_in(0, 0));
        assert_eq!(fully.single_output(0), Some(0));
    }

    #[test]
    fn test_mapping_leaves_out_removed_rows() {
        // Source 0 loses rows 1 and 4; source 1 loses every row.
        let lineage = || vec![vec![rows(0, 0..1), rows(0, 2..4)]];
        let mapping = RowMapping::build_with_removed(&[5, 2], lineage(), 4).unwrap();
        assert_eq!(mapping.output_rows(0), 3);
        assert_eq!(mapping.destination(0, 0), (0, 0));
        assert_eq!(mapping.destination(0, 3), (0, 2));
        assert_eq!(mapping.destination(0, 1), (u32::MAX, u32::MAX));
        assert_eq!(mapping.destination(1, 0), (u32::MAX, u32::MAX));
        assert_eq!((mapping.kept_rows(0), mapping.kept_rows(1)), (3, 0));
        assert_eq!((mapping.rows_in(0, 0), mapping.rows_in(1, 0)), (3, 0));
        assert!(mapping.has_rows_in_range(0, 0..1));
        assert!(!mapping.has_rows_in_range(0, 1..2));
        assert!(!mapping.has_rows_in_range(1, 0..1));
        // Neither source lands whole in the output.
        assert_eq!(mapping.single_output(0), None);
        assert!(!mapping.fully_in(0, 0) && !mapping.fully_in(1, 0));
        for removed in [0, 3, 5] {
            assert!(RowMapping::build_with_removed(&[5, 2], lineage(), removed).is_err());
        }
    }

    #[test]
    fn test_mapping_supports_more_than_u16_max_outputs() {
        let num_outputs = u16::MAX as usize + 100;
        let outputs: Vec<Vec<SourceRows>> = (0..num_outputs as u32)
            .map(|o| vec![rows(0, o..(o + 1))])
            .collect();
        let mapping = RowMapping::build(&[num_outputs as u32], outputs).unwrap();
        assert_eq!(mapping.num_outputs(), num_outputs);
        let last = (num_outputs - 1) as u32;
        assert_eq!(mapping.destination(0, last), (last, 0));
        assert_eq!(mapping.rows_in(0, last as usize), 1);
        assert!(!mapping.fully_in(0, last as usize));
        assert_eq!(mapping.single_output(0), None);
    }
}
