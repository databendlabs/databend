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

//! One pass over the old directory that yields the new one and the blocks to index.

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use uuid::Uuid;

/// How the segment dictionary of the old directory maps onto the new one.
#[derive(Debug, PartialEq, Eq)]
pub struct SegmentAlignment {
    /// The new `segment_idx` of every old one; `None` for a segment that is gone.
    pub old_to_new: Vec<Option<u32>>,
    /// The new `segment_idx` of the segments the old directory does not cover.
    pub delta: Vec<u32>,
}

/// Aligns two strictly ascending segment dictionaries by UUID.
pub fn align_segments(old: &[Uuid], new: &[Uuid]) -> Result<SegmentAlignment> {
    let index = |i: usize| {
        u32::try_from(i).map_err(|_| ErrorCode::Internal("too many segments in block directory"))
    };
    let mut old_to_new = Vec::with_capacity(old.len());
    let mut delta = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < old.len() || j < new.len() {
        match (old.get(i), new.get(j)) {
            (Some(o), Some(n)) if o == n => {
                old_to_new.push(Some(index(j)?));
                i += 1;
                j += 1;
            }
            (Some(o), Some(n)) if o < n => {
                old_to_new.push(None);
                i += 1;
            }
            (Some(_), None) => {
                old_to_new.push(None);
                i += 1;
            }
            (_, Some(_)) => {
                delta.push(index(j)?);
                j += 1;
            }
            (None, None) => unreachable!(),
        }
    }
    Ok(SegmentAlignment { old_to_new, delta })
}

/// Merges the rows of the old `blocks` file, read in order and in chunks, with the blocks of
/// the delta segments, sorted by block ID, into the rows of the new `blocks` file.
///
/// A block is matched by ID before an old row is dropped for a segment that is gone: a
/// block moved to a new segment keeps its index rows, and only the blocks found in the
/// delta segments alone are indexed.
pub struct DirectoryMerger<'a> {
    old_to_new: &'a [Option<u32>],
    /// `(block_id, new segment_idx)` of every block of the delta segments.
    delta: &'a [(Uuid, u32)],
    next_delta: usize,
    last_old: Option<Uuid>,
    /// Positions in `delta` of the blocks to index.
    added: Vec<usize>,
}

impl<'a> DirectoryMerger<'a> {
    pub fn new(old_to_new: &'a [Option<u32>], delta: &'a [(Uuid, u32)]) -> Result<Self> {
        if !delta.is_sorted_by(|a, b| a.0 < b.0) {
            return Err(ErrorCode::Internal(
                "blocks of the delta segments are not sorted by unique block id",
            ));
        }
        Ok(Self {
            old_to_new,
            delta,
            next_delta: 0,
            last_old: None,
            added: Vec::new(),
        })
    }

    /// Takes the delta blocks before `bound`, or all of them, into `out`.
    fn take_delta_before(&mut self, bound: Option<Uuid>, out: &mut Vec<(Uuid, u32)>) {
        while let Some(&(id, segment_idx)) = self.delta.get(self.next_delta) {
            if bound.is_some_and(|bound| id >= bound) {
                break;
            }
            out.push((id, segment_idx));
            self.added.push(self.next_delta);
            self.next_delta += 1;
        }
    }

    /// Merges the next chunk of old rows into `out`, which then holds the new rows that come
    /// before every row of later chunks.
    pub fn merge_old(
        &mut self,
        ids: &[Uuid],
        segment_idx: &[u32],
        out: &mut Vec<(Uuid, u32)>,
    ) -> Result<()> {
        for (&id, &old_idx) in ids.iter().zip(segment_idx) {
            if self.last_old.is_some_and(|last| last >= id) {
                return Err(ErrorCode::StorageOther(format!(
                    "block directory is not sorted by unique block id at {id}"
                )));
            }
            self.last_old = Some(id);
            self.take_delta_before(Some(id), out);
            if let Some(&(delta_id, new_idx)) = self.delta.get(self.next_delta) {
                if delta_id == id {
                    // Moved, or in a segment rewritten without touching the indexed column.
                    out.push((id, new_idx));
                    self.next_delta += 1;
                    continue;
                }
            }
            let new_idx = self.old_to_new.get(old_idx as usize).ok_or_else(|| {
                ErrorCode::StorageOther(format!(
                    "block directory points block {id} at segment {old_idx}, beyond its {} segments",
                    self.old_to_new.len()
                ))
            })?;
            if let Some(new_idx) = new_idx {
                out.push((id, *new_idx));
            }
        }
        Ok(())
    }

    /// Takes the remaining delta blocks into `out`, and returns the positions in `delta` of
    /// the blocks the old directory does not cover.
    pub fn finish(mut self, out: &mut Vec<(Uuid, u32)>) -> Vec<usize> {
        self.take_delta_before(None, out);
        self.added
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    /// Example of the spec: `G3 = [C]` is rewritten to `G4 = [C, D]`, and `G0 = [E]`, the
    /// first segment, is removed, so the unchanged `G1 = [A, B]` moves from row 1 to row 0.
    #[test]
    fn test_merge_moves_reindexes_and_drops() -> Result<()> {
        let (g0, g1, g3, g4) = (id(10), id(11), id(13), id(14));
        let (a, b, c, d, e) = (id(1), id(2), id(3), id(4), id(5));
        let old_segments = [g0, g1, g3];
        let new_segments = [g1, g4];
        let alignment = align_segments(&old_segments, &new_segments)?;
        assert_eq!(alignment, SegmentAlignment {
            old_to_new: vec![None, Some(0), None],
            delta: vec![1],
        });

        let delta = [(c, 1), (d, 1)];
        let mut merger = DirectoryMerger::new(&alignment.old_to_new, &delta)?;
        let mut rows = Vec::new();
        // Old rows in two chunks, as from two row groups.
        merger.merge_old(&[a, b], &[1, 1], &mut rows)?;
        merger.merge_old(&[c, e], &[2, 0], &mut rows)?;
        let added = merger.finish(&mut rows);
        assert_eq!(rows, vec![(a, 0), (b, 0), (c, 1), (d, 1)]);
        assert_eq!(added, vec![1]);

        // Then G4 moves to G5 unchanged: nothing to index, but a new directory.
        let g5 = id(15);
        let alignment = align_segments(&new_segments, &[g1, g5])?;
        assert_eq!(alignment.delta, vec![1]);
        let delta = [(c, 1), (d, 1)];
        let mut merger = DirectoryMerger::new(&alignment.old_to_new, &delta)?;
        let mut moved = Vec::new();
        merger.merge_old(&[a, b, c, d], &[0, 0, 1, 1], &mut moved)?;
        assert!(merger.finish(&mut moved).is_empty());
        assert_eq!(moved, rows);
        Ok(())
    }

    #[test]
    fn test_merge_first_refresh_and_emptied_table() -> Result<()> {
        // No old directory: every block is indexed.
        let alignment = align_segments(&[], &[id(10)])?;
        let delta = [(id(1), 0), (id(2), 0)];
        let merger = DirectoryMerger::new(&alignment.old_to_new, &delta)?;
        let mut rows = Vec::new();
        assert_eq!(merger.finish(&mut rows), vec![0, 1]);
        assert_eq!(rows, delta.to_vec());

        // Every segment removed: the new directory is empty.
        let alignment = align_segments(&[id(10)], &[])?;
        let mut merger = DirectoryMerger::new(&alignment.old_to_new, &[])?;
        let mut rows = Vec::new();
        merger.merge_old(&[id(1), id(2)], &[0, 0], &mut rows)?;
        assert!(merger.finish(&mut rows).is_empty());
        assert!(rows.is_empty());
        Ok(())
    }

    #[test]
    fn test_merge_rejects_inconsistent_input() -> Result<()> {
        assert!(DirectoryMerger::new(&[], &[(id(2), 0), (id(1), 0)]).is_err());

        let old_to_new = [Some(0)];
        let mut merger = DirectoryMerger::new(&old_to_new, &[])?;
        let mut rows = Vec::new();
        assert!(
            merger
                .merge_old(&[id(2), id(1)], &[0, 0], &mut rows)
                .is_err()
        );

        let mut merger = DirectoryMerger::new(&old_to_new, &[])?;
        assert!(merger.merge_old(&[id(1)], &[1], &mut rows).is_err());
        Ok(())
    }
}
