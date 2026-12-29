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

use std::collections::HashMap;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use roaring::RoaringTreemap;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

use super::invalid;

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

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Directory {
    pub live_seqs: RoaringTreemap,
    pub min_live_seq: u64,
    seq_to_seg: Vec<Route>,
}

/// Include the first block ordinal. A segment UUID pins its complete ordered
/// block list, so we can test membership without a reverse directory read.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Route {
    start: u64,
    len: u32,
    segment: u32,
    position: u32,
}

impl Directory {
    pub fn route(&self, seq: u64) -> Option<(u32, u32)> {
        let end = self.seq_to_seg.partition_point(|r| r.start <= seq);
        let r = self.seq_to_seg.get(end.checked_sub(1)?)?;
        let offset = seq - r.start;
        (offset < r.len as u64).then(|| (r.segment, r.position + offset as u32))
    }

    pub fn route_hits(
        &self,
        segments: usize,
        hits: &HashMap<u64, bool>,
    ) -> Result<Vec<HashMap<u32, bool>>> {
        let mut by_position = vec![HashMap::new(); segments];
        for (&seq, &exact) in hits {
            let (idx, position) = self
                .route(seq)
                .ok_or_else(|| invalid("missing index route"))?;
            by_position
                .get_mut(idx as usize)
                .ok_or_else(|| invalid("segment index"))?
                .insert(position, exact);
        }
        Ok(by_position)
    }

    pub fn intersects(&self, min: u64, max: u64) -> bool {
        max >= self.min_live_seq
            && (self.live_seqs.contains(min) || self.live_seqs.rank(max) > self.live_seqs.rank(min))
    }

    fn new(mut routes: Vec<(u64, u32, u32)>) -> Result<Self> {
        routes.sort_unstable();
        let mut dir = Self::default();
        for (seq, segment, position) in routes {
            if !dir.live_seqs.insert(seq) {
                return Err(invalid("duplicate block sequence"));
            }
            if let Some(r) = dir.seq_to_seg.last_mut()
                && r.segment == segment
                && r.start + r.len as u64 == seq
                && r.position + r.len == position
            {
                r.len += 1;
            } else {
                dir.seq_to_seg.push(Route {
                    start: seq,
                    len: 1,
                    segment,
                    position,
                });
            }
        }
        dir.min_live_seq = dir.live_seqs.min().unwrap_or(u64::MAX);
        Ok(dir)
    }
}

pub struct Merged {
    pub rows: Vec<(Uuid, u64, u32)>,
    pub added: Vec<(usize, u64)>,
    pub directory: Directory,
    pub next_block_seq: u64,
    pub moved: usize,
    pub removed: usize,
}

/// Consume the old UUID-ordered row groups exactly once. Reserve ordinals for
/// additions until all moves have been identified, then number just the new
/// blocks in segment order to keep the forward map run-length compressible.
pub struct DirectoryMerger<'a> {
    previous: &'a Directory,
    alignment: &'a SegmentAlignment,
    delta: &'a [(Uuid, u32, u32)],
    next: usize,
    last_old: Option<Uuid>,
    rows: Vec<(Uuid, u64, u32)>,
    added: Vec<(usize, usize)>,
    routes: Vec<(u64, u32, u32)>,
    moved: usize,
    removed: usize,
}

impl<'a> DirectoryMerger<'a> {
    pub fn new(
        previous: &'a Directory,
        alignment: &'a SegmentAlignment,
        delta: &'a [(Uuid, u32, u32)],
    ) -> Self {
        Self {
            previous,
            alignment,
            delta,
            next: 0,
            last_old: None,
            rows: vec![],
            added: vec![],
            routes: vec![],
            moved: 0,
            removed: 0,
        }
    }

    fn take_before(&mut self, bound: Option<Uuid>) {
        while let Some(&(id, segment, _)) = self.delta.get(self.next) {
            if bound.is_some_and(|b| id >= b) {
                break;
            }
            self.added.push((self.next, self.rows.len()));
            self.rows.push((id, 0, segment));
            self.next += 1;
        }
    }

    pub fn merge_old(&mut self, ids: &[Uuid], seqs: &[u64], segments: &[u32]) -> Result<()> {
        if ids.len() != seqs.len() || ids.len() != segments.len() {
            return Err(invalid("directory column length"));
        }
        for ((&id, &seq), &old) in ids.iter().zip(seqs).zip(segments) {
            if self.last_old.replace(id).is_some_and(|prev| prev >= id) {
                return Err(invalid("directory order"));
            }
            let Some((segment, position)) = self.previous.route(seq) else {
                return Err(invalid("missing route"));
            };
            if old != segment {
                return Err(invalid("inconsistent segment"));
            }
            let new = *self
                .alignment
                .old_to_new
                .get(old as usize)
                .ok_or_else(|| invalid("segment index"))?;
            self.take_before(Some(id));
            let (segment, position) = if let Some(&(other, index, ordinal)) =
                self.delta.get(self.next)
                && other == id
            {
                if new.is_some() {
                    return Err(invalid("duplicate live block"));
                }
                self.moved += 1;
                self.next += 1;
                (index, ordinal)
            } else if let Some(index) = new {
                (index, position)
            } else {
                self.removed += 1;
                continue;
            };
            self.rows.push((id, seq, segment));
            self.routes.push((seq, segment, position));
        }
        Ok(())
    }

    pub fn finish(mut self, mut next_block_seq: u64) -> Result<Merged> {
        self.take_before(None);
        self.added
            .sort_unstable_by_key(|&(i, _)| (self.delta[i].1, self.delta[i].2));
        let mut added = Vec::with_capacity(self.added.len());
        for (i, row) in self.added {
            let (_, segment, position) = self.delta[i];
            self.rows[row].1 = next_block_seq;
            self.routes.push((next_block_seq, segment, position));
            added.push((i, next_block_seq));
            next_block_seq = next_block_seq
                .checked_add(1)
                .ok_or_else(|| invalid("sequence space exhausted"))?;
        }
        Ok(Merged {
            rows: self.rows,
            added,
            directory: Directory::new(self.routes)?,
            next_block_seq,
            moved: self.moved,
            removed: self.removed,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::secondary_index::lsm::deserialize;
    use crate::secondary_index::lsm::manifest::Manifest;
    use crate::secondary_index::lsm::serialize;

    #[test]
    fn moves_keep_sequences_and_new_ids_follow_segment_order() -> Result<()> {
        let [a, b, c, d, e] = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        let old = Directory::new(vec![(7, 0, 0), (8, 0, 1), (9, 1, 0)])?;
        let align = align_segments(&[a, b], &[b, c])?;
        let delta = [(a, 1, 2), (d, 1, 1), (e, 1, 0)];
        let mut merge = DirectoryMerger::new(&old, &align, &delta);
        merge.merge_old(&[a, b], &[7, 8], &[0, 0])?;
        merge.merge_old(&[c], &[9], &[1])?;
        let out = merge.finish(1 << 32)?;
        assert_eq!((out.moved, out.removed), (1, 1));
        let disk = serialize(&Manifest {
            directory: out.directory.clone(),
            next_block_seq: out.next_block_seq,
            ..Default::default()
        })?;
        let restored: Manifest = deserialize(&disk)?;
        assert_eq!(restored.directory.live_seqs, out.directory.live_seqs);
        assert_eq!(restored.next_block_seq, (1 << 32) + 2);
        assert_eq!(restored.directory.route(7), Some((1, 2)));
        assert_eq!(out.directory.route(8), None);
        assert_eq!(out.directory.route(9), Some((0, 0)));
        assert_eq!(out.directory.route((1 << 32) + 1), Some((1, 1)));
        assert_eq!(out.rows[3], (e, 1 << 32, 1));
        assert_eq!(out.directory.seq_to_seg.len(), 3);
        let hits = HashMap::from([(7, true), (1 << 32, false)]);
        let routed = restored.directory.route_hits(2, &hits)?;
        assert!(routed[0].is_empty());
        assert_eq!(routed[1], HashMap::from([(2, true), (0, false)]));
        assert!(restored.directory.route_hits(1, &hits).is_err());
        assert!(!out.directory.intersects(10, 999));
        Ok(())
    }
}
