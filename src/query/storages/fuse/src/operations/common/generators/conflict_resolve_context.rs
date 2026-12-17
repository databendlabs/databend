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

use std::collections::HashMap;
use std::collections::HashSet;
use std::ops::Range;

use databend_common_expression::TableSchemaRef;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableSnapshot;

#[allow(clippy::large_enum_variant)]
#[derive(Clone, serde::Serialize, serde::Deserialize, Debug, PartialEq)]
pub enum ConflictResolveContext {
    None,
    AppendOnly((SnapshotMerged, TableSchemaRef)),
    ModifiedSegmentExistsInLatest(SnapshotChanges),
    RefreshSegments(HashMap<usize, RefreshSegmentChange>),
}

impl ConflictResolveContext {
    pub fn logical_insert_rows(&self, deleted_rows: u64) -> u64 {
        match self {
            ConflictResolveContext::None | ConflictResolveContext::RefreshSegments(_) => 0,
            ConflictResolveContext::AppendOnly((merged, _)) => merged.merged_statistics.row_count,
            ConflictResolveContext::ModifiedSegmentExistsInLatest(changes) => changes
                .merged_statistics
                .row_count
                .saturating_add(deleted_rows)
                .saturating_sub(changes.removed_statistics.row_count),
        }
    }

    pub fn is_latest_snapshot_append_only(
        base: &TableSnapshot,
        latest: &TableSnapshot,
    ) -> Option<Range<usize>> {
        let base_segments = &base.segments;
        let latest_segments = &latest.segments;

        let base_segments_len = base_segments.len();
        let latest_segments_len = latest_segments.len();

        if latest_segments_len >= base_segments_len
            && base_segments[0..base_segments_len]
                == latest_segments[(latest_segments_len - base_segments_len)..latest_segments_len]
        {
            Some(0..(latest_segments_len - base_segments_len))
        } else {
            None
        }
    }

    pub fn is_modified_segments_exists_in_latest(
        base_segments: &[Location],
        latest_segments: &[Location],
        replaced_segments: &HashMap<usize, Location>,
        removed_segments: &[usize],
    ) -> Option<(Vec<usize>, HashMap<usize, Location>)> {
        let latest_segments = latest_segments
            .iter()
            .enumerate()
            .map(|(i, x)| (x, i))
            .collect::<HashMap<_, usize>>();
        let mut removed = Vec::with_capacity(removed_segments.len());
        for removed_segment in removed_segments {
            let removed_segment = &base_segments[*removed_segment];
            {
                let position = latest_segments.get(removed_segment)?;
                removed.push(*position);
            }
        }

        let mut replaced = HashMap::with_capacity(replaced_segments.len());
        for (position, location) in replaced_segments {
            let origin_segment = &base_segments[*position];
            {
                let position = latest_segments.get(origin_segment)?;
                replaced.insert(*position, location.clone());
            }
        }
        Some((removed, replaced))
    }

    /// Maps refreshed segments from `base_segments` onto `latest_segments`, silently skipping
    /// any segment that was concurrently replaced or removed (e.g. by auto-compact or DML).
    pub fn resolve_refresh_segments<'a>(
        base_segments: &[Location],
        latest_segments: &[Location],
        replaced_segments: &'a HashMap<usize, RefreshSegmentChange>,
    ) -> Vec<(usize, &'a RefreshSegmentChange)> {
        let latest_positions = latest_segments
            .iter()
            .enumerate()
            .map(|(i, loc)| (loc, i))
            .collect::<HashMap<_, usize>>();
        let mut surviving = Vec::with_capacity(replaced_segments.len());
        for (&base_pos, change) in replaced_segments {
            if let Some(origin_segment) = base_segments.get(base_pos)
                && let Some(&latest_pos) = latest_positions.get(origin_segment)
            {
                surviving.push((latest_pos, change));
            }
        }
        surviving
    }

    pub fn merge_segments(
        mut base_segments: Vec<Location>,
        appended_segments: Vec<Location>,
        replaced_segments: HashMap<usize, Location>,
        removed_segment_indexes: Vec<usize>,
    ) -> Vec<Location> {
        replaced_segments
            .into_iter()
            .for_each(|(k, v)| base_segments[k] = v);

        let mut blanks = removed_segment_indexes;
        blanks.sort_unstable();
        let mut merged_segments =
            Vec::with_capacity(base_segments.len() + appended_segments.len() - blanks.len());
        if !blanks.is_empty() {
            let mut last = 0;
            for blank in blanks {
                merged_segments.extend_from_slice(&base_segments[last..blank]);
                last = blank + 1;
            }
            merged_segments.extend_from_slice(&base_segments[last..]);
        } else {
            merged_segments = base_segments;
        }

        appended_segments
            .into_iter()
            .chain(merged_segments)
            .collect()
    }
}

#[derive(Clone, serde::Serialize, serde::Deserialize, Debug, PartialEq, Default)]
pub struct SnapshotChanges {
    pub appended_segments: Vec<Location>,
    pub replaced_segments: HashMap<usize, Location>,
    pub removed_segment_indexes: Vec<usize>,

    pub merged_statistics: Statistics,
    pub removed_statistics: Statistics,
}

impl SnapshotChanges {
    pub fn check_intersect(&self, other: &SnapshotChanges) -> bool {
        if Self::is_slice_intersect(&self.appended_segments, &other.appended_segments) {
            return true;
        }
        for o in &other.replaced_segments {
            if self.replaced_segments.contains_key(o.0) {
                return true;
            }
        }
        Self::is_slice_intersect(
            &self.removed_segment_indexes,
            &other.removed_segment_indexes,
        )
    }

    fn is_slice_intersect<T: Eq + std::hash::Hash>(l: &[T], r: &[T]) -> bool {
        let (l, r) = if l.len() > r.len() { (l, r) } else { (r, l) };
        let l = l.iter().collect::<HashSet<_>>();
        for x in r {
            if l.contains(x) {
                return true;
            }
        }
        false
    }
}

#[derive(Clone, serde::Serialize, serde::Deserialize, Debug, PartialEq)]
pub struct SnapshotMerged {
    pub merged_segments: Vec<Location>,
    pub merged_statistics: Statistics,
}

#[derive(Clone, serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
pub struct RefreshSegmentChange {
    pub location: Location,
    /// Signed deltas for `[perfect_block_count, index_size, bloom, ngram, inverted, vector,
    /// spatial, virtual_column_size, virtual_block_count, compressed_byte_size,
    /// uncompressed_byte_size]`.
    pub stats_delta: [i64; 11],
}

impl RefreshSegmentChange {
    pub fn new(location: Location, origin: &Statistics, new: &Statistics) -> Self {
        let d = |a: u64, b: u64| {
            (b as i128 - a as i128).clamp(i64::MIN as i128, i64::MAX as i128) as i64
        };
        let opt = |a: Option<u64>, b: Option<u64>| d(a.unwrap_or_default(), b.unwrap_or_default());
        Self {
            location,
            stats_delta: [
                d(origin.perfect_block_count, new.perfect_block_count),
                d(origin.index_size, new.index_size),
                opt(origin.bloom_index_size, new.bloom_index_size),
                opt(origin.ngram_index_size, new.ngram_index_size),
                opt(origin.inverted_index_size, new.inverted_index_size),
                opt(origin.vector_index_size, new.vector_index_size),
                opt(origin.spatial_index_size, new.spatial_index_size),
                opt(origin.virtual_column_size, new.virtual_column_size),
                opt(origin.virtual_block_count, new.virtual_block_count),
                d(origin.compressed_byte_size, new.compressed_byte_size),
                d(origin.uncompressed_byte_size, new.uncompressed_byte_size),
            ],
        }
    }

    pub fn apply_to(&self, target: &mut Statistics) {
        let add = |cur: u64, delta: i64| {
            if delta >= 0 {
                cur.saturating_add(delta as u64)
            } else {
                cur.saturating_sub(delta.unsigned_abs())
            }
        };
        let apply_opt = |cur: &mut Option<u64>, delta: i64| {
            let v = add(cur.unwrap_or_default(), delta);
            *cur = (v > 0).then_some(v);
        };
        let d = &self.stats_delta;
        target.perfect_block_count = add(target.perfect_block_count, d[0]).min(target.block_count);
        target.index_size = add(target.index_size, d[1]);
        apply_opt(&mut target.bloom_index_size, d[2]);
        apply_opt(&mut target.ngram_index_size, d[3]);
        apply_opt(&mut target.inverted_index_size, d[4]);
        apply_opt(&mut target.vector_index_size, d[5]);
        apply_opt(&mut target.spatial_index_size, d[6]);
        apply_opt(&mut target.virtual_column_size, d[7]);
        apply_opt(&mut target.virtual_block_count, d[8]);
        target.compressed_byte_size = add(target.compressed_byte_size, d[9]);
        target.uncompressed_byte_size = add(target.uncompressed_byte_size, d[10]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seg(name: &str) -> Location {
        (name.to_string(), 1)
    }

    fn stats_with(
        inv: Option<u64>,
        vec: Option<u64>,
        spa: Option<u64>,
        bloom: Option<u64>,
    ) -> Statistics {
        Statistics {
            block_count: 10,
            perfect_block_count: 4,
            index_size: bloom.unwrap_or(0),
            bloom_index_size: bloom,
            inverted_index_size: inv,
            vector_index_size: vec,
            spatial_index_size: spa,
            ..Default::default()
        }
    }

    #[test]
    fn test_resolve_refresh_segments_append_partial_and_full_supersession() {
        let base = vec![seg("s0"), seg("s1"), seg("s2")];
        let mut replaced = HashMap::new();
        replaced.insert(
            0,
            RefreshSegmentChange::new(
                seg("s0_ref"),
                &stats_with(Some(10), None, None, Some(5)),
                &stats_with(Some(40), Some(20), Some(15), Some(8)),
            ),
        );
        replaced.insert(
            2,
            RefreshSegmentChange::new(
                seg("s2_ref"),
                &stats_with(Some(50), Some(30), None, None),
                &stats_with(Some(35), Some(30), None, None),
            ),
        );

        // Concurrent append shifts base segments to the right; both refreshed segments survive.
        let latest_append = vec![seg("new_append"), seg("s0"), seg("s1"), seg("s2")];
        let mut surviving =
            ConflictResolveContext::resolve_refresh_segments(&base, &latest_append, &replaced);
        surviving.sort_by_key(|(pos, _)| *pos);
        assert_eq!(surviving.len(), 2);
        assert_eq!(surviving[0].0, 1);
        assert_eq!(surviving[1].0, 3);

        // Concurrent DML/compaction supersedes s0 while s2 survives with a negative delta.
        let latest_partial = vec![seg("compacted_s0"), seg("s1"), seg("s2")];
        let surviving =
            ConflictResolveContext::resolve_refresh_segments(&base, &latest_partial, &replaced);
        assert_eq!(surviving.len(), 1);
        assert_eq!(surviving[0].0, 2);
        assert_eq!(surviving[0].1.location, seg("s2_ref"));

        let mut summary = stats_with(Some(100), Some(50), Some(10), Some(20));
        surviving[0].1.apply_to(&mut summary);
        assert_eq!(summary.inverted_index_size, Some(85));
        assert_eq!(summary.vector_index_size, Some(50));
        assert_eq!(summary.spatial_index_size, Some(10));

        // Applying positive deltas updates all index counters accurately.
        replaced[&0].apply_to(&mut summary);
        assert_eq!(summary.inverted_index_size, Some(115));
        assert_eq!(summary.vector_index_size, Some(70));
        assert_eq!(summary.spatial_index_size, Some(25));
        assert_eq!(summary.bloom_index_size, Some(23));
        assert_eq!(summary.index_size, 23);

        // All refreshed segments superseded -> empty surviving list (clean no-op).
        let latest_all_gone = vec![seg("compacted_all")];
        assert!(
            ConflictResolveContext::resolve_refresh_segments(&base, &latest_all_gone, &replaced)
                .is_empty()
        );

        // Byte-size deltas (e.g. `_cg/` append during REFRESH STORED COLUMN) update summary sizes.
        let origin = Statistics {
            compressed_byte_size: 1000,
            uncompressed_byte_size: 4000,
            ..Default::default()
        };
        let refreshed = Statistics {
            compressed_byte_size: 1120,
            uncompressed_byte_size: 4500,
            ..Default::default()
        };
        let delta = RefreshSegmentChange::new(seg("s_cg"), &origin, &refreshed);
        let mut target = Statistics {
            compressed_byte_size: 5000,
            uncompressed_byte_size: 20000,
            ..Default::default()
        };
        delta.apply_to(&mut target);
        assert_eq!(target.compressed_byte_size, 5120);
        assert_eq!(target.uncompressed_byte_size, 20500);
    }
}
