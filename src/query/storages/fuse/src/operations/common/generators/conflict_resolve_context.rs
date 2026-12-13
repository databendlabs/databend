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
    RefreshSegments(RefreshSnapshotChanges),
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

#[derive(Clone, serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Default)]
pub struct RefreshSegmentStats {
    pub perfect_block_count: u64,
    pub index_size: u64,
    pub bloom_index_size: u64,
    pub ngram_index_size: u64,
    pub inverted_index_size: u64,
    pub vector_index_size: u64,
    pub spatial_index_size: u64,
    pub virtual_column_size: u64,
    pub virtual_block_count: u64,
}

impl RefreshSegmentStats {
    pub fn from_statistics(stats: &Statistics) -> Self {
        Self {
            perfect_block_count: stats.perfect_block_count,
            index_size: stats.index_size,
            bloom_index_size: stats.bloom_index_size.unwrap_or_default(),
            ngram_index_size: stats.ngram_index_size.unwrap_or_default(),
            inverted_index_size: stats.inverted_index_size.unwrap_or_default(),
            vector_index_size: stats.vector_index_size.unwrap_or_default(),
            spatial_index_size: stats.spatial_index_size.unwrap_or_default(),
            virtual_column_size: stats.virtual_column_size.unwrap_or_default(),
            virtual_block_count: stats.virtual_block_count.unwrap_or_default(),
        }
    }

    pub fn apply_delta_to(&self, new: &Self, target: &mut Statistics) {
        fn apply_opt(cur: &mut Option<u64>, origin: u64, new: u64) {
            let updated = cur
                .unwrap_or_default()
                .saturating_add(new)
                .saturating_sub(origin);
            *cur = (updated > 0).then_some(updated);
        }

        target.perfect_block_count = target
            .perfect_block_count
            .saturating_add(new.perfect_block_count)
            .saturating_sub(self.perfect_block_count)
            .min(target.block_count);
        target.index_size = target
            .index_size
            .saturating_add(new.index_size)
            .saturating_sub(self.index_size);
        apply_opt(
            &mut target.bloom_index_size,
            self.bloom_index_size,
            new.bloom_index_size,
        );
        apply_opt(
            &mut target.ngram_index_size,
            self.ngram_index_size,
            new.ngram_index_size,
        );
        apply_opt(
            &mut target.inverted_index_size,
            self.inverted_index_size,
            new.inverted_index_size,
        );
        apply_opt(
            &mut target.vector_index_size,
            self.vector_index_size,
            new.vector_index_size,
        );
        apply_opt(
            &mut target.spatial_index_size,
            self.spatial_index_size,
            new.spatial_index_size,
        );
        apply_opt(
            &mut target.virtual_column_size,
            self.virtual_column_size,
            new.virtual_column_size,
        );
        apply_opt(
            &mut target.virtual_block_count,
            self.virtual_block_count,
            new.virtual_block_count,
        );
    }
}

#[derive(Clone, serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq)]
pub struct RefreshSegmentChange {
    pub location: Location,
    pub origin_stats: RefreshSegmentStats,
    pub new_stats: RefreshSegmentStats,
}

#[derive(Clone, serde::Serialize, serde::Deserialize, Debug, PartialEq, Eq, Default)]
pub struct RefreshSnapshotChanges {
    pub replaced_segments: HashMap<usize, RefreshSegmentChange>,
}
