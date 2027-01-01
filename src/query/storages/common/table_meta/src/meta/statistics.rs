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

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::hash::Hash;
use std::hash::Hasher;
use std::io::Cursor;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalSize;
use databend_common_frozen_api::FrozenAPI;
use databend_common_storage::MetaHLL;
use serde::Deserialize;
use serde::Serialize;
use siphasher::sip::SipHasher24;
use uuid::Uuid;

use crate::meta::ClusterStatistics;
use crate::meta::ColumnStatistics;
use crate::meta::CompactSegmentInfo;
use crate::meta::PackedVectorColumnStatistics;
use crate::meta::SegmentStatistics;
use crate::meta::SpatialStatistics;
use crate::meta::VectorColumnStatistics;
use crate::meta::VectorDistanceType;
use crate::meta::add_sum_statistics;
use crate::meta::format::MetaEncoding;
use crate::meta::format::compress;
use crate::meta::format::encode;
use crate::meta::format::read_and_deserialize;
use crate::table::ClusterType;
use crate::table::HILBERT_CLUSTER_DIMENSIONS;

pub type FormatVersion = u64;
pub type SnapshotId = Uuid;
pub type Location = (String, FormatVersion);
pub type ClusterKey = (u32, String);
pub type StatisticsOfColumns = HashMap<ColumnId, ColumnStatistics>;
pub type StatisticsOfSpatialColumns = HashMap<ColumnId, SpatialStatistics>;
pub type StatisticsOfVectorColumns =
    HashMap<(ColumnId, VectorDistanceType), VectorColumnStatistics>;
pub type PackedStatisticsOfVectorColumns =
    HashMap<(ColumnId, VectorDistanceType), PackedVectorColumnStatistics>;
pub type BlockHLL = HashMap<ColumnId, MetaHLL>;
pub type BlockTopN = HashMap<ColumnId, ColumnTopN>;
pub type BlockCountMinSketch = HashMap<ColumnId, ColumnCountMinSketch>;
pub type RawBlockHLL = Vec<u8>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterKeyInfo {
    pub cluster_key: ClusterKey,
    pub cluster_type: ClusterType,
}

impl ClusterKeyInfo {
    pub fn new(cluster_key: ClusterKey, cluster_type: ClusterType) -> Self {
        Self {
            cluster_key,
            cluster_type,
        }
    }

    pub fn cluster_key_id(&self) -> u32 {
        self.cluster_key.0
    }
}

/// Read reusable cluster bounds from the existing named BlockMeta encoding without
/// constructing unrelated metadata. `None` asks the caller to use the full decoder
/// for legacy bincode or column-domain inference. No new persisted format is involved.
pub fn read_cluster_stats(
    segment: &CompactSegmentInfo,
    key_id: u32,
) -> Result<Option<Vec<ClusterStatistics>>> {
    // Read only this field from the existing named encoding; skip unrelated metadata.
    #[derive(Deserialize)]
    struct ClusterStatsOpt {
        cluster_stats: Option<ClusterStatistics>,
    }

    let raw = &segment.raw_block_metas;
    if matches!(raw.encoding, MetaEncoding::Bincode)
        || segment
            .summary
            .cluster_stats
            .as_ref()
            .is_none_or(|stats| stats.cluster_key_id != key_id)
    {
        return Ok(None);
    }
    let blocks: Vec<ClusterStatsOpt> = read_and_deserialize(
        &mut raw.bytes.as_slice(),
        raw.bytes.len() as u64,
        &raw.encoding,
        &raw.compression,
    )?;
    let mut stats = Vec::with_capacity(blocks.len());
    for block in blocks {
        let Some(value) = block.cluster_stats else {
            return Ok(None);
        };
        if value.cluster_key_id != key_id {
            return Ok(None);
        }
        stats.push(value);
    }
    Ok(Some(stats))
}

/// Return the trailing Hilbert MBR bounds when the persisted layout is valid.
/// Linear partition dimensions may precede the Hilbert dimensions; callers must
/// already have established that the table uses Hilbert clustering.
pub fn valid_cluster_stats_hilbert_minmax(
    stats: &ClusterStatistics,
    expected_dim_len: usize,
) -> Option<(&[Scalar], &[Scalar])> {
    let min = stats.min();
    let max = stats.max();
    if min.len() != max.len() || min.len() < expected_dim_len {
        return None;
    }
    let start = min.len() - expected_dim_len;
    let min = &min[start..];
    let max = &max[start..];
    if min
        .iter()
        .zip(max)
        .any(|(min, max)| min.as_ref().cmp(&max.as_ref()) == Ordering::Greater)
    {
        return None;
    }
    Some((min, max))
}

/// Conservative scalar-key overlap check; incomplete stats are treated as overlapping.
pub fn cluster_stats_scalar_overlap(left: &ClusterStatistics, right: &ClusterStatistics) -> bool {
    let left_min = left.min();
    let left_max = left.max();
    let right_min = right.min();
    let right_max = right.max();
    if left_min.len() != left_max.len()
        || right_min.len() != right_max.len()
        || left_min.len() != right_min.len()
    {
        return true;
    }

    scalar_tuple_cmp(left_min, right_max) != Ordering::Greater
        && scalar_tuple_cmp(right_min, left_max) != Ordering::Greater
}

/// One side of a column range while it is being reduced.
enum ReducedBound {
    /// No input has contributed a value yet.
    NoValues,
    Known(Scalar),
    /// An input with values does not know its bound on this side.
    Unknown,
}

impl ReducedBound {
    fn merge(&mut self, bound: &Scalar, keep: Ordering) {
        *self = match (std::mem::replace(self, ReducedBound::Unknown), bound) {
            (ReducedBound::Unknown, _) | (_, Scalar::Null) => ReducedBound::Unknown,
            (ReducedBound::NoValues, bound) => ReducedBound::Known(bound.clone()),
            (ReducedBound::Known(current), bound) => {
                if bound.cmp(&current) == keep {
                    ReducedBound::Known(bound.clone())
                } else {
                    ReducedBound::Known(current)
                }
            }
        };
    }

    fn into_scalar(self) -> Scalar {
        match self {
            ReducedBound::Known(bound) => bound,
            ReducedBound::NoValues | ReducedBound::Unknown => Scalar::Null,
        }
    }
}

/// Reduce the statistics of one column over several sets of rows into the
/// statistics of the column over all of them.
///
/// An input with both bounds null holds no non-null value and leaves the range
/// alone: writers store the lower bound of every column that has a value, down
/// to the elements of an Array or a Map. An input with one null bound has
/// values and does not know that side, so the reduced bound on that side is
/// unknown as well, i.e. null.
pub fn merge_column_statistics<'a>(
    inputs: impl IntoIterator<Item = &'a ColumnStatistics>,
) -> ColumnStatistics {
    let mut min = ReducedBound::NoValues;
    let mut max = ReducedBound::NoValues;
    let mut null_count = 0;
    let mut in_memory_size = 0;
    let mut distinct_of_values = Some(0);
    // The sum is known only if the sum of every input is.
    let mut sum = None;
    let mut first = true;

    for stats in inputs {
        sum = if first {
            stats.sum.clone()
        } else {
            sum.zip(stats.sum.as_ref())
                .and_then(|(sum, other)| add_sum_statistics(&sum, other))
        };
        first = false;
        null_count += stats.null_count;
        in_memory_size += stats.in_memory_size;
        distinct_of_values = distinct_of_values
            .zip(stats.distinct_of_values)
            .map(|(sum, ndv)| sum + ndv);
        if stats.min.is_null() && stats.max.is_null() {
            continue;
        }
        min.merge(&stats.min, Ordering::Less);
        max.merge(&stats.max, Ordering::Greater);
    }

    ColumnStatistics::new(
        min.into_scalar(),
        max.into_scalar(),
        null_count,
        in_memory_size,
        distinct_of_values,
    )
    .with_sum(sum)
}

pub fn reduce_cluster_statistics<T: Borrow<Option<ClusterStatistics>>>(
    cluster_stats: &[T],
    cluster_key_info: Option<&ClusterKeyInfo>,
) -> Option<ClusterStatistics> {
    let cluster_key_info = cluster_key_info?;
    let cluster_key_id = cluster_key_info.cluster_key_id();
    let cluster_type = cluster_key_info.cluster_type;
    if cluster_stats.is_empty() {
        return None;
    }

    let mut min_stats = Vec::with_capacity(cluster_stats.len());
    let mut max_stats = Vec::with_capacity(cluster_stats.len());
    let mut levels = Vec::with_capacity(cluster_stats.len());
    for stats in cluster_stats {
        let stats = stats.borrow().as_ref()?;
        if stats.cluster_key_id != cluster_key_id {
            return None;
        }
        min_stats.push(stats.min().as_slice());
        max_stats.push(stats.max().as_slice());
        levels.push(stats.level);
    }

    let (min, max) = reduce_cluster_min_max(&min_stats, &max_stats, cluster_type)?;
    let level = levels.into_iter().max().unwrap_or(0);
    Some(ClusterStatistics::new(cluster_key_id, min, max, level))
}

pub fn reduce_cluster_min_max(
    min_stats: &[&[Scalar]],
    max_stats: &[&[Scalar]],
    cluster_type: ClusterType,
) -> Option<(Vec<Scalar>, Vec<Scalar>)> {
    debug_assert_eq!(min_stats.len(), max_stats.len());
    if min_stats.is_empty() {
        return None;
    }

    match cluster_type {
        ClusterType::Linear => {
            let min = min_stats
                .iter()
                .copied()
                .min_by(|left, right| scalar_tuple_cmp(left, right))?
                .to_vec();
            let max = max_stats
                .iter()
                .copied()
                .max_by(|left, right| scalar_tuple_cmp(left, right))?
                .to_vec();
            Some((min, max))
        }
        ClusterType::Hilbert => {
            if min_stats.len() != max_stats.len()
                || min_stats.iter().zip(max_stats).any(|(min, max)| {
                    min.len() != HILBERT_CLUSTER_DIMENSIONS
                        || max.len() != HILBERT_CLUSTER_DIMENSIONS
                        || min
                            .iter()
                            .zip(*max)
                            .any(|(min, max)| min.as_ref().cmp(&max.as_ref()) == Ordering::Greater)
                })
            {
                return None;
            }

            let mut min = min_stats[0].to_vec();
            let mut max = max_stats[0].to_vec();
            for (next_min, next_max) in min_stats.iter().zip(max_stats).skip(1) {
                for dimension in 0..HILBERT_CLUSTER_DIMENSIONS {
                    if next_min[dimension].as_ref().cmp(&min[dimension].as_ref()) == Ordering::Less
                    {
                        min[dimension] = next_min[dimension].clone();
                    }
                    if next_max[dimension].as_ref().cmp(&max[dimension].as_ref())
                        == Ordering::Greater
                    {
                        max[dimension] = next_max[dimension].clone();
                    }
                }
            }
            Some((min, max))
        }
    }
}

fn scalar_tuple_cmp(left: &[Scalar], right: &[Scalar]) -> Ordering {
    left.iter()
        .map(Scalar::as_ref)
        .cmp(right.iter().map(Scalar::as_ref))
}

const COUNT_MIN_SKETCH_WIDTH: usize = 2048;
const MAX_COUNT_MIN_SKETCH_WIDTH: usize = 1 << 20;
const COUNT_MIN_SKETCH_DEPTH: usize = 5;
const MIN_COUNT_MIN_SKETCH_ERROR_RATE: f64 = 2.0 / MAX_COUNT_MIN_SKETCH_WIDTH as f64;
const MAX_COUNT_MIN_SKETCH_ERROR_RATE: f64 = 1.0;

const COUNT_MIN_SKETCH_HASH0_KEY0_V1: u64 = 0x459b_4c9e_5d6e_f817_u64;
const COUNT_MIN_SKETCH_HASH0_KEY1_V1: u64 = 0x7d31_8741_1d8c_2f23_u64;
const COUNT_MIN_SKETCH_HASH1_KEY0_V1: u64 = 0xd7a6_5b21_f07c_3e91_u64;
const COUNT_MIN_SKETCH_HASH1_KEY1_V1: u64 = 0x238f_9c4d_6b15_a0e7_u64;

#[derive(Serialize, Deserialize, Clone, Debug, Default, FrozenAPI)]
pub struct ColumnTopN {
    #[serde(default)]
    pub capacity: usize,
    pub values: Vec<ColumnTopNEntry>,
    #[serde(skip)]
    #[doc(hidden)]
    pub min_index: Option<usize>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct ColumnTopNEntry {
    pub scalar: Scalar,
    /// Cached frequency for this scalar.
    pub count: u64,
    pub error: u64,
}

impl PartialOrd for ColumnTopNEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ColumnTopNEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.scalar
            .cmp(&other.scalar)
            .then_with(|| other.count.cmp(&self.count))
            .then_with(|| self.error.cmp(&other.error))
    }
}

impl PartialEq for ColumnTopN {
    fn eq(&self, other: &Self) -> bool {
        self.capacity == other.capacity && self.values == other.values
    }
}

impl Eq for ColumnTopN {}

impl ColumnTopN {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity,
            values: vec![],
            min_index: None,
        }
    }

    pub fn get(&self, scalar: &Scalar) -> Option<u64> {
        self.get_entry(scalar).map(|entry| entry.count)
    }

    pub fn get_entry(&self, scalar: &Scalar) -> Option<&ColumnTopNEntry> {
        self.find(&scalar.as_ref())
            .ok()
            .and_then(|index| self.values.get(index))
    }

    pub fn add(&mut self, scalar: ScalarRef<'_>, count: u64) {
        self.add_ref_with_options(scalar, count, 0);
    }

    pub fn merge(&mut self, other: ColumnTopN) -> Result<()> {
        if self.capacity == 0 {
            self.capacity = other.capacity;
        }
        let lhs_missing_error = self.absent_error();
        let rhs_missing_error = other.absent_error();

        if other.capacity != 0 {
            self.capacity = other.capacity;
        }

        if self.capacity == 0 {
            self.values.clear();
            self.min_index = None;
            return Ok(());
        }

        let lhs_values = std::mem::take(&mut self.values);
        self.min_index = None;

        let mut lhs_iter = lhs_values.into_iter().peekable();
        let mut rhs_iter = other.values.into_iter().peekable();
        let mut values = Vec::with_capacity(self.capacity.saturating_mul(2));

        loop {
            match (lhs_iter.peek(), rhs_iter.peek()) {
                (Some(lhs), Some(rhs)) => match lhs.scalar.cmp(&rhs.scalar) {
                    Ordering::Less => {
                        let mut entry = lhs_iter.next().unwrap();
                        entry.count = entry.count.saturating_add(rhs_missing_error);
                        entry.error = entry.error.saturating_add(rhs_missing_error);
                        values.push(entry);
                    }
                    Ordering::Equal => {
                        let mut entry = lhs_iter.next().unwrap();
                        let rhs = rhs_iter.next().unwrap();
                        entry.count = entry.count.saturating_add(rhs.count);
                        entry.error = entry.error.saturating_add(rhs.error);
                        values.push(entry);
                    }
                    Ordering::Greater => {
                        let mut entry = rhs_iter.next().unwrap();
                        entry.count = entry.count.saturating_add(lhs_missing_error);
                        entry.error = entry.error.saturating_add(lhs_missing_error);
                        values.push(entry);
                    }
                },
                (Some(_), None) => {
                    for mut entry in lhs_iter {
                        entry.count = entry.count.saturating_add(rhs_missing_error);
                        entry.error = entry.error.saturating_add(rhs_missing_error);
                        values.push(entry);
                    }
                    break;
                }
                (None, Some(_)) => {
                    for mut entry in rhs_iter {
                        entry.count = entry.count.saturating_add(lhs_missing_error);
                        entry.error = entry.error.saturating_add(lhs_missing_error);
                        values.push(entry);
                    }
                    break;
                }
                (None, None) => break,
            }
        }

        self.values = values;
        self.prune_to_capacity();
        Ok(())
    }

    pub fn finish(mut self) -> Self {
        self.prune_to_capacity();
        self
    }

    /// Retag Decimal values while preserving their counts and ordering.
    pub fn widen_decimal_size(&mut self, size: DecimalSize) -> Result<()> {
        for entry in &mut self.values {
            crate::meta::widen_decimal_scalar(&mut entry.scalar, size)?;
        }
        self.min_index = None;
        Ok(())
    }

    fn add_ref_with_options(&mut self, scalar: ScalarRef<'_>, count: u64, error: u64) {
        if self.capacity == 0 || count == 0 || matches!(scalar, ScalarRef::Null) {
            return;
        }

        if let Ok(index) = self.find(&scalar) {
            self.update_existing(index, count, error);
            return;
        }

        let mut entry = ColumnTopNEntry {
            scalar: scalar.to_owned(),
            count,
            error,
        };
        if self.values.len() >= self.capacity
            && let Some(min_entry) = self.remove_min()
        {
            entry.count = entry.count.saturating_add(min_entry.count);
            entry.error = entry.error.saturating_add(min_entry.count);
        }
        self.insert_new(entry);
    }

    fn find(&self, scalar: &ScalarRef<'_>) -> std::result::Result<usize, usize> {
        match self
            .values
            .binary_search_by(|entry| entry.scalar.as_ref().cmp(scalar))
        {
            Ok(index)
                if self.values[index].scalar.as_ref().partial_cmp(scalar)
                    == Some(Ordering::Equal) =>
            {
                Ok(index)
            }
            Ok(index) | Err(index) => Err(index),
        }
    }

    fn update_existing(&mut self, index: usize, count: u64, error: u64) {
        let was_min = self.min_index == Some(index);
        let entry = &mut self.values[index];
        entry.count = entry.count.saturating_add(count);
        entry.error = entry.error.saturating_add(error);
        if was_min {
            self.min_index = None;
        }
    }

    fn insert_new(&mut self, entry: ColumnTopNEntry) {
        let index = self
            .find(&entry.scalar.as_ref())
            .unwrap_or_else(|index| index);
        self.values.insert(index, entry);
        self.on_insert(index);
    }

    fn prune_to_capacity(&mut self) {
        if self.values.len() <= self.capacity {
            return;
        }

        while self.values.len() > self.capacity {
            if self.remove_min().is_none() {
                break;
            }
        }
    }

    fn remove_min(&mut self) -> Option<ColumnTopNEntry> {
        let (min_index, next_min_index) = match self.min_index.take() {
            Some(index) if index < self.values.len() => (index, None),
            _ => self.find_min_and_next_index()?,
        };
        let entry = self.values.remove(min_index);
        self.min_index =
            next_min_index.map(|index| if index > min_index { index - 1 } else { index });
        Some(entry)
    }

    fn absent_error(&self) -> u64 {
        if self.values.len() < self.capacity {
            return 0;
        }
        self.values
            .iter()
            .map(|entry| entry.count)
            .min()
            .unwrap_or(0)
    }

    fn on_insert(&mut self, index: usize) {
        if let Some(min_index) = &mut self.min_index {
            if *min_index >= index {
                *min_index += 1;
            }
        }
        match self.min_index {
            None if self.values.len() == 1 => self.min_index = Some(index),
            None => {}
            Some(min_index) => {
                let count = self.values[index].count;
                let min_count = self.values[min_index].count;
                if count < min_count || (count == min_count && index > min_index) {
                    self.min_index = Some(index);
                }
            }
        }
    }

    fn find_min_and_next_index(&self) -> Option<(usize, Option<usize>)> {
        let first = self.values.first()?;
        let mut min_index = 0;
        let mut min_count = first.count;
        let mut previous_min_index = None;
        let mut second_min: Option<(usize, u64)> = None;

        for (index, entry) in self.values.iter().enumerate().skip(1) {
            let count = entry.count;
            if count < min_count {
                second_min = Some((min_index, min_count));
                min_index = index;
                min_count = count;
                previous_min_index = None;
            } else if count == min_count {
                previous_min_index = Some(min_index);
                min_index = index;
            } else {
                match second_min {
                    None => second_min = Some((index, count)),
                    Some((second_index, second_count))
                        if count < second_count
                            || (count == second_count && index > second_index) =>
                    {
                        second_min = Some((index, count));
                    }
                    _ => {}
                }
            }
        }

        Some((
            min_index,
            previous_min_index.or(second_min.map(|(index, _)| index)),
        ))
    }

    #[cfg(test)]
    fn add_ref_for_test(&mut self, scalar: ScalarRef<'_>, count: u64, error: u64) {
        self.add_ref_with_options(scalar, count, error);
    }

    #[cfg(test)]
    fn add_entry_for_test(&mut self, entry: ColumnTopNEntry) {
        self.add_ref_with_options(entry.scalar.as_ref(), entry.count, entry.error);
    }
}

pub fn merge_column_top_n_mut(lhs: &mut BlockTopN, rhs: BlockTopN) -> Result<()> {
    for (column_id, column_top_n) in rhs {
        match lhs.entry(column_id) {
            Entry::Occupied(mut entry) => {
                entry.get_mut().merge(column_top_n)?;
            }
            Entry::Vacant(entry) => {
                entry.insert(column_top_n.finish());
            }
        }
    }
    Ok(())
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct ColumnCountMinSketch {
    width: usize,
    depth: usize,
    counters: Vec<u64>,
}

impl Default for ColumnCountMinSketch {
    fn default() -> Self {
        Self::new(COUNT_MIN_SKETCH_WIDTH, COUNT_MIN_SKETCH_DEPTH)
    }
}

impl ColumnCountMinSketch {
    pub fn new(width: usize, depth: usize) -> Self {
        debug_assert!(width > 0);
        debug_assert!(depth > 0);
        Self {
            width,
            depth,
            counters: vec![0; width.saturating_mul(depth)],
        }
    }

    pub fn memory_size(&self) -> usize {
        std::mem::size_of::<Self>() + self.counters.capacity() * std::mem::size_of::<u64>()
    }

    pub fn with_error_rate(error_rate: f64) -> Result<Self> {
        Ok(Self::new(
            Self::width_for_error_rate(error_rate)?,
            COUNT_MIN_SKETCH_DEPTH,
        ))
    }

    pub fn width_for_error_rate(error_rate: f64) -> Result<usize> {
        if error_rate <= 0.0 || !error_rate.is_finite() {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "count-min sketch error rate must be finite and greater than zero, got: {error_rate}"
            )));
        }
        if error_rate > MAX_COUNT_MIN_SKETCH_ERROR_RATE {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "count-min sketch error rate must be no greater than {MAX_COUNT_MIN_SKETCH_ERROR_RATE}, got: {error_rate}"
            )));
        }
        if error_rate < MIN_COUNT_MIN_SKETCH_ERROR_RATE {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "count-min sketch error rate must be at least {MIN_COUNT_MIN_SKETCH_ERROR_RATE}, got: {error_rate}"
            )));
        }
        Ok((2.0 / error_rate).ceil() as usize)
    }

    pub fn add_with_count(&mut self, scalar: ScalarRef<'_>, count: u64) {
        if count == 0 || matches!(scalar, ScalarRef::Null) || !self.has_valid_shape() {
            return;
        }

        let hashes = self.hash_scalar(&scalar);
        for row in 0..self.depth {
            let offset = self.offset_with_hashes(hashes, row);
            if let Some(counter) = self.counters.get_mut(offset) {
                *counter = counter.saturating_add(count);
            }
        }
    }

    pub fn estimate(&self, scalar: &Scalar) -> Option<u64> {
        let scalar = scalar.as_ref();
        if matches!(scalar, ScalarRef::Null) || !self.has_valid_shape() {
            return None;
        }

        let hashes = self.hash_scalar(&scalar);
        (0..self.depth)
            .filter_map(|row| self.counters.get(self.offset_with_hashes(hashes, row)))
            .copied()
            .min()
    }

    pub fn is_empty(&self) -> bool {
        self.counters.iter().all(|counter| *counter == 0)
    }

    // A decoded sketch is untrusted, and `depth` bounds the loops over it.
    fn has_valid_shape(&self) -> bool {
        self.width > 0
            && self.depth > 0
            && self.width.checked_mul(self.depth) == Some(self.counters.len())
    }

    pub fn error_bound(&self, total_count: u64) -> u64 {
        if self.width == 0 {
            return total_count;
        }
        total_count
            .saturating_mul(2)
            .div_ceil(u64::try_from(self.width).unwrap_or(u64::MAX))
    }

    pub fn merge(&mut self, other: &Self) {
        if self.width != other.width
            || self.depth != other.depth
            || self.counters.len() != other.counters.len()
        {
            log::warn!(
                "Skip merging incompatible count-min sketches: lhs=({}, {}, {}), rhs=({}, {}, {})",
                self.width,
                self.depth,
                self.counters.len(),
                other.width,
                other.depth,
                other.counters.len()
            );
            return;
        }

        for (lhs, rhs) in self.counters.iter_mut().zip(other.counters.iter()) {
            *lhs = lhs.saturating_add(*rhs);
        }
    }

    fn hash_scalar(&self, value: &ScalarRef<'_>) -> (u64, u64) {
        (
            count_min_sketch_hash_v1(
                value,
                COUNT_MIN_SKETCH_HASH0_KEY0_V1,
                COUNT_MIN_SKETCH_HASH0_KEY1_V1,
            ),
            count_min_sketch_hash_v1(
                value,
                COUNT_MIN_SKETCH_HASH1_KEY0_V1,
                COUNT_MIN_SKETCH_HASH1_KEY1_V1,
            ),
        )
    }

    fn offset_with_hashes(&self, hashes: (u64, u64), row: usize) -> usize {
        let (hash0, hash1) = hashes;
        let hash = hash0.wrapping_add((row as u64).wrapping_mul(hash1 | 1));
        let bucket = if self.width.is_power_of_two() {
            hash as usize & (self.width - 1)
        } else {
            hash as usize % self.width
        };
        row.saturating_mul(self.width).saturating_add(bucket)
    }
}

fn count_min_sketch_hash_v1<Q: ?Sized + Hash>(value: &Q, key0: u64, key1: u64) -> u64 {
    let mut hasher = SipHasher24::new_with_keys(key0, key1);
    value.hash(&mut hasher);
    hasher.finish()
}

pub fn merge_column_count_min_sketch_mut(lhs: &mut BlockCountMinSketch, rhs: BlockCountMinSketch) {
    for (column_id, column_sketch) in rhs {
        match lhs.entry(column_id) {
            Entry::Occupied(mut entry) => {
                entry.get_mut().merge(&column_sketch);
            }
            Entry::Vacant(entry) => {
                entry.insert(column_sketch);
            }
        }
    }
}

// Assigned to executors, describes that which blocks of given segment, an executor should take care of
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct BlockSlotDescription {
    // number of slots
    pub num_slots: usize,
    // index of slot that current executor should take care of:
    // let `block_index` be the index of block in segment,
    // `block_index` mod `num_slots` == `slot_index` indicates that the block should be taken care of by current executor
    // otherwise, the block should be taken care of by other executors
    pub slot: u32,
}

pub fn supported_stat_type(data_type: &DataType) -> bool {
    let inner_type = data_type.remove_nullable();
    matches!(
        inner_type,
        DataType::Number(_)
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampTz
            | DataType::TimestampNtz
            | DataType::String
            | DataType::Decimal(_)
    )
}

pub fn encode_column_hll(hll: &BlockHLL) -> Result<RawBlockHLL> {
    let encoding = SegmentStatistics::encoding();
    let compression = SegmentStatistics::compression();

    let data = encode(&encoding, hll)?;
    let data_compress = compress(&compression, data)?;
    Ok(data_compress)
}

pub fn decode_column_hll(data: &RawBlockHLL) -> Result<Option<BlockHLL>> {
    if data.is_empty() {
        return Ok(None);
    }
    let encoding = SegmentStatistics::encoding();
    let compression = SegmentStatistics::compression();
    let mut reader = Cursor::new(&data);
    let res = read_and_deserialize(&mut reader, data.len() as u64, &encoding, &compression)?;
    Ok(Some(res))
}

pub fn merge_column_hll(mut lhs: BlockHLL, rhs: BlockHLL) -> BlockHLL {
    merge_column_hll_mut(&mut lhs, &rhs);
    lhs
}

pub fn merge_column_hll_mut(lhs: &mut BlockHLL, rhs: &BlockHLL) {
    for (column_id, column_hll) in rhs.iter() {
        lhs.entry(*column_id)
            .and_modify(|hll| hll.merge(column_hll))
            .or_insert_with(|| column_hll.clone());
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub enum BlockHLLState {
    Serialized(RawBlockHLL),
    Deserialized(BlockHLL),
}

impl BlockHLLState {
    pub fn merge_column_hll(lhs: &mut BlockHLL, rhs: &Option<BlockHLLState>) {
        if let Some(BlockHLLState::Deserialized(v)) = rhs {
            merge_column_hll_mut(lhs, v);
        }
    }

    pub fn encode_column_hll(hll: Option<BlockHLLState>) -> Result<Option<RawBlockHLL>> {
        hll.map(|h| match h {
            BlockHLLState::Deserialized(v) => encode_column_hll(&v),
            BlockHLLState::Serialized(v) => Ok(v),
        })
        .transpose()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_expression::types::DecimalScalar;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::NumberScalar;

    use super::*;
    use crate::meta::BlockMeta;
    use crate::meta::ClusterStatistics;
    use crate::meta::SegmentInfo;
    use crate::meta::Statistics;
    use crate::meta::format::MetaCompression;
    use crate::meta::v3::frozen;
    use crate::meta::v4::RawBlockMeta;

    // Use the actual frozen type so the bincode fixture has its historical positional layout.
    fn cluster_stats_test_blocks() -> Vec<frozen::BlockMeta> {
        [
            (uint_scalar(1), uint_scalar(3), 0),
            (uint_scalar(2), uint_scalar(2), -1),
            (Scalar::Null, Scalar::Null, -1),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, (min, max, level))| frozen::BlockMeta {
            row_count: 10,
            block_size: 80,
            file_size: 40,
            col_stats: HashMap::from([(0, frozen::ColumnStatistics {
                min: min.clone().into(),
                max: max.clone().into(),
                null_count: if min == Scalar::Null { 10 } else { 0 },
                in_memory_size: 80,
                distinct_of_values: Some(1),
            })]),
            col_metas: HashMap::from([(
                0,
                frozen::ColumnMeta::Parquet(frozen::ParquetColumnMeta {
                    offset: 0,
                    len: 40,
                    num_values: 10,
                }),
            )]),
            cluster_stats: Some(frozen::ClusterStatistics {
                cluster_key_id: 7,
                min: vec![min.into()],
                max: vec![max.into()],
                level,
                pages: None,
            }),
            location: (format!("block-{i}.parquet"), 0),
            bloom_filter_index_location: None,
            bloom_filter_index_size: 0,
            compression: frozen::Compression::Lz4Raw,
        })
        .collect()
    }

    fn encode_cluster_stats_segment(
        blocks: &[impl Serialize],
        summary: Option<ClusterStatistics>,
        encoding: MetaEncoding,
        compression: MetaCompression,
    ) -> Result<CompactSegmentInfo> {
        use crate::meta::Versioned;

        Ok(CompactSegmentInfo {
            format_version: SegmentInfo::VERSION,
            summary: Statistics {
                block_count: blocks.len() as u64,
                cluster_stats: summary,
                ..Default::default()
            },
            raw_block_metas: RawBlockMeta {
                bytes: compress(&compression, encode(&encoding, &blocks)?)?,
                encoding,
                compression,
            },
        })
    }

    #[test]
    fn read_cluster_stats_named_encoding_matches_full_decode() -> Result<()> {
        let blocks = cluster_stats_test_blocks()
            .into_iter()
            .map(|block| Arc::new(BlockMeta::from(block)))
            .collect::<Vec<_>>();
        let expected = blocks
            .iter()
            .map(|block| block.cluster_stats.clone().unwrap())
            .collect::<Vec<_>>();
        for encoding in [MetaEncoding::MessagePack, MetaEncoding::Json] {
            for compression in [MetaCompression::None, MetaCompression::Zstd] {
                let compact = encode_cluster_stats_segment(
                    &blocks,
                    Some(expected[0].clone()),
                    encoding.clone(),
                    compression,
                )?;
                let actual = read_cluster_stats(&compact, 7)?.expect("reusable block statistics");
                // Exact equality covers endpoint order, NULLs, constant ranges and levels.
                assert_eq!(actual, expected);
                assert_eq!(compact.block_metas()?, blocks);
                assert_eq!(
                    actual
                        .iter()
                        .filter(|stats| stats.min() == stats.max())
                        .count(),
                    2
                );
            }
        }
        Ok(())
    }

    #[test]
    fn read_cluster_stats_fallback_preserves_full_metadata() -> Result<()> {
        let legacy_blocks = cluster_stats_test_blocks();
        // Encode real frozen bincode blocks, rather than changing a named encoding's tag.
        let legacy = encode_cluster_stats_segment(
            &legacy_blocks,
            Some(ClusterStatistics::new(
                7,
                vec![uint_scalar(1)],
                vec![Scalar::Null],
                0,
            )),
            MetaEncoding::Bincode,
            MetaCompression::Zstd,
        )?;
        let blocks = legacy_blocks
            .into_iter()
            .map(|block| Arc::new(BlockMeta::from(block)))
            .collect::<Vec<_>>();
        assert!(read_cluster_stats(&legacy, 7)?.is_none());
        assert_eq!(legacy.block_metas()?, blocks);

        let current = blocks[0].cluster_stats.clone();
        let mut stale = current.clone();
        stale.as_mut().unwrap().cluster_key_id = 6;
        for encoding in [MetaEncoding::MessagePack, MetaEncoding::Json] {
            // Matching summary must not hide missing or stale statistics in an individual block.
            for (case, summary, block_stats, requested_key) in [
                ("summary missing", None, current.clone(), 7),
                ("summary stale", stale.clone(), current.clone(), 7),
                ("block missing", current.clone(), None, 7),
                ("block stale", current.clone(), stale.clone(), 7),
                ("different key", current.clone(), current.clone(), 8),
            ] {
                let mut source = blocks.clone();
                Arc::make_mut(&mut source[0]).cluster_stats = block_stats;
                let compact = encode_cluster_stats_segment(
                    &source,
                    summary,
                    encoding.clone(),
                    MetaCompression::Zstd,
                )?;
                assert!(
                    read_cluster_stats(&compact, requested_key)?.is_none(),
                    "{encoding:?}: {case}"
                );
                // Fallback preserves the column statistics required for range inference.
                assert_eq!(compact.block_metas()?, source, "{encoding:?}: {case}");
            }
        }
        Ok(())
    }

    fn uint_scalar(value: u64) -> Scalar {
        Scalar::Number(NumberScalar::UInt64(value))
    }

    fn int32_scalar(value: i32) -> Scalar {
        Scalar::Number(NumberScalar::Int32(value))
    }

    #[test]
    fn cluster_stats_scalar_overlap_uses_lexicographic_ranges() {
        let stats = |min: &[i32], max: &[i32]| {
            ClusterStatistics::new(
                0,
                min.iter().copied().map(int32_scalar).collect(),
                max.iter().copied().map(int32_scalar).collect(),
                0,
            )
        };

        let left = stats(&[1, 100], &[2, 200]);
        assert!(cluster_stats_scalar_overlap(
            &left,
            &stats(&[2, 0], &[3, 50])
        ));
        assert!(!cluster_stats_scalar_overlap(
            &left,
            &stats(&[2, 201], &[3, 0])
        ));
    }

    #[test]
    fn explicit_cluster_type_controls_min_max_reduction() {
        let min0 = vec![int32_scalar(0), int32_scalar(100)];
        let max0 = vec![int32_scalar(5), int32_scalar(200)];
        let min1 = vec![int32_scalar(1), int32_scalar(0)];
        let max1 = vec![int32_scalar(6), int32_scalar(50)];

        let (linear_min, linear_max) =
            reduce_cluster_min_max(&[&min0, &min1], &[&max0, &max1], ClusterType::Linear).unwrap();
        assert_eq!(linear_min, min0);
        assert_eq!(linear_max, max1);

        let (hilbert_min, hilbert_max) =
            reduce_cluster_min_max(&[&min0, &min1], &[&max0, &max1], ClusterType::Hilbert).unwrap();
        assert_eq!(hilbert_min, vec![int32_scalar(0), int32_scalar(0)]);
        assert_eq!(hilbert_max, vec![int32_scalar(6), int32_scalar(200)]);

        let marker = Vec::new();
        assert!(
            reduce_cluster_min_max(&[&marker, &min0], &[&marker, &max0], ClusterType::Hilbert,)
                .is_none()
        );

        let reversed_min = vec![int32_scalar(5), int32_scalar(2)];
        let reversed_max = vec![int32_scalar(1), int32_scalar(4)];
        assert!(
            reduce_cluster_min_max(&[&reversed_min], &[&reversed_max], ClusterType::Hilbert)
                .is_none()
        );
    }

    #[test]
    fn valid_hilbert_stats_reject_malformed_ranges() {
        let stats = |dimensions: (i32, i32, i32, i32)| {
            ClusterStatistics::new(
                0,
                vec![int32_scalar(dimensions.0), int32_scalar(dimensions.2)],
                vec![int32_scalar(dimensions.1), int32_scalar(dimensions.3)],
                0,
            )
        };

        let valid = stats((0, 3, 4, 7));
        assert!(valid_cluster_stats_hilbert_minmax(&valid, 2).is_some());
        assert!(valid_cluster_stats_hilbert_minmax(&valid, 3).is_none());

        let reversed_dimension = stats((3, 0, 4, 7));
        assert!(valid_cluster_stats_hilbert_minmax(&reversed_dimension, 2).is_none());
    }

    #[test]
    fn column_top_n_ignores_incomparable_scalar_lookup() {
        let mut top_n = ColumnTopN::with_capacity(2);
        top_n.add_entry_for_test(ColumnTopNEntry {
            scalar: int32_scalar(5),
            count: 10,
            error: 0,
        });

        assert_eq!(top_n.get(&int32_scalar(5)), Some(10));
        assert_eq!(top_n.get(&uint_scalar(5)), None);
    }

    #[test]
    fn column_top_n_retags_decimal_values() {
        let old = DecimalSize::new_unchecked(10, 2);
        let new = DecimalSize::new_unchecked(15, 2);
        let old_scalar = Scalar::Decimal(DecimalScalar::Decimal64(123, old));
        let new_scalar = Scalar::Decimal(DecimalScalar::Decimal64(123, new));
        let mut top_n = ColumnTopN::with_capacity(2);
        top_n.add_entry_for_test(ColumnTopNEntry {
            scalar: old_scalar.clone(),
            count: 10,
            error: 1,
        });

        top_n.widen_decimal_size(new).unwrap();

        assert_eq!(top_n.get(&old_scalar), None);
        assert_eq!(top_n.get(&new_scalar), Some(10));
        assert_eq!(top_n.values[0].error, 1);
    }

    #[test]
    fn column_top_n_replaces_min_with_error() {
        let mut top_n = ColumnTopN::with_capacity(2);
        top_n.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(1),
            count: 5,
            error: 0,
        });
        top_n.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(2),
            count: 3,
            error: 0,
        });
        top_n.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(3),
            count: 1,
            error: 0,
        });
        assert_eq!(top_n.values.len(), 2);
        assert_eq!(top_n.get(&uint_scalar(1)), Some(5));
        assert_eq!(top_n.get(&uint_scalar(2)), None);
        let entry = top_n.get_entry(&uint_scalar(3)).unwrap();
        assert_eq!(entry.count, 4);
        assert_eq!(entry.error, 3);
    }

    #[test]
    fn column_top_n_merge_accounts_for_missing_side_error() {
        let mut lhs = ColumnTopN::with_capacity(2);
        lhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(1),
            count: 10,
            error: 0,
        });
        lhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(2),
            count: 5,
            error: 0,
        });
        let mut rhs = ColumnTopN::with_capacity(2);
        rhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(1),
            count: 7,
            error: 0,
        });
        rhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(3),
            count: 4,
            error: 0,
        });

        lhs.merge(rhs).unwrap();

        assert_eq!(lhs.get(&uint_scalar(1)), Some(17));
        let entry = lhs.get_entry(&uint_scalar(2)).unwrap();
        assert_eq!(entry.count, 9);
        assert_eq!(entry.error, 4);
    }

    #[test]
    fn column_top_n_merge_uses_rhs_capacity() {
        let mut lhs = ColumnTopN::with_capacity(1);
        lhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(1),
            count: 10,
            error: 0,
        });
        let mut rhs = ColumnTopN::with_capacity(2);
        rhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(2),
            count: 5,
            error: 0,
        });

        lhs.merge(rhs).unwrap();

        assert_eq!(lhs.capacity, 2);
        assert_eq!(lhs.values.len(), 2);
        assert_eq!(lhs.get(&uint_scalar(1)), Some(10));
        assert_eq!(lhs.get(&uint_scalar(2)), Some(15));

        let mut rhs = ColumnTopN::with_capacity(1);
        rhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(3),
            count: 20,
            error: 0,
        });

        lhs.merge(rhs).unwrap();

        assert_eq!(lhs.capacity, 1);
        assert_eq!(lhs.values.len(), 1);
    }

    #[test]
    fn column_top_n_merge_infers_legacy_capacity_before_missing_error() {
        let mut lhs = ColumnTopN {
            capacity: 0,
            values: vec![ColumnTopNEntry {
                scalar: uint_scalar(1),
                count: 10,
                error: 0,
            }],
            min_index: None,
        };
        let mut rhs = ColumnTopN::with_capacity(10);
        rhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(2),
            count: 5,
            error: 0,
        });

        lhs.merge(rhs).unwrap();

        assert_eq!(lhs.capacity, 10);
        assert_eq!(lhs.get(&uint_scalar(1)), Some(10));
        assert_eq!(lhs.get(&uint_scalar(2)), Some(5));
    }

    #[test]
    fn column_top_n_merge_defers_pruning_until_after_matching_entries() {
        let mut lhs = ColumnTopN::with_capacity(4);
        lhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(1),
            count: 100,
            error: 0,
        });
        lhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(2),
            count: 90,
            error: 0,
        });
        lhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(3),
            count: 95,
            error: 0,
        });
        lhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(4),
            count: 1,
            error: 0,
        });

        let mut rhs = ColumnTopN::with_capacity(2);
        rhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(2),
            count: 15,
            error: 0,
        });
        rhs.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(5),
            count: 1,
            error: 0,
        });

        lhs.merge(rhs).unwrap();

        assert_eq!(lhs.capacity, 2);
        assert_eq!(lhs.values.len(), 2);
        assert_eq!(lhs.get(&uint_scalar(1)), Some(101));
        assert_eq!(lhs.get(&uint_scalar(2)), Some(105));
        assert_eq!(lhs.get(&uint_scalar(3)), None);
    }

    #[test]
    fn column_top_n_adds_scalar_refs() {
        let mut top_n = ColumnTopN::with_capacity(2);
        top_n.add_ref_for_test(ScalarRef::String("b"), 1, 0);
        top_n.add_ref_for_test(ScalarRef::String("a"), 1, 0);
        top_n.add_ref_for_test(ScalarRef::String("a"), 4, 0);
        top_n.add_ref_for_test(ScalarRef::String("c"), 1, 0);

        assert_eq!(top_n.values.len(), 2);
        assert!(
            top_n
                .values
                .windows(2)
                .all(|pair| pair[0].scalar < pair[1].scalar)
        );
        assert_eq!(top_n.get(&Scalar::String("a".to_string())), Some(5));
        assert_eq!(top_n.get(&Scalar::String("a".to_string())), Some(5));
        assert_eq!(top_n.get(&Scalar::String("b".to_string())), None);
        let entry = top_n
            .get_entry(&Scalar::String("c".to_string()))
            .expect("new scalar should replace the current minimum");
        assert_eq!(entry.count, 2);
        assert_eq!(entry.error, 1);
    }

    #[test]
    fn column_top_n_rescans_min_after_cached_min_updates() {
        let mut top_n = ColumnTopN::with_capacity(4);
        top_n.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(1),
            count: 1,
            error: 0,
        });
        top_n.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(2),
            count: 5,
            error: 0,
        });
        top_n.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(1),
            count: 10,
            error: 0,
        });
        top_n.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(3),
            count: 7,
            error: 0,
        });
        top_n.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(4),
            count: 8,
            error: 0,
        });
        top_n.add_entry_for_test(ColumnTopNEntry {
            scalar: uint_scalar(5),
            count: 1,
            error: 0,
        });

        assert_eq!(top_n.values.len(), 4);
        assert_eq!(top_n.get(&uint_scalar(1)), Some(11));
        assert_eq!(top_n.get(&uint_scalar(2)), None);
        assert_eq!(top_n.get(&uint_scalar(3)), Some(7));
        let entry = top_n.get_entry(&uint_scalar(5)).unwrap();
        assert_eq!(entry.count, 6);
        assert_eq!(entry.error, 5);
    }

    #[test]
    fn count_min_sketch_estimates_frequency_and_merges() {
        let mut lhs = ColumnCountMinSketch::new(64, 4);
        lhs.add_with_count(uint_scalar(7).as_ref(), 10);
        lhs.add_with_count(uint_scalar(9).as_ref(), 2);

        let mut rhs = ColumnCountMinSketch::new(64, 4);
        rhs.add_with_count(uint_scalar(7).as_ref(), 5);
        rhs.add_with_count(ScalarRef::Null, 100);

        lhs.merge(&rhs);

        assert_eq!(lhs.estimate(&uint_scalar(7)), Some(15));
        assert!(
            lhs.estimate(&uint_scalar(9))
                .is_some_and(|count| count >= 2)
        );
        assert_eq!(lhs.estimate(&Scalar::Null), None);
        assert!(!lhs.is_empty());
        assert_eq!(lhs.error_bound(1_000), 32);
    }

    #[test]
    fn count_min_sketch_hash_v1_is_stable() {
        let sketch = ColumnCountMinSketch::new(64, 4);
        let scalar = uint_scalar(7);
        let scalar_ref = scalar.as_ref();

        assert_eq!(
            sketch.hash_scalar(&scalar_ref),
            (14425906419808812959, 13059174909041102891)
        );
        let hashes = sketch.hash_scalar(&scalar_ref);
        assert_eq!(
            (0..sketch.depth)
                .map(|row| sketch.offset_with_hashes(hashes, row))
                .collect::<Vec<_>>(),
            vec![31, 74, 181, 224]
        );
    }

    #[test]
    fn count_min_sketch_ignores_decoded_sketch_with_invalid_shape() {
        let scalar = uint_scalar(7);
        for (width, depth, len) in [(1, usize::MAX, 1), (usize::MAX, 2, 1), (0, 5, 0), (4, 0, 0)] {
            let mut sketch = ColumnCountMinSketch {
                width,
                depth,
                counters: vec![1; len],
            };
            assert_eq!(sketch.estimate(&scalar), None);
            sketch.add_with_count(scalar.as_ref(), 1);
            assert_eq!(sketch.counters, vec![1; len]);
        }
    }

    #[test]
    fn count_min_sketch_batched_update_does_not_underestimate() {
        let mut sketch = ColumnCountMinSketch::new(64, 4);
        let scalar = uint_scalar(7);
        let scalar_ref = scalar.as_ref();
        let hashes = sketch.hash_scalar(&scalar_ref);
        let offsets = (0..sketch.depth)
            .map(|row| sketch.offset_with_hashes(hashes, row))
            .collect::<Vec<_>>();

        for (idx, offset) in offsets.iter().enumerate() {
            sketch.counters[*offset] = if idx == 1 { 101 } else { 100 };
        }

        sketch.add_with_count(scalar_ref, 10);

        assert_eq!(sketch.estimate(&scalar), Some(110));
    }

    fn column_stats(min: Scalar, max: Scalar, null_count: u64) -> ColumnStatistics {
        ColumnStatistics::new(min, max, null_count, 8, Some(1))
    }

    fn string_scalar(value: &str) -> Scalar {
        Scalar::String(value.to_string())
    }

    #[test]
    fn merge_column_statistics_reduces_known_bounds() {
        let a = column_stats(uint_scalar(3), uint_scalar(7), 1);
        let b = column_stats(uint_scalar(1), uint_scalar(5), 0);

        let merged = merge_column_statistics([&a, &b]);

        let expected = ColumnStatistics::new(uint_scalar(1), uint_scalar(7), 1, 16, Some(2));
        assert_eq!(merged, expected);
    }

    #[test]
    fn merge_column_statistics_skips_inputs_without_values() {
        let values = column_stats(uint_scalar(3), uint_scalar(7), 1);
        let nulls = column_stats(Scalar::Null, Scalar::Null, 4);

        for inputs in [[&nulls, &values], [&values, &nulls]] {
            let merged = merge_column_statistics(inputs);
            assert_eq!(
                (merged.min(), merged.max()),
                (&uint_scalar(3), &uint_scalar(7))
            );
            assert_eq!(merged.null_count, 5);
        }

        let merged = merge_column_statistics([&nulls, &nulls]);
        assert_eq!((merged.min(), merged.max()), (&Scalar::Null, &Scalar::Null));
        assert_eq!(merged.null_count, 8);
    }

    #[test]
    fn merge_column_statistics_keeps_one_null_bound_unknown() {
        // A string whose upper bound could not be stored.
        let open = column_stats(string_scalar("a"), Scalar::Null, 0);
        let closed = column_stats(string_scalar("b"), string_scalar("c"), 1);
        let nulls = column_stats(Scalar::Null, Scalar::Null, 2);

        for inputs in [[&open, &closed, &nulls], [&nulls, &closed, &open]] {
            let merged = merge_column_statistics(inputs);
            assert_eq!(
                (merged.min(), merged.max()),
                (&string_scalar("a"), &Scalar::Null)
            );
            assert_eq!(merged.null_count, 3);
        }
    }

    /// The statistics of the elements of an Array count elements, not rows:
    /// a block of one empty array has no nulls, a block of `[NULL, NULL, 5]`
    /// has two. Reducing them step by step, as summaries are merged, must not
    /// lose the 5.
    #[test]
    fn merge_column_statistics_can_be_folded() {
        let inputs = [
            column_stats(Scalar::Null, Scalar::Null, 0),
            column_stats(uint_scalar(5), uint_scalar(5), 2),
            column_stats(uint_scalar(7), uint_scalar(9), 0),
            column_stats(Scalar::Null, Scalar::Null, 4),
        ];
        let all_at_once = merge_column_statistics(&inputs);
        assert_eq!(
            (all_at_once.min(), all_at_once.max()),
            (&uint_scalar(5), &uint_scalar(9))
        );

        let mut folded = inputs[0].clone();
        for stats in &inputs[1..] {
            folded = merge_column_statistics([&folded, stats]);
        }
        assert_eq!(folded, all_at_once);

        // An unknown bound stays unknown however the inputs are grouped.
        let inputs = [
            column_stats(Scalar::Null, Scalar::Null, 4),
            column_stats(string_scalar("m"), string_scalar("n"), 1),
            column_stats(string_scalar("a"), Scalar::Null, 0),
            column_stats(string_scalar("x"), string_scalar("z"), 2),
        ];
        let all_at_once = merge_column_statistics(&inputs);
        let mut folded = inputs[0].clone();
        for stats in &inputs[1..] {
            folded = merge_column_statistics([&folded, stats]);
        }
        assert_eq!(folded, all_at_once);
        assert_eq!(
            (folded.min(), folded.max()),
            (&string_scalar("a"), &Scalar::Null)
        );
        assert_eq!(folded.null_count, 7);
    }

    fn int64_scalar(value: i64) -> Scalar {
        Scalar::Number(NumberScalar::Int64(value))
    }

    /// Statistics written before sums were kept, without the `sum` field.
    fn legacy_column_stats() -> ColumnStatistics {
        #[derive(Serialize)]
        struct LegacyColumnStatistics {
            min: databend_common_expression::converts::meta::IndexScalar,
            max: databend_common_expression::converts::meta::IndexScalar,
            null_count: u64,
            in_memory_size: u64,
            distinct_of_values: Option<u64>,
        }
        let legacy = LegacyColumnStatistics {
            min: int64_scalar(1).try_into().unwrap(),
            max: int64_scalar(4).try_into().unwrap(),
            null_count: 0,
            in_memory_size: 8,
            distinct_of_values: Some(1),
        };
        let bytes = rmp_serde::to_vec_named(&legacy).unwrap();
        let stats: ColumnStatistics = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(stats.sum, None);
        stats
    }

    /// A sum is known only if the sum of every input is: rows written before sums
    /// were kept, or whose sum overflowed, make the sum of all of them unknown.
    #[test]
    fn merge_column_statistics_sums_only_known_sums() {
        let summed = |sum: i64| {
            ColumnStatistics::new(int64_scalar(1), int64_scalar(4), 0, 8, Some(1))
                .with_sum(Some(int64_scalar(sum)))
        };
        let legacy = legacy_column_stats();
        let (a, b) = (summed(5), summed(-2));

        assert_eq!(merge_column_statistics([&a, &b]).sum, Some(int64_scalar(3)));
        for inputs in [[&legacy, &a, &b], [&a, &legacy, &b], [&a, &b, &legacy]] {
            assert_eq!(merge_column_statistics(inputs).sum, None);
            let mut folded = inputs[0].clone();
            for stats in &inputs[1..] {
                folded = merge_column_statistics([&folded, *stats]);
            }
            assert_eq!(folded.sum, None);
        }

        // Sums of different types, e.g. of a column whose type changed, are unknown.
        let unsigned = summed(1).with_sum(Some(uint_scalar(1)));
        assert_eq!(merge_column_statistics([&a, &unsigned]).sum, None);
        // A sum that leaves its type is unknown.
        let max = summed(i64::MAX);
        assert_eq!(merge_column_statistics([&max, &summed(1)]).sum, None);
    }
}
