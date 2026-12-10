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

//! Counts the distinct values of one fixed-size column without merging hash tables.
//!
//! [`CountDistinctScatter`] maps every key to a 64-bit hash with a bijection, so two keys are
//! equal exactly when their hashes are, and routes the hash by its high bits to one of
//! `partitions` hash sets. Each [`CountDistinctBuild`] thus sees all occurrences of its keys and
//! no other's, and the sizes of the sets add up to the distinct count in [`CountDistinctSum`].

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use databend_common_column::bitmap::Bitmap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::UInt64Type;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::Transform;

use crate::servers::flight::v1::exchange::ExchangeShuffleMeta;

/// Whether [`CountDistinctScatter`] reads keys of this type: integers, Date and Timestamp, each
/// mapped one to one to a `u64`, also inside `Nullable`.
pub fn is_count_distinct_key_type(data_type: &DataType) -> bool {
    match data_type.remove_nullable() {
        DataType::Number(number) => {
            !matches!(number, NumberDataType::Float32 | NumberDataType::Float64)
        }
        DataType::Date | DataType::Timestamp => true,
        _ => false,
    }
}

/// The MurmurHash3 finalizer: each step is invertible, so distinct keys get distinct hashes.
#[inline(always)]
fn hash_key(key: u64) -> u64 {
    let mut hash = key;
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xff51afd7ed558ccd);
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xc4ceb9fe1a85ec53);
    hash ^= hash >> 33;
    hash
}

/// The partition of a hash, from its high 32 bits. [`HashSet`] places it by its low bits.
#[inline(always)]
fn partition_of(hash: u64, partitions: u64) -> usize {
    (((hash >> 32) * partitions) >> 32) as usize
}

/// Splits the hashes of the keys of each block into one `UInt64` block per partition, for
/// `ExchangeShuffleTransform` to deliver block `i` to the hash set of partition `i`.
pub struct CountDistinctScatter {
    key: usize,
    partitions: usize,
    /// Set when NULL counts as one distinct value; it becomes true once a NULL key is read.
    /// Otherwise NULL keys are skipped.
    null_seen: Option<Arc<AtomicBool>>,
    hashes: Vec<u64>,
    routes: Vec<u32>,
}

impl CountDistinctScatter {
    pub fn create(key: usize, partitions: usize, null_seen: Option<Arc<AtomicBool>>) -> Self {
        CountDistinctScatter {
            key,
            partitions,
            null_seen,
            hashes: vec![],
            routes: vec![],
        }
    }

    fn scatter<T: Copy>(
        &mut self,
        values: &[T],
        validity: Option<&Bitmap>,
        to_key: impl Fn(T) -> u64,
    ) -> Vec<DataBlock> {
        let partitions = self.partitions as u64;
        let mut counts = vec![0usize; self.partitions];
        self.hashes.clear();
        self.routes.clear();
        match validity.filter(|validity| validity.null_count() > 0) {
            None => {
                for value in values {
                    let hash = hash_key(to_key(*value));
                    let partition = partition_of(hash, partitions);
                    counts[partition] += 1;
                    self.hashes.push(hash);
                    self.routes.push(partition as u32);
                }
            }
            Some(validity) => {
                if let Some(null_seen) = &self.null_seen {
                    null_seen.store(true, Ordering::Release);
                }
                for (value, valid) in values.iter().zip(validity.iter()) {
                    if valid {
                        let hash = hash_key(to_key(*value));
                        let partition = partition_of(hash, partitions);
                        counts[partition] += 1;
                        self.hashes.push(hash);
                        self.routes.push(partition as u32);
                    }
                }
            }
        }

        let mut parts = counts
            .iter()
            .map(|count| Vec::with_capacity(*count))
            .collect::<Vec<Vec<u64>>>();
        for (hash, partition) in self.hashes.iter().zip(self.routes.iter()) {
            parts[*partition as usize].push(*hash);
        }
        parts
            .into_iter()
            .map(|hashes| match hashes.is_empty() {
                true => DataBlock::empty(),
                false => DataBlock::new_from_columns(vec![UInt64Type::from_data(hashes)]),
            })
            .collect()
    }
}

impl Transform for CountDistinctScatter {
    const NAME: &'static str = "CountDistinctScatter";

    fn transform(&mut self, data: DataBlock) -> Result<DataBlock> {
        let column = data.get_by_offset(self.key).to_column().decode_owned();
        let (column, validity) = match &column {
            Column::Nullable(column) => (column.column(), Some(column.validity())),
            column => (column, None),
        };
        let blocks = match column {
            Column::Number(NumberColumn::UInt8(values)) => {
                self.scatter(values, validity, |v| v as u64)
            }
            Column::Number(NumberColumn::UInt16(values)) => {
                self.scatter(values, validity, |v| v as u64)
            }
            Column::Number(NumberColumn::UInt32(values)) => {
                self.scatter(values, validity, |v| v as u64)
            }
            Column::Number(NumberColumn::UInt64(values)) => self.scatter(values, validity, |v| v),
            Column::Number(NumberColumn::Int8(values)) => {
                self.scatter(values, validity, |v| v as u64)
            }
            Column::Number(NumberColumn::Int16(values)) => {
                self.scatter(values, validity, |v| v as u64)
            }
            Column::Number(NumberColumn::Int32(values)) | Column::Date(values) => {
                self.scatter(values, validity, |v| v as u64)
            }
            Column::Number(NumberColumn::Int64(values)) | Column::Timestamp(values) => {
                self.scatter(values, validity, |v| v as u64)
            }
            column => {
                return Err(ErrorCode::Internal(format!(
                    "CountDistinct cannot read keys of type {}",
                    column.data_type()
                )));
            }
        };
        Ok(DataBlock::empty_with_meta(ExchangeShuffleMeta::create(
            blocks,
        )))
    }
}

/// An open addressing set of well mixed 64-bit hashes, placed by their low bits with linear
/// probing and grown once half full.
///
/// The slots are written when allocated, never left to lazily zeroed pages: the first write to
/// such a page copies the shared zero page, and every copy flushes the TLBs of all the threads
/// of the process.
struct HashSet {
    slots: Vec<u64>,
    len: usize,
    /// Whether `EMPTY` itself is in the set.
    has_empty: bool,
}

impl HashSet {
    /// Marks an empty slot. Not zero, so that the slots are not allocated zeroed.
    const EMPTY: u64 = u64::MAX;

    /// Prefetching the slot of the hash this many hashes ahead hides most memory latency of a
    /// set that exceeds the caches.
    const PREFETCH_DISTANCE: usize = 16;

    fn with_slots(slots: usize) -> Self {
        HashSet {
            slots: vec![Self::EMPTY; slots.max(16).next_power_of_two()],
            len: 0,
            has_empty: false,
        }
    }

    fn len(&self) -> usize {
        self.len + self.has_empty as usize
    }

    fn extend(&mut self, hashes: &[u64]) {
        for (i, hash) in hashes.iter().enumerate() {
            if let Some(ahead) = hashes.get(i + Self::PREFETCH_DISTANCE) {
                let mask = self.slots.len() - 1;
                // SAFETY: masked by `slots.len() - 1`, and `slots.len()` is a power of two.
                prefetch(unsafe { self.slots.get_unchecked(*ahead as usize & mask) });
            }
            self.insert(*hash);
        }
    }

    #[inline(always)]
    fn insert(&mut self, hash: u64) {
        if hash == Self::EMPTY {
            self.has_empty = true;
            return;
        }
        let mask = self.slots.len() - 1;
        let mut index = hash as usize & mask;
        loop {
            // SAFETY: `index` is masked by `slots.len() - 1`, and `slots.len()` is a power of two.
            let slot = unsafe { self.slots.get_unchecked_mut(index) };
            if *slot == hash {
                return;
            }
            if *slot == Self::EMPTY {
                *slot = hash;
                self.len += 1;
                if self.len * 2 > self.slots.len() {
                    self.grow();
                }
                return;
            }
            index = (index + 1) & mask;
        }
    }

    fn grow(&mut self) {
        let slots = self.slots.len() * 2;
        let old = std::mem::replace(&mut self.slots, vec![Self::EMPTY; slots]);
        let mask = slots - 1;
        for hash in old.into_iter().filter(|hash| *hash != Self::EMPTY) {
            let mut index = hash as usize & mask;
            while self.slots[index] != Self::EMPTY {
                index = (index + 1) & mask;
            }
            self.slots[index] = hash;
        }
    }
}

#[inline(always)]
fn prefetch(slot: &u64) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: a prefetch is only a hint, of a valid address.
    unsafe {
        use std::arch::x86_64::_MM_HINT_T0;
        use std::arch::x86_64::_mm_prefetch;
        _mm_prefetch::<_MM_HINT_T0>(slot as *const u64 as *const i8);
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = slot;
}

/// The hash set of one partition. Outputs its size once all its hashes are read.
pub struct CountDistinctBuild {
    /// The slots to allocate, on the first block so that each partition writes its own.
    slots: usize,
    set: Option<HashSet>,
}

impl CountDistinctBuild {
    /// `slots` is the number of slots to allocate up front; the set grows once half full.
    pub fn create(slots: usize) -> Self {
        CountDistinctBuild { slots, set: None }
    }
}

impl AccumulatingTransform for CountDistinctBuild {
    const NAME: &'static str = "CountDistinctBuild";

    fn transform(&mut self, data: DataBlock) -> Result<Vec<DataBlock>> {
        let BlockEntry::Column(Column::Number(NumberColumn::UInt64(hashes))) =
            data.get_by_offset(0)
        else {
            return Err(ErrorCode::Internal("CountDistinct expects UInt64 hashes"));
        };
        let slots = self.slots;
        self.set
            .get_or_insert_with(|| HashSet::with_slots(slots))
            .extend(hashes);
        Ok(vec![])
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if !output {
            return Ok(vec![]);
        }
        // Free the set before the count waits for the other partitions.
        let count = self.set.take().map_or(0, |set| set.len()) as u64;
        Ok(vec![DataBlock::new_from_columns(vec![
            UInt64Type::from_data(vec![count]),
        ])])
    }
}

/// Adds up the sizes of the hash sets, and one for NULL if it counts and was read.
pub struct CountDistinctSum {
    count: u64,
    null_seen: Option<Arc<AtomicBool>>,
}

impl CountDistinctSum {
    pub fn create(null_seen: Option<Arc<AtomicBool>>) -> Self {
        CountDistinctSum {
            count: 0,
            null_seen,
        }
    }
}

impl AccumulatingTransform for CountDistinctSum {
    const NAME: &'static str = "CountDistinctSum";

    fn transform(&mut self, data: DataBlock) -> Result<Vec<DataBlock>> {
        let BlockEntry::Column(Column::Number(NumberColumn::UInt64(counts))) =
            data.get_by_offset(0)
        else {
            return Err(ErrorCode::Internal("CountDistinct expects UInt64 counts"));
        };
        self.count += counts.iter().sum::<u64>();
        Ok(vec![])
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if !output {
            return Ok(vec![]);
        }
        // Every scatter finished before the hash sets it feeds, and those before this sum.
        let null = self
            .null_seen
            .as_ref()
            .is_some_and(|null_seen| null_seen.load(Ordering::Acquire));
        Ok(vec![DataBlock::new_from_columns(vec![
            UInt64Type::from_data(vec![self.count + null as u64]),
        ])])
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet as StdHashSet;

    use super::HashSet;
    use super::hash_key;

    #[test]
    fn test_hash_set_counts_distinct_hashes_across_growth() {
        let mut set = HashSet::with_slots(0);
        let mut hashes = (0..10_000u64).map(hash_key).collect::<Vec<_>>();
        hashes.extend((0..10_000u64).rev().map(hash_key));
        // The hash that marks empty slots, and one placed in the last slot at every size.
        hashes.extend([HashSet::EMPTY, HashSet::EMPTY, u64::MAX - 1, u64::MAX - 1]);
        set.extend(&hashes);
        assert_eq!(set.len(), 10_002);
        assert!(set.slots.len() >= 2 * set.len);
    }

    #[test]
    fn test_hash_key_keeps_distinct_keys_distinct() {
        let keys = (0..1000u64)
            .chain((0..1000).map(|i| u64::MAX - i))
            .chain((0..1000).map(|i| (i as i64 - 500) as u64))
            .collect::<StdHashSet<_>>();
        let hashes = keys
            .iter()
            .map(|key| hash_key(*key))
            .collect::<StdHashSet<_>>();
        assert_eq!(hashes.len(), keys.len());
    }
}
