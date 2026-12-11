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

//! Counts the distinct values of one fixed-size column, in total or per group of fixed-size
//! group keys, without merging hash tables of keys.
//!
//! [`CountDistinctScatter`] maps every key to a 64-bit hash with a bijection, so two keys are
//! equal exactly when their hashes are, and packs the group keys of the row into a `u64` with
//! [`GroupLayout`]. It routes each row by a hash of both to one of `partitions` hash sets, so
//! that each [`CountDistinctBuild`] sees all occurrences of its pairs of group and key and no
//! other's. Without group keys the sizes of the sets add up to the distinct count in
//! [`CountDistinctSum`]. With group keys each set counts its pairs per group, and the counts are
//! routed by group to [`CountDistinctCombine`], which adds them up.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use databend_common_column::bitmap::Bitmap;
use databend_common_column::buffer::Buffer;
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

use crate::servers::flight::v1::exchange::ExchangeShuffleMeta;

/// The bits of a key of this type, mapped one to one to the low bits of a `u64` by
/// [`read_bits`]: integers, Date and Timestamp, also inside `Nullable`. `None` for other types.
pub fn count_distinct_key_bits(data_type: &DataType) -> Option<u32> {
    match data_type.remove_nullable() {
        DataType::Number(NumberDataType::UInt8 | NumberDataType::Int8) => Some(8),
        DataType::Number(NumberDataType::UInt16 | NumberDataType::Int16) => Some(16),
        DataType::Number(NumberDataType::UInt32 | NumberDataType::Int32) | DataType::Date => {
            Some(32)
        }
        DataType::Number(NumberDataType::UInt64 | NumberDataType::Int64) | DataType::Timestamp => {
            Some(64)
        }
        _ => None,
    }
}

/// Appends the bits of the values of `column`, zero-extended to `u64`. NULL rows are read as
/// whatever value they hold.
fn read_bits(column: &Column, bits: &mut Vec<u64>) -> Result<()> {
    match column {
        Column::Number(NumberColumn::UInt8(v)) => bits.extend(v.iter().map(|v| *v as u64)),
        Column::Number(NumberColumn::UInt16(v)) => bits.extend(v.iter().map(|v| *v as u64)),
        Column::Number(NumberColumn::UInt32(v)) => bits.extend(v.iter().map(|v| *v as u64)),
        Column::Number(NumberColumn::UInt64(v)) => bits.extend_from_slice(v),
        Column::Number(NumberColumn::Int8(v)) => bits.extend(v.iter().map(|v| *v as u8 as u64)),
        Column::Number(NumberColumn::Int16(v)) => bits.extend(v.iter().map(|v| *v as u16 as u64)),
        Column::Number(NumberColumn::Int32(v)) | Column::Date(v) => {
            bits.extend(v.iter().map(|v| *v as u32 as u64))
        }
        Column::Number(NumberColumn::Int64(v)) | Column::Timestamp(v) => {
            bits.extend(v.iter().map(|v| *v as u64))
        }
        column => {
            return Err(ErrorCode::Internal(format!(
                "CountDistinct cannot read keys of type {}",
                column.data_type()
            )));
        }
    }
    Ok(())
}

/// The column of `data_type`, not nullable, of the values whose bits [`read_bits`] read.
fn column_from_bits(data_type: &DataType, bits: impl Iterator<Item = u64>) -> Result<Column> {
    fn buffer<T>(values: impl Iterator<Item = T>) -> Buffer<T> {
        values.collect()
    }
    Ok(match data_type {
        DataType::Number(NumberDataType::UInt8) => {
            Column::Number(NumberColumn::UInt8(buffer(bits.map(|b| b as u8))))
        }
        DataType::Number(NumberDataType::UInt16) => {
            Column::Number(NumberColumn::UInt16(buffer(bits.map(|b| b as u16))))
        }
        DataType::Number(NumberDataType::UInt32) => {
            Column::Number(NumberColumn::UInt32(buffer(bits.map(|b| b as u32))))
        }
        DataType::Number(NumberDataType::UInt64) => {
            Column::Number(NumberColumn::UInt64(buffer(bits)))
        }
        DataType::Number(NumberDataType::Int8) => {
            Column::Number(NumberColumn::Int8(buffer(bits.map(|b| b as u8 as i8))))
        }
        DataType::Number(NumberDataType::Int16) => {
            Column::Number(NumberColumn::Int16(buffer(bits.map(|b| b as u16 as i16))))
        }
        DataType::Number(NumberDataType::Int32) => {
            Column::Number(NumberColumn::Int32(buffer(bits.map(|b| b as u32 as i32))))
        }
        DataType::Number(NumberDataType::Int64) => {
            Column::Number(NumberColumn::Int64(buffer(bits.map(|b| b as i64))))
        }
        DataType::Date => Column::Date(buffer(bits.map(|b| b as u32 as i32))),
        DataType::Timestamp => Column::Timestamp(buffer(bits.map(|b| b as i64))),
        data_type => {
            return Err(ErrorCode::Internal(format!(
                "CountDistinct cannot build group keys of type {data_type}"
            )));
        }
    })
}

/// The values and validity of a column, nullable or not.
fn split_nullable(column: &Column) -> (&Column, Option<&Bitmap>) {
    match column {
        Column::Nullable(column) => (column.column(), Some(column.validity())),
        column => (column, None),
    }
}

/// Packs the group keys of a row into a `u64`. Each key takes the bits of its type, see
/// [`count_distinct_key_bits`], and a nullable key one more bit, set for NULL.
#[derive(Clone, Debug)]
pub struct GroupLayout {
    /// The type of each key and its lowest bit.
    keys: Vec<(DataType, u32)>,
}

impl GroupLayout {
    /// `None` when a key has no bits or all keys need more than 64 bits.
    pub fn try_create(data_types: Vec<DataType>) -> Option<Self> {
        let mut keys = Vec::with_capacity(data_types.len());
        let mut offset = 0;
        for data_type in data_types {
            let bits = count_distinct_key_bits(&data_type)? + data_type.is_nullable() as u32;
            if offset + bits > 64 {
                return None;
            }
            keys.push((data_type, offset));
            offset += bits;
        }
        Some(GroupLayout { keys })
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// The bits of the packed keys.
    pub fn bits(&self) -> u32 {
        self.keys.last().map_or(0, |(data_type, offset)| {
            offset
                + count_distinct_key_bits(data_type).unwrap_or(0)
                + data_type.is_nullable() as u32
        })
    }

    /// Packs the keys of the rows of `data`, at `offsets`, into `groups`.
    fn encode(
        &self,
        data: &DataBlock,
        offsets: &[usize],
        groups: &mut Vec<u64>,
        bits: &mut Vec<u64>,
    ) -> Result<()> {
        groups.clear();
        groups.resize(data.num_rows(), 0);
        for ((data_type, offset), column) in self.keys.iter().zip(offsets) {
            let column = data.get_by_offset(*column).to_column().decode_owned();
            let (column, validity) = split_nullable(&column);
            bits.clear();
            read_bits(column, bits)?;
            match validity {
                Some(validity) => {
                    let null = 1 << (offset + count_distinct_key_bits(data_type).unwrap_or(0));
                    for ((group, bits), valid) in
                        groups.iter_mut().zip(bits.iter()).zip(validity.iter())
                    {
                        *group |= if valid { bits << offset } else { null };
                    }
                }
                None => {
                    for (group, bits) in groups.iter_mut().zip(bits.iter()) {
                        *group |= bits << offset;
                    }
                }
            }
        }
        Ok(())
    }

    /// The columns of the keys packed in `groups`.
    fn decode(&self, groups: &[u64]) -> Result<Vec<Column>> {
        let mut columns = Vec::with_capacity(self.keys.len());
        for (data_type, offset) in &self.keys {
            let bits = count_distinct_key_bits(data_type).unwrap_or(0);
            let mask = u64::MAX >> (64 - bits);
            let values = groups.iter().map(|group| (group >> offset) & mask);
            let column = column_from_bits(&data_type.remove_nullable(), values)?;
            columns.push(match data_type.is_nullable() {
                true => {
                    let null = 1 << (offset + bits);
                    let validity = groups.iter().map(|group| group & null == 0).collect();
                    column.wrap_nullable(Some(validity))
                }
                false => column,
            });
        }
        Ok(columns)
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

/// The hash of a pair of a packed group and the hash of a key.
#[inline(always)]
fn pair_hash(group: u64, key_hash: u64) -> u64 {
    key_hash ^ hash_key(group)
}

/// The partition of a hash, from its high 32 bits. [`HashTable`] places it by its low bits.
#[inline(always)]
fn partition_of(hash: u64, partitions: u64) -> usize {
    (((hash >> 32) * partitions) >> 32) as usize
}

/// A key of [`HashTable`].
trait TableKey: Copy + Eq {
    /// Marks an empty slot. Not zero, so that the slots are not allocated zeroed: the first write
    /// to a lazily zeroed page copies the shared zero page, and every copy flushes the TLBs of
    /// all the threads of the process.
    const EMPTY: Self;

    fn slot_hash(&self) -> u64;
}

/// The hash of a key, already mixed by [`hash_key`].
impl TableKey for u64 {
    const EMPTY: Self = u64::MAX;

    #[inline(always)]
    fn slot_hash(&self) -> u64 {
        *self
    }
}

/// A group packed by [`GroupLayout`] and the hash of a key, a key of the hash set of pairs.
trait PairKey: TableKey {
    /// Whether a group packed in this many bits fits.
    fn fits(group_bits: u32) -> bool;

    fn new(group: u64, key_hash: u64) -> Self;

    fn group(&self) -> u64;
}

/// A pair of a group packed in at most 32 bits, in 12 bytes.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(C, packed(4))]
struct Pair32 {
    group: u32,
    key_hash: u64,
}

impl TableKey for Pair32 {
    const EMPTY: Self = Pair32 {
        group: u32::MAX,
        key_hash: u64::MAX,
    };

    #[inline(always)]
    fn slot_hash(&self) -> u64 {
        pair_hash(self.group as u64, self.key_hash)
    }
}

impl PairKey for Pair32 {
    fn fits(group_bits: u32) -> bool {
        group_bits <= 32
    }

    #[inline(always)]
    fn new(group: u64, key_hash: u64) -> Self {
        Pair32 {
            group: group as u32,
            key_hash,
        }
    }

    #[inline(always)]
    fn group(&self) -> u64 {
        self.group as u64
    }
}

/// A pair of a group packed in at most 64 bits.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Pair64 {
    group: u64,
    key_hash: u64,
}

impl TableKey for Pair64 {
    const EMPTY: Self = Pair64 {
        group: u64::MAX,
        key_hash: u64::MAX,
    };

    #[inline(always)]
    fn slot_hash(&self) -> u64 {
        pair_hash(self.group, self.key_hash)
    }
}

impl PairKey for Pair64 {
    fn fits(group_bits: u32) -> bool {
        group_bits <= 64
    }

    #[inline(always)]
    fn new(group: u64, key_hash: u64) -> Self {
        Pair64 { group, key_hash }
    }

    #[inline(always)]
    fn group(&self) -> u64 {
        self.group
    }
}

/// A group packed by [`GroupLayout`].
#[derive(Clone, Copy, PartialEq, Eq)]
struct Group(u64);

impl TableKey for Group {
    const EMPTY: Self = Group(u64::MAX);

    #[inline(always)]
    fn slot_hash(&self) -> u64 {
        hash_key(self.0)
    }
}

/// An open addressing hash table with linear probing. It places a key by the low 32 bits of its
/// hash, scaled to any number of slots, and grows before it is more than half full.
struct HashTable<K: TableKey, V: Copy + Default> {
    slots: Vec<(K, V)>,
    len: usize,
    /// The value of `K::EMPTY`, which no slot can hold.
    empty: Option<V>,
}

impl<K: TableKey, V: Copy + Default> HashTable<K, V> {
    /// Prefetching the slot of the key this many keys ahead hides most memory latency of a
    /// table that exceeds the caches.
    const PREFETCH_DISTANCE: usize = 16;

    /// The most slots: an index is scaled from 32 bits.
    const MAX_SLOTS: usize = 1 << 32;

    fn with_slots(slots: usize) -> Self {
        HashTable {
            slots: vec![(K::EMPTY, V::default()); slots.clamp(16, Self::MAX_SLOTS)],
            len: 0,
            empty: None,
        }
    }

    /// The first slot to probe for a hash, among `slots`.
    #[inline(always)]
    fn index_of(hash: u64, slots: usize) -> usize {
        ((hash as u32 as u64 * slots as u64) >> 32) as usize
    }

    fn len(&self) -> usize {
        self.len + self.empty.is_some() as usize
    }

    /// The value of `key`, inserted with the default value if absent.
    #[inline(always)]
    fn value_mut(&mut self, key: K) -> &mut V {
        self.entry(key, key.slot_hash()).0
    }

    /// The value of `key` whose `slot_hash` is `hash`, inserted with the default value if
    /// absent, and whether it was inserted.
    #[inline(always)]
    fn entry(&mut self, key: K, hash: u64) -> (&mut V, bool) {
        if key == K::EMPTY {
            let inserted = self.empty.is_none();
            return (self.empty.get_or_insert_with(V::default), inserted);
        }
        if (self.len + 1) * 2 > self.slots.len() {
            self.grow();
        }
        let slots = self.slots.len();
        let mut index = Self::index_of(hash, slots);
        let inserted = loop {
            // SAFETY: `index_of` and the wrap below keep `index` below `slots`.
            let slot = unsafe { self.slots.get_unchecked_mut(index) };
            if slot.0 == K::EMPTY {
                slot.0 = key;
                self.len += 1;
                break true;
            }
            if slot.0 == key {
                break false;
            }
            index += 1;
            if index == slots {
                index = 0;
            }
        };
        // SAFETY: as above.
        (
            unsafe { &mut self.slots.get_unchecked_mut(index).1 },
            inserted,
        )
    }

    /// Hints the CPU to load the slot of a key whose `slot_hash` is `hash`.
    #[inline(always)]
    fn prefetch(&self, hash: u64) {
        // SAFETY: `index_of` is below `slots.len()`.
        let slot = unsafe {
            self.slots
                .get_unchecked(Self::index_of(hash, self.slots.len()))
        };
        #[cfg(target_arch = "x86_64")]
        // SAFETY: a prefetch is only a hint, of a valid address.
        unsafe {
            use std::arch::x86_64::_MM_HINT_T0;
            use std::arch::x86_64::_mm_prefetch;
            _mm_prefetch::<_MM_HINT_T0>(slot as *const (K, V) as *const i8);
        }
        #[cfg(not(target_arch = "x86_64"))]
        let _ = slot;
    }

    fn grow(&mut self) {
        let slots = (self.slots.len() * 2).min(Self::MAX_SLOTS);
        let old = std::mem::replace(&mut self.slots, vec![(K::EMPTY, V::default()); slots]);
        for (key, value) in old.into_iter().filter(|(key, _)| *key != K::EMPTY) {
            let mut index = Self::index_of(key.slot_hash(), slots);
            while self.slots[index].0 != K::EMPTY {
                index = (index + 1) % slots;
            }
            self.slots[index] = (key, value);
        }
    }

    fn iter(&self) -> impl Iterator<Item = (K, V)> + '_ {
        let empty = self.empty.map(|value| (K::EMPTY, value));
        self.slots
            .iter()
            .copied()
            .filter(|(key, _)| *key != K::EMPTY)
            .chain(empty)
    }
}

impl<K: TableKey> HashTable<K, ()> {
    /// Inserts `keys` whose `slot_hash` are `hashes`, and calls `inserted` with each key that
    /// was absent.
    fn insert_all(&mut self, keys: &[K], hashes: &[u64], mut inserted: impl FnMut(K)) {
        for (i, (key, hash)) in keys.iter().zip(hashes).enumerate() {
            if let Some(ahead) = hashes.get(i + Self::PREFETCH_DISTANCE) {
                self.prefetch(*ahead);
            }
            if self.entry(*key, *hash).1 {
                inserted(*key);
            }
        }
    }
}

/// Routes the rows of each block by their key, and group keys if any, to one block per
/// partition, for `ExchangeShuffleTransform` to deliver block `i` to the hash set of partition
/// `i`. A block holds the hashes of the keys, after the packed groups if grouped.
pub struct CountDistinctScatter {
    key: usize,
    /// The offsets of the group keys, packed by `layout`.
    groups: Vec<usize>,
    layout: GroupLayout,
    partitions: usize,
    /// Set when NULL counts as one distinct value; it becomes true once a NULL key is read.
    /// Otherwise rows of a NULL key are skipped.
    null_seen: Option<Arc<AtomicBool>>,
    key_hashes: Vec<u64>,
    packed_groups: Vec<u64>,
    /// The groups of rows of a NULL key.
    null_groups: Vec<u64>,
    bits: Vec<u64>,
    routes: Vec<u32>,
}

impl CountDistinctScatter {
    pub fn create(
        key: usize,
        groups: Vec<usize>,
        layout: GroupLayout,
        partitions: usize,
        null_seen: Option<Arc<AtomicBool>>,
    ) -> Self {
        CountDistinctScatter {
            key,
            groups,
            layout,
            partitions,
            null_seen,
            key_hashes: vec![],
            packed_groups: vec![],
            null_groups: vec![],
            bits: vec![],
            routes: vec![],
        }
    }
}

impl AccumulatingTransform for CountDistinctScatter {
    const NAME: &'static str = "CountDistinctScatter";

    fn transform(&mut self, data: DataBlock) -> Result<Vec<DataBlock>> {
        let column = data.get_by_offset(self.key).to_column().decode_owned();
        let (column, validity) = split_nullable(&column);
        let validity = validity.filter(|validity| validity.null_count() > 0);
        if let (Some(_), Some(null_seen)) = (validity, &self.null_seen) {
            null_seen.store(true, Ordering::Release);
        }
        self.key_hashes.clear();
        read_bits(column, &mut self.key_hashes)?;
        let grouped = !self.groups.is_empty();
        if grouped {
            let (groups, bits) = (&mut self.packed_groups, &mut self.bits);
            self.layout.encode(&data, &self.groups, groups, bits)?;
        }

        let partitions = self.partitions as u64;
        let mut counts = vec![0usize; self.partitions];
        self.routes.clear();
        // A row that repeats the last row kept, as clustered data often does, goes nowhere
        // either: its partition would find the pair in its set.
        let mut last = None;
        let mut group_hash = (u64::MAX, hash_key(u64::MAX));
        self.null_groups.clear();
        for (row, key) in self.key_hashes.iter_mut().enumerate() {
            // NULLs go nowhere: u32::MAX is no partition. A group still counts 0 when all its
            // keys are NULL, so it is sent alone.
            if validity.is_some_and(|validity| !validity.get_bit(row)) {
                self.routes.push(u32::MAX);
                if grouped && self.null_groups.last() != Some(&self.packed_groups[row]) {
                    self.null_groups.push(self.packed_groups[row]);
                }
                continue;
            }
            *key = hash_key(*key);
            let group = if grouped { self.packed_groups[row] } else { 0 };
            if last == Some((group, *key)) {
                self.routes.push(u32::MAX);
                continue;
            }
            last = Some((group, *key));
            let hash = match grouped {
                true => {
                    if group_hash.0 != group {
                        group_hash = (group, hash_key(group));
                    }
                    *key ^ group_hash.1
                }
                false => *key,
            };
            let partition = partition_of(hash, partitions);
            counts[partition] += 1;
            self.routes.push(partition as u32);
        }

        let mut key_hashes = counts
            .iter()
            .map(|count| Vec::with_capacity(*count))
            .collect::<Vec<Vec<u64>>>();
        let mut packed_groups = match grouped {
            true => counts
                .iter()
                .map(|count| Vec::with_capacity(*count))
                .collect(),
            false => vec![],
        };
        for (row, partition) in self.routes.iter().enumerate() {
            let partition = *partition as usize;
            if partition < self.partitions {
                key_hashes[partition].push(self.key_hashes[row]);
                if grouped {
                    packed_groups[partition].push(self.packed_groups[row]);
                }
            }
        }
        let mut packed_groups = packed_groups.into_iter();
        let blocks = key_hashes
            .into_iter()
            .map(|key_hashes| {
                let groups = packed_groups.next();
                if key_hashes.is_empty() {
                    return DataBlock::empty();
                }
                let mut columns = Vec::with_capacity(2);
                columns.extend(groups.map(UInt64Type::from_data));
                columns.push(UInt64Type::from_data(key_hashes));
                DataBlock::new_from_columns(columns)
            })
            .collect();
        let mut output = vec![DataBlock::empty_with_meta(ExchangeShuffleMeta::create(
            blocks,
        ))];
        if !self.null_groups.is_empty() {
            output.push(group_blocks(&self.null_groups, None, self.partitions));
        }
        Ok(output)
    }
}

/// Routes `groups`, and their `counts` if any, by group to one block per partition: the groups
/// alone mark groups that exist but may have no key.
fn group_blocks(groups: &[u64], counts: Option<&[u64]>, partitions: usize) -> DataBlock {
    let mut blocks = vec![(vec![], vec![]); partitions];
    for (i, group) in groups.iter().enumerate() {
        let (groups, counts_of) = &mut blocks[partition_of(hash_key(*group), partitions as u64)];
        groups.push(*group);
        if let Some(counts) = counts {
            counts_of.push(counts[i]);
        }
    }
    let blocks = blocks
        .into_iter()
        .map(|(groups, counts_of)| {
            if groups.is_empty() {
                return DataBlock::empty();
            }
            let mut columns = vec![UInt64Type::from_data(groups)];
            if counts.is_some() {
                columns.push(UInt64Type::from_data(counts_of));
            }
            DataBlock::new_from_columns(columns)
        })
        .collect();
    DataBlock::empty_with_meta(ExchangeShuffleMeta::create(blocks))
}

/// The hash set of the pairs of group and key of one partition, and the count of pairs of each
/// group in it.
struct PairSet<P: PairKey> {
    pairs: HashTable<P, ()>,
    counts: HashTable<Group, u64>,
    keys: Vec<P>,
    hashes: Vec<u64>,
}

impl<P: PairKey> PairSet<P> {
    fn with_slots(slots: usize) -> Self {
        PairSet {
            pairs: HashTable::with_slots(slots),
            counts: HashTable::with_slots(0),
            keys: vec![],
            hashes: vec![],
        }
    }

    fn insert(&mut self, groups: &[u64], key_hashes: Option<&[u64]>) {
        let Some(key_hashes) = key_hashes else {
            for group in groups {
                self.counts.value_mut(Group(*group));
            }
            return;
        };
        self.keys.clear();
        self.hashes.clear();
        let mut group_hash = (u64::MAX, hash_key(u64::MAX));
        for (group, key_hash) in groups.iter().zip(key_hashes) {
            if group_hash.0 != *group {
                group_hash = (*group, hash_key(*group));
            }
            self.keys.push(P::new(*group, *key_hash));
            self.hashes.push(*key_hash ^ group_hash.1);
        }

        // Count the new pairs of a run of rows of one group at once.
        let mut run = (u64::MAX, 0);
        let counts = &mut self.counts;
        self.pairs.insert_all(&self.keys, &self.hashes, |pair| {
            if run.0 != pair.group() {
                if run.1 > 0 {
                    *counts.value_mut(Group(run.0)) += run.1;
                }
                run = (pair.group(), 0);
            }
            run.1 += 1;
        });
        if run.1 > 0 {
            *counts.value_mut(Group(run.0)) += run.1;
        }
    }
}

enum Pairs {
    Narrow(PairSet<Pair32>),
    Wide(PairSet<Pair64>),
}

/// The hash set of the keys, or of the pairs of group and key, of one partition. Without groups
/// it outputs the size of the set. With groups it counts the pairs of each group, and routes the
/// counts by group to the partitions of [`CountDistinctCombine`].
pub struct CountDistinctBuild {
    /// The slots to allocate, on the first block so that each partition writes its own.
    slots: usize,
    partitions: usize,
    /// The bits of the packed groups, if grouped.
    group_bits: Option<u32>,
    keys: Option<HashTable<u64, ()>>,
    pairs: Option<Pairs>,
}

impl CountDistinctBuild {
    /// `slots` is the number of slots to allocate up front; the set grows once half full.
    pub fn create(slots: usize, partitions: usize, group_bits: Option<u32>) -> Self {
        CountDistinctBuild {
            slots,
            partitions,
            group_bits,
            keys: None,
            pairs: None,
        }
    }

    /// The bytes of a slot of the hash set of a partition, for groups of `group_bits`.
    pub fn slot_bytes(group_bits: Option<u32>) -> usize {
        match group_bits {
            None => size_of::<u64>(),
            Some(bits) if Pair32::fits(bits) => size_of::<Pair32>(),
            Some(_) => size_of::<Pair64>(),
        }
    }

    fn insert_pairs(&mut self, group_bits: u32, groups: &[u64], key_hashes: Option<&[u64]>) {
        let slots = self.slots;
        match self
            .pairs
            .get_or_insert_with(|| match Pair32::fits(group_bits) {
                true => Pairs::Narrow(PairSet::with_slots(slots)),
                false => Pairs::Wide(PairSet::with_slots(slots)),
            }) {
            Pairs::Narrow(pairs) => pairs.insert(groups, key_hashes),
            Pairs::Wide(pairs) => pairs.insert(groups, key_hashes),
        }
    }

    /// Routes the counts by group to the partitions of [`CountDistinctCombine`].
    fn route_counts(&mut self) -> DataBlock {
        // Free the pairs before the counts wait for the other partitions.
        let counts = match self.pairs.take() {
            Some(Pairs::Narrow(pairs)) => pairs.counts,
            Some(Pairs::Wide(pairs)) => pairs.counts,
            None => HashTable::with_slots(0),
        };
        let (groups, counts): (Vec<u64>, Vec<u64>) = counts
            .iter()
            .map(|(Group(group), count)| (group, count))
            .unzip();
        group_blocks(&groups, Some(&counts), self.partitions)
    }
}

impl AccumulatingTransform for CountDistinctBuild {
    const NAME: &'static str = "CountDistinctBuild";

    fn transform(&mut self, data: DataBlock) -> Result<Vec<DataBlock>> {
        match self.group_bits {
            None => {
                let key_hashes = uint64_column(&data, 0)?;
                let slots = self.slots;
                self.keys
                    .get_or_insert_with(|| HashTable::with_slots(slots))
                    .insert_all(key_hashes, key_hashes, |_| ());
            }
            Some(bits) => {
                let groups = uint64_column(&data, 0)?;
                // Groups alone, of rows of a NULL key, only need to exist.
                let key_hashes = match data.num_columns() {
                    1 => None,
                    _ => Some(uint64_column(&data, 1)?.as_slice()),
                };
                self.insert_pairs(bits, groups, key_hashes)
            }
        }
        Ok(vec![])
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if !output {
            return Ok(vec![]);
        }
        if self.group_bits.is_some() {
            return Ok(vec![self.route_counts()]);
        }
        // Free the set before the count waits for the other partitions.
        let count = self.keys.take().map_or(0, |keys| keys.len()) as u64;
        Ok(vec![DataBlock::new_from_columns(vec![
            UInt64Type::from_data(vec![count]),
        ])])
    }
}

fn uint64_column(data: &DataBlock, offset: usize) -> Result<&Buffer<u64>> {
    match data.get_by_offset(offset) {
        BlockEntry::Column(Column::Number(NumberColumn::UInt64(values))) => Ok(values),
        _ => Err(ErrorCode::Internal("CountDistinct expects UInt64 columns")),
    }
}

/// Adds up the counts of the groups routed to one partition, and outputs the count and the
/// group keys of each.
pub struct CountDistinctCombine {
    layout: GroupLayout,
    max_block_rows: usize,
    counts: HashTable<Group, u64>,
}

impl CountDistinctCombine {
    pub fn create(layout: GroupLayout, max_block_rows: usize) -> Self {
        CountDistinctCombine {
            layout,
            max_block_rows,
            counts: HashTable::with_slots(0),
        }
    }
}

impl AccumulatingTransform for CountDistinctCombine {
    const NAME: &'static str = "CountDistinctCombine";

    fn transform(&mut self, data: DataBlock) -> Result<Vec<DataBlock>> {
        let groups = uint64_column(&data, 0)?;
        let counts = uint64_column(&data, 1)?;
        for (group, count) in groups.iter().zip(counts.iter()) {
            *self.counts.value_mut(Group(*group)) += count;
        }
        Ok(vec![])
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        let counts = std::mem::replace(&mut self.counts, HashTable::with_slots(0));
        if !output || counts.len() == 0 {
            return Ok(vec![]);
        }
        let (groups, counts): (Vec<u64>, Vec<u64>) = counts
            .iter()
            .map(|(Group(group), count)| (group, count))
            .unzip();
        let mut columns = vec![UInt64Type::from_data(counts)];
        columns.extend(self.layout.decode(&groups)?);
        Ok(DataBlock::new_from_columns(columns).split_by_rows_no_tail(self.max_block_rows.max(1)))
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
        self.count += uint64_column(&data, 0)?.iter().sum::<u64>();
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

    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int8Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::UInt16Type;

    use super::GroupLayout;
    use super::HashTable;
    use super::Pair32;
    use super::Pair64;
    use super::PairKey;
    use super::TableKey;
    use super::hash_key;

    #[test]
    fn test_hash_table_counts_distinct_keys_across_growth() {
        let mut set = HashTable::<u64, ()>::with_slots(0);
        let mut hashes = (0..10_000u64).map(hash_key).collect::<Vec<_>>();
        hashes.extend((0..10_000u64).rev().map(hash_key));
        // The key that marks empty slots, and one placed in the last slots at every size.
        hashes.extend([u64::EMPTY, u64::EMPTY, u64::MAX - 1, u64::MAX - 1]);
        set.insert_all(&hashes, &hashes, |_| ());
        assert_eq!(set.len(), 10_002);
        assert!(set.slots.len() >= 2 * set.len);

        count_pairs::<Pair32>();
        count_pairs::<Pair64>();
    }

    fn count_pairs<P: PairKey>() {
        let mut pairs = HashTable::<P, ()>::with_slots(0);
        let keys =
            (0..3u64).flat_map(|group| (0..1000u64).map(move |key| P::new(group, hash_key(key))));
        let keys = keys
            .clone()
            .chain(keys)
            .chain([P::EMPTY])
            .collect::<Vec<_>>();
        let hashes = keys.iter().map(TableKey::slot_hash).collect::<Vec<_>>();
        let mut inserted = 0;
        pairs.insert_all(&keys, &hashes, |_| inserted += 1);
        assert_eq!(inserted, 3001);
        assert_eq!(pairs.len(), 3001);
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

    #[test]
    fn test_group_layout_round_trips_keys() {
        let types = vec![
            DataType::Number(NumberDataType::Int8).wrap_nullable(),
            DataType::Number(NumberDataType::UInt64),
        ];
        assert!(GroupLayout::try_create(types.clone()).is_none());

        let types = vec![
            DataType::Number(NumberDataType::Int8).wrap_nullable(),
            DataType::Date,
            DataType::Number(NumberDataType::UInt16),
        ];
        let layout = GroupLayout::try_create(types).unwrap();
        let tiny =
            Int8Type::from_data_with_validity(vec![-128, 0, 127, 5], vec![true, true, true, false]);
        let date = Column::Date(vec![-1, 0, i32::MAX, i32::MIN].into());
        let small = UInt16Type::from_data(vec![0u16, 1, u16::MAX, 7]);
        let block = DataBlock::new_from_columns(vec![tiny.clone(), date.clone(), small.clone()]);
        let (mut groups, mut bits) = (vec![], vec![]);
        layout
            .encode(&block, &[0, 1, 2], &mut groups, &mut bits)
            .unwrap();
        assert_eq!(groups.iter().collect::<StdHashSet<_>>().len(), 4);
        assert_eq!(layout.decode(&groups).unwrap(), vec![tiny, date, small]);
    }
}
