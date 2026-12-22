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

//! Counts the distinct values of one fixed-size or string column, in total or per group of
//! fixed-size group keys, without merging hash tables of keys, see
//! [`build_count_distinct_pipeline`].
//!
//! Every fixed-size key is mapped to a 64-bit hash with a bijection, so two keys are equal
//! exactly when their hashes are. A string is mapped to its XXH3 128-bit hash, which two distinct
//! strings share with a probability of 2^-128. The group keys of a row are packed into a `u64`
//! with [`GroupLayout`].

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_base::uniq_id::GlobalUniq;
use databend_common_base::base::ProgressValues;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::buffer::Buffer;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FromData;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataKind;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::types::decimal::DecimalColumn;
use databend_common_expression::types::i256;
use databend_common_expression::types::number::Number;
use databend_common_expression::with_integer_mapped_type;
use databend_common_hashtable::PrehashedKey;
use databend_common_hashtable::PrehashedTable;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::core::check_interrupt;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::AccumulatingTransformer;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::traits::Location;
use databend_common_storage::DataOperator;
use databend_common_storages_parquet::ReadSettings;
use log::info;
use parking_lot::Mutex;
use parquet::file::metadata::RowGroupMetaData;

use crate::pipelines::memory_settings::MemorySettingsExt;
use crate::servers::flight::v1::exchange::ExchangeShuffleMeta;
use crate::servers::flight::v1::exchange::ExchangeShuffleTransform;
use crate::sessions::QueryContext;
use crate::sessions::TableContext;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextSpillProgress;
use crate::spillers::Layout;
use crate::spillers::SpillAdapter;
use crate::spillers::SpillTarget;
use crate::spillers::SpillsBufferPool;
use crate::spillers::SpillsDataWriter;

/// The bits of a key of this type, mapped one to one to the low bits of a `u64` by
/// [`read_bits`]: integers, Date, Timestamp and Decimal64, also inside `Nullable`. `None` for
/// other types.
pub fn count_distinct_key_bits(data_type: &DataType) -> Option<u32> {
    match data_type.remove_nullable() {
        DataType::Number(ty) if ty.is_integer() => Some(ty.bit_width().into()),
        DataType::Date => Some(32),
        DataType::Timestamp => Some(64),
        DataType::Decimal(size) if size.data_kind() == DecimalDataKind::Decimal64 => Some(64),
        _ => None,
    }
}

/// Whether the distinct values of a key of this type are counted by their 128-bit hash: strings,
/// binaries, Decimal128 (bijective) and Decimal256, also inside `Nullable`.
pub fn count_distinct_hashes_key(data_type: &DataType) -> bool {
    match data_type.remove_nullable() {
        DataType::String | DataType::Binary => true,
        DataType::Decimal(size) => matches!(
            size.data_kind(),
            DecimalDataKind::Decimal128 | DecimalDataKind::Decimal256
        ),
        _ => false,
    }
}

/// Appends the bits of the values of `column`, zero-extended to `u64`. NULL rows are read as
/// whatever value they hold.
fn read_bits(column: &Column, bits: &mut Vec<u64>) -> Result<()> {
    if let Column::Number(NumberColumn::UInt64(v)) = column {
        bits.extend_from_slice(v);
        return Ok(());
    }
    with_integer_mapped_type!(|NUM| match column {
        Column::Number(NumberColumn::NUM(v)) => {
            // Discard sign extension before packing adjacent group keys.
            let mask = u64::MAX >> (u64::BITS - NUM::BITS);
            #[allow(
                clippy::unnecessary_cast,
                reason = "only redundant for the UInt64 template arm"
            )]
            bits.extend(v.iter().map(|v| *v as u64 & mask));
        }
        Column::Date(v) => bits.extend(v.iter().map(|v| *v as u32 as u64)),
        Column::Timestamp(v) => bits.extend(v.iter().map(|v| *v as u64)),
        Column::Decimal(DecimalColumn::Decimal64(v, _)) => {
            bits.extend(v.iter().map(|v| *v as u64));
        }
        column => {
            return Err(ErrorCode::Internal(format!(
                "CountDistinct cannot read keys of type {}",
                column.data_type()
            )));
        }
    });
    Ok(())
}

/// The column of `data_type`, not nullable, of the values whose bits [`read_bits`] read.
fn column_from_bits(data_type: &DataType, bits: impl Iterator<Item = u64>) -> Result<Column> {
    Ok(with_integer_mapped_type!(|NUM| match data_type {
        DataType::Number(NumberDataType::NUM) => {
            Column::Number(NUM::upcast_column(bits.map(|b| b as NUM).collect()))
        }
        DataType::Date => Column::Date(bits.map(|b| b as i32).collect()),
        DataType::Timestamp => Column::Timestamp(bits.map(|b| b as i64).collect()),
        DataType::Decimal(size) if size.data_kind() == DecimalDataKind::Decimal64 => {
            Column::Decimal(DecimalColumn::Decimal64(
                bits.map(|b| b as i64).collect(),
                *size,
            ))
        }
        data_type => {
            return Err(ErrorCode::Internal(format!(
                "CountDistinct cannot build group keys of type {data_type}"
            )));
        }
    }))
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

/// Rotate only the group so equal integer columns do not cancel under XOR.
#[inline(always)]
fn hash_group(group: u64) -> u64 {
    hash_key(group).rotate_left(23)
}

#[inline(always)]
fn pair_hash(group_hash: u64, key_hash: u64) -> u64 {
    group_hash ^ key_hash
}

/// The partition of a hash, from its high 32 bits. [`PrehashedTable`] places it by its low bits.
#[inline(always)]
fn partition_of(hash: u64, partitions: u64) -> usize {
    (((hash >> 32) * partitions) >> 32) as usize
}

/// The hash of a counted key: of an integer, Date or Timestamp by the bijection [`hash_key`], so
/// that it stands for the key, or of a string by a 128-bit hash, which two distinct strings
/// share with a probability of 2^-128.
trait KeyHash: Copy + Eq + Send + 'static {
    /// The hash of the empty slot.
    const MAX: Self;
    /// The `u64` words of the hash, as spilled.
    const WORDS: usize;

    /// 64 bits of the hash that place it.
    fn fold(&self) -> u64;

    fn word(&self, i: usize) -> u64;

    fn from_words(words: &[u64]) -> Self;

    /// Appends the hashes of the values of `column`. NULL rows are hashed as whatever value they
    /// hold.
    fn hash_column(column: &Column, hashes: &mut Vec<Self>) -> Result<()>;
}

impl KeyHash for u64 {
    const MAX: Self = u64::MAX;
    const WORDS: usize = 1;

    #[inline(always)]
    fn fold(&self) -> u64 {
        *self
    }

    fn word(&self, _i: usize) -> u64 {
        *self
    }

    fn from_words(words: &[u64]) -> Self {
        words[0]
    }

    fn hash_column(column: &Column, hashes: &mut Vec<Self>) -> Result<()> {
        let start = hashes.len();
        read_bits(column, hashes)?;
        for hash in &mut hashes[start..] {
            *hash = hash_key(*hash);
        }
        Ok(())
    }
}

/// The XXH3 128-bit hash of a string.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Hash128 {
    low: u64,
    high: u64,
}

impl Hash128 {
    #[inline(always)]
    fn of(bytes: &[u8]) -> Self {
        let hash = twox_hash::XxHash3_128::oneshot(bytes);
        Hash128 {
            low: hash as u64,
            high: (hash >> 64) as u64,
        }
    }

    /// Invertible 128-bit Feistel mix: distinct 128-bit values map to strictly distinct
    /// [`Hash128`] values, and `low` mixes both halves for bucket routing and slot probing.
    #[inline(always)]
    fn from_u128(value: u128) -> Self {
        let mut a = value as u64;
        let mut b = (value >> 64) as u64;
        a = hash_key(a ^ hash_key(b).rotate_left(17));
        b ^= hash_key(a);
        Hash128 { low: a, high: b }
    }
}

impl KeyHash for Hash128 {
    const MAX: Self = Hash128 {
        low: u64::MAX,
        high: u64::MAX,
    };
    const WORDS: usize = 2;

    #[inline(always)]
    fn fold(&self) -> u64 {
        self.low
    }

    fn word(&self, i: usize) -> u64 {
        [self.low, self.high][i]
    }

    fn from_words(words: &[u64]) -> Self {
        Hash128 {
            low: words[0],
            high: words[1],
        }
    }

    fn hash_column(column: &Column, hashes: &mut Vec<Self>) -> Result<()> {
        // A value often repeats the one of the previous row, and comparing them costs less than
        // hashing a long one again.
        fn hash_all<'a>(values: impl Iterator<Item = &'a [u8]>, hashes: &mut Vec<Hash128>) {
            let mut previous: Option<(&[u8], Hash128)> = None;
            hashes.extend(values.map(|value| match previous {
                Some((bytes, hash)) if bytes == value => hash,
                _ => {
                    let hash = Hash128::of(value);
                    previous = Some((value, hash));
                    hash
                }
            }));
        }
        match column {
            Column::String(column) => hash_all(column.iter().map(str::as_bytes), hashes),
            Column::Binary(column) => hash_all(column.iter(), hashes),
            Column::Decimal(DecimalColumn::Decimal128(values, _)) => {
                hashes.extend(values.iter().map(|&v| Hash128::from_u128(v as u128)));
            }
            Column::Decimal(DecimalColumn::Decimal256(values, _)) => {
                let mut previous: Option<(i256, Hash128)> = None;
                hashes.extend(values.iter().map(|&v| match previous {
                    Some((prev, hash)) if prev == v => hash,
                    _ => {
                        let hash = Hash128::of(&v.to_le_bytes());
                        previous = Some((v, hash));
                        hash
                    }
                }));
            }
            column => {
                return Err(ErrorCode::Internal(format!(
                    "CountDistinct cannot hash keys of type {}",
                    column.data_type()
                )));
            }
        }
        Ok(())
    }
}

/// A routed key: the hash of a key, or with group keys, a pair of a group packed by
/// [`GroupLayout`] and the hash of a key. Its `slot_hash` is `pair_hash(hash_group(group), key_hash.fold())`,
/// with a group of 0 without group keys, as the hash of 0 is 0.
trait RouteKey: PrehashedKey + Send + 'static {
    type Hash: KeyHash;

    /// Whether the key pairs a group with the hash of a key.
    const GROUPED: bool;

    fn new(group: u64, key_hash: Self::Hash) -> Self;

    fn group(&self) -> u64;

    fn key_hash(&self) -> Self::Hash;
}

impl RouteKey for u64 {
    type Hash = u64;

    const GROUPED: bool = false;

    #[inline(always)]
    fn new(_group: u64, key_hash: u64) -> Self {
        key_hash
    }

    #[inline(always)]
    fn group(&self) -> u64 {
        0
    }

    #[inline(always)]
    fn key_hash(&self) -> u64 {
        *self
    }
}

impl PrehashedKey for Hash128 {
    const EMPTY: Self = <Self as KeyHash>::MAX;

    #[inline(always)]
    fn slot_hash(&self) -> u64 {
        self.fold()
    }
}

impl RouteKey for Hash128 {
    type Hash = Hash128;

    const GROUPED: bool = false;

    #[inline(always)]
    fn new(_group: u64, key_hash: Hash128) -> Self {
        key_hash
    }

    #[inline(always)]
    fn group(&self) -> u64 {
        0
    }

    #[inline(always)]
    fn key_hash(&self) -> Hash128 {
        *self
    }
}

/// A pair of a group packed in at most 32 bits and the hash of a key, in 12 or 20 bytes.
#[repr(C, packed(4))]
struct Pair32<H> {
    group: u32,
    key_hash: H,
}

impl<H: Copy> Clone for Pair32<H> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<H: Copy> Copy for Pair32<H> {}

impl<H: KeyHash> PartialEq for Pair32<H> {
    #[inline(always)]
    fn eq(&self, other: &Self) -> bool {
        // Copied out of the packed fields.
        let (group, key_hash) = (self.group, self.key_hash);
        let (other_group, other_key_hash) = (other.group, other.key_hash);
        group == other_group && key_hash == other_key_hash
    }
}

impl<H: KeyHash> Eq for Pair32<H> {}

impl<H: KeyHash> PrehashedKey for Pair32<H> {
    const EMPTY: Self = Pair32 {
        group: u32::MAX,
        key_hash: H::MAX,
    };

    #[inline(always)]
    fn slot_hash(&self) -> u64 {
        let key_hash = self.key_hash;
        pair_hash(hash_group(self.group as u64), key_hash.fold())
    }
}

impl<H: KeyHash> RouteKey for Pair32<H> {
    type Hash = H;

    const GROUPED: bool = true;

    #[inline(always)]
    fn new(group: u64, key_hash: H) -> Self {
        Pair32 {
            group: group as u32,
            key_hash,
        }
    }

    #[inline(always)]
    fn group(&self) -> u64 {
        self.group as u64
    }

    #[inline(always)]
    fn key_hash(&self) -> H {
        self.key_hash
    }
}

/// A pair of a group packed in at most 64 bits and the hash of a key.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Pair64<H> {
    group: u64,
    key_hash: H,
}

impl<H: KeyHash> PrehashedKey for Pair64<H> {
    const EMPTY: Self = Pair64 {
        group: u64::MAX,
        key_hash: H::MAX,
    };

    #[inline(always)]
    fn slot_hash(&self) -> u64 {
        pair_hash(hash_group(self.group), self.key_hash.fold())
    }
}

impl<H: KeyHash> RouteKey for Pair64<H> {
    type Hash = H;

    const GROUPED: bool = true;

    #[inline(always)]
    fn new(group: u64, key_hash: H) -> Self {
        Pair64 { group, key_hash }
    }

    #[inline(always)]
    fn group(&self) -> u64 {
        self.group
    }

    #[inline(always)]
    fn key_hash(&self) -> H {
        self.key_hash
    }
}

/// A group packed by [`GroupLayout`], placed in its table by a hash seeded with `SEED`.
///
/// A table of groups grows as groups arrive, and groups that arrive in the order of their slots
/// pile up in its first slots, where each insertion then probes past all the others. A build
/// meets its groups in the order of the pair hashes of a bucket, and a combine in the order of
/// the slots of the table of a build, so each of the three orders has a hash of its own.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Group<const SEED: u64>(u64);

/// A group in the table of a [`Build`].
type BuildGroup = Group<0x9e3779b97f4a7c15>;
/// A group in the table of a [`CountDistinctCombine`].
type CombineGroup = Group<0xd6e8feb86659fd93>;

#[cfg(test)]
impl<const SEED: u64> Group<SEED> {
    fn of(group: u64) -> Self {
        Group(group)
    }
}

impl<const SEED: u64> PrehashedKey for Group<SEED> {
    const EMPTY: Self = Group(u64::MAX);

    #[inline(always)]
    fn slot_hash(&self) -> u64 {
        hash_key(self.0 ^ SEED)
    }
}

/// The buckets a stream routes its keys to, at least: the build of a bucket then takes several
/// small buffers from each stream, rather than one large one, and the buckets balance the threads.
const BUCKETS_PER_STREAM: usize = 16;
/// The bucket bits are within these bounds.
const MIN_BUCKET_BITS: u32 = 8;
const MAX_BUCKET_BITS: u32 = 12;
/// The bytes a bucket set takes at most, if the estimated keys allow: half of a common L2 cache,
/// so that the build of a bucket inserts without cache misses.
const BUCKET_SET_BYTES: usize = 512 << 10;
/// The bytes a buffer of a stream holds at least, if the estimated keys allow: with many streams,
/// many tiny buffers would scatter the reads of a build.
const MIN_BUFFER_BYTES: usize = 8 << 10;
/// The bytes of the set a stream inserts its keys into before it routes them. Low cardinality
/// inputs never leave it.
const LOCAL_SET_BYTES: usize = 1 << 20;
/// The keys a stream buffers before it removes the repeated ones from its buffers, and the
/// factor of the keys left after which it does so again.
const INITIAL_BUFFER_BUDGET: usize = 1 << 20;
const BUFFER_BUDGET_FACTOR: usize = 8;
/// A stream stops dropping the repeated keys of its buffers once a pass drops less than this
/// fraction of them: its keys barely repeat, and the builds drop the rest anyway.
const MIN_DROPPED_FRACTION: f64 = 0.1;
/// The groups of NULL keys a stream keeps, at least, before it drops the repeated ones.
const MIN_NULL_GROUPS_BUDGET: usize = 1 << 16;
/// The recent keys a stream remembers to skip their repetitions, a power of two.
const RECENT_KEYS: usize = 64;
/// A spill writes the keys of each of these partitions of consecutive buckets into one row
/// group, and a build reads back the row groups of one partition at a time.
const SPILL_PARTITION_BITS: u32 = 6;
const SPILL_PARTITIONS: usize = 1 << SPILL_PARTITION_BITS;
const _: () = assert!(SPILL_PARTITION_BITS <= MIN_BUCKET_BITS);
/// The bytes of keys a stream spills at once: half of the memory limit shared by the streams,
/// within these bounds. Each spill writes a row group per partition, which a build reads back
/// with one request: smaller spills would cost more requests than the memory they free.
const MIN_SPILL_BYTES: usize = 1 << 20;
const MAX_SPILL_BYTES: usize = 256 << 20;
/// The row groups a build fetches at once while it reads back a partition.
const SPILL_READS_IN_FLIGHT: usize = 16;

/// How the streams spill their keys under memory pressure: with the memory settings, files and
/// progress of the aggregation.
struct SpillContext {
    ctx: Arc<QueryContext>,
    memory: MemorySettings,
    /// The least bytes of keys a stream spills at once.
    min_bytes: usize,
    schema: DataSchemaRef,
    read_settings: ReadSettings,
    writer_pool_bytes: usize,
    prefix: String,
}

impl SpillContext {
    /// `None` when the aggregation does not spill, with `max_aggregate_spill_level = 0`.
    fn try_create<K: RouteKey>(ctx: Arc<QueryContext>, streams: usize) -> Result<Option<Self>> {
        let settings = ctx.get_settings();
        if settings.get_max_aggregate_spill_level()? == 0 {
            return Ok(None);
        }
        let memory = MemorySettings::from_aggregate_settings(&ctx)?;
        let mut limit = usize::MAX;
        if memory.enable_global_level_spill {
            limit = limit.min(memory.max_memory_usage);
        }
        if memory.enable_query_level_spill {
            limit = limit.min(memory.max_query_memory_usage);
        }
        let min_bytes = (limit / (2 * streams.max(1))).clamp(MIN_SPILL_BYTES, MAX_SPILL_BYTES);
        let uint64 = DataType::Number(NumberDataType::UInt64);
        let mut fields = vec![];
        if K::GROUPED {
            fields.push(DataField::new("group", uint64.clone()));
        }
        for word in 0..K::Hash::WORDS {
            fields.push(DataField::new(&format!("key_hash_{word}"), uint64.clone()));
        }
        let table_ctx: Arc<dyn TableContext> = ctx.clone();
        let read_settings = ReadSettings::from_settings(&table_ctx.get_settings())?;
        let writer_pool_bytes = settings
            .get_spill_writer_memory_pool_size_mb()?
            .saturating_mul(1 << 20);
        let prefix = ctx.query_id_spill_prefix();
        Ok(Some(SpillContext {
            ctx,
            memory,
            min_bytes,
            schema: Arc::new(DataSchema::new(fields)),
            read_settings,
            writer_pool_bytes,
            prefix,
        }))
    }
}

/// The spill file of a stream, with one row group per partition and spill.
struct SpillWriter {
    path: String,
    writer: SpillsDataWriter,
    /// The partition of each row group written, in order.
    partitions: Vec<usize>,
    keys: usize,
}

impl SpillWriter {
    fn try_create(spill: &SpillContext) -> Result<Self> {
        let operator = DataOperator::instance();
        let target = SpillTarget::from_storage_params(operator.spill_params());
        let path = format!("{}/{}", spill.prefix, GlobalUniq::unique());
        let writer = SpillsBufferPool::instance().writer(
            operator.spill_operator(),
            path.clone(),
            spill.writer_pool_bytes,
            target,
        )?;
        Ok(SpillWriter {
            path,
            writer,
            partitions: vec![],
            keys: 0,
        })
    }

    fn write<K: RouteKey>(&mut self, partition: usize, buffers: &[Vec<K>]) -> Result<()> {
        let keys = buffers.iter().flatten();
        let mut columns = vec![];
        if K::GROUPED {
            columns.push(UInt64Type::from_data(
                keys.clone().map(RouteKey::group).collect::<Vec<_>>(),
            ));
        }
        for word in 0..K::Hash::WORDS {
            columns.push(UInt64Type::from_data(
                keys.clone()
                    .map(|key| key.key_hash().word(word))
                    .collect::<Vec<_>>(),
            ));
        }
        let block = DataBlock::new_from_columns(columns);
        self.keys += block.num_rows();
        self.writer.write(block)?;
        // A block may take several row groups.
        let row_groups = self.writer.flush_row_groups()?;
        self.partitions.resize(row_groups, partition);
        Ok(())
    }
}

/// The row groups of the spill file of a stream, by partition.
struct SpilledFile {
    location: String,
    row_groups: Vec<Vec<RowGroupMetaData>>,
}

/// Leaves the distinct keys of `keys` in it, with `scratch` as the set.
fn drop_repeated<K: PrehashedKey>(keys: &mut Vec<K>, scratch: &mut PrehashedTable<K, ()>) {
    if keys.len() > 1 {
        scratch.reset(keys.len() * 2);
        for key in keys.iter() {
            scratch.entry(*key, key.slot_hash());
        }
        keys.clear();
        keys.extend(scratch.iter().map(|(key, _)| key));
    }
}

/// The bucket bits for `streams` streams and the estimated keys: enough buckets for each set to
/// fit in `BUCKET_SET_BYTES`, but not so many that a buffer of a stream holds less than
/// `MIN_BUFFER_BYTES`.
fn bucket_bits(streams: usize, estimated_keys: f64, key_bytes: usize) -> u32 {
    let bits_up = |n: usize| usize::BITS - n.max(1).saturating_sub(1).leading_zeros();
    let bits_down = |n: usize| match n {
        0 => 0,
        n => usize::BITS - 1 - n.leading_zeros(),
    };
    let keys = estimated_keys.clamp(0.0, (1u64 << 48) as f64) as usize;
    let for_cache = keys * 2 * key_bytes / BUCKET_SET_BYTES;
    let for_buffers = keys * key_bytes / (streams.max(1) * MIN_BUFFER_BYTES);
    let bits =
        bits_up(streams * BUCKETS_PER_STREAM).max(bits_up(for_cache).min(bits_down(for_buffers)));
    bits.clamp(MIN_BUCKET_BITS, MAX_BUCKET_BITS)
}

/// The keys routed by all streams, by bucket, which the builds of the buckets read.
struct RouteState<K: RouteKey> {
    streams: usize,
    bucket_bits: u32,
    /// The keys of bucket `b` from stream `s` at `b * streams + s`, stored once the stream ends.
    buffers: Vec<Mutex<Vec<K>>>,
    next_bucket: AtomicUsize,
    /// Set when NULL counts as one value and a NULL key was read.
    null_seen: Arc<AtomicBool>,
    /// The groups of rows of a NULL key: they count 0 if they have no other key.
    null_groups: Mutex<Vec<u64>>,
    outputs: Vec<CountDistinctOutput>,
    rows: Arc<[AtomicU64]>,
    /// `None` if the streams do not spill.
    spill: Option<SpillContext>,
    /// The files of the streams that spilled, stored once they end.
    spilled: Mutex<Vec<SpilledFile>>,
}

impl<K: RouteKey> RouteState<K> {
    fn buckets(&self) -> usize {
        1 << self.bucket_bits
    }

    /// The bucket of a hash, from its high bits. A set places a key by its low 32 bits.
    #[inline(always)]
    fn bucket_of(&self, hash: u64) -> usize {
        (hash >> (64 - self.bucket_bits)) as usize
    }
}

/// Routes the keys of the blocks of one stream into its buffers by bucket, and stores them in
/// the [`RouteState`] when the stream ends.
///
/// Its keys go to a set of its own first, which holds low cardinality inputs whole. Once the set
/// outgrows `LOCAL_SET_BYTES`, its keys move to the buffers and the following keys are routed,
/// but those that repeat a recent key. Once the buffers hold more keys than a budget, each buffer
/// drops its repeated keys, so that the buffers stay bounded by the distinct keys of the stream.
/// Once a pass drops less than `MIN_DROPPED_FRACTION` of the keys, the stream stops: its buffers
/// then follow its keys, as a spill still drops the repeated keys first.
///
/// Under memory pressure, as the aggregation checks it, a stream whose buffers hold at least
/// `SpillContext::min_bytes` of distinct keys appends them to a file of its own, one row group
/// per partition of buckets, and empties its buffers. A key may be written by several spills.
struct Route<K: RouteKey> {
    state: Arc<RouteState<K>>,
    stream: usize,
    key: usize,
    groups: Vec<usize>,
    layout: GroupLayout,
    count_null: bool,
    /// The set of the stream, until it outgrows `LOCAL_SET_BYTES`.
    local: Option<PrehashedTable<K, ()>>,
    buffers: Vec<Vec<K>>,
    buffered: usize,
    /// The keys buffered before the next pass that drops the repeated ones, `usize::MAX` once
    /// such passes stopped.
    budget: usize,
    recent: Vec<K>,
    null_groups: Vec<u64>,
    /// The groups of NULL keys kept before the repeated ones are dropped.
    null_groups_budget: usize,
    key_hashes: Vec<K::Hash>,
    packed_groups: Vec<u64>,
    bits: Vec<u64>,
    scratch: PrehashedTable<K, ()>,
    /// The spill file of the stream, once it spilled.
    writer: Option<SpillWriter>,
    /// The bytes of the buffers before the next check of the memory.
    next_spill_check: usize,
}

impl<K: RouteKey> Route<K> {
    fn create(
        state: Arc<RouteState<K>>,
        stream: usize,
        key: usize,
        groups: Vec<usize>,
        layout: GroupLayout,
        count_null: bool,
    ) -> Self {
        let buckets = state.buckets();
        let next_spill_check = state
            .spill
            .as_ref()
            .map_or(usize::MAX, |spill| spill.min_bytes);
        Route {
            state,
            stream,
            key,
            groups,
            layout,
            count_null,
            local: Some(PrehashedTable::with_slots(LOCAL_SET_BYTES / size_of::<K>())),
            buffers: (0..buckets).map(|_| vec![]).collect(),
            buffered: 0,
            budget: INITIAL_BUFFER_BUDGET,
            recent: vec![K::EMPTY; RECENT_KEYS],
            null_groups: vec![],
            null_groups_budget: MIN_NULL_GROUPS_BUDGET,
            key_hashes: vec![],
            packed_groups: vec![],
            bits: vec![],
            scratch: PrehashedTable::with_slots(0),
            writer: None,
            next_spill_check,
        }
    }

    #[inline(always)]
    fn route(&mut self, key: K, hash: u64) {
        if let Some(local) = &mut self.local {
            if (local.len() + 1) * 2 <= local.capacity() {
                local.entry(key, hash);
                return;
            }
            self.leave_local_set();
        }
        self.buffers[self.state.bucket_of(hash)].push(key);
        self.buffered += 1;
        if self.buffered > self.budget {
            self.drop_repeated_keys();
        }
    }

    /// Moves the keys of the set of the stream to its buffers.
    fn leave_local_set(&mut self) {
        if let Some(local) = self.local.take() {
            for (key, _) in local.iter() {
                self.buffers[self.state.bucket_of(key.slot_hash())].push(key);
            }
            self.buffered += local.len();
        }
    }

    /// Drops the repeated keys of each buffer. The buckets are disjoint, so the buffers then hold
    /// the distinct keys of the stream. Stops the following passes if this one dropped too few.
    fn drop_repeated_keys(&mut self) {
        let before = self.buffered;
        self.buffered = 0;
        for buffer in &mut self.buffers {
            drop_repeated(buffer, &mut self.scratch);
            self.buffered += buffer.len();
        }
        let dropped = (before - self.buffered) as f64;
        self.budget = if dropped < before as f64 * MIN_DROPPED_FRACTION {
            usize::MAX
        } else {
            self.budget.max(self.buffered * BUFFER_BUDGET_FACTOR)
        };
    }

    /// Drops the repeated groups of NULL keys, so that they stay bounded by the groups of the
    /// stream. Sorted by group, not by hash: no table meets them in the order of its slots.
    #[cold]
    fn drop_repeated_null_groups(&mut self) {
        self.null_groups.sort_unstable();
        self.null_groups.dedup();
        self.null_groups_budget = MIN_NULL_GROUPS_BUDGET.max(self.null_groups.len() * 2);
    }

    /// Spills the buffers if the memory is over the limit and they hold enough distinct keys.
    fn check_spill(&mut self) -> Result<()> {
        let state = self.state.clone();
        let Some(spill) = &state.spill else {
            return Ok(());
        };
        if self.local.is_some()
            || self.buffered * size_of::<K>() < self.next_spill_check
            || !spill.memory.check_spill()
        {
            return Ok(());
        }
        // Repeated keys are better dropped than written and read back.
        self.drop_repeated_keys();
        let bytes = self.buffered * size_of::<K>();
        if bytes < spill.min_bytes {
            self.next_spill_check = spill.min_bytes.max(bytes * 2);
            return Ok(());
        }

        let writer = match &mut self.writer {
            Some(writer) => writer,
            None => self.writer.insert(SpillWriter::try_create(spill)?),
        };
        let per_partition = self.buffers.len() / SPILL_PARTITIONS;
        for (partition, buffers) in self.buffers.chunks_mut(per_partition).enumerate() {
            if buffers.iter().any(|buffer| !buffer.is_empty()) {
                writer.write(partition, buffers)?;
            }
            // Free the memory of the buffers.
            buffers.fill_with(Vec::new);
        }
        self.buffered = 0;
        if self.budget != usize::MAX {
            self.budget = INITIAL_BUFFER_BUDGET;
        }
        self.next_spill_check = spill.min_bytes;
        Ok(())
    }

    /// Closes the spill file of the stream, if any, and stores its row groups by partition.
    fn finish_spill(&mut self) -> Result<()> {
        let (Some(spill), Some(writer)) = (&self.state.spill, self.writer.take()) else {
            return Ok(());
        };
        let (bytes, row_groups) = writer.writer.close()?;
        // Counts the file and its bytes in the spill statistics, and deletes it at the end.
        SpillAdapter::add_spill_file(
            &spill.ctx,
            Location::Remote(writer.path.clone()),
            Layout::Aggregate,
            bytes,
        );
        spill
            .ctx
            .get_aggregate_spill_progress()
            .incr(&ProgressValues {
                rows: writer.keys,
                bytes,
            });
        info!(
            "CountDistinct stream {} spilled {} keys to {} in {} row groups, {} bytes",
            self.stream,
            writer.keys,
            writer.path,
            row_groups.len(),
            bytes
        );
        let mut by_partition = vec![vec![]; SPILL_PARTITIONS];
        for (partition, row_group) in writer.partitions.iter().zip(row_groups) {
            by_partition[*partition].push(row_group);
        }
        self.state.spilled.lock().push(SpilledFile {
            location: writer.path,
            row_groups: by_partition,
        });
        Ok(())
    }
}

impl<K: RouteKey> AccumulatingTransform for Route<K> {
    const NAME: &'static str = "CountDistinctRoute";

    fn transform(&mut self, data: DataBlock) -> Result<Vec<DataBlock>> {
        for (output, rows) in self.state.outputs.iter().zip(self.state.rows.iter()) {
            let CountDistinctOutput::Rows(column) = output else {
                continue;
            };
            let nulls = match column.map(|column| data.get_by_offset(column).to_column()) {
                Some(Column::Nullable(column)) => column.validity().null_count(),
                Some(Column::Null { len }) => len,
                _ => 0,
            };
            rows.fetch_add((data.num_rows() - nulls) as u64, Ordering::Release);
        }
        let column = data.get_by_offset(self.key).to_column().decode_owned();
        let (column, validity) = split_nullable(&column);
        let validity = validity.filter(|validity| validity.null_count() > 0);
        if validity.is_some() && self.count_null {
            self.state.null_seen.store(true, Ordering::Release);
        }
        self.key_hashes.clear();
        K::Hash::hash_column(column, &mut self.key_hashes)?;
        let grouped = !self.groups.is_empty();
        if grouped {
            let (groups, bits) = (&mut self.packed_groups, &mut self.bits);
            self.layout.encode(&data, &self.groups, groups, bits)?;
        }

        let key_hashes = std::mem::take(&mut self.key_hashes);
        let mut group_hash = (0, 0);
        for (row, key_hash) in key_hashes.iter().enumerate() {
            let group = if grouped { self.packed_groups[row] } else { 0 };
            if validity.is_some_and(|validity| !validity.get_bit(row)) {
                // A group still counts 0 when all its keys are NULL.
                if grouped && self.null_groups.last() != Some(&group) {
                    self.null_groups.push(group);
                    if self.null_groups.len() > self.null_groups_budget {
                        self.drop_repeated_null_groups();
                    }
                }
                continue;
            }
            if group_hash.0 != group {
                group_hash = (group, hash_group(group));
            }
            let key = K::new(group, *key_hash);
            let hash = pair_hash(group_hash.1, key_hash.fold());
            // Skip a key that repeats a recent one: its first occurrence was routed.
            let recent = &mut self.recent[(hash >> 32) as usize & (RECENT_KEYS - 1)];
            if *recent == key && key != K::EMPTY {
                continue;
            }
            *recent = key;
            self.route(key, hash);
        }
        self.key_hashes = key_hashes;
        self.check_spill()?;
        Ok(vec![])
    }

    fn on_finish(&mut self, _output: bool) -> Result<Vec<DataBlock>> {
        self.finish_spill()?;
        self.leave_local_set();
        let streams = self.state.streams;
        for (bucket, buffer) in self.buffers.iter_mut().enumerate() {
            *self.state.buffers[bucket * streams + self.stream].lock() = std::mem::take(buffer);
        }
        self.state.null_groups.lock().append(&mut self.null_groups);
        Ok(vec![])
    }
}

/// Builds the sets of the buckets it claims one at a time, once every stream ended, and
/// outputs their sizes. With group keys it counts the pairs of each group over its buckets, and
/// routes the counts by group to the partitions of [`CountDistinctCombine`].
///
/// If a stream spilled, it claims a partition of buckets at a time instead: it reads back the
/// row groups of the partition from the files of all streams, routes their keys to the buckets
/// and drops their repeated keys as they grow, then builds each bucket from them and the
/// buffers. Its memory then follows the distinct keys of a partition, not the keys spilled.
struct Build<K: RouteKey> {
    state: Arc<RouteState<K>>,
    grouped: bool,
    partitions: usize,
    set: PrehashedTable<K, ()>,
    counts: PrehashedTable<BuildGroup, u64>,
    total: u64,
    keys: Vec<Vec<K>>,
    hashes: Vec<u64>,
    spilled_keys: Vec<K>,
}

impl<K: RouteKey> Build<K> {
    /// Builds `bucket` from the buffers of the streams and its keys read back from spills.
    fn build_bucket(&mut self, bucket: usize, restored: Vec<K>) {
        let streams = self.state.streams;
        self.keys.clear();
        let mut len = restored.len();
        self.keys.push(restored);
        for stream in 0..streams {
            let keys = std::mem::take(&mut *self.state.buffers[bucket * streams + stream].lock());
            len += keys.len();
            self.keys.push(keys);
        }
        if len == 0 {
            return;
        }
        self.set.reset(len * 2);
        let mut run = (u64::MAX, 0);
        let counts = &mut self.counts;
        for keys in &self.keys {
            self.hashes.clear();
            self.hashes.extend(keys.iter().map(PrehashedKey::slot_hash));
            self.set.insert_all(keys, &self.hashes, |key| {
                if run.0 != key.group() {
                    if run.1 > 0 {
                        *counts.value_mut(Group(run.0)) += run.1;
                    }
                    run = (key.group(), 0);
                }
                run.1 += 1;
            });
        }
        if run.1 > 0 {
            *counts.value_mut(Group(run.0)) += run.1;
        }
        self.total += self.set.len() as u64;
        // Free the keys of the bucket.
        self.keys.clear();
    }

    /// Reads back the spilled keys of `partition` from the files of all streams, by bucket of
    /// the partition.
    fn read_spilled(&mut self, partition: usize, per_partition: usize) -> Result<Vec<Vec<K>>> {
        let state = self.state.clone();
        let Some(spill) = &state.spill else {
            return Err(ErrorCode::Internal(
                "CountDistinct reads spills it did not write",
            ));
        };
        let files = state
            .spilled
            .lock()
            .iter_mut()
            .filter_map(|file| {
                let row_groups = std::mem::take(&mut file.row_groups[partition]);
                (!row_groups.is_empty()).then(|| (file.location.clone(), row_groups))
            })
            .collect::<Vec<_>>();

        let mut restored = vec![vec![]; per_partition];
        // A bucket drops its repeated keys once they are twice what a bucket set holds, and again
        // once they doubled, so that the keys read back stay bounded by the distinct keys.
        let limit = (BUCKET_SET_BYTES / size_of::<K>()).max(1024);
        let mut dedup_at = vec![limit; per_partition];
        let first_bucket = partition * per_partition;
        // One reader per row group, which starts to fetch it at once: up to
        // `SPILL_READS_IN_FLIGHT` requests overlap instead of waiting on each other, as the spill
        // storage may be remote.
        let operator = DataOperator::instance();
        let open = |(location, row_group): (String, RowGroupMetaData)| {
            SpillsBufferPool::instance().reader(
                operator.spill_operator(),
                location,
                spill.schema.clone(),
                vec![row_group],
                SpillTarget::from_storage_params(operator.spill_params()),
                spill.read_settings,
            )
        };
        let mut row_groups = files.into_iter().flat_map(|(location, row_groups)| {
            row_groups
                .into_iter()
                .map(move |row_group| (location.clone(), row_group))
        });
        let mut readers = VecDeque::with_capacity(SPILL_READS_IN_FLIGHT);
        for row_group in row_groups.by_ref().take(SPILL_READS_IN_FLIGHT) {
            readers.push_back(open(row_group)?);
        }
        while let Some(mut reader) = readers.pop_front() {
            if let Some(row_group) = row_groups.next() {
                readers.push_back(open(row_group)?);
            }
            while let Some(block) = reader.read()? {
                check_interrupt()?;
                // The group, if any, then the words of the key hash.
                let first_word = K::GROUPED as usize;
                let words = (0..K::Hash::WORDS)
                    .map(|word| uint64_column(&block, first_word + word))
                    .collect::<Result<Vec<_>>>()?;
                let groups = match K::GROUPED {
                    true => Some(uint64_column(&block, 0)?),
                    false => None,
                };
                self.spilled_keys.clear();
                let mut key_words = [0; 2];
                for row in 0..block.num_rows() {
                    for (word, column) in words.iter().enumerate() {
                        key_words[word] = column[row];
                    }
                    let group = groups.map_or(0, |groups| groups[row]);
                    let key_hash = K::Hash::from_words(&key_words[..K::Hash::WORDS]);
                    self.spilled_keys.push(K::new(group, key_hash));
                }
                for key in &self.spilled_keys {
                    restored[state.bucket_of(key.slot_hash()) - first_bucket].push(*key);
                }
                for (keys, dedup_at) in restored.iter_mut().zip(dedup_at.iter_mut()) {
                    if keys.len() > *dedup_at {
                        drop_repeated(keys, &mut self.set);
                        *dedup_at = limit.max(keys.len() * 2);
                    }
                }
            }
        }
        Ok(restored)
    }
}

impl<K: RouteKey> AccumulatingTransform for Build<K> {
    const NAME: &'static str = "CountDistinctBuild";

    fn transform(&mut self, _data: DataBlock) -> Result<Vec<DataBlock>> {
        Ok(vec![])
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if !output {
            return Ok(vec![]);
        }
        // Every stream ended before the barrier finished the input of this build, so all the
        // builds see the same spilled files.
        let spilled = !self.state.spilled.lock().is_empty();
        let per_unit = match spilled {
            true => self.state.buckets() / SPILL_PARTITIONS,
            false => 1,
        };
        loop {
            check_interrupt()?;
            let unit = self.state.next_bucket.fetch_add(1, Ordering::AcqRel);
            if unit * per_unit >= self.state.buckets() {
                break;
            }
            if unit == 0 {
                for group in self.state.null_groups.lock().drain(..) {
                    self.counts.value_mut(Group(group));
                }
            }
            if spilled {
                let restored = self.read_spilled(unit, per_unit)?;
                for (bucket, keys) in restored.into_iter().enumerate() {
                    self.build_bucket(unit * per_unit + bucket, keys);
                }
            } else {
                self.build_bucket(unit, vec![]);
            }
        }
        self.set = PrehashedTable::with_slots(0);
        if !self.grouped {
            return Ok(vec![DataBlock::new_from_columns(vec![
                UInt64Type::from_data(vec![self.total]),
            ])]);
        }
        let counts = std::mem::replace(&mut self.counts, PrehashedTable::with_slots(0));
        let (groups, counts): (Vec<u64>, Vec<u64>) = counts
            .iter()
            .map(|(Group(group), count)| (group, count))
            .unzip();
        Ok(vec![group_blocks(&groups, Some(&counts), self.partitions)])
    }
}

/// `Rows` is `count(*)`, or `count(x)` of the column `x`. Only without group keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CountDistinctOutput {
    Distinct,
    Rows(Option<usize>),
}

/// How [`build_count_distinct_pipeline`] counts.
pub struct CountDistinctPipeline {
    /// The offset of the counted key in the input.
    pub key: usize,
    /// Whether the key is a string, counted by its 128-bit hash, see
    /// [`count_distinct_hashes_key`].
    pub string_key: bool,
    /// The offsets of the group keys in the input, packed by `layout`.
    pub groups: Vec<usize>,
    pub layout: GroupLayout,
    /// Whether a NULL key counts as one value. Only without group keys.
    pub count_null: bool,
    pub outputs: Vec<CountDistinctOutput>,
    /// The estimated keys, or pairs of group and key, to choose the number of buckets.
    pub estimated_keys: f64,
    pub max_threads: usize,
    pub max_block_rows: usize,
    /// Spills with the memory settings of the aggregation.
    pub ctx: Arc<QueryContext>,
}

/// Counts the distinct keys of the input of `pipeline`, in total or per group, without merging
/// hash tables of keys:
///
/// ```text
/// Route x streams ──► barrier ──► Build x threads ──► Sum                 (no group keys)
///                                                  └► by group ► Combine   (group keys)
/// ```
///
/// Each stream routes its keys by hash into one buffer per bucket. Once every stream ended, each
/// build takes buckets one at a time and inserts the buffers of a bucket from all streams into
/// one hash set, small enough to stay in the CPU cache. The buckets are disjoint, so the sizes
/// of their sets, or their counts per group, add up to the result.
pub fn build_count_distinct_pipeline(
    pipeline: &mut Pipeline,
    plan: CountDistinctPipeline,
) -> Result<()> {
    match (
        plan.string_key,
        plan.groups.is_empty(),
        plan.layout.bits() <= 32,
    ) {
        (false, true, _) => build::<u64>(pipeline, plan),
        (false, false, true) => build::<Pair32<u64>>(pipeline, plan),
        (false, false, false) => build::<Pair64<u64>>(pipeline, plan),
        (true, true, _) => build::<Hash128>(pipeline, plan),
        (true, false, true) => build::<Pair32<Hash128>>(pipeline, plan),
        (true, false, false) => build::<Pair64<Hash128>>(pipeline, plan),
    }
}

fn build<K: RouteKey>(pipeline: &mut Pipeline, plan: CountDistinctPipeline) -> Result<()> {
    let streams = pipeline.output_len().max(1);
    let bucket_bits = bucket_bits(streams, plan.estimated_keys, size_of::<K>());
    let buckets = 1usize << bucket_bits;
    let state = Arc::new(RouteState::<K> {
        streams,
        bucket_bits,
        buffers: (0..buckets * streams).map(|_| Mutex::new(vec![])).collect(),
        next_bucket: AtomicUsize::new(0),
        null_seen: Arc::new(AtomicBool::new(false)),
        null_groups: Mutex::new(vec![]),
        rows: plan.outputs.iter().map(|_| AtomicU64::new(0)).collect(),
        outputs: plan.outputs.clone(),
        spill: SpillContext::try_create::<K>(plan.ctx.clone(), streams)?,
        spilled: Mutex::new(vec![]),
    });

    let stream = AtomicUsize::new(0);
    pipeline.add_transform(|input, output| {
        let route = Route::create(
            state.clone(),
            stream.fetch_add(1, Ordering::Relaxed),
            plan.key,
            plan.groups.clone(),
            plan.layout.clone(),
            plan.count_null,
        );
        Ok(ProcessorPtr::create(AccumulatingTransformer::create(
            input, output, route,
        )))
    })?;

    // A resize finishes its outputs once all its inputs finished: every build starts after the
    // last route stored its buffers. Forced, as the outputs may be as many as the inputs.
    let builds = plan.max_threads.clamp(1, buckets);
    pipeline.resize(builds, true)?;
    let grouped = !plan.groups.is_empty();
    pipeline.add_transform(|input, output| {
        Ok(ProcessorPtr::create(AccumulatingTransformer::create(
            input,
            output,
            Build {
                state: state.clone(),
                grouped,
                partitions: builds,
                set: PrehashedTable::with_slots(0),
                counts: PrehashedTable::with_slots(0),
                total: 0,
                keys: vec![],
                hashes: vec![],
                spilled_keys: vec![],
            },
        )))
    })?;

    if grouped {
        let shuffle = ExchangeShuffleTransform::create(builds, builds, builds);
        let inputs = shuffle.get_inputs();
        let outputs = shuffle.get_outputs();
        pipeline.add_pipe(Pipe::create(builds, builds, vec![PipeItem::create(
            ProcessorPtr::create(Box::new(shuffle)),
            inputs,
            outputs,
        )]));
        return pipeline.add_transform(|input, output| {
            Ok(ProcessorPtr::create(AccumulatingTransformer::create(
                input,
                output,
                CountDistinctCombine::create(plan.layout.clone(), plan.max_block_rows),
            )))
        });
    }
    pipeline.try_resize(1)?;
    pipeline.add_transform(|input, output| {
        Ok(ProcessorPtr::create(AccumulatingTransformer::create(
            input,
            output,
            CountDistinctSum::create(
                plan.count_null.then(|| state.null_seen.clone()),
                plan.outputs.clone(),
                state.rows.clone(),
            ),
        )))
    })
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
    counts: PrehashedTable<CombineGroup, u64>,
}

impl CountDistinctCombine {
    pub fn create(layout: GroupLayout, max_block_rows: usize) -> Self {
        CountDistinctCombine {
            layout,
            max_block_rows,
            counts: PrehashedTable::with_slots(0),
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
        let counts = std::mem::replace(&mut self.counts, PrehashedTable::with_slots(0));
        if !output || counts.is_empty() {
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
    outputs: Vec<CountDistinctOutput>,
    rows: Arc<[AtomicU64]>,
}

impl CountDistinctSum {
    pub fn create(
        null_seen: Option<Arc<AtomicBool>>,
        outputs: Vec<CountDistinctOutput>,
        rows: Arc<[AtomicU64]>,
    ) -> Self {
        CountDistinctSum {
            count: 0,
            null_seen,
            outputs,
            rows,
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
        let distinct = self.count + null as u64;
        let columns = self.outputs.iter().zip(self.rows.iter());
        let columns = columns.map(|(output, rows)| {
            UInt64Type::from_data(vec![match output {
                CountDistinctOutput::Distinct => distinct,
                CountDistinctOutput::Rows(_) => rows.load(Ordering::Acquire),
            }])
        });
        Ok(vec![DataBlock::new_from_columns(columns.collect())])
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
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::UInt16Type;

    use super::BuildGroup;
    use super::CombineGroup;
    use super::Group;
    use super::GroupLayout;
    use super::Hash128;
    use super::KeyHash;
    use super::Pair32;
    use super::Pair64;
    use super::PrehashedKey;
    use super::PrehashedTable;
    use super::RouteKey;
    use super::bucket_bits;
    use super::hash_key;

    #[test]
    fn test_equal_pair_hash_distribution() {
        let mut buckets = [0; 256];
        let mut slots = [0; 256];
        for group in 0..10_000 {
            let key = hash_key(group);
            let hash = super::pair_hash(super::hash_group(group), key);
            assert_eq!(Pair32::new(group, key).slot_hash(), hash);
            assert_eq!(Pair64::new(group, key).slot_hash(), hash);
            buckets[super::partition_of(hash, 256)] += 1;
            slots[(hash as u32 >> 24) as usize] += 1;
        }
        // Both routing and initial probing should spread the pairs (mean ~39).
        assert!(buckets.iter().chain(&slots).all(|&n| (1..100).contains(&n)));
    }

    /// The fraction of `hashes` placed after the one before it: about a half unless the hashes
    /// come in the order of their slots, or against it.
    fn ascending(hashes: impl Iterator<Item = u64>) -> f64 {
        let slots = hashes.map(|hash| hash as u32).collect::<Vec<_>>();
        let ascending = slots.windows(2).filter(|pair| pair[0] < pair[1]).count();
        ascending as f64 / (slots.len() - 1) as f64
    }

    #[test]
    fn test_group_tables_do_not_meet_groups_in_slot_order() {
        // A build meets the groups of a bucket in the order of the slots of their pairs: here
        // with one key for all groups, the order closest to the one of the groups.
        let mut pairs = PrehashedTable::<Pair64<u64>, ()>::with_slots(0);
        for group in 0..100_000 {
            pairs.value_mut(Pair64::new(group, hash_key(7)));
        }
        let groups = pairs.iter().map(|(pair, _)| pair.group());
        let in_build =
            ascending(groups.map(|group| PrehashedKey::slot_hash(&BuildGroup::of(group))));
        assert!((0.45..0.55).contains(&in_build), "{in_build}");

        // A combine meets the groups in the order of the slots of the table of a build.
        let mut counts = PrehashedTable::<BuildGroup, u64>::with_slots(0);
        for group in 0..100_000 {
            counts.value_mut(Group(group));
        }
        let groups = counts.iter().map(|(Group(group), _)| group);
        let in_combine =
            ascending(groups.map(|group| PrehashedKey::slot_hash(&CombineGroup::of(group))));
        assert!((0.45..0.55).contains(&in_combine), "{in_combine}");
    }

    #[test]
    fn test_hash_table_counts_distinct_pairs_across_growth() {
        count_pairs::<Pair32<u64>>(hash_key);
        count_pairs::<Pair64<u64>>(hash_key);
        let string_hash = |key: u64| Hash128::of(key.to_string().as_bytes());
        count_pairs::<Pair32<Hash128>>(string_hash);
        count_pairs::<Pair64<Hash128>>(string_hash);
    }

    fn count_pairs<P: RouteKey>(key_hash: impl Fn(u64) -> P::Hash + Copy) {
        let mut pairs = PrehashedTable::<P, ()>::with_slots(0);
        let keys =
            (0..3u64).flat_map(|group| (0..1000u64).map(move |key| P::new(group, key_hash(key))));
        let keys = keys
            .clone()
            .chain(keys)
            .chain([P::EMPTY])
            .collect::<Vec<_>>();
        let hashes = keys.iter().map(PrehashedKey::slot_hash).collect::<Vec<_>>();
        let mut inserted = 0;
        pairs.insert_all(&keys, &hashes, |_| inserted += 1);
        assert_eq!(inserted, 3001);
        assert_eq!(pairs.len(), 3001);
    }

    #[test]
    fn test_bucket_bits_fit_sets_in_cache_and_buffers_in_pages() {
        // 17.6M keys among 8 streams: a set of 17K keys of one of 1024 buckets takes 275 KB, in
        // half of a 1 MB cache, and a buffer of a stream holds 2K keys, 17 KB.
        assert_eq!(bucket_bits(8, 17.6e6, 8), 10);
        // Few keys keep the least buckets, many keys the most.
        assert_eq!(bucket_bits(8, 0.0, 8), 8);
        assert_eq!(bucket_bits(8, 1e5, 8), 8);
        assert_eq!(bucket_bits(64, 1e10, 16), 12);
        // Many streams need more buckets to balance the builds.
        assert_eq!(bucket_bits(64, 1e5, 8), 10);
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
    fn test_string_hashes_round_trip_their_words() {
        // The last pairs collide in the XXH3 of twox-hash 1.x, which is not the reference one.
        let strings = [
            "",
            "a",
            "ab",
            "a\0",
            "\0a",
            &"x".repeat(1000),
            "шарах",
            "шарарах",
            "мадада в",
            "мада в",
        ];
        let column = StringType::from_data(strings.to_vec());
        let mut hashes = vec![];
        Hash128::hash_column(&column, &mut hashes).unwrap();
        assert_eq!(hashes.len(), strings.len());
        let distinct = hashes
            .iter()
            .map(|hash| (hash.low, hash.high))
            .collect::<StdHashSet<_>>();
        assert_eq!(distinct.len(), strings.len());
        for hash in &hashes {
            let words = (0..Hash128::WORDS)
                .map(|i| hash.word(i))
                .collect::<Vec<_>>();
            assert!(Hash128::from_words(&words) == *hash);
            assert_eq!(hash.slot_hash(), hash.fold());
        }
    }

    #[test]
    fn test_integer_bits_round_trip() {
        for &ty in databend_common_expression::types::number::ALL_INTEGER_TYPES {
            let ty = DataType::Number(ty);
            let width = super::count_distinct_key_bits(&ty).unwrap();
            let mask = u64::MAX >> (64 - width);
            let values = [0, 1, mask >> 1, 1 << (width - 1), mask];
            let column = super::column_from_bits(&ty, values.into_iter()).unwrap();
            assert_eq!(column.data_type(), ty);
            let mut bits = Vec::new();
            super::read_bits(&column, &mut bits).unwrap();
            assert_eq!(bits, values);
        }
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

    #[test]
    fn test_decimal_keys_and_hashes_round_trip() {
        use databend_common_expression::types::DecimalSize;
        use databend_common_expression::types::decimal::DecimalColumn;
        use databend_common_expression::types::i256;

        let s64 = DecimalSize::new_unchecked(18, 2);
        let ty64 = DataType::Decimal(s64);
        assert_eq!(super::count_distinct_key_bits(&ty64), Some(64));
        let col64 = Column::Decimal(DecimalColumn::Decimal64(
            vec![i64::MIN, -1, 0, 1, i64::MAX].into(),
            s64,
        ));
        let mut bits = Vec::new();
        super::read_bits(&col64, &mut bits).unwrap();
        assert_eq!(
            super::column_from_bits(&ty64, bits.into_iter()).unwrap(),
            col64
        );

        let s128 = DecimalSize::new_unchecked(38, 0);
        assert!(super::count_distinct_hashes_key(&DataType::Decimal(s128)));
        let col128 = Column::Decimal(DecimalColumn::Decimal128(
            vec![i128::MIN, -1, 0, 1, 1 << 64, (1 << 64) + 1, i128::MAX].into(),
            s128,
        ));
        let mut hashes128 = Vec::new();
        Hash128::hash_column(&col128, &mut hashes128).unwrap();
        assert_eq!(
            hashes128
                .iter()
                .map(|h| (h.low, h.high))
                .collect::<StdHashSet<_>>()
                .len(),
            7
        );

        let s256 = DecimalSize::new_unchecked(76, 4);
        assert!(super::count_distinct_hashes_key(&DataType::Decimal(s256)));
        let col256 = Column::Decimal(DecimalColumn::Decimal256(
            vec![
                <i256 as databend_common_expression::types::decimal::Decimal>::DECIMAL_MIN,
                i256::MINUS_ONE,
                i256::ZERO,
                i256::ONE,
                <i256 as databend_common_expression::types::decimal::Decimal>::DECIMAL_MAX,
            ]
            .into(),
            s256,
        ));
        let mut hashes256 = Vec::new();
        Hash128::hash_column(&col256, &mut hashes256).unwrap();
        assert_eq!(
            hashes256
                .iter()
                .map(|h| (h.low, h.high))
                .collect::<StdHashSet<_>>()
                .len(),
            5
        );
    }
}
