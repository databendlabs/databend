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

//! Computes aggregate window functions over whole partitions without sorting.
//!
//! An aggregate without ORDER BY, over its whole partition, has one value per
//! partition. So the rows need not be grouped or ordered at all: each input stream
//! aggregates its rows into a state per partition as they arrive and keeps its blocks
//! as they are. Several such windows over the same partitions share the states of a
//! partition and one pass.
//!
//! When all input has arrived, the streams merge their states into a table shared by
//! all of them, sharded by hash, each shard gives the value of each of its partitions,
//! and each kept block gets its columns of values, looked up by its rows' partition.
//! No input column is copied, and every stream does its share of every pass, however
//! the rows spread over the partitions.
//!
//! A stream that sees more than [`LOCAL_GROUPS`] partitions sees too many to aggregate
//! well: most of its rows would start a state, and the states would not fit in cache.
//! It then stops aggregating, and gathers its rows, the kept ones too, into one bucket
//! per shard instead, as it does under memory pressure, since only those rows can spill.
//! The shards are then aggregated one at a time, each from its own rows of all
//! streams, a page at a time, in a table that fits in cache.
//!
//! Only once every shard has its values are rows given out: the pipeline orders the
//! phases, see [`WindowAggregateWork`].

use std::any::Any;
use std::collections::VecDeque;
use std::fmt;
use std::hash::Hasher;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::AggrStateLoc;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::StateAddr;
use databend_common_expression::aggregate::aggregate_function::AggregateCallRef;
use databend_common_expression::aggregate_function::AggregateStateSet;
use databend_common_expression::aggregate_function::get_states_layout;
use databend_common_expression::group_hash_entries;
use databend_common_expression::local_block_meta_serde;
use databend_common_expression::types::BinaryColumn;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::with_integer_mapped_type;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::VariableRowConverter;
use databend_common_pipeline_transforms::traits::SortSpiller;
use databend_common_pipeline_transforms::traits::SpillReader;

use super::BucketData;
use super::BucketScatter;
use super::WINDOW_BUCKETS;

/// A stream merges its states into the shared table once it holds this many
/// partitions.
pub const LOCAL_GROUPS: usize = 64 * 1024;

/// The shards of the shared table, picked by the high bits of a partition's hash. The
/// rows of a shard are gathered in the bucket of the same number.
const SHARDS: usize = WINDOW_BUCKETS;

/// The aggregates of the windows and where their arguments are.
#[derive(Clone)]
pub struct WindowAggregates {
    pub aggs: Vec<(AggregateCallRef, Vec<usize>)>,
}

/// Hashes already mixed are used as they are.
#[derive(Default)]
pub struct IdentityHasher(u64);

impl Hasher for IdentityHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!()
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

const NONE: u32 = u32::MAX;

/// The states of all aggregates of a partition lie in one place, at their locations.
struct StatesLayout {
    aggs: Vec<AggregateCallRef>,
    locs: Vec<Box<[AggrStateLoc]>>,
    layout: std::alloc::Layout,
}

impl StatesLayout {
    fn create(aggs: Vec<AggregateCallRef>) -> Result<Arc<Self>> {
        let layout = get_states_layout(&aggs)?;
        Ok(Arc::new(Self {
            aggs,
            locs: layout.states_loc,
            layout: layout.layout,
        }))
    }
}

/// The partitions seen, each with the states of all aggregates. A partition is known
/// by its key bytes, in which two keys are equal exactly when the window puts them in
/// one partition.
struct Groups {
    layout: Arc<StatesLayout>,
    arena: bumpalo::Bump,
    places: Vec<StateAddr>,
    /// The key bytes of all groups, one after another, and where each ends.
    key_data: Vec<u8>,
    key_ends: Vec<usize>,
    hashes: Vec<u64>,
    /// An open addressing table of groups, by hash, half full at most.
    table: Vec<u32>,
}

/// The first slot of `table` to probe for `hash`. The hashes in a shard share their
/// high bits, so the slot takes all of them.
fn first_slot(hash: u64, mask: usize) -> usize {
    ((hash ^ (hash >> 32)).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as usize & mask
}

/// Whether two keys are equal, with the integer keys of 9 bytes compared inline.
fn key_eq(a: &[u8], b: &[u8]) -> bool {
    match (a.split_first_chunk::<8>(), b.split_first_chunk::<8>()) {
        (Some((a8, [a_rest])), Some((b8, [b_rest]))) => {
            u64::from_ne_bytes(*a8) == u64::from_ne_bytes(*b8) && a_rest == b_rest
        }
        _ => a == b,
    }
}

// The states are only reached through `&mut self`, or read once no one writes them.
unsafe impl Send for Groups {}
unsafe impl Sync for Groups {}

impl Groups {
    fn new(layout: Arc<StatesLayout>) -> Self {
        Self {
            layout,
            arena: bumpalo::Bump::new(),
            places: Vec::new(),
            key_data: Vec::new(),
            key_ends: Vec::new(),
            hashes: Vec::new(),
            table: vec![NONE; 16],
        }
    }

    fn key(&self, group: usize) -> &[u8] {
        let start = match group {
            0 => 0,
            _ => self.key_ends[group - 1],
        };
        &self.key_data[start..self.key_ends[group]]
    }

    /// The group of `key`, or the empty slot where it would go.
    fn probe(&self, hash: u64, key: &[u8]) -> std::result::Result<u32, usize> {
        let mask = self.table.len() - 1;
        let mut slot = first_slot(hash, mask);
        loop {
            let group = self.table[slot];
            if group == NONE {
                return Err(slot);
            }
            if self.hashes[group as usize] == hash && key_eq(self.key(group as usize), key) {
                return Ok(group);
            }
            slot = (slot + 1) & mask;
        }
    }

    /// Doubles the table.
    fn grow(&mut self) {
        let mut table = vec![NONE; self.table.len() * 2];
        let mask = table.len() - 1;
        for (group, &hash) in self.hashes.iter().enumerate() {
            let mut slot = first_slot(hash, mask);
            while table[slot] != NONE {
                slot = (slot + 1) & mask;
            }
            table[slot] = group as u32;
        }
        self.table = table;
    }

    fn len(&self) -> usize {
        self.key_ends.len()
    }

    /// Drops the states of all groups, keeping their keys.
    fn drop_states(&mut self) {
        self.drop_places();
        self.places = Vec::new();
        self.arena = bumpalo::Bump::new();
    }

    fn drop_places(&mut self) {
        for (agg, loc) in self.layout.aggs.iter().zip(&self.layout.locs) {
            if agg.state().need_manual_drop() {
                for &place in &self.places {
                    unsafe { agg.drop_state(AggrState::new(place, loc)) };
                }
            }
        }
    }

    fn find(&self, hash: u64, key: &[u8]) -> Option<u32> {
        self.probe(hash, key).ok()
    }

    /// The group of `key`, added with new states when it is new.
    fn group(&mut self, hash: u64, key: &[u8]) -> Result<u32> {
        let slot = match self.probe(hash, key) {
            Ok(group) => return Ok(group),
            Err(slot) => slot,
        };
        let group = u32::try_from(self.places.len())
            .ok()
            .filter(|&group| group != NONE)
            .ok_or_else(|| {
                ErrorCode::Internal("too many window partitions in one shard".to_string())
            })?;
        let place: StateAddr = self.arena.alloc_layout(self.layout.layout).into();
        for (agg, loc) in self.layout.aggs.iter().zip(&self.layout.locs) {
            agg.init_state(AggrState::new(place, loc));
        }
        self.table[slot] = group;
        self.places.push(place);
        self.key_data.extend_from_slice(key);
        self.key_ends.push(self.key_data.len());
        self.hashes.push(hash);
        if self.places.len() * 2 > self.table.len() {
            self.grow();
        }
        Ok(group)
    }

    /// Merges the states of `groups` of `other` into the groups of the same keys here.
    fn merge(&mut self, other: &Groups, groups: impl Iterator<Item = usize>) -> Result<()> {
        for group in groups {
            let target = self.group(other.hashes[group], other.key(group))?;
            let (into, from) = (self.places[target as usize], other.places[group]);
            for (agg, loc) in self.layout.aggs.iter().zip(&self.layout.locs) {
                agg.merge_states(AggrState::new(into, loc), AggrState::new(from, loc))?;
            }
        }
        Ok(())
    }
}

impl Drop for Groups {
    fn drop(&mut self) {
        self.drop_places();
    }
}

fn shard_of(hash: u64) -> usize {
    (hash >> (64 - SHARDS.ilog2())) as usize
}

/// The partitions of all streams, sharded by hash. Streams merge into it while input
/// arrives; then it is read only.
pub struct SharedGroups {
    layout: Arc<StatesLayout>,
    /// Where the arguments of each aggregate are.
    args: Vec<Vec<usize>>,
    shards: Vec<Mutex<Groups>>,
}

impl SharedGroups {
    pub fn create(aggregates: &WindowAggregates) -> Result<Arc<Self>> {
        let layout =
            StatesLayout::create(aggregates.aggs.iter().map(|(agg, _)| agg.clone()).collect())?;
        Ok(Arc::new(Self {
            shards: (0..SHARDS)
                .map(|_| Mutex::new(Groups::new(layout.clone())))
                .collect(),
            args: aggregates
                .aggs
                .iter()
                .map(|(_, args)| args.clone())
                .collect(),
            layout,
        }))
    }

    /// Merges `local` into the shards, locking each shard once.
    fn merge(&self, local: &Groups) -> Result<()> {
        let mut by_shard = vec![Vec::new(); SHARDS];
        for (group, &hash) in local.hashes.iter().enumerate() {
            by_shard[shard_of(hash)].push(group);
        }
        for (shard, groups) in self.shards.iter().zip(by_shard) {
            if !groups.is_empty() {
                shard.lock().unwrap().merge(local, groups.into_iter())?;
            }
        }
        Ok(())
    }
}

/// The key of each row of a block, as bytes.
enum RowKeys {
    /// The value bits and a NULL flag of a single integer key.
    Integer(Vec<[u8; 9]>),
    Encoded(BinaryColumn),
}

impl RowKeys {
    fn key(&self, row: usize) -> &[u8] {
        match self {
            Self::Integer(keys) => &keys[row],
            Self::Encoded(keys) => unsafe { keys.index_unchecked(row) },
        }
    }
}

/// Finds the partition key of each row: the value of a single integer key, or else the
/// sort encoding of the key, in which equal keys encode alike.
pub enum PartitionKeys {
    /// One integer or date column, keyed by its value and NULL apart.
    Integer(usize),
    Encoded(VariableRowConverter),
}

impl PartitionKeys {
    /// Whether the key of these columns can be found: its types have a sort encoding.
    pub fn supports(schema: &DataSchemaRef, partition_by: &[usize]) -> bool {
        partition_by.iter().all(|&offset| {
            VariableRowConverter::support_data_type(schema.field(offset).data_type())
        })
    }

    pub fn create(schema: DataSchemaRef, partition_by: &[usize]) -> Result<Self> {
        if let [offset] = partition_by
            && matches!(
                schema.field(*offset).data_type().remove_nullable(),
                DataType::Number(
                    NumberDataType::Int8
                        | NumberDataType::Int16
                        | NumberDataType::Int32
                        | NumberDataType::Int64
                        | NumberDataType::UInt8
                        | NumberDataType::UInt16
                        | NumberDataType::UInt32
                        | NumberDataType::UInt64
                ) | DataType::Date
                    | DataType::Timestamp
                    | DataType::TimestampNtz
            )
        {
            return Ok(Self::Integer(*offset));
        }
        let desc = partition_by
            .iter()
            .map(|&offset| SortColumnDescription {
                offset,
                asc: true,
                nulls_first: false,
            })
            .collect::<Vec<_>>();
        let key_desc = SortKeyDescription::new(desc.into(), schema, false)?;
        Ok(Self::Encoded(VariableRowConverter::new(key_desc)?))
    }

    /// The hash and the key of each row of `block`.
    fn keys(&self, block: &DataBlock) -> Result<(Vec<u64>, RowKeys)> {
        match self {
            Self::Integer(offset) => {
                let column = block.get_by_offset(*offset).to_column().decode_owned();
                let (column, validity) = match column {
                    Column::Nullable(nullable) => {
                        (nullable.column().clone(), Some(nullable.validity().clone()))
                    }
                    column => (column, None),
                };
                let values = integer_values(&column);
                let mut hashes = Vec::with_capacity(values.len());
                let mut keys = Vec::with_capacity(values.len());
                for (row, &value) in values.iter().enumerate() {
                    let valid = validity.as_ref().is_none_or(|v| v.get_bit(row));
                    // The value, and a byte telling NULL apart.
                    let mut key = [0u8; 9];
                    let value = if valid { value } else { 0 };
                    if valid {
                        key[..8].copy_from_slice(&value.to_le_bytes());
                        key[8] = 1;
                    }
                    hashes.push(
                        (value ^ (value >> 29) ^ u64::from(valid))
                            .wrapping_mul(0x9E37_79B9_7F4A_7C15),
                    );
                    keys.push(key);
                }
                Ok((hashes, RowKeys::Integer(keys)))
            }
            Self::Encoded(encoder) => {
                let encoded = encoder.convert(block)?;
                let entry: BlockEntry = Column::Binary(encoded.clone()).into();
                let mut hashes = vec![0u64; block.num_rows()];
                group_hash_entries(
                    ProjectedBlock::from(std::slice::from_ref(&entry)),
                    &mut hashes,
                );
                Ok((hashes, RowKeys::Encoded(encoded)))
            }
        }
    }
}

/// The values of an integer or date column, as `u64` bits.
// The cast is a no-op only for the `u64` column the macro expands to.
#[allow(clippy::unnecessary_cast)]
fn integer_values(column: &Column) -> Vec<u64> {
    match column {
        Column::Number(number) => with_integer_mapped_type!(|NUM_TYPE| match number {
            NumberColumn::NUM_TYPE(values) => values.iter().map(|&v| v as u64).collect(),
            _ => unreachable!("an integer column"),
        }),
        Column::Date(values) => values.iter().map(|&v| v as u64).collect(),
        Column::Timestamp(values) => values.iter().map(|&v| v as u64).collect(),
        Column::TimestampNtz(values) => values.iter().map(|&v| v as u64).collect(),
        _ => unreachable!("an integer column"),
    }
}

/// A kept input block, in memory or spilled.
enum Kept {
    Block(DataBlock),
    Spilled(String),
}

/// What one stream carries to the merge: its kept blocks, and its rows gathered by
/// shard once it stopped aggregating.
pub struct StreamKeptMeta {
    kept: Mutex<Vec<Kept>>,
    buckets: Mutex<Vec<BucketData>>,
}

impl fmt::Debug for StreamKeptMeta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamKeptMeta").finish()
    }
}

local_block_meta_serde!(StreamKeptMeta);

#[typetag::serde(name = "window_stream_kept")]
impl BlockMetaInfo for StreamKeptMeta {}

/// Accumulates the rows of `block` into `groups`.
fn accumulate(
    groups: &mut Groups,
    keys: &PartitionKeys,
    args: &[Vec<usize>],
    places: &mut Vec<StateAddr>,
    block: &DataBlock,
) -> Result<()> {
    let (hashes, row_keys) = keys.keys(block)?;
    places.clear();
    for (row, &hash) in hashes.iter().enumerate() {
        let group = groups.group(hash, row_keys.key(row))?;
        places.push(groups.places[group as usize]);
    }
    let layout = groups.layout.clone();
    for ((agg, loc), args) in layout.aggs.iter().zip(&layout.locs).zip(args) {
        agg.accumulate_keys(
            AggregateStateSet::new(places, loc),
            ProjectedBlock::project(args, block),
        )?;
    }
    Ok(())
}

/// Aggregates the rows of one stream by partition and keeps its blocks as they are, or
/// gathers its rows by shard once it has seen too many partitions.
pub struct TransformWindowAggregateCollect<S: SortSpiller> {
    keys: PartitionKeys,
    shared: Arc<SharedGroups>,
    local: Groups,
    places: Vec<StateAddr>,
    spiller: S,
    kept: Vec<Kept>,
    /// The rows by shard, once the stream stopped aggregating.
    scatter: Option<BucketScatter<S>>,
}

// `places` only holds addresses of states in `local`, which moves with it.
unsafe impl<S: SortSpiller> Send for TransformWindowAggregateCollect<S> {}

impl<S: SortSpiller> TransformWindowAggregateCollect<S> {
    pub fn create(keys: PartitionKeys, shared: Arc<SharedGroups>, spiller: S) -> Self {
        Self {
            keys,
            local: Groups::new(shared.layout.clone()),
            shared,
            places: Vec::new(),
            spiller,
            kept: Vec::new(),
            scatter: None,
        }
    }

    /// Whether to stop aggregating: the stream has seen too many partitions, or memory
    /// is short. The states and kept blocks of an aggregating stream cannot spill, the
    /// rows it gathers by shard instead can.
    fn should_scatter(&self) -> bool {
        self.local.len() >= LOCAL_GROUPS || self.spiller.memory_settings().check_spill()
    }

    /// Gathers `block` into the bucket of the shard of each of its rows.
    fn scatter(&mut self, block: DataBlock) -> Result<()> {
        let (hashes, _) = self.keys.keys(&block)?;
        let ids = hashes
            .iter()
            .map(|&hash| shard_of(hash) as u16)
            .collect::<Vec<_>>();
        self.scatter.as_mut().unwrap().add(block, &ids)
    }

    /// Stops aggregating: drops the states, and gathers the kept blocks by shard, to be
    /// aggregated again with the rest.
    fn start_scatter(&mut self) -> Result<()> {
        self.local = Groups::new(self.shared.layout.clone());
        self.scatter = Some(BucketScatter::new(self.spiller.clone(), None));
        for kept in std::mem::take(&mut self.kept) {
            let block = match kept {
                Kept::Block(block) => block,
                Kept::Spilled(location) => self.spiller.reader(&location)?.read()?,
            };
            self.scatter(block)?;
        }
        Ok(())
    }
}

impl<S: SortSpiller> AccumulatingTransform for TransformWindowAggregateCollect<S> {
    const NAME: &'static str = "TransformWindowAggregateCollect";

    fn transform(&mut self, block: DataBlock) -> Result<Vec<DataBlock>> {
        if block.is_empty() {
            return Ok(vec![]);
        }
        if self.scatter.is_some() {
            self.scatter(block)?;
            return Ok(vec![]);
        }
        accumulate(
            &mut self.local,
            &self.keys,
            &self.shared.args,
            &mut self.places,
            &block,
        )?;
        self.kept.push(Kept::Block(block));
        if self.should_scatter() {
            self.start_scatter()?;
        }
        Ok(vec![])
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if !output {
            return Ok(vec![]);
        }
        let buckets = match &mut self.scatter {
            Some(scatter) => scatter.finish(),
            None => {
                let local =
                    std::mem::replace(&mut self.local, Groups::new(self.shared.layout.clone()));
                self.shared.merge(&local)?;
                Vec::new()
            }
        };
        Ok(vec![DataBlock::empty_with_meta(Box::new(StreamKeptMeta {
            kept: Mutex::new(std::mem::take(&mut self.kept)),
            buckets: Mutex::new(buckets),
        }))])
    }
}

/// The shards and the rows of all streams, which the processors after the merge share
/// out, in two phases:
///
/// 1. Each `TransformWindowAggregateShards` takes shards one at a time: it aggregates
///    the rows gathered for the shard into it, a page at a time, computes its values,
///    and gives those rows out with them, a page at a time.
/// 2. Once every shard is done, `WindowAggregatePublish` builds the lookup of the
///    values of all shards, and each `TransformWindowAggregateOutput` takes the kept
///    blocks one at a time and gives them out with the values of their rows'
///    partitions, which may be in any shard.
///
/// The phases are ordered by the pipeline: the publish waits for every shard
/// processor to finish, so no processor waits inside `process`.
pub struct WindowAggregateWork {
    layout: Arc<StatesLayout>,
    args: Vec<Vec<usize>>,
    shards: Vec<Mutex<Groups>>,
    buckets: Vec<Mutex<BucketData>>,
    /// The next shard to take.
    next_shard: AtomicUsize,
    /// The values of each shard, in the order of its groups, kept for the kept blocks.
    values: Vec<Mutex<Vec<Column>>>,
    kept: Mutex<VecDeque<Kept>>,
    has_kept: bool,
    lookup: OnceLock<ValueLookup>,
}

/// Finds the values of the partition of a row of a kept block.
struct ValueLookup {
    /// The keys of each shard; their states are dropped.
    shards: Vec<Groups>,
    /// The first value of each shard in `values`.
    offsets: Vec<u64>,
    /// The values of each aggregate, shard after shard.
    values: Vec<Column>,
}

impl WindowAggregateWork {
    fn take_shard(&self) -> Option<usize> {
        let shard = self.next_shard.fetch_add(1, Ordering::Relaxed);
        (shard < SHARDS).then_some(shard)
    }

    /// Builds the lookup, once every shard has its values.
    fn publish(&self) -> Result<()> {
        if !self.has_kept || self.lookup.get().is_some() {
            return Ok(());
        }
        let shards = self
            .shards
            .iter()
            .map(|shard| {
                std::mem::replace(
                    &mut *shard.lock().unwrap(),
                    Groups::new(self.layout.clone()),
                )
            })
            .collect::<Vec<_>>();
        let blocks = self
            .values
            .iter()
            .zip(&shards)
            .map(|(values, shard)| {
                let values = std::mem::take(&mut *values.lock().unwrap());
                DataBlock::new(
                    values.into_iter().map(BlockEntry::from).collect(),
                    shard.len(),
                )
            })
            .collect::<Vec<_>>();
        let mut offsets = Vec::with_capacity(SHARDS);
        let mut total = 0;
        for shard in &shards {
            offsets.push(total);
            total += shard.len() as u64;
        }
        let values = DataBlock::concat(&blocks)?
            .take_columns()
            .into_iter()
            .map(|entry| entry.to_column())
            .collect();
        let _ = self.lookup.set(ValueLookup {
            shards,
            offsets,
            values,
        });
        Ok(())
    }
}

impl fmt::Debug for WindowAggregateWork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WindowAggregateWork").finish()
    }
}

#[derive(Debug)]
pub struct WindowAggregateWorkMeta(Arc<WindowAggregateWork>);

local_block_meta_serde!(WindowAggregateWorkMeta);

#[typetag::serde(name = "window_aggregate_work")]
impl BlockMetaInfo for WindowAggregateWorkMeta {}

impl WindowAggregateWorkMeta {
    fn block(work: &Arc<WindowAggregateWork>) -> DataBlock {
        DataBlock::empty_with_meta(Box::new(Self(work.clone())))
    }

    /// The work `block` carries, or else `block` itself.
    fn take(mut block: DataBlock) -> std::result::Result<Arc<WindowAggregateWork>, DataBlock> {
        match block.take_meta() {
            Some(meta) => match Self::downcast_from(meta) {
                Some(meta) => Ok(meta.0),
                None => Err(block),
            },
            None => Err(block),
        }
    }
}

/// Reads a kept block back.
fn read_kept<S: SortSpiller>(spiller: &S, kept: Kept) -> Result<DataBlock> {
    match kept {
        Kept::Block(block) => Ok(block),
        Kept::Spilled(location) => spiller.reader(&location)?.read(),
    }
}

/// Adds to `block` the value of each aggregate for each row's partition as the last
/// columns: `index` finds the place of a partition, by its hash and key, in `values`.
fn add_values(
    keys: &PartitionKeys,
    mut block: DataBlock,
    values: &[Column],
    index: impl Fn(u64, &[u8]) -> u64,
) -> Result<DataBlock> {
    let (hashes, row_keys) = keys.keys(&block)?;
    let rows = hashes
        .iter()
        .enumerate()
        .map(|(row, &hash)| index(hash, row_keys.key(row)))
        .collect::<Vec<_>>();
    for values in values {
        block.add_column(take_values(values, &rows)?);
    }
    Ok(block)
}

fn take_values(values: &Column, rows: &[u64]) -> Result<Column> {
    Ok(DataBlock::new_from_columns(vec![values.clone()])
        .take(rows)?
        .take_columns()
        .pop()
        .unwrap()
        .to_column())
}

/// Waits for all inputs to finish, and then gives the work to every output. Until then
/// it passes the blocks of each input on to its output, but those `on_block` keeps.
struct Barrier {
    inputs: Vec<Arc<InputPort>>,
    outputs: Vec<Arc<OutputPort>>,
    sent: bool,
}

impl Barrier {
    fn create(inputs: Vec<Arc<InputPort>>, outputs: Vec<Arc<OutputPort>>) -> Self {
        Self {
            inputs,
            outputs,
            sent: false,
        }
    }

    /// Pulls and passes on the blocks of the inputs. Returns the event to wait for, or
    /// `None` once all inputs are finished and the work can be sent.
    fn pull(
        &self,
        mut on_block: impl FnMut(DataBlock) -> Option<DataBlock>,
    ) -> Result<Option<Event>> {
        if self.outputs.iter().all(|output| output.is_finished()) {
            self.inputs.iter().for_each(|input| input.finish());
            return Ok(Some(Event::Finished));
        }
        if self.sent {
            self.outputs.iter().for_each(|output| output.finish());
            return Ok(Some(Event::Finished));
        }
        let (mut all_finished, mut pushed, mut blocked) = (true, false, false);
        for (input, output) in self.inputs.iter().zip(&self.outputs) {
            if input.has_data() {
                if output.is_finished() || output.can_push() {
                    let block = input.pull_data().unwrap()?;
                    if let Some(block) = on_block(block)
                        && !output.is_finished()
                    {
                        output.push_data(Ok(block));
                        pushed = true;
                    }
                } else {
                    blocked = true;
                }
            }
            if !input.is_finished() || input.has_data() {
                input.set_need_data();
                all_finished = false;
            }
        }
        if pushed || blocked {
            return Ok(Some(Event::NeedConsume));
        }
        if !all_finished {
            return Ok(Some(Event::NeedData));
        }
        if self
            .outputs
            .iter()
            .any(|output| !output.is_finished() && !output.can_push())
        {
            return Ok(Some(Event::NeedConsume));
        }
        Ok(None)
    }

    fn send(&mut self, work: &Arc<WindowAggregateWork>) {
        for output in &self.outputs {
            if !output.is_finished() {
                output.push_data(Ok(WindowAggregateWorkMeta::block(work)));
            }
        }
        self.sent = true;
    }

    fn finish(&self) -> Event {
        self.outputs.iter().for_each(|output| output.finish());
        Event::Finished
    }
}

/// Waits for every stream, then gives the shards and the rows of all streams to every
/// shard processor.
pub struct WindowAggregateMerge {
    barrier: Barrier,
    shared: Arc<SharedGroups>,
    kept: Vec<Kept>,
    buckets: Vec<BucketData>,
}

impl WindowAggregateMerge {
    pub fn create(
        inputs: Vec<Arc<InputPort>>,
        outputs: Vec<Arc<OutputPort>>,
        shared: Arc<SharedGroups>,
    ) -> Box<dyn Processor> {
        Box::new(Self {
            barrier: Barrier::create(inputs, outputs),
            shared,
            kept: Vec::new(),
            buckets: (0..SHARDS).map(|_| BucketData::default()).collect(),
        })
    }
}

impl Processor for WindowAggregateMerge {
    fn name(&self) -> String {
        "WindowAggregateMerge".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        let (kept, buckets) = (&mut self.kept, &mut self.buckets);
        let event = self.barrier.pull(|mut block| {
            if let Some(meta) = block.take_meta().and_then(StreamKeptMeta::downcast_from) {
                kept.extend(meta.kept.into_inner().unwrap());
                let stream = meta.buckets.into_inner().unwrap();
                for (all, stream) in buckets.iter_mut().zip(stream) {
                    all.append(stream);
                }
            }
            None
        })?;
        if let Some(event) = event {
            return Ok(event);
        }
        if self.kept.is_empty() && self.buckets.iter().all(BucketData::is_empty) {
            return Ok(self.barrier.finish());
        }
        Ok(Event::Sync)
    }

    fn process(&mut self) -> Result<()> {
        let layout = self.shared.layout.clone();
        let shards = self
            .shared
            .shards
            .iter()
            .map(|shard| {
                Mutex::new(std::mem::replace(
                    &mut *shard.lock().unwrap(),
                    Groups::new(layout.clone()),
                ))
            })
            .collect();
        let kept = std::mem::take(&mut self.kept);
        let work = Arc::new(WindowAggregateWork {
            args: self.shared.args.clone(),
            shards,
            buckets: std::mem::take(&mut self.buckets)
                .into_iter()
                .map(Mutex::new)
                .collect(),
            next_shard: AtomicUsize::new(0),
            values: (0..SHARDS).map(|_| Mutex::new(Vec::new())).collect(),
            has_kept: !kept.is_empty(),
            kept: Mutex::new(kept.into()),
            lookup: OnceLock::new(),
            layout,
        });
        self.barrier.send(&work);
        Ok(())
    }
}

/// A shard being given out: its keys, its values, and its rows left to give out.
struct ShardRows {
    groups: Groups,
    values: Vec<Column>,
    blocks: VecDeque<Kept>,
}

/// Takes shards one at a time: aggregates the rows gathered for the shard into it, a
/// page at a time, computes its values, and gives the rows out with them, a page at a
/// time. When no shard is left, it sends the work on, to the publish.
pub struct TransformWindowAggregateShards<S: SortSpiller> {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    keys: PartitionKeys,
    spiller: S,
    work: Option<Arc<WindowAggregateWork>>,
    shard: Option<(usize, ShardRows)>,
    places: Vec<StateAddr>,
    output_data: Option<DataBlock>,
    done: bool,
}

// `places` is scratch space, empty between calls.
unsafe impl<S: SortSpiller> Send for TransformWindowAggregateShards<S> {}

impl<S: SortSpiller> TransformWindowAggregateShards<S> {
    pub fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        keys: PartitionKeys,
        spiller: S,
    ) -> Box<dyn Processor> {
        Box::new(Self {
            input,
            output,
            keys,
            spiller,
            work: None,
            shard: None,
            places: Vec::new(),
            output_data: None,
            done: false,
        })
    }

    /// Aggregates the rows of `shard` into it and computes its values.
    fn aggregate_shard(&mut self, work: &WindowAggregateWork, shard: usize) -> Result<ShardRows> {
        let mut groups = std::mem::replace(
            &mut *work.shards[shard].lock().unwrap(),
            Groups::new(work.layout.clone()),
        );
        let data = std::mem::take(&mut *work.buckets[shard].lock().unwrap());
        let mut aggregate = |block: &DataBlock| {
            accumulate(&mut groups, &self.keys, &work.args, &mut self.places, block)
        };
        for chunk in &data.chunks {
            aggregate(chunk)?;
        }
        for location in data.spilled.iter().flatten() {
            aggregate(&self.spiller.reader(location)?.read()?)?;
        }
        self.places.clear();

        let layout = &work.layout;
        let values = layout
            .aggs
            .iter()
            .zip(&layout.locs)
            .map(|(agg, loc)| {
                let mut builder =
                    ColumnBuilder::with_capacity(&agg.signature().return_type, groups.len());
                for &place in &groups.places {
                    agg.merge_result_read_only(AggrState::new(place, loc), &mut builder)?;
                }
                Ok(builder.build())
            })
            .collect::<Result<Vec<_>>>()?;
        groups.drop_states();
        let blocks = data
            .chunks
            .into_iter()
            .map(Kept::Block)
            .chain(data.spilled.into_iter().flatten().map(Kept::Spilled))
            .collect();
        Ok(ShardRows {
            groups,
            values,
            blocks,
        })
    }
}

impl<S: SortSpiller> Processor for TransformWindowAggregateShards<S> {
    fn name(&self) -> String {
        "TransformWindowAggregateShards".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            return Ok(Event::Finished);
        }
        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }
        if let Some(block) = self.output_data.take() {
            self.output.push_data(Ok(block));
            return Ok(Event::NeedConsume);
        }
        if self.done {
            if let Some(work) = self.work.take() {
                self.output
                    .push_data(Ok(WindowAggregateWorkMeta::block(&work)));
                return Ok(Event::NeedConsume);
            }
            self.input.finish();
            self.output.finish();
            return Ok(Event::Finished);
        }
        if self.work.is_none() {
            if self.input.has_data() {
                let block = self.input.pull_data().unwrap()?;
                self.work = WindowAggregateWorkMeta::take(block).ok();
            } else if self.input.is_finished() {
                self.output.finish();
                return Ok(Event::Finished);
            }
            if self.work.is_none() {
                self.input.set_need_data();
                return Ok(Event::NeedData);
            }
        }
        Ok(Event::Sync)
    }

    fn process(&mut self) -> Result<()> {
        let work = self.work.clone().unwrap();
        if let Some((shard, rows)) = &mut self.shard {
            if let Some(kept) = rows.blocks.pop_front() {
                let block = read_kept(&self.spiller, kept)?;
                let groups = &rows.groups;
                self.output_data =
                    Some(add_values(&self.keys, block, &rows.values, |hash, key| {
                        groups
                            .find(hash, key)
                            .expect("every partition of the shard was aggregated")
                            as u64
                    })?);
                return Ok(());
            }
            let shard = *shard;
            let (_, rows) = self.shard.take().unwrap();
            if work.has_kept {
                // Kept blocks of any stream may have rows of this shard.
                *work.shards[shard].lock().unwrap() = rows.groups;
                *work.values[shard].lock().unwrap() = rows.values;
            }
            return Ok(());
        }
        match work.take_shard() {
            Some(shard) => self.shard = Some((shard, self.aggregate_shard(&work, shard)?)),
            None => self.done = true,
        }
        Ok(())
    }
}

/// Waits for every shard processor to finish, so every shard has its values, passing
/// on the rows they give out; then builds the lookup of the values for the kept blocks
/// and gives the work to every output.
pub struct WindowAggregatePublish {
    barrier: Barrier,
    work: Option<Arc<WindowAggregateWork>>,
}

impl WindowAggregatePublish {
    pub fn create(
        inputs: Vec<Arc<InputPort>>,
        outputs: Vec<Arc<OutputPort>>,
    ) -> Box<dyn Processor> {
        Box::new(Self {
            barrier: Barrier::create(inputs, outputs),
            work: None,
        })
    }
}

impl Processor for WindowAggregatePublish {
    fn name(&self) -> String {
        "WindowAggregatePublish".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        let work = &mut self.work;
        let event = self
            .barrier
            .pull(|block| match WindowAggregateWorkMeta::take(block) {
                Ok(sent) => {
                    work.get_or_insert(sent);
                    None
                }
                Err(block) => Some(block),
            })?;
        if let Some(event) = event {
            return Ok(event);
        }
        if self.work.as_ref().is_none_or(|work| !work.has_kept) {
            return Ok(self.barrier.finish());
        }
        Ok(Event::Sync)
    }

    fn process(&mut self) -> Result<()> {
        let work = self.work.take().unwrap();
        work.publish()?;
        self.barrier.send(&work);
        Ok(())
    }
}

/// Passes the rows of the shards on, then takes the kept blocks one at a time, and adds
/// the value of each aggregate for each row's partition as the last columns, in the
/// order of the windows.
pub struct TransformWindowAggregateOutput<S: SortSpiller> {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    keys: PartitionKeys,
    spiller: S,
    work: Option<Arc<WindowAggregateWork>>,
    output_data: Option<DataBlock>,
    finished: bool,
}

impl<S: SortSpiller> TransformWindowAggregateOutput<S> {
    pub fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        keys: PartitionKeys,
        spiller: S,
    ) -> Box<dyn Processor> {
        Box::new(Self {
            input,
            output,
            keys,
            spiller,
            work: None,
            output_data: None,
            finished: false,
        })
    }
}

impl<S: SortSpiller> Processor for TransformWindowAggregateOutput<S> {
    fn name(&self) -> String {
        "TransformWindowAggregateOutput".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            return Ok(Event::Finished);
        }
        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }
        if let Some(block) = self.output_data.take() {
            self.output.push_data(Ok(block));
            return Ok(Event::NeedConsume);
        }
        if self.finished {
            self.input.finish();
            self.output.finish();
            return Ok(Event::Finished);
        }
        if self.work.is_none() {
            if self.input.has_data() {
                let block = self.input.pull_data().unwrap()?;
                match WindowAggregateWorkMeta::take(block) {
                    Ok(work) => self.work = Some(work),
                    // Rows of a shard, with their values.
                    Err(block) => {
                        self.output.push_data(Ok(block));
                        return Ok(Event::NeedConsume);
                    }
                }
            } else if self.input.is_finished() {
                self.output.finish();
                return Ok(Event::Finished);
            }
            if self.work.is_none() {
                self.input.set_need_data();
                return Ok(Event::NeedData);
            }
        }
        Ok(Event::Sync)
    }

    fn process(&mut self) -> Result<()> {
        let work = self.work.clone().unwrap();
        let lookup = work.lookup.get().expect("the values are published");
        let kept = work.kept.lock().unwrap().pop_front();
        match kept {
            Some(kept) => {
                let block = read_kept(&self.spiller, kept)?;
                self.output_data = Some(add_values(
                    &self.keys,
                    block,
                    &lookup.values,
                    |hash, key| {
                        let shard = shard_of(hash);
                        let group = lookup.shards[shard]
                            .find(hash, key)
                            .expect("every partition was aggregated");
                        lookup.offsets[shard] + group as u64
                    },
                )?);
            }
            None => self.finished = true,
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every key finds its own group, through collisions of hashes and slots and as
    /// the table grows.
    #[test]
    fn test_groups_find_their_keys() -> Result<()> {
        let mut groups = Groups::new(StatesLayout::create(vec![])?);
        let key = |i: u64| -> Vec<u8> {
            match i % 3 {
                // Integer keys, of 9 bytes.
                0 => [i.to_le_bytes().as_slice(), &[1]].concat(),
                1 => i.to_string().into_bytes(),
                _ => vec![b'k'; (i % 13) as usize],
            }
        };
        // Few distinct hashes, of the key bytes: most keys share their hash with others.
        let hash = |i: u64| {
            let sum = key(i).iter().map(|&b| u64::from(b)).sum::<u64>();
            (sum % 7).wrapping_mul(0x9E37_79B9_7F4A_7C15)
        };
        let mut expected = std::collections::HashMap::new();
        for i in 0..5000u64 {
            let group = groups.group(hash(i), &key(i))?;
            assert_eq!(*expected.entry(key(i)).or_insert(group), group, "key {i}");
        }
        assert_eq!(groups.len(), expected.len());
        for i in 0..5000u64 {
            assert_eq!(groups.find(hash(i), &key(i)), Some(expected[&key(i)]));
        }
        assert_eq!(groups.find(hash(1), b"absent"), None);
        Ok(())
    }
}
