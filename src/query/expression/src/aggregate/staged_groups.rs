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

//! The groups of a final aggregate kept by bucket of their group hash, then aggregated a bucket
//! at a time.
//!
//! A final aggregate that inserts every row it receives into one hash table probes a table that
//! outgrows the caches as soon as it holds a few hundred thousand groups: each insert then waits
//! on memory, and the whole index is rebuilt every time it grows. Here the input is kept by
//! bucket instead, and each bucket is aggregated on its own, a fraction of all the groups:
//!
//! - The rows of partial aggregate payloads, already aggregated, are moved to the payload of their
//!   bucket. At the output each bucket is aggregated in place, in an index sized to the bucket:
//!   the first row of each group stays the group, the states of the others merge into it, and no
//!   row is copied again. A bucket too big for the caches is split by the next bits of the hash
//!   first.
//! - The serialized states another node sends are written as rows of their bucket the same way,
//!   with fresh states into which they are merged: a group from this node and from the others
//!   ends in one bucket, and is aggregated there once.
//! - A partial aggregate may send the same groups many times, a payload per block. A bucket is
//!   aggregated in place as it grows too, keeping one row per group, so that it holds a bounded
//!   number of rows per group; a bucket whose groups come again and again moves to a hash table
//!   of its own, which then takes its rows a batch at a time, see `StagedGroups::compact`. Once a
//!   bucket has a table, the serialized states are buffered by bucket, and go to that table a
//!   batch at a time.
//! - Raw rows, which may repeat their groups any number of times and carry no states, go to one
//!   hash table as they come, as without staging: its probe fetches the slots of the rows ahead
//!   and hides its misses, and copying the rows to buffers first costs more than it saves. At the
//!   output, the fewer groups go to the more: the groups of the table move to the rows of their
//!   buckets, or the rows of the buckets merge into the table, which is output as it is.
//!
//! The buckets are the radix partitions of the group hash below bit 48 from `start_bit`, the bits
//! a final aggregate spills by: the first bits of a bucket are its spill bucket, so the groups
//! spill bucket by bucket without another pass.

use std::collections::VecDeque;
use std::intrinsics::prefetch_read_data;
use std::sync::Arc;

use bumpalo::Bump;
use databend_common_exception::Result;

use super::BATCH_SIZE;
use super::MAX_PAGE_SIZE;
use super::Payload;
use super::PayloadFlushState;
use super::StateAddr;
use super::aggregate_function::AggregateCallRef;
use super::aggregate_function::AggregateStateSet;
use super::aggregate_function::get_states_layout;
use super::aggregate_hashtable::AggregateHashTable;
use super::group_hash_entries;
use super::payload::GroupRows;
use super::payload_row::CompareState;
use super::payload_row::IsInArena;
use super::payload_row::visit_row_type;
use super::probe_state::RowID;
use super::row_ptr::RowPtr;
use crate::BlockEntry;
use crate::Column;
use crate::ColumnBuilder;
use crate::DataBlock;
use crate::HashTableConfig;
use crate::ProjectedBlock;
use crate::types::ArrayColumn;
use crate::types::DataType;
use crate::types::DecimalColumn;
use crate::types::DecimalColumnBuilder;
use crate::types::NumberColumn;
use crate::types::NumberColumnBuilder;
use crate::with_number_type;

/// Pages of the rows kept by bucket: a final aggregate keeps a page open per bucket.
const STAGED_PAGE_SIZE: usize = MAX_PAGE_SIZE / 4;

/// The rows a bucket with a table holds before they go to it: serialized states buffered, and
/// rows of partial aggregate states. A final aggregate holds this many rows for
/// each of its buckets, sixty-four of them: a batch is a few calls per table, but no more.
const FLUSH_ROWS: usize = 4 * 1024;

/// The bytes of the columns buffered in a bucket before they go to its table, for wide rows.
const FLUSH_BYTES: usize = 512 << 10;

/// The rows of partial aggregate states a bucket holds before it is first aggregated in place,
/// see `StagedGroups::compact`.
const COMPACT_ROWS: usize = 32 * 1024;

/// The rows per group a compaction of a bucket finds at least for the bucket to move to a hash
/// table, see `StagedGroups::compact`. In a cluster a group comes once from each node, so a
/// bucket of distinct groups holds about as many rows per group as there are nodes: those
/// buckets stay rows.
const TABLE_ROWS_PER_GROUP: usize = 4;

/// The rows a bucket of few repeated groups may grow by before it is aggregated in place again,
/// unless it doubles first, see `StagedGroups::compact`.
const MAX_COMPACT_GROWTH: usize = 512 * 1024;

/// The bytes of rows and index a bucket is aggregated in at most: a bigger bucket splits by the
/// next bits of the hash first. Up to this size, fetching the slots of the rows ahead hides the
/// misses of an index out of the caches, which costs less than moving the rows again.
const BUILD_TARGET_BYTES: usize = 16 << 20;

/// An index of more bytes than this fetches the slots of the rows ahead.
const PREFETCH_SLOT_BYTES: usize = 256 << 10;

/// How many rows ahead the slots are fetched.
const PREFETCH_ROWS: usize = 16;

/// Index bytes per row of a bucket build, see `InPlaceBuilder`: 8-byte slots for 1.5 to 3 slots
/// a row, and the address of each group.
const BUILD_INDEX_BYTES_PER_ROW: usize = 24;

/// The bucket of each row of a block, and the rows of each bucket.
struct Buckets {
    ids: Vec<u8>,
    counts: Vec<usize>,
}

impl Buckets {
    /// Row `i` in bucket `ids[i]`, of `buckets` buckets, at most 256.
    fn new(ids: Vec<u8>, buckets: usize) -> Self {
        assert!(buckets <= 256);
        let mut counts = vec![0; buckets];
        for id in &ids {
            counts[*id as usize] += 1;
        }
        Buckets { ids, counts }
    }
}

/// Append `values[i]` to `to[buckets.ids[i]]`: each vector grows once, by the rows of its bucket,
/// which are then written at its end.
fn scatter_into<T: Copy>(values: &[T], buckets: &Buckets, to: &mut [&mut Vec<T>]) {
    assert_eq!(values.len(), buckets.ids.len());
    assert_eq!(to.len(), buckets.counts.len());
    let mut ends = [std::ptr::null_mut::<T>(); 256];
    for ((vec, count), end) in to.iter_mut().zip(&buckets.counts).zip(&mut ends) {
        vec.reserve(*count);
        // SAFETY: the vector has room for `count` more values.
        *end = unsafe { vec.as_mut_ptr().add(vec.len()) };
    }
    for (value, id) in values.iter().zip(&buckets.ids) {
        // SAFETY: the ids of `buckets` number `counts[id]` rows in bucket `id`, below `to.len()`,
        // and its vector has room for them.
        unsafe {
            let end = ends.get_unchecked_mut(*id as usize);
            end.write(*value);
            *end = end.add(1);
        }
    }
    for (vec, count) in to.iter_mut().zip(&buckets.counts) {
        // SAFETY: the `count` values past the length were written.
        unsafe { vec.set_len(vec.len() + count) };
    }
}

/// The partitions of the table of the raw rows, by the first bits of the buckets, as many as a
/// final aggregate's own table has. Each is output in turn, or moves to the buckets and is dropped
/// then, holding the groups of a quarter of the table twice at most, see `StagedOutput::place_raw`.
const RAW_TABLE_BITS: u64 = 2;

/// The serialized states of blocks buffered for their buckets, column by column: the group
/// columns, then the states of each aggregate.
struct ColumnBuffer {
    /// The builders of each column, one per bucket.
    columns: Vec<Vec<ColumnBuilder>>,
    types: Vec<DataType>,
    /// The group hashes of the rows of each bucket.
    hashes: Vec<Vec<u64>>,
}

impl ColumnBuffer {
    fn new(types: Vec<DataType>, buckets: usize) -> Self {
        let columns = types
            .iter()
            .map(|ty| {
                (0..buckets)
                    .map(|_| ColumnBuilder::with_capacity(ty, 0))
                    .collect()
            })
            .collect();
        ColumnBuffer {
            columns,
            types,
            hashes: vec![vec![]; buckets],
        }
    }

    /// Append the rows of `entries`, of group hashes `hashes`, to their buckets.
    fn append(&mut self, entries: &[&BlockEntry], hashes: &[u64], buckets: &Buckets) {
        scatter_into(
            hashes,
            buckets,
            &mut self.hashes.iter_mut().collect::<Vec<_>>(),
        );
        for (entry, builders) in entries.iter().zip(&mut self.columns) {
            match entry {
                // A constant is repeated in each bucket rather than expanded first.
                BlockEntry::Const(scalar, _, _) => {
                    let scalar = scalar.as_ref();
                    for (builder, count) in builders.iter_mut().zip(&buckets.counts) {
                        // A string builder copies the value even for no rows.
                        if *count != 0 {
                            builder.push_repeat(&scalar, *count);
                        }
                    }
                }
                BlockEntry::Column(column) => {
                    let decoded;
                    let column = match column {
                        Column::Encoded(encoded) => {
                            decoded = encoded.decode();
                            &decoded
                        }
                        column => column,
                    };
                    scatter(
                        column,
                        buckets,
                        &mut builders.iter_mut().collect::<Vec<_>>(),
                    );
                }
            }
        }
    }

    /// The bytes of the columns buffered for `bucket`.
    fn bytes(&self, bucket: usize) -> usize {
        self.columns
            .iter()
            .map(|builders| builders[bucket].memory_size())
            .sum()
    }

    /// The columns buffered for `bucket` and their hashes, taken out. With `reuse`, the bucket
    /// buffers about as many rows again, and its buffers are allocated for them, with room for
    /// the block that takes it past the flush.
    fn take(&mut self, bucket: usize, reuse: bool) -> (Vec<BlockEntry>, Vec<u64>) {
        let hashes = std::mem::take(&mut self.hashes[bucket]);
        let capacity = if reuse {
            hashes.len() + hashes.len() / 4
        } else {
            0
        };
        self.hashes[bucket].reserve(capacity);
        let columns = self
            .columns
            .iter_mut()
            .zip(&self.types)
            .map(|(builders, ty)| {
                let builder = std::mem::replace(
                    &mut builders[bucket],
                    ColumnBuilder::with_capacity(ty, capacity),
                );
                BlockEntry::from(builder.build())
            })
            .collect();
        (columns, hashes)
    }
}

/// Append row `i` of `column` to `builders[buckets.ids[i]]`, builders of the type of the column.
fn scatter(column: &Column, buckets: &Buckets, builders: &mut [&mut ColumnBuilder]) {
    macro_rules! values {
        ($values:expr, $pattern:pat => $vec:expr) => {{
            let mut to = builders
                .iter_mut()
                .map(|builder| match &mut **builder {
                    $pattern => $vec,
                    _ => unreachable!("a builder of the type of the column"),
                })
                .collect::<Vec<_>>();
            scatter_into(&$values[..], buckets, &mut to);
        }};
    }
    match column {
        Column::Number(numbers) => with_number_type!(|NUM_TYPE| match numbers {
            NumberColumn::NUM_TYPE(values) => values!(
                values,
                ColumnBuilder::Number(NumberColumnBuilder::NUM_TYPE(v)) => v
            ),
        }),
        Column::Decimal(DecimalColumn::Decimal64(values, _)) => values!(
            values,
            ColumnBuilder::Decimal(DecimalColumnBuilder::Decimal64(v, _)) => v
        ),
        Column::Decimal(DecimalColumn::Decimal128(values, _)) => values!(
            values,
            ColumnBuilder::Decimal(DecimalColumnBuilder::Decimal128(v, _)) => v
        ),
        Column::Decimal(DecimalColumn::Decimal256(values, _)) => values!(
            values,
            ColumnBuilder::Decimal(DecimalColumnBuilder::Decimal256(v, _)) => v
        ),
        Column::Date(values) => values!(values, ColumnBuilder::Date(v) => v),
        Column::Timestamp(values) => values!(values, ColumnBuilder::Timestamp(v) => v),
        Column::String(strings) => {
            let mut to = builders
                .iter_mut()
                .map(|builder| match &mut **builder {
                    ColumnBuilder::String(b) => b,
                    _ => unreachable!("a builder of the type of the column"),
                })
                .collect::<Vec<_>>();
            for (builder, count) in to.iter_mut().zip(&buckets.counts) {
                builder.data.reserve(*count);
            }
            for (value, bucket) in strings.iter().zip(&buckets.ids) {
                to[*bucket as usize].put_and_commit(value);
            }
        }
        Column::Boolean(bitmap) => {
            let mut to = builders
                .iter_mut()
                .map(|builder| match &mut **builder {
                    ColumnBuilder::Boolean(b) => b,
                    _ => unreachable!("a builder of the type of the column"),
                })
                .collect::<Vec<_>>();
            for (builder, count) in to.iter_mut().zip(&buckets.counts) {
                builder.reserve(*count);
            }
            for (value, bucket) in bitmap.iter().zip(&buckets.ids) {
                to[*bucket as usize].push(value);
            }
        }
        Column::Binary(binary) => {
            let mut to = builders
                .iter_mut()
                .map(|builder| match &mut **builder {
                    ColumnBuilder::Binary(b) => b,
                    _ => unreachable!("a builder of the type of the column"),
                })
                .collect::<Vec<_>>();
            // The bytes of a bucket, at the mean size of a value.
            let mean = binary.total_bytes_len() / binary.len().max(1);
            for (builder, count) in to.iter_mut().zip(&buckets.counts) {
                builder.reserve(*count, *count * mean);
            }
            for (value, bucket) in binary.iter().zip(&buckets.ids) {
                let builder = &mut to[*bucket as usize];
                builder.put_slice(value);
                builder.commit_row();
            }
        }
        Column::Nullable(nullable) => {
            let mut inner = Vec::with_capacity(builders.len());
            for builder in builders.iter_mut() {
                let ColumnBuilder::Nullable(builder) = &mut **builder else {
                    unreachable!("a builder of the type of the column")
                };
                let builder = &mut **builder;
                inner.push((&mut builder.builder, &mut builder.validity));
            }
            for ((_, validity), count) in inner.iter_mut().zip(&buckets.counts) {
                validity.reserve(*count);
            }
            for (valid, bucket) in nullable.validity().iter().zip(&buckets.ids) {
                inner[*bucket as usize].1.push(valid);
            }
            let mut inner = inner.into_iter().map(|(b, _)| b).collect::<Vec<_>>();
            scatter(nullable.column(), buckets, &mut inner);
        }
        Column::Tuple(fields) => {
            let mut tuples = builders
                .iter_mut()
                .map(|builder| match &mut **builder {
                    ColumnBuilder::Tuple(fields) => fields.iter_mut().collect::<Vec<_>>(),
                    _ => unreachable!("a builder of the type of the column"),
                })
                .collect::<Vec<_>>();
            for (index, field) in fields.iter().enumerate() {
                let mut to = tuples
                    .iter_mut()
                    .map(|fields| &mut *fields[index])
                    .collect::<Vec<_>>();
                scatter(field, buckets, &mut to);
            }
        }
        _ => {
            for (row, bucket) in buckets.ids.iter().enumerate() {
                // SAFETY: `row` is below the length of the column.
                let value = unsafe { column.index_unchecked(row) };
                builders[*bucket as usize].push(value);
            }
        }
    }
}

/// Whether values of `data_type` may hold decimals.
fn has_decimal(data_type: &DataType) -> bool {
    match data_type {
        DataType::Decimal(_) => true,
        DataType::Nullable(inner) | DataType::Array(inner) | DataType::Map(inner) => {
            has_decimal(inner)
        }
        DataType::Tuple(fields) => fields.iter().any(has_decimal),
        _ => false,
    }
}

/// `column` with its decimals at the width their precision needs, if some are wider, as some
/// kernels leave them: the builders of a bucket have that width, and the group hash of a value
/// must not depend on it.
fn strict_decimals(column: &Column) -> Option<Column> {
    match column {
        Column::Decimal(decimal) if !decimal.is_strict_decimal() => {
            Some(Column::Decimal(decimal.clone().strict_decimal()))
        }
        Column::Nullable(nullable) => strict_decimals(nullable.column())
            .map(|inner| inner.wrap_nullable(Some(nullable.validity().clone()))),
        Column::Tuple(fields) => {
            let strict = fields.iter().map(strict_decimals).collect::<Vec<_>>();
            strict.iter().any(Option::is_some).then(|| {
                let fields = strict.into_iter().zip(fields);
                Column::Tuple(
                    fields
                        .map(|(s, f)| s.unwrap_or_else(|| f.clone()))
                        .collect(),
                )
            })
        }
        Column::Array(array) => strict_decimals(array.values()).map(|values| {
            Column::Array(Box::new(ArrayColumn::new(values, array.offsets().clone())))
        }),
        Column::Map(map) => strict_decimals(map.values())
            .map(|values| Column::Map(Box::new(ArrayColumn::new(values, map.offsets().clone())))),
        Column::Encoded(encoded) => {
            let decoded = encoded.decode();
            Some(strict_decimals(&decoded).unwrap_or(decoded))
        }
        _ => None,
    }
}

/// `entry` with its decimals at the width their precision needs, see `strict_decimals`, if some
/// are wider. A constant that holds such a decimal is expanded.
fn strict_entry(entry: &BlockEntry) -> Option<BlockEntry> {
    if !has_decimal(&entry.data_type()) {
        return None;
    }
    match entry {
        BlockEntry::Column(column) => strict_decimals(column).map(BlockEntry::from),
        BlockEntry::Const(..) => {
            let column = entry.to_column();
            strict_decimals(&column).map(BlockEntry::from)
        }
    }
}

/// The entries of `block` with their decimals at the width their precision needs, if some are
/// wider, see `strict_entry`.
fn strict_block(block: ProjectedBlock) -> Option<Vec<BlockEntry>> {
    let strict = block.iter().map(strict_entry).collect::<Vec<_>>();
    strict.iter().any(Option::is_some).then(|| {
        let entries = strict.into_iter().zip(block.iter());
        entries
            .map(|(s, e)| s.unwrap_or_else(|| e.clone()))
            .collect()
    })
}

/// The groups of a final aggregate, kept by bucket of their group hash, see the module.
pub struct StagedGroups {
    group_types: Vec<DataType>,
    aggrs: Vec<AggregateCallRef>,
    /// The buckets are `(hash & mask) >> shift`.
    mask: u64,
    shift: u64,
    bits: u64,
    /// The rows of partial aggregate states of each bucket.
    buckets: Vec<Payload>,
    /// The rows of each bucket at which it is aggregated in place next, see `compact`.
    compact_at: Vec<usize>,
    builder: InPlaceBuilder,
    /// The offsets in a row of the group values whose bytes are in an arena: they are copied into
    /// the arena of the bucket of their row.
    arena_offsets: Vec<usize>,
    /// The hash table of each bucket that moved to a table, see `compact`.
    tables: Vec<Option<AggregateHashTable>>,
    /// The groups of the raw rows, see the module and `RAW_TABLE_BITS`.
    raw_table: Option<AggregateHashTable>,
    /// The serialized states buffered in each bucket once a bucket has a table, by column, see
    /// `add_serialized`.
    serialized: Option<ColumnBuffer>,
    /// The serialized states buffered in each bucket.
    buffered: Vec<usize>,
    /// The rows added.
    added: usize,
    /// The resizes of the indexes of the hash tables whose groups came here.
    resizes: usize,
    /// The rows of a batch of serialized states by bucket, see `stage_serialized`: allocated once,
    /// a batch has at most `BATCH_SIZE` rows for a bucket.
    selects: Vec<Vec<RowID>>,
}

unsafe impl Send for StagedGroups {}

/// The radix partition of `bits` bits of the group hash below bit 48, `start_bit` bits down.
fn radix(start_bit: u64, bits: u64) -> (u64, u64) {
    debug_assert!(start_bit + bits <= 48);
    let shift = 48 - start_bit - bits;
    (((1u64 << bits) - 1) << shift, shift)
}

/// The offsets in the rows of `payload` of the group values whose bytes are in an arena.
fn arena_offsets(payload: &Payload) -> Vec<usize> {
    payload
        .group_types
        .iter()
        .zip(&payload.row_layout.group_offsets)
        .filter(|(data_type, _)| visit_row_type(&data_type.remove_nullable(), IsInArena))
        .map(|(_, offset)| *offset)
        .collect()
}

fn new_bucket(group_types: &[DataType], aggrs: &[AggregateCallRef]) -> Payload {
    let states_layout = (!aggrs.is_empty()).then(|| get_states_layout(aggrs).unwrap());
    Payload::new(
        Arc::new(Bump::new()),
        group_types.to_vec(),
        aggrs.to_vec(),
        states_layout,
        STAGED_PAGE_SIZE,
    )
}

fn new_table(group_types: &[DataType], aggrs: &[AggregateCallRef]) -> AggregateHashTable {
    AggregateHashTable::new(
        group_types.to_vec(),
        aggrs.to_vec(),
        HashTableConfig::default().with_initial_radix_bits(0),
        Arc::new(Bump::new()),
    )
}

impl StagedGroups {
    /// Buckets by `bits` bits of the group hash from `start_bit`, at most 8.
    pub fn new(
        group_types: Vec<DataType>,
        aggrs: Vec<AggregateCallRef>,
        start_bit: u64,
        bits: u64,
    ) -> Self {
        assert!(bits <= 8);
        let (mask, shift) = radix(start_bit, bits);
        let count = 1usize << bits;
        let buckets = (0..count)
            .map(|_| new_bucket(&group_types, &aggrs))
            .collect::<Vec<_>>();
        let arena_offsets = arena_offsets(&buckets[0]);
        StagedGroups {
            group_types,
            aggrs,
            mask,
            shift,
            bits,
            buckets,
            compact_at: vec![COMPACT_ROWS; count],
            builder: InPlaceBuilder::default(),
            arena_offsets,
            tables: (0..count).map(|_| None).collect(),
            raw_table: None,
            serialized: None,
            buffered: vec![0; count],
            added: 0,
            resizes: 0,
            selects: vec![],
        }
    }

    /// Whether bucketing by `bits` bits from `start_bit` fits the bits of the group hash below 48.
    pub fn fits(start_bit: u64, bits: u64) -> bool {
        start_bit + bits <= 48
    }

    /// The rows added.
    pub fn len(&self) -> usize {
        self.added
    }

    pub fn is_empty(&self) -> bool {
        self.added == 0
    }

    /// Move the rows of `payload`, partial aggregate states of the same aggregates, to the payloads
    /// of their buckets.
    pub fn add_payload(
        &mut self,
        mut payload: Payload,
        flush_state: &mut PayloadFlushState,
    ) -> Result<()> {
        if payload.len() == 0 {
            return Ok(());
        }
        self.added += payload.len();
        payload.move_rows_into(
            &mut self.buckets,
            self.mask,
            self.shift,
            &self.arena_offsets,
        );
        self.compact_grown(flush_state)
    }

    /// Merge the rows of the buckets that have a table into it, a batch of `FLUSH_ROWS` at a
    /// time, and aggregate in place the other buckets that grew to their next compaction, see
    /// `compact`: a bucket keeps its groups in its table, but for the rows of a batch.
    fn compact_grown(&mut self, flush_state: &mut PayloadFlushState) -> Result<()> {
        for bucket in 0..self.buckets.len() {
            let rows = self.buckets[bucket].len();
            if let Some(table) = self.tables[bucket].as_mut() {
                if rows >= FLUSH_ROWS {
                    let rows = std::mem::replace(
                        &mut self.buckets[bucket],
                        new_bucket(&self.group_types, &self.aggrs),
                    );
                    table.combine_payload(&rows, flush_state)?;
                    flush_state.clear();
                }
            } else if rows >= self.compact_at[bucket] {
                self.compact(bucket, flush_state)?;
            }
        }
        Ok(())
    }

    /// Write serialized states, the partial aggregate states another node sent, as rows of their
    /// buckets, like the rows of a payload of this node: each row gets fresh states, and its
    /// serialized states are merged into them. A group may come again in many rows, as a partial
    /// aggregate may send it once per block: the buckets are aggregated in place as they grow,
    /// see `compact`.
    fn add_serialized(
        &mut self,
        flush_state: &mut PayloadFlushState,
        group_columns: ProjectedBlock,
        agg_states: ProjectedBlock,
        row_count: usize,
    ) -> Result<()> {
        self.added += row_count;
        if self.tables.iter().all(Option::is_none) {
            self.stage_serialized(flush_state, group_columns, agg_states, row_count)?;
            return self.compact_grown(flush_state);
        }
        // A bucket that has a table merges each state into its group: the states are buffered by
        // bucket, and a buffer goes to the table of its bucket, or to its rows, a batch at a time.
        let mut entries = group_columns.iter().collect::<Vec<_>>();
        entries.extend(agg_states.iter());
        self.buffer(flush_state, group_columns, &entries)
    }

    /// Write serialized states as rows of their buckets, see `add_serialized`, none of which has
    /// a table.
    fn stage_serialized(
        &mut self,
        flush_state: &mut PayloadFlushState,
        group_columns: ProjectedBlock,
        agg_states: ProjectedBlock,
        row_count: usize,
    ) -> Result<()> {
        let states = self.buckets[0].row_layout.states;
        if self.selects.is_empty() {
            self.selects = vec![Vec::with_capacity(BATCH_SIZE); self.buckets.len()];
        }
        let mut selects = std::mem::take(&mut self.selects);
        let state = &mut *flush_state.probe_state;
        let (buckets, aggrs, mask, shift) = (&mut self.buckets, &self.aggrs, self.mask, self.shift);
        let states_loc = buckets[0]
            .row_layout
            .states_layout
            .as_ref()
            .map(|layout| layout.states_loc.clone());
        let result = AggregateHashTable::for_each_batch(
            group_columns,
            &[],
            agg_states,
            row_count,
            |groups, _, agg_states, rows| {
                group_hash_entries(groups, &mut state.group_hashes[..rows]);
                for select in &mut selects {
                    select.clear();
                }
                for (row, hash) in state.group_hashes[..rows].iter().enumerate() {
                    selects[((hash & mask) >> shift) as usize].push(RowID::from(row));
                }
                for (bucket, select) in buckets.iter_mut().zip(&selects) {
                    if !select.is_empty() {
                        bucket.append_new_rows(
                            select,
                            &state.group_hashes,
                            &mut state.addresses,
                            &mut state.page_index,
                            GroupRows::Columns(groups),
                        );
                    }
                }
                let Some(states_loc) = states_loc.as_ref() else {
                    return Ok(());
                };
                for row in 0..rows {
                    state.state_places[row] =
                        StateAddr::from(states.ptr(state.addresses[row].as_ptr()));
                }
                let places = &state.state_places[..rows];
                for ((aggr, loc), entry) in aggrs.iter().zip(states_loc).zip(agg_states.iter()) {
                    aggr.merge_serialized(AggregateStateSet::new(places, loc), entry)?;
                }
                Ok(())
            },
        );
        self.selects = selects;
        result
    }

    /// Aggregate the rows of `bucket` in place and keep the first row of each group, the group,
    /// in a new payload of the bucket: the other rows of the group were merged into it, and are
    /// dropped with the old payload.
    ///
    /// A bucket that held `TABLE_ROWS_PER_GROUP` rows per group or more moves to a hash table of
    /// its own: keeping such rows costs a state for each and a merge at each compaction, more than
    /// merging each into its group as it comes. The rows of the bucket then all go to its table.
    ///
    /// A bucket whose groups came again is aggregated again once it holds twice its groups, so
    /// that it never holds more than about two rows per group. A bucket of few repeated groups
    /// waits sixteen times longer, so that it is mostly aggregated once, at `COMPACT_ROWS`,
    /// before the output when its groups do not come again; but it grows by at most
    /// `MAX_COMPACT_GROWTH` rows or doubles, so that groups that start repeating later are not
    /// left unmerged for long, and a bucket of many groups is still aggregated a bounded number
    /// of times.
    fn compact(&mut self, bucket: usize, flush_state: &mut PayloadFlushState) -> Result<()> {
        let before = self.buckets[bucket].len();
        self.builder
            .build(&self.buckets[bucket], flush_state, true)?;
        if self.builder.leaders.len() == before {
            // Every row is a group of its own: the rows stay where they are.
            self.builder.clear();
            self.compact_at[bucket] = before
                .saturating_mul(16)
                .min((before * 2).max(MAX_COMPACT_GROWTH));
            return Ok(());
        }
        let mut compacted = new_bucket(&self.group_types, &self.aggrs);
        self.buckets[bucket].move_rows_to(
            &self.builder.leaders,
            &self.builder.merged,
            &mut compacted,
            &self.arena_offsets,
        );
        // Dropping the old payload drops its pages and arena, not its states.
        self.buckets[bucket] = compacted;
        let after = self.builder.leaders.len();
        self.builder.clear();
        if after * TABLE_ROWS_PER_GROUP <= before {
            // The groups of the bucket come again and again: the bucket moves to a table, which
            // merges each row into its group as it comes, rather than keeping it until the
            // next compaction.
            let table = self.tables[bucket]
                .get_or_insert_with(|| new_table(&self.group_types, &self.aggrs));
            let rows = std::mem::replace(
                &mut self.buckets[bucket],
                new_bucket(&self.group_types, &self.aggrs),
            );
            table.combine_payload(&rows, flush_state)?;
            flush_state.clear();
            return Ok(());
        }
        self.compact_at[bucket] = match after * 4 <= before * 3 {
            true => (after * 2).max(COMPACT_ROWS),
            false => before
                .saturating_mul(16)
                .min((before * 2).max(MAX_COMPACT_GROWTH)),
        };
        Ok(())
    }

    /// The rows of partial aggregate states the buckets hold.
    pub fn staged_rows(&self) -> usize {
        self.buckets.iter().map(Payload::len).sum()
    }

    /// Move the groups of `table`, a table of the same aggregates, here.
    pub fn add_table(
        &mut self,
        table: AggregateHashTable,
        flush_state: &mut PayloadFlushState,
    ) -> Result<()> {
        self.resizes += table.hash_index_resize_count();
        for payload in table.into_payloads() {
            self.add_payload(payload, flush_state)?;
        }
        Ok(())
    }

    /// Add the rows of a block: raw rows, aggregated with `params` in the table of the raw rows,
    /// or else serialized states, `agg_states`, to their buckets, see `add_serialized`.
    pub fn add_rows(
        &mut self,
        flush_state: &mut PayloadFlushState,
        group_columns: ProjectedBlock,
        params: &[ProjectedBlock],
        agg_states: ProjectedBlock,
        row_count: usize,
    ) -> Result<()> {
        let inputs = group_columns
            .iter()
            .chain(params.iter().flat_map(|p| p.iter()))
            .chain(agg_states.iter());
        for entry in inputs {
            assert_eq!(
                entry.len(),
                row_count,
                "a column of another length than its rows"
            );
        }
        if row_count == 0 {
            return Ok(());
        }
        let strict_groups = strict_block(group_columns);
        let group_columns = strict_groups.as_ref().map_or(group_columns, |e| e.into());
        let strict_params = params.iter().map(|p| strict_block(*p)).collect::<Vec<_>>();
        let params = strict_params
            .iter()
            .zip(params)
            .map(|(strict, p)| strict.as_ref().map_or(*p, |e| e.into()))
            .collect::<Vec<_>>();
        let params = params.as_slice();
        let strict_states = strict_block(agg_states);
        let agg_states = strict_states.as_ref().map_or(agg_states, |e| e.into());
        if !agg_states.is_empty() {
            return self.add_serialized(flush_state, group_columns, agg_states, row_count);
        }
        self.added += row_count;
        let config = HashTableConfig::default()
            .with_initial_radix_bits(RAW_TABLE_BITS.min(self.bits))
            .with_partition_start_bit(48 - self.shift - self.bits);
        let table = self.raw_table.get_or_insert_with(|| {
            AggregateHashTable::new_with_partitioned_arenas(
                self.group_types.clone(),
                self.aggrs.clone(),
                config,
            )
        });
        table.add_raw_groups(flush_state, group_columns, params, row_count)?;
        Ok(())
    }

    /// Append serialized states, `entries`, of group columns `group_columns`, to the buffers of
    /// their buckets, and flush the buffers that filled up, see `flush`.
    fn buffer(
        &mut self,
        flush_state: &mut PayloadFlushState,
        group_columns: ProjectedBlock,
        entries: &[&BlockEntry],
    ) -> Result<()> {
        let rows = entries.first().map_or(0, |entry| entry.len());
        let mut hashes = vec![0u64; rows];
        group_hash_entries(group_columns, &mut hashes);
        let ids = hashes
            .iter()
            .map(|hash| ((hash & self.mask) >> self.shift) as u8)
            .collect::<Vec<_>>();
        let buckets = Buckets::new(ids, self.buckets.len());
        for (buffered, count) in self.buffered.iter_mut().zip(&buckets.counts) {
            *buffered += count;
        }
        let count = self.buckets.len();
        self.serialized
            .get_or_insert_with(|| {
                let types = entries.iter().map(|e| e.data_type()).collect();
                ColumnBuffer::new(types, count)
            })
            .append(entries, &hashes, &buckets);
        for bucket in 0..count {
            if self.buffered[bucket] >= FLUSH_ROWS || self.buffered_bytes(bucket) >= FLUSH_BYTES {
                self.flush(bucket, flush_state, true)?;
            }
        }
        self.compact_grown(flush_state)
    }

    /// The bytes of the serialized states buffered in `bucket`.
    fn buffered_bytes(&self, bucket: usize) -> usize {
        if self.buffered[bucket] == 0 {
            return 0;
        }
        self.serialized.as_ref().map_or(0, |b| b.bytes(bucket))
    }

    /// Merge the serialized states buffered in `bucket` into its table, or as rows of the bucket if
    /// it has none. With `reuse`, the bucket buffers rows again after.
    fn flush(
        &mut self,
        bucket: usize,
        flush_state: &mut PayloadFlushState,
        reuse: bool,
    ) -> Result<()> {
        if self.buffered[bucket] == 0 {
            return Ok(());
        }
        self.buffered[bucket] = 0;
        let groups = self.group_types.len();
        if let Some((columns, hashes)) = self.serialized.as_mut().map(|s| s.take(bucket, reuse))
            && !hashes.is_empty()
        {
            let rows = hashes.len();
            let (keys, states) = columns.split_at(groups);
            match self.tables[bucket].as_mut() {
                Some(table) => {
                    let state = &mut flush_state.probe_state;
                    table.add_hashed_groups(
                        state,
                        keys.into(),
                        &[],
                        states.into(),
                        &hashes,
                        rows,
                    )?
                }
                None => self.stage_serialized(flush_state, keys.into(), states.into(), rows)?,
            }
        }
        Ok(())
    }

    /// The groups, a bucket at a time; `serialize` gives the serialized states of the groups
    /// rather than their results, for a spill.
    pub fn into_output(mut self, serialize: bool) -> StagedOutput {
        StagedOutput {
            raw: self.raw_table.take(),
            raw_parts: VecDeque::new(),
            staged: self,
            next: 0,
            pending: vec![],
            current: None,
            serialize,
            output_rows: 0,
        }
    }
}

/// A part of a bucket of `StagedGroups` to aggregate in place.
struct StagedPart {
    /// The bucket of `StagedGroups` the part comes from.
    bucket: usize,
    /// The bit of the hash below 48 the part is split by next.
    split_bit: u64,
    payload: Payload,
    /// The bytes of group values in the arena, per row.
    arena_bytes: usize,
}

impl StagedPart {
    /// The bytes an aggregation of the part takes.
    fn build_bytes(&self) -> usize {
        let rows = self.payload.len();
        self.payload.memory_size() + rows * (BUILD_INDEX_BYTES_PER_ROW + self.arena_bytes)
    }
}

/// The groups being output: of a part aggregated in place, `leaders` of the builder, or of a
/// table.
enum Current {
    /// The part, and the groups output so far.
    Part(usize, Payload, usize),
    Table(usize, Payload),
}

/// The groups of `StagedGroups`, output a bucket at a time.
pub struct StagedOutput {
    staged: StagedGroups,
    /// The table of the raw rows, until it is placed, see `place_raw`.
    raw: Option<AggregateHashTable>,
    /// The partitions of the table of the raw rows to output, by their first bucket.
    raw_parts: VecDeque<(usize, Payload)>,
    /// The bucket to output next.
    next: usize,
    /// The parts of the bucket still to aggregate, the next last.
    pending: Vec<StagedPart>,
    current: Option<Current>,
    serialize: bool,
    /// The groups output so far.
    output_rows: usize,
}

unsafe impl Send for StagedOutput {}

impl StagedOutput {
    /// The next block of groups, and the bucket of `StagedGroups` they come from; `None` once every
    /// group was output. The buckets are output in order.
    pub fn next_block(
        &mut self,
        flush_state: &mut PayloadFlushState,
    ) -> Result<Option<(usize, DataBlock)>> {
        if let Some(table) = self.raw.take() {
            self.place_raw(table, flush_state)?;
        }
        loop {
            match self.current.as_mut() {
                Some(Current::Part(bucket, payload, done)) => {
                    let leaders = &self.staged.builder.leaders;
                    if *done < leaders.len() {
                        let end = (*done + BATCH_SIZE).min(leaders.len());
                        let block = payload.flush_rows(
                            &leaders[*done..end],
                            flush_state,
                            self.serialize,
                        )?;
                        *done = end;
                        self.output_rows += block.num_rows();
                        return Ok(Some((*bucket, block)));
                    }
                }
                Some(Current::Table(bucket, payload)) => {
                    let block = match self.serialize {
                        true => payload.aggregate_flush(flush_state)?,
                        false => payload.merge_result(flush_state)?,
                    };
                    if let Some(block) = block {
                        self.output_rows += block.num_rows();
                        return Ok(Some((*bucket, block)));
                    }
                }
                None => {}
            }
            // Dropping the rows drops their states.
            self.current = None;
            flush_state.clear();
            if let Some((bucket, payload)) = self.raw_parts.pop_front() {
                self.current = Some(Current::Table(bucket, payload));
                continue;
            }
            if let Some(part) = self.pending.pop() {
                if part.payload.len() > 1
                    && part.build_bytes() > BUILD_TARGET_BYTES
                    && part.split_bit < 48
                {
                    self.split(part);
                } else {
                    self.staged
                        .builder
                        .build(&part.payload, flush_state, false)?;
                    self.current = Some(Current::Part(part.bucket, part.payload, 0));
                }
                continue;
            }
            let bucket = self.next;
            if bucket == self.staged.buckets.len() {
                return Ok(None);
            }
            self.next += 1;
            let staged = &mut self.staged;
            // The buffers go to the table of the bucket, or to its rows if it has none.
            staged.flush(bucket, flush_state, false)?;
            let payload = std::mem::replace(
                &mut staged.buckets[bucket],
                new_bucket(&staged.group_types, &staged.aggrs),
            );
            if staged.tables[bucket].is_none() {
                // Only rows of partial aggregate states, and the groups of the raw rows:
                // aggregated in place.
                if payload.len() != 0 {
                    let arena_bytes = payload.arena.allocated_bytes() / payload.len();
                    self.pending.push(StagedPart {
                        bucket,
                        split_bit: 48 - staged.shift,
                        payload,
                        arena_bytes,
                    });
                }
                continue;
            }
            // The bucket has a table: its rows go to it.
            let mut table = staged.tables[bucket].take().unwrap();
            table.combine_payload(&payload, flush_state)?;
            staged.resizes += table.hash_index_resize_count();
            drop(payload);
            flush_state.clear();
            // A table of one partition; its index is dropped here.
            self.current = table
                .into_payloads()
                .pop()
                .map(|payload| Current::Table(bucket, payload));
        }
    }

    /// Place the groups of the raw rows, `table`: the fewer groups go to the more. When the table
    /// holds as many groups as the buckets hold rows, mostly when the partial aggregates forward
    /// their rows, the rows of the buckets and their tables merge into it, and it is output a
    /// partition at a time as it is, with no other copy or index of its groups. Otherwise its
    /// groups move to the rows of their buckets, a partition at a time, which are aggregated in
    /// place with them.
    fn place_raw(
        &mut self,
        mut table: AggregateHashTable,
        flush_state: &mut PayloadFlushState,
    ) -> Result<()> {
        let staged = &mut self.staged;
        let held = staged.staged_rows()
            + staged.buffered.iter().sum::<usize>()
            + staged
                .tables
                .iter()
                .flatten()
                .map(|t| t.payload.len())
                .sum::<usize>();
        if table.payload.len() < held {
            staged.resizes += table.hash_index_resize_count();
            for (_, mut payload) in table.payload.into_bucket_payloads() {
                payload.move_rows_into(
                    &mut staged.buckets,
                    staged.mask,
                    staged.shift,
                    &staged.arena_offsets,
                );
            }
            return Ok(());
        }
        for bucket in 0..staged.buckets.len() {
            // The buffers go to the table of the bucket, or to its rows if it has none.
            staged.flush(bucket, flush_state, false)?;
            let rows = std::mem::replace(
                &mut staged.buckets[bucket],
                new_bucket(&staged.group_types, &staged.aggrs),
            );
            table.combine_payload(&rows, flush_state)?;
            flush_state.clear();
            drop(rows);
            if let Some(bucket_table) = staged.tables[bucket].take() {
                staged.resizes += bucket_table.hash_index_resize_count();
                for payload in bucket_table.into_payloads() {
                    table.combine_payload(&payload, flush_state)?;
                    flush_state.clear();
                }
            }
        }
        staged.resizes += table.hash_index_resize_count();
        // A partition is the buckets of its first bits; its index is dropped here.
        let partitions = table.payload.partition_count();
        let bits = staged.bits - partitions.trailing_zeros() as u64;
        self.raw_parts = table
            .payload
            .into_bucket_payloads()
            .filter(|(_, payload)| payload.len() != 0)
            .map(|(partition, payload)| (partition << bits, payload))
            .collect();
        self.next = staged.buckets.len();
        Ok(())
    }

    /// Split `part` by the next bits of the hash into parts of about the target size.
    fn split(&mut self, mut part: StagedPart) {
        let bits = (part
            .build_bytes()
            .div_ceil(BUILD_TARGET_BYTES)
            .next_power_of_two()
            .trailing_zeros() as u64)
            .min(48 - part.split_bit)
            .min(8);
        let (mask, shift) = radix(part.split_bit, bits);
        // The parts keep the values in the arena of the bucket.
        let mut payloads = (0..1usize << bits)
            .map(|_| part.payload.empty_like())
            .collect::<Vec<_>>();
        part.payload.move_rows_into(&mut payloads, mask, shift, &[]);
        // Rows the bits did not split, as rows of one group are not, are aggregated as they are
        // rather than split again.
        let split_bit = match payloads.iter().filter(|p| p.len() != 0).count() {
            1 => 48,
            _ => part.split_bit + bits,
        };
        for payload in payloads.into_iter().rev().filter(|p| p.len() != 0) {
            self.pending.push(StagedPart {
                bucket: part.bucket,
                split_bit,
                payload,
                arena_bytes: part.arena_bytes,
            });
        }
    }

    /// The bits of the group hash the buckets of `StagedGroups` are by.
    pub fn bucket_bits(&self) -> u64 {
        self.staged.bits
    }

    /// The groups output so far.
    pub fn output_rows(&self) -> usize {
        self.output_rows
    }

    /// The resizes of the indexes of the hash tables whose groups were output so far, and of the
    /// table the groups were staged from.
    pub fn hash_index_resizes(&self) -> usize {
        self.staged.resizes
    }
}

/// Aggregates the rows of a payload in place, see the module: the first row of each group is
/// its group, `leaders`, and the states of the others are merged into it.
#[derive(Default)]
struct InPlaceBuilder {
    /// Open addressing by the low bits of the hash, see `Slot`.
    slots: Vec<u64>,
    /// The slots of `build_by_bytes` for buckets of fewer groups than they number, half as big.
    narrow_slots: Vec<u32>,
    leaders: Vec<RowPtr>,
    places: Vec<StateAddr>,
    rhses: Vec<StateAddr>,
    /// The states merged into the states of their group, kept with `keep_merged`.
    merged: Vec<StateAddr>,
    keep_merged: bool,
    /// The offsets in a row of the group values whose bytes are in an arena.
    bytes_offsets: Vec<usize>,
}

/// A slot of the index of `InPlaceBuilder`: high bits of the hash of the group, then its number
/// in `leaders` plus one; 0 is empty.
trait Slot: Copy + Default + Eq {
    /// The most groups the slots number.
    const MAX_GROUPS: usize;

    fn new(hash: u64, group: usize) -> Self;

    /// Whether a group of hash `hash` may be in the slot.
    fn tag_matches(self, hash: u64) -> bool;

    fn group(self) -> usize;
}

impl Slot for u64 {
    const MAX_GROUPS: usize = u32::MAX as usize - 1;

    #[inline(always)]
    fn new(hash: u64, group: usize) -> Self {
        ((hash >> 32) << 32) | (group as u64 + 1)
    }

    #[inline(always)]
    fn tag_matches(self, hash: u64) -> bool {
        self >> 32 == hash >> 32
    }

    #[inline(always)]
    fn group(self) -> usize {
        (self as u32 - 1) as usize
    }
}

impl Slot for u32 {
    const MAX_GROUPS: usize = (1 << 24) - 2;

    #[inline(always)]
    fn new(hash: u64, group: usize) -> Self {
        (((hash >> 56) as u32) << 24) | (group as u32 + 1)
    }

    #[inline(always)]
    fn tag_matches(self, hash: u64) -> bool {
        self >> 24 == (hash >> 56) as u32
    }

    #[inline(always)]
    fn group(self) -> usize {
        ((self & 0xff_ffff) - 1) as usize
    }
}

/// The slots of an index of the groups of `rows` rows, by group hash: the new group of a row
/// takes the first empty slot from the one of its hash.
struct SlotIndex<'a, S> {
    slots: &'a mut Vec<S>,
    mask: usize,
    /// Whether to fetch the slots of the rows ahead: the index is bigger than the caches.
    prefetch: bool,
}

impl<'a, S: Slot> SlotIndex<'a, S> {
    fn new(slots: &'a mut Vec<S>, rows: usize) -> Self {
        let capacity = (rows + rows / 2).next_power_of_two().max(16);
        slots.clear();
        slots.resize(capacity, S::default());
        SlotIndex {
            slots,
            mask: capacity - 1,
            prefetch: capacity * size_of::<S>() > PREFETCH_SLOT_BYTES,
        }
    }

    #[inline(always)]
    fn prefetch(&self, hash: u64) {
        if self.prefetch {
            prefetch_read_data::<_, 3>(self.slots.as_ptr().wrapping_add(hash as usize & self.mask));
        }
    }

    /// The number in `leaders` of the group of the key of `key_len` bytes at `row`, of hash
    /// `hash`: a group whose row starts with the same bytes, or else a new group, `row` pushed to
    /// `leaders`; and whether it is new.
    #[inline(always)]
    fn find_or_insert(
        &mut self,
        leaders: &mut Vec<RowPtr>,
        row: *const u8,
        hash: u64,
        key_len: usize,
    ) -> (usize, bool) {
        let mut slot = hash as usize & self.mask;
        loop {
            // SAFETY: `slot` is masked by `mask`, and there are `mask + 1` slots.
            let s = unsafe { *self.slots.get_unchecked(slot) };
            if s == S::default() {
                let group = leaders.len();
                unsafe { *self.slots.get_unchecked_mut(slot) = S::new(hash, group) };
                leaders.push(RowPtr::new(row));
                return (group, true);
            }
            if s.tag_matches(hash) {
                let group = s.group();
                // SAFETY: a slot numbers a group of `leaders`, whose row starts with its key, as
                // `row` does.
                let leader = unsafe { *leaders.get_unchecked(group) };
                if unsafe { key_bytes_eq(leader.as_ptr(), row, key_len) } {
                    return (group, false);
                }
            }
            slot = (slot + 1) & self.mask;
        }
    }
}

/// Whether two values of `data_type` in a row are the same group exactly when their bytes are
/// equal: integers, decimals, dates, timestamps and booleans. Not floats (-0.0, NaN), nor a
/// nullable value, whose bytes under a NULL are not defined, nor values in an arena.
fn compares_by_bytes(data_type: &DataType) -> bool {
    match data_type {
        DataType::Number(number) => !number.is_float(),
        DataType::Decimal(_) | DataType::Date | DataType::Timestamp | DataType::Boolean => true,
        _ => false,
    }
}

/// Whether the first `len` bytes at `a` and `b` are equal.
#[inline(always)]
unsafe fn key_bytes_eq(a: *const u8, b: *const u8, len: usize) -> bool {
    unsafe {
        match len {
            4 => (a as *const u32).read_unaligned() == (b as *const u32).read_unaligned(),
            8 => (a as *const u64).read_unaligned() == (b as *const u64).read_unaligned(),
            12 => {
                (a as *const u64).read_unaligned() == (b as *const u64).read_unaligned()
                    && (a.add(8) as *const u32).read_unaligned()
                        == (b.add(8) as *const u32).read_unaligned()
            }
            16 => (a as *const u128).read_unaligned() == (b as *const u128).read_unaligned(),
            _ => std::slice::from_raw_parts(a, len) == std::slice::from_raw_parts(b, len),
        }
    }
}

impl InPlaceBuilder {
    /// Forget the groups of the last build.
    fn clear(&mut self) {
        self.leaders.clear();
        self.places.clear();
        self.rhses.clear();
        self.merged.clear();
    }

    /// Aggregate the rows of `payload` in place: the first row of each group is its group, see
    /// `leaders`. With `keep_merged`, the states of the other rows are kept in `merged`.
    fn build(
        &mut self,
        payload: &Payload,
        flush_state: &mut PayloadFlushState,
        keep_merged: bool,
    ) -> Result<()> {
        let rows = payload.len();
        // A slot numbers a group in 32 bits.
        assert!(
            rows <= <u64 as Slot>::MAX_GROUPS,
            "{rows} rows in one bucket build"
        );
        self.clear();
        self.leaders.reserve(rows);
        self.keep_merged = keep_merged;
        let by_bytes = payload.group_types.iter().all(compares_by_bytes);
        match rows <= u32::MAX_GROUPS {
            true => {
                let mut slots = std::mem::take(&mut self.narrow_slots);
                let result = match by_bytes {
                    true => self.build_by_bytes(&mut slots, payload),
                    false => self.build_by_rows(&mut slots, payload, flush_state),
                };
                self.narrow_slots = slots;
                result
            }
            false => {
                let mut slots = std::mem::take(&mut self.slots);
                let result = match by_bytes {
                    true => self.build_by_bytes(&mut slots, payload),
                    false => self.build_by_rows(&mut slots, payload, flush_state),
                };
                self.slots = slots;
                result
            }
        }
    }

    /// `build` for any group types: the rows of a batch are probed together, and the group
    /// values of those whose slot matches compared with those of the group at once.
    fn build_by_rows<S: Slot>(
        &mut self,
        slots: &mut Vec<S>,
        payload: &Payload,
        flush_state: &mut PayloadFlushState,
    ) -> Result<()> {
        let n = payload.len();
        self.bytes_offsets = arena_offsets(payload);
        let capacity = (n + n / 2).next_power_of_two().max(16);
        let mask = capacity - 1;
        slots.clear();
        slots.resize(capacity, S::default());
        let layout = &payload.row_layout;
        let has_states = layout.states_layout.is_some();
        // The slots of a bucket bigger than the caches: fetch those of the rows ahead.
        let prefetch = capacity * size_of::<S>() > PREFETCH_SLOT_BYTES;

        flush_state.clear();
        while payload.scan_rows(flush_state) {
            let rows = flush_state.row_count;
            let state = &mut *flush_state.probe_state;
            for row in 0..rows {
                state.no_match_vector[row] = RowID::from(row);
                state.slots[row] = state.group_hashes[row] as usize & mask;
            }
            let mut remaining = rows;
            let mut first = true;
            while remaining > 0 {
                let mut compare = 0;
                for i in 0..remaining {
                    if prefetch && first && i + PREFETCH_ROWS < remaining {
                        let ahead = state.slots[i + PREFETCH_ROWS];
                        prefetch_read_data::<_, 3>(slots.as_ptr().wrapping_add(ahead));
                    }
                    let row = state.no_match_vector[i];
                    let hash = state.group_hashes[row];
                    let mut slot = state.slots[row];
                    loop {
                        // SAFETY: `slot` is masked by `mask`, and there are `mask + 1` slots.
                        let s = unsafe { *slots.get_unchecked(slot) };
                        if s == S::default() {
                            slots[slot] = S::new(hash, self.leaders.len());
                            self.leaders.push(flush_state.addresses[row]);
                            break;
                        }
                        if s.tag_matches(hash) {
                            state.addresses[row] = self.leaders[s.group()];
                            state.slots[row] = slot;
                            state.group_compare_vector[compare] = row;
                            compare += 1;
                            break;
                        }
                        slot = (slot + 1) & mask;
                    }
                }
                first = false;
                if compare == 0 {
                    break;
                }
                // The bytes of strings are elsewhere, mostly out of the caches: fetch those of
                // every pair to compare first, so that the misses overlap.
                for &offset in &self.bytes_offsets {
                    for &row in &state.group_compare_vector[..compare] {
                        unsafe {
                            prefetch_read_data::<_, 3>(
                                state.addresses[row].read::<u64>(offset + 4) as *const u8,
                            );
                            prefetch_read_data::<_, 3>(
                                flush_state.addresses[row].read::<u64>(offset + 4) as *const u8,
                            );
                        }
                    }
                }
                let no_match = CompareState {
                    address: &state.addresses,
                    compare: &mut state.group_compare_vector,
                    no_matched: &mut state.no_match_vector,
                }
                .row_match_rows(
                    &flush_state.addresses,
                    &payload.group_types,
                    layout,
                    (compare, 0),
                );
                // The rows that matched their group are first in `group_compare_vector`.
                if has_states {
                    for &row in &state.group_compare_vector[..compare - no_match] {
                        self.places.push(state.addresses[row].state_addr(layout));
                        self.rhses.push(flush_state.state_places[row]);
                    }
                }
                for &row in &state.no_match_vector[..no_match] {
                    state.slots[row] = (state.slots[row] + 1) & mask;
                }
                remaining = no_match;
            }
            if self.places.len() >= BATCH_SIZE {
                self.merge(payload)?;
            }
        }
        self.merge(payload)?;
        flush_state.clear();
        Ok(())
    }

    /// `build` for group keys that compare by their bytes, see `compares_by_bytes`: the key is
    /// the bytes of a row before its hash, compared as the row is probed.
    fn build_by_bytes<S: Slot>(&mut self, slots: &mut Vec<S>, payload: &Payload) -> Result<()> {
        let layout = &payload.row_layout;
        let has_states = layout.states_layout.is_some();
        let key_len = layout.hash_offset;
        let row_size = payload.tuple_size;
        let mut index = SlotIndex::new(slots, payload.len());
        for page in &payload.pages {
            let base = page.base();
            let row_at = |r: usize| unsafe { base.add(r * row_size) };
            let hash_at = |r: usize| RowPtr::new(row_at(r)).hash(layout);
            for r in 0..page.rows {
                if r + PREFETCH_ROWS < page.rows {
                    index.prefetch(hash_at(r + PREFETCH_ROWS));
                }
                let row = row_at(r);
                let (group, new) =
                    index.find_or_insert(&mut self.leaders, row, hash_at(r), key_len);
                if !new && has_states {
                    self.places.push(self.leaders[group].state_addr(layout));
                    self.rhses.push(RowPtr::new(row).state_addr(layout));
                    if self.places.len() == BATCH_SIZE {
                        self.merge(payload)?;
                    }
                }
            }
        }
        self.merge(payload)
    }

    fn merge(&mut self, payload: &Payload) -> Result<()> {
        if let Some(states) = payload.row_layout.states_layout.as_ref() {
            for (aggr, loc) in payload.aggrs.iter().zip(states.states_loc.iter()) {
                aggr.merge_states_keys(AggregateStateSet::new(&self.places, loc), &self.rhses)?;
            }
        }
        if self.keep_merged {
            self.merged.extend_from_slice(&self.rhses);
        }
        self.places.clear();
        self.rhses.clear();
        Ok(())
    }
}
