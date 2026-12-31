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

use databend_common_column::buffer::Buffer;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::FixedKey;
use databend_common_expression::HashMethod;
use databend_common_expression::HashMethodFixedKeys;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::types::number::NumberColumn;
use databend_common_hashtable::FastHash;
use databend_common_hashtable::HashtableKeyable;
use ethnum::U256;

use crate::pipelines::processors::transforms::hash_join::hashtable::FixedKeyHashJoinHashTable;
use crate::pipelines::processors::transforms::hash_join::hashtable::ProbeData;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::AllUnmatchedProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::EmptyProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::hash_join_table::HashJoinHashMap;
use crate::pipelines::processors::transforms::hash_join_table::HashJoinHashtableLike;
use crate::pipelines::processors::transforms::hash_join_table::PREFETCH_DISTANCE;
use crate::pipelines::processors::transforms::hash_join_table::RawEntry;
use crate::pipelines::processors::transforms::hash_join_table::RowPtr;
use crate::pipelines::processors::transforms::hash_join_table::StagedChunk;
use crate::pipelines::processors::transforms::hash_join_table::prefetch_entry;
use crate::pipelines::processors::transforms::hash_join_table::prefetch_entry_non_null;
use crate::pipelines::processors::transforms::hash_join_table::should_prefetch;

/// Statically dispatched key source for fixed-width join keys, eliminating `Box<dyn KeyAccessor>`
/// virtual calls on every probe row and avoiding `Vec<u128>`/`Vec<u64>` materialization for
/// common 2-column integer composite keys.
trait FixedKeySource<Key: Copy>: Send + Sync {
    fn len(&self) -> usize;

    /// # Safety
    /// `index` must be `< self.len()`.
    unsafe fn key_unchecked(&self, index: usize) -> Key;

    /// Compute hashes for all keys in `0..self.len()` into `hashes`.
    fn fill_hashes(&self, hashes: &mut Vec<u64>)
    where Key: FastHash;
}

impl<Key: Copy + Send + Sync> FixedKeySource<Key> for Buffer<Key> {
    #[inline(always)]
    fn len(&self) -> usize {
        Buffer::len(self)
    }

    #[inline(always)]
    unsafe fn key_unchecked(&self, index: usize) -> Key {
        unsafe { *self.get_unchecked(index) }
    }

    fn fill_hashes(&self, hashes: &mut Vec<u64>)
    where Key: FastHash {
        hashes.extend(self.iter().map(|key| key.fast_hash()));
    }
}

/// 2-column 4-byte integer/date composite key packed identically to `HashMethodFixedKeys<u64>`:
/// `col0` in low 32 bits, `col1` in high 32 bits (little-endian).
pub(crate) struct PairU32U32 {
    c0: Buffer<u32>,
    c1: Buffer<u32>,
}

impl FixedKeySource<u64> for PairU32U32 {
    #[inline(always)]
    fn len(&self) -> usize {
        self.c0.len()
    }

    #[inline(always)]
    unsafe fn key_unchecked(&self, index: usize) -> u64 {
        unsafe {
            (*self.c0.get_unchecked(index) as u64) | ((*self.c1.get_unchecked(index) as u64) << 32)
        }
    }

    fn fill_hashes(&self, hashes: &mut Vec<u64>) {
        let len = self.c0.len();
        let c0 = self.c0.as_slice();
        let c1 = self.c1.as_slice();
        hashes.reserve(len);
        let base = hashes.len();
        let out = hashes.as_mut_ptr();
        for i in 0..len {
            // SAFETY: `i < len == c0.len() == c1.len()`, and `hashes` reserved `len` slots.
            unsafe {
                let k = (*c0.get_unchecked(i) as u64) | ((*c1.get_unchecked(i) as u64) << 32);
                out.add(base + i).write(k.fast_hash());
            }
        }
        // SAFETY: `len` hashes were initialized above.
        unsafe { hashes.set_len(base + len) };
    }
}

/// 2-column 8-byte integer/timestamp composite key packed identically to `HashMethodFixedKeys<u128>`:
/// `col0` in low 64 bits, `col1` in high 64 bits (little-endian).
pub(crate) struct PairU64U64 {
    c0: Buffer<u64>,
    c1: Buffer<u64>,
}

impl FixedKeySource<u128> for PairU64U64 {
    #[inline(always)]
    fn len(&self) -> usize {
        self.c0.len()
    }

    #[inline(always)]
    unsafe fn key_unchecked(&self, index: usize) -> u128 {
        unsafe {
            (*self.c0.get_unchecked(index) as u128)
                | ((*self.c1.get_unchecked(index) as u128) << 64)
        }
    }

    fn fill_hashes(&self, hashes: &mut Vec<u64>) {
        let len = self.c0.len();
        let c0 = self.c0.as_slice();
        let c1 = self.c1.as_slice();
        hashes.reserve(len);
        let base = hashes.len();
        let out = hashes.as_mut_ptr();
        for i in 0..len {
            // SAFETY: `i < len == c0.len() == c1.len()`, and `hashes` reserved `len` slots.
            unsafe {
                let k = (*c0.get_unchecked(i) as u128) | ((*c1.get_unchecked(i) as u128) << 64);
                out.add(base + i).write(k.fast_hash());
            }
        }
        // SAFETY: `len` hashes were initialized above.
        unsafe { hashes.set_len(base + len) };
    }
}

/// 2-column mixed (4-byte, 8-byte) composite key packed identically to `HashMethodFixedKeys<u128>`:
/// `HashMethodFixedKeys` stably sorts columns by `numeric_byte_size()`, so the 4-byte column
/// occupies bytes `0..4` and the 8-byte column occupies bytes `4..12` (bytes `12..16` are zero).
pub(crate) struct PairU32U64 {
    c4: Buffer<u32>,
    c8: Buffer<u64>,
}

impl FixedKeySource<u128> for PairU32U64 {
    #[inline(always)]
    fn len(&self) -> usize {
        self.c4.len()
    }

    #[inline(always)]
    unsafe fn key_unchecked(&self, index: usize) -> u128 {
        unsafe {
            (*self.c4.get_unchecked(index) as u128)
                | ((*self.c8.get_unchecked(index) as u128) << 32)
        }
    }

    fn fill_hashes(&self, hashes: &mut Vec<u64>) {
        let len = self.c4.len();
        let c4 = self.c4.as_slice();
        let c8 = self.c8.as_slice();
        hashes.reserve(len);
        let base = hashes.len();
        let out = hashes.as_mut_ptr();
        for i in 0..len {
            // SAFETY: `i < len == c4.len() == c8.len()`, and `hashes` reserved `len` slots.
            unsafe {
                let k = (*c4.get_unchecked(i) as u128) | ((*c8.get_unchecked(i) as u128) << 32);
                out.add(base + i).write(k.fast_hash());
            }
        }
        // SAFETY: `len` hashes were initialized above.
        unsafe { hashes.set_len(base + len) };
    }
}

#[cfg(target_endian = "little")]
fn try_as_u32_buffer(col: &Column) -> Option<Buffer<u32>> {
    match col {
        Column::Number(NumberColumn::UInt32(buf)) => Some(buf.clone()),
        Column::Number(NumberColumn::Int32(buf)) | Column::Date(buf) => {
            // SAFETY: `i32` and `u32` have identical layout (4 bytes, align 4).
            Some(unsafe { std::mem::transmute::<Buffer<i32>, Buffer<u32>>(buf.clone()) })
        }
        _ => None,
    }
}

#[cfg(target_endian = "little")]
fn try_as_u64_buffer(col: &Column) -> Option<Buffer<u64>> {
    match col {
        Column::Number(NumberColumn::UInt64(buf)) => Some(buf.clone()),
        Column::Number(NumberColumn::Int64(buf)) | Column::Timestamp(buf) => {
            // SAFETY: `i64` and `u64` have identical layout (8 bytes, align 8).
            Some(unsafe { std::mem::transmute::<Buffer<i64>, Buffer<u64>>(buf.clone()) })
        }
        _ => None,
    }
}

pub(crate) enum ResolvedFixedKeys<T: FixedKey + HashtableKeyable> {
    Buffer(Buffer<T>),
    PairU32U32(PairU32U32),
    PairU64U64(PairU64U64),
    PairU32U64(PairU32U64),
}

/// Compile-time specialized extraction of zero-copy 2-column integer composite keys.
/// Types without a fast composite representation fall back with zero runtime overhead.
pub(crate) trait FastFixedKey: HashtableKeyable + FixedKey {
    fn resolve_keys(
        hash_method: &HashMethodFixedKeys<Self>,
        columns: &[BlockEntry],
        num_rows: usize,
    ) -> Result<ResolvedFixedKeys<Self>> {
        let keys_state = hash_method.build_keys_state(ProjectedBlock::from(columns), num_rows)?;
        let Some(buffer) = Self::downcast_owned(keys_state) else {
            unreachable!()
        };
        Ok(ResolvedFixedKeys::Buffer(buffer))
    }

    fn insert_pair_direct<const UNIQUE: bool>(
        _table: &HashJoinHashMap<Self, UNIQUE>,
        _resolved: &ResolvedFixedKeys<Self>,
        _chunk: usize,
        _arena: &mut Vec<u8>,
    ) -> bool {
        false
    }

    fn stage_pair_chunk<const UNIQUE: bool>(
        _table: &HashJoinHashMap<Self, UNIQUE>,
        _resolved: &ResolvedFixedKeys<Self>,
        _chunk: usize,
        _arena: &mut Vec<u8>,
        _hashes_buf: &mut Vec<u64>,
    ) -> Option<StagedChunk> {
        None
    }

    fn fill_pair_hashes(_resolved: &ResolvedFixedKeys<Self>, _hashes: &mut Vec<u64>) -> bool {
        false
    }

    fn create_pair_stream<'a, const MATCHED: bool, const MATCH_FIRST: bool>(
        _resolved: ResolvedFixedKeys<Self>,
        _pointers: &'a [u64],
        _prefetch: bool,
        _selections: Option<(&'a [u32], &'a [u32])>,
    ) -> Box<dyn ProbeStream + 'a> {
        unreachable!("composite pair stream invoked for non-composite fixed key")
    }
}

impl FastFixedKey for u8 {}
impl FastFixedKey for u16 {}
impl FastFixedKey for u32 {}
impl FastFixedKey for U256 {}

impl FastFixedKey for u64 {
    fn resolve_keys(
        hash_method: &HashMethodFixedKeys<Self>,
        columns: &[BlockEntry],
        num_rows: usize,
    ) -> Result<ResolvedFixedKeys<Self>> {
        #[cfg(target_endian = "little")]
        if let [BlockEntry::Column(c0), BlockEntry::Column(c1)] = columns
            && let (Some(b0), Some(b1)) = (try_as_u32_buffer(c0), try_as_u32_buffer(c1))
        {
            debug_assert_eq!(b0.len(), num_rows);
            debug_assert_eq!(b1.len(), num_rows);
            return Ok(ResolvedFixedKeys::PairU32U32(PairU32U32 { c0: b0, c1: b1 }));
        }
        let keys_state = hash_method.build_keys_state(ProjectedBlock::from(columns), num_rows)?;
        let Some(buffer) = Self::downcast_owned(keys_state) else {
            unreachable!()
        };
        Ok(ResolvedFixedKeys::Buffer(buffer))
    }

    fn insert_pair_direct<const UNIQUE: bool>(
        table: &HashJoinHashMap<Self, UNIQUE>,
        resolved: &ResolvedFixedKeys<Self>,
        chunk: usize,
        arena: &mut Vec<u8>,
    ) -> bool {
        if let ResolvedFixedKeys::PairU32U32(pair) = resolved {
            insert_source_direct(table, pair, chunk, arena);
            return true;
        }
        false
    }

    fn stage_pair_chunk<const UNIQUE: bool>(
        table: &HashJoinHashMap<Self, UNIQUE>,
        resolved: &ResolvedFixedKeys<Self>,
        chunk: usize,
        arena: &mut Vec<u8>,
        hashes_buf: &mut Vec<u64>,
    ) -> Option<StagedChunk> {
        if let ResolvedFixedKeys::PairU32U32(pair) = resolved {
            return stage_source_chunk(table, pair, chunk, arena, hashes_buf);
        }
        None
    }

    fn fill_pair_hashes(resolved: &ResolvedFixedKeys<Self>, hashes: &mut Vec<u64>) -> bool {
        if let ResolvedFixedKeys::PairU32U32(pair) = resolved {
            pair.fill_hashes(hashes);
            return true;
        }
        false
    }

    fn create_pair_stream<'a, const MATCHED: bool, const MATCH_FIRST: bool>(
        resolved: ResolvedFixedKeys<Self>,
        pointers: &'a [u64],
        prefetch: bool,
        selections: Option<(&'a [u32], &'a [u32])>,
    ) -> Box<dyn ProbeStream + 'a> {
        let ResolvedFixedKeys::PairU32U32(pair) = resolved else {
            unreachable!()
        };
        create_probe_stream::<u64, _, MATCHED, MATCH_FIRST>(pointers, pair, prefetch, selections)
    }
}

impl FastFixedKey for u128 {
    fn resolve_keys(
        hash_method: &HashMethodFixedKeys<Self>,
        columns: &[BlockEntry],
        num_rows: usize,
    ) -> Result<ResolvedFixedKeys<Self>> {
        #[cfg(target_endian = "little")]
        if let [BlockEntry::Column(c0), BlockEntry::Column(c1)] = columns {
            if let (Some(b0), Some(b1)) = (try_as_u64_buffer(c0), try_as_u64_buffer(c1)) {
                debug_assert_eq!(b0.len(), num_rows);
                debug_assert_eq!(b1.len(), num_rows);
                return Ok(ResolvedFixedKeys::PairU64U64(PairU64U64 { c0: b0, c1: b1 }));
            }
            if let (Some(b4), Some(b8)) = (try_as_u32_buffer(c0), try_as_u64_buffer(c1)) {
                debug_assert_eq!(b4.len(), num_rows);
                debug_assert_eq!(b8.len(), num_rows);
                return Ok(ResolvedFixedKeys::PairU32U64(PairU32U64 { c4: b4, c8: b8 }));
            }
            if let (Some(b8), Some(b4)) = (try_as_u64_buffer(c0), try_as_u32_buffer(c1)) {
                debug_assert_eq!(b4.len(), num_rows);
                debug_assert_eq!(b8.len(), num_rows);
                return Ok(ResolvedFixedKeys::PairU32U64(PairU32U64 { c4: b4, c8: b8 }));
            }
        }
        let keys_state = hash_method.build_keys_state(ProjectedBlock::from(columns), num_rows)?;
        let Some(buffer) = Self::downcast_owned(keys_state) else {
            unreachable!()
        };
        Ok(ResolvedFixedKeys::Buffer(buffer))
    }

    fn insert_pair_direct<const UNIQUE: bool>(
        table: &HashJoinHashMap<Self, UNIQUE>,
        resolved: &ResolvedFixedKeys<Self>,
        chunk: usize,
        arena: &mut Vec<u8>,
    ) -> bool {
        match resolved {
            ResolvedFixedKeys::PairU64U64(pair) => {
                insert_source_direct(table, pair, chunk, arena);
                true
            }
            ResolvedFixedKeys::PairU32U64(pair) => {
                insert_source_direct(table, pair, chunk, arena);
                true
            }
            _ => false,
        }
    }

    fn stage_pair_chunk<const UNIQUE: bool>(
        table: &HashJoinHashMap<Self, UNIQUE>,
        resolved: &ResolvedFixedKeys<Self>,
        chunk: usize,
        arena: &mut Vec<u8>,
        hashes_buf: &mut Vec<u64>,
    ) -> Option<StagedChunk> {
        match resolved {
            ResolvedFixedKeys::PairU64U64(pair) => {
                stage_source_chunk(table, pair, chunk, arena, hashes_buf)
            }
            ResolvedFixedKeys::PairU32U64(pair) => {
                stage_source_chunk(table, pair, chunk, arena, hashes_buf)
            }
            _ => None,
        }
    }

    fn fill_pair_hashes(resolved: &ResolvedFixedKeys<Self>, hashes: &mut Vec<u64>) -> bool {
        match resolved {
            ResolvedFixedKeys::PairU64U64(pair) => {
                pair.fill_hashes(hashes);
                true
            }
            ResolvedFixedKeys::PairU32U64(pair) => {
                pair.fill_hashes(hashes);
                true
            }
            _ => false,
        }
    }

    fn create_pair_stream<'a, const MATCHED: bool, const MATCH_FIRST: bool>(
        resolved: ResolvedFixedKeys<Self>,
        pointers: &'a [u64],
        prefetch: bool,
        selections: Option<(&'a [u32], &'a [u32])>,
    ) -> Box<dyn ProbeStream + 'a> {
        match resolved {
            ResolvedFixedKeys::PairU64U64(pair) => {
                create_probe_stream::<u128, _, MATCHED, MATCH_FIRST>(
                    pointers, pair, prefetch, selections,
                )
            }
            ResolvedFixedKeys::PairU32U64(pair) => {
                create_probe_stream::<u128, _, MATCHED, MATCH_FIRST>(
                    pointers, pair, prefetch, selections,
                )
            }
            _ => unreachable!(),
        }
    }
}

fn insert_source_direct<T, S, const UNIQUE: bool>(
    table: &HashJoinHashMap<T, UNIQUE>,
    source: &S,
    chunk: usize,
    arena: &mut Vec<u8>,
) where
    T: HashtableKeyable + FixedKey,
    S: FixedKeySource<T>,
{
    let num_rows = source.len();
    if num_rows == 0 {
        return;
    }
    let entry_size = std::mem::size_of::<RawEntry<T>>();
    arena.reserve(num_rows * entry_size);

    let mut raw_entry_ptr = arena.as_mut_ptr().cast::<RawEntry<T>>();
    let mut hashes = table.bucket_prefetcher((0..num_rows).map(|i| {
        // SAFETY: `i < num_rows == source.len()`.
        unsafe { source.key_unchecked(i) }.hash()
    }));

    for row_index in 0..num_rows {
        let row_ptr = RowPtr {
            chunk_index: chunk as u32,
            row_index: row_index as u32,
        };
        // SAFETY: `arena` has capacity `>= num_rows * size_of::<RawEntry<T>>()`, and
        // `row_index < num_rows == source.len()`.
        unsafe {
            let key = source.key_unchecked(row_index);
            raw_entry_ptr.write(RawEntry {
                row_ptr,
                key,
                next: 0,
            });
            table.insert_hashed(hashes.next_hash(), raw_entry_ptr);
            raw_entry_ptr = raw_entry_ptr.add(1);
        }
    }
}

fn stage_source_chunk<T, S, const UNIQUE: bool>(
    table: &HashJoinHashMap<T, UNIQUE>,
    source: &S,
    chunk: usize,
    arena: &mut Vec<u8>,
    hashes_buf: &mut Vec<u64>,
) -> Option<StagedChunk>
where
    T: HashtableKeyable + FixedKey,
    S: FixedKeySource<T>,
{
    let num_rows = source.len();
    if num_rows == 0 {
        return None;
    }
    let entry_size = std::mem::size_of::<RawEntry<T>>();
    arena.reserve(num_rows * entry_size);

    let base_ptr = arena.as_mut_ptr().cast::<RawEntry<T>>();
    hashes_buf.clear();
    hashes_buf.reserve(num_rows);
    let hashes_out = hashes_buf.as_mut_ptr();

    for row_index in 0..num_rows {
        let row_ptr = RowPtr {
            chunk_index: chunk as u32,
            row_index: row_index as u32,
        };
        // SAFETY: `arena` and `hashes_buf` have capacity for `num_rows` elements, and
        // `row_index < num_rows == source.len()`.
        unsafe {
            let key = source.key_unchecked(row_index);
            base_ptr.add(row_index).write(RawEntry {
                row_ptr,
                key,
                next: 0,
            });
            hashes_out.add(row_index).write(key.hash());
        }
    }
    // SAFETY: all `num_rows` hashes were initialized above.
    unsafe { hashes_buf.set_len(num_rows) };

    // SAFETY: `base_ptr` holds `num_rows` initialized `RawEntry<T>`s with `next == 0`.
    Some(unsafe { table.scatter_chunk(base_ptr, hashes_buf) })
}

fn create_probe_stream<'a, Key, S, const MATCHED: bool, const MATCH_FIRST: bool>(
    pointers: &'a [u64],
    keys: S,
    prefetch: bool,
    selections: Option<(&'a [u32], &'a [u32])>,
) -> Box<dyn ProbeStream + 'a>
where
    Key: FixedKey + HashtableKeyable,
    S: FixedKeySource<Key> + 'a,
{
    match selections {
        Some((matched, unmatched)) => {
            EarlyFilteringProbeStream::<'a, Key, S, MATCHED, MATCH_FIRST>::create(
                pointers, keys, prefetch, matched, unmatched,
            )
        }
        None => FixedKeyProbeStream::<'a, Key, S, MATCHED, MATCH_FIRST>::create(
            pointers, keys, prefetch,
        ),
    }
}

impl<T: HashtableKeyable + FixedKey, const UNIQUE: bool> FixedKeyHashJoinHashTable<T, UNIQUE> {
    pub fn new(
        hash_table: HashJoinHashMap<T, UNIQUE>,
        hash_method: HashMethodFixedKeys<T>,
    ) -> Self {
        FixedKeyHashJoinHashTable::<T, UNIQUE> {
            hash_table,
            hash_method,
        }
    }

    pub(crate) fn insert(&self, keys: DataBlock, chunk: usize, arena: &mut Vec<u8>) -> Result<()>
    where T: FastFixedKey {
        let num_rows = keys.num_rows();
        if num_rows == 0 {
            return Ok(());
        }
        let resolved = T::resolve_keys(&self.hash_method, keys.columns(), num_rows)?;
        match &resolved {
            ResolvedFixedKeys::Buffer(buffer) => {
                insert_source_direct(&self.hash_table, buffer, chunk, arena);
            }
            _ => {
                let handled = T::insert_pair_direct(&self.hash_table, &resolved, chunk, arena);
                debug_assert!(handled);
            }
        }
        Ok(())
    }

    pub(crate) fn insert_or_stage(
        &self,
        keys: DataBlock,
        chunk: usize,
        arena: &mut Vec<u8>,
        hashes_buf: &mut Vec<u64>,
    ) -> Result<Option<StagedChunk>>
    where
        T: FastFixedKey,
    {
        if !self.hash_table.is_partitioned() {
            self.insert(keys, chunk, arena)?;
            return Ok(None);
        }

        let num_rows = keys.num_rows();
        if num_rows == 0 {
            return Ok(None);
        }
        let resolved = T::resolve_keys(&self.hash_method, keys.columns(), num_rows)?;
        let staged = match &resolved {
            ResolvedFixedKeys::Buffer(buffer) => {
                stage_source_chunk(&self.hash_table, buffer, chunk, arena, hashes_buf)
            }
            _ => T::stage_pair_chunk(&self.hash_table, &resolved, chunk, arena, hashes_buf),
        };
        Ok(staged)
    }

    pub(crate) fn publish_staged_chunk(&self, chunk: Option<StagedChunk>) {
        self.hash_table.publish_staged_chunk(chunk);
    }

    pub(crate) fn abort_partitioned_build(&self) {
        self.hash_table.abort_partitioned_build();
    }

    pub(crate) fn build_next_partition(&self) -> bool {
        self.hash_table.build_next_partition()
    }

    pub(crate) fn probe_matched<'a>(
        &'a self,
        data: ProbeData<'a>,
    ) -> Result<Box<dyn ProbeStream + 'a>>
    where
        T: FastFixedKey,
    {
        let num_rows = data.num_rows();
        let resolved = T::resolve_keys(&self.hash_method, data.columns(), num_rows)?;

        let probed_rows = data.non_null_rows();
        let (_, valids, ctx) = data.into_raw();

        ctx.hashes.clear();
        match &resolved {
            ResolvedFixedKeys::Buffer(buffer) => buffer.fill_hashes(&mut ctx.hashes),
            _ => {
                let handled = T::fill_pair_hashes(&resolved, &mut ctx.hashes);
                debug_assert!(handled);
            }
        }

        let enable_early_filtering = match ctx.probed_rows {
            0 => false,
            probed_rows => (ctx.matched_rows as f64) / (probed_rows as f64) < 0.8,
        };

        let matched_rows = match enable_early_filtering {
            true => self.hash_table.early_filtering_matched_probe(
                &mut ctx.hashes,
                valids,
                &mut ctx.selection,
            ),
            false => self.hash_table.probe(&mut ctx.hashes, valids),
        };

        ctx.probed_rows += probed_rows;
        ctx.matched_rows += matched_rows;

        let prefetch = should_prefetch(self.hash_table.pointers.len());
        match matched_rows {
            0 => Ok(Box::new(EmptyProbeStream)),
            _ => {
                let selections =
                    enable_early_filtering.then_some((ctx.selection.as_slice(), &[][..]));
                let pointers = ctx.hashes.as_slice();
                match resolved {
                    ResolvedFixedKeys::Buffer(buffer) => {
                        Ok(create_probe_stream::<T, _, true, UNIQUE>(
                            pointers, buffer, prefetch, selections,
                        ))
                    }
                    other => Ok(T::create_pair_stream::<true, UNIQUE>(
                        other, pointers, prefetch, selections,
                    )),
                }
            }
        }
    }

    pub(crate) fn probe<'a>(&'a self, data: ProbeData<'a>) -> Result<Box<dyn ProbeStream + 'a>>
    where T: FastFixedKey {
        let num_rows = data.num_rows();
        let resolved = T::resolve_keys(&self.hash_method, data.columns(), num_rows)?;

        let probed_rows = data.non_null_rows();
        let (_, valids, ctx) = data.into_raw();

        ctx.hashes.clear();
        match &resolved {
            ResolvedFixedKeys::Buffer(buffer) => buffer.fill_hashes(&mut ctx.hashes),
            _ => {
                let handled = T::fill_pair_hashes(&resolved, &mut ctx.hashes);
                debug_assert!(handled);
            }
        }

        let enable_early_filtering = match ctx.probed_rows {
            0 => false,
            probed_rows => (ctx.matched_rows as f64) / (probed_rows as f64) < 0.8,
        };

        let matched_rows = match enable_early_filtering {
            true => {
                let (matched_rows, _) = self.hash_table.early_filtering_probe(
                    &mut ctx.hashes,
                    valids,
                    &mut ctx.selection,
                    &mut ctx.unmatched_selection,
                );
                matched_rows
            }
            false => self.hash_table.probe(&mut ctx.hashes, valids),
        };

        ctx.probed_rows += probed_rows;
        ctx.matched_rows += matched_rows;

        let prefetch = should_prefetch(self.hash_table.pointers.len());
        match matched_rows {
            0 => Ok(AllUnmatchedProbeStream::create(ctx.hashes.len())),
            _ => {
                let selections = enable_early_filtering
                    .then_some((ctx.selection.as_slice(), ctx.unmatched_selection.as_slice()));
                let pointers = ctx.hashes.as_slice();
                match resolved {
                    ResolvedFixedKeys::Buffer(buffer) => {
                        Ok(create_probe_stream::<T, _, false, UNIQUE>(
                            pointers, buffer, prefetch, selections,
                        ))
                    }
                    other => Ok(T::create_pair_stream::<false, UNIQUE>(
                        other, pointers, prefetch, selections,
                    )),
                }
            }
        }
    }
}

struct FixedKeyProbeStream<
    'a,
    Key: FixedKey + HashtableKeyable,
    S: FixedKeySource<Key>,
    const MATCHED: bool,
    const MATCH_FIRST: bool,
> {
    key_idx: usize,
    pointers: &'a [u64],
    prefetch: bool,
    probe_entry_ptr: u64,
    keys: S,
    matched_num_rows: usize,
    _marker: std::marker::PhantomData<Key>,
}

impl<
    'a,
    Key: FixedKey + HashtableKeyable,
    S: FixedKeySource<Key> + 'a,
    const MATCHED: bool,
    const MATCH_FIRST: bool,
> FixedKeyProbeStream<'a, Key, S, MATCHED, MATCH_FIRST>
{
    fn create(pointers: &'a [u64], keys: S, prefetch: bool) -> Box<dyn ProbeStream + 'a> {
        Box::new(FixedKeyProbeStream::<Key, S, MATCHED, MATCH_FIRST> {
            keys,
            pointers,
            prefetch,
            key_idx: 0,
            probe_entry_ptr: 0,
            matched_num_rows: 0,
            _marker: std::marker::PhantomData,
        })
    }

    fn resume_chain(&mut self, res: &mut ProbedRows, max_rows: usize) -> bool {
        let key = unsafe { self.keys.key_unchecked(self.key_idx) };
        let mut entry_ptr = self.probe_entry_ptr;
        while entry_ptr != 0 {
            let raw_entry = unsafe { &*(entry_ptr as *const RawEntry<Key>) };
            let next_ptr = raw_entry.next;
            if key == raw_entry.key {
                res.matched_probe.push(self.key_idx as u64);
                res.matched_build.push(raw_entry.row_ptr);
                self.matched_num_rows += 1;

                if MATCH_FIRST {
                    self.probe_entry_ptr = 0;
                    self.key_idx += 1;
                    self.matched_num_rows = 0;
                    return res.matched_probe.len() == max_rows;
                }

                if res.matched_probe.len() == max_rows {
                    self.probe_entry_ptr = next_ptr;
                    if self.probe_entry_ptr == 0 {
                        self.key_idx += 1;
                        self.matched_num_rows = 0;
                    }
                    return true;
                }
            }
            entry_ptr = next_ptr;
        }

        if !MATCHED && self.matched_num_rows == 0 {
            res.unmatched.push(self.key_idx as u64);
        }
        self.probe_entry_ptr = 0;
        self.key_idx += 1;
        self.matched_num_rows = 0;
        false
    }

    fn advance_fresh<const PREFETCH: bool>(&mut self, res: &mut ProbedRows, max_rows: usize) {
        let len = self.keys.len();
        debug_assert_eq!(len, self.pointers.len());
        let mut key_idx = self.key_idx;
        let mut matched_len = res.matched_probe.len();
        let mut unmatched_len = res.unmatched.len();

        if key_idx >= len || matched_len == max_rows || (!MATCHED && unmatched_len >= max_rows) {
            return;
        }

        let pointers = self.pointers;
        if PREFETCH {
            let prime_end = (key_idx + PREFETCH_DISTANCE).min(len);
            for i in key_idx..prime_end {
                // SAFETY: `i < len == pointers.len()`.
                prefetch_entry(unsafe { *pointers.get_unchecked(i) });
            }
        }

        let matched_probe_ptr = res.matched_probe.as_mut_ptr();
        let matched_build_ptr = res.matched_build.as_mut_ptr();
        let unmatched_ptr = res.unmatched.as_mut_ptr();

        while key_idx < len && matched_len < max_rows && (MATCHED || unmatched_len < max_rows) {
            if PREFETCH && key_idx + PREFETCH_DISTANCE < len {
                // SAFETY: `key_idx + PREFETCH_DISTANCE < len == pointers.len()`.
                prefetch_entry(unsafe { *pointers.get_unchecked(key_idx + PREFETCH_DISTANCE) });
            }

            // SAFETY: `key_idx < len == pointers.len()`.
            let mut entry_ptr = unsafe { *pointers.get_unchecked(key_idx) };
            if entry_ptr == 0 {
                if !MATCHED {
                    // SAFETY: `unmatched_len < max_rows <= res.unmatched.capacity()`.
                    unsafe { *unmatched_ptr.add(unmatched_len) = key_idx as u64 };
                    unmatched_len += 1;
                }
                key_idx += 1;
                continue;
            }

            // SAFETY: `key_idx < len == self.keys.len()`.
            let key = unsafe { self.keys.key_unchecked(key_idx) };
            let mut row_matched = false;

            while entry_ptr != 0 {
                // SAFETY: non-zero pointers from `pointers` and `raw_entry.next` refer to live
                // `RawEntry<Key>` entries in `BasicHashJoinState::arenas`.
                let raw_entry = unsafe { &*(entry_ptr as *const RawEntry<Key>) };
                let next_ptr = raw_entry.next;

                if key == raw_entry.key {
                    // SAFETY: `matched_len < max_rows <= capacity` for both output vectors.
                    unsafe {
                        *matched_probe_ptr.add(matched_len) = key_idx as u64;
                        *matched_build_ptr.add(matched_len) = raw_entry.row_ptr;
                    }
                    matched_len += 1;
                    row_matched = true;

                    if MATCH_FIRST {
                        break;
                    }

                    if matched_len == max_rows {
                        self.probe_entry_ptr = next_ptr;
                        if next_ptr == 0 {
                            self.key_idx = key_idx + 1;
                            self.matched_num_rows = 0;
                        } else {
                            self.key_idx = key_idx;
                            self.matched_num_rows = 1;
                        }
                        // SAFETY: lengths reflect initialized elements within reserved capacity.
                        unsafe {
                            res.matched_probe.set_len(matched_len);
                            res.matched_build.set_len(matched_len);
                            if !MATCHED {
                                res.unmatched.set_len(unmatched_len);
                            }
                        }
                        return;
                    }
                }

                entry_ptr = next_ptr;
            }

            if !MATCHED && !row_matched {
                // SAFETY: `unmatched_len < max_rows <= res.unmatched.capacity()`.
                unsafe { *unmatched_ptr.add(unmatched_len) = key_idx as u64 };
                unmatched_len += 1;
            }

            key_idx += 1;
        }

        self.key_idx = key_idx;
        self.probe_entry_ptr = 0;
        self.matched_num_rows = 0;
        // SAFETY: lengths reflect initialized elements within reserved capacity.
        unsafe {
            res.matched_probe.set_len(matched_len);
            res.matched_build.set_len(matched_len);
            if !MATCHED {
                res.unmatched.set_len(unmatched_len);
            }
        }
    }
}

impl<
    'a,
    Key: FixedKey + HashtableKeyable,
    S: FixedKeySource<Key> + 'a,
    const MATCHED: bool,
    const MATCH_FIRST: bool,
> ProbeStream for FixedKeyProbeStream<'a, Key, S, MATCHED, MATCH_FIRST>
{
    fn advance(&mut self, res: &mut ProbedRows, max_rows: usize) -> Result<()> {
        if max_rows == 0 {
            return Ok(());
        }
        res.matched_probe
            .reserve(max_rows.saturating_sub(res.matched_probe.len()));
        res.matched_build
            .reserve(max_rows.saturating_sub(res.matched_build.len()));
        if !MATCHED {
            res.unmatched
                .reserve(max_rows.saturating_sub(res.unmatched.len()));
        }

        if self.probe_entry_ptr != 0 {
            if res.matched_probe.len() == max_rows || (!MATCHED && res.unmatched.len() >= max_rows)
            {
                return Ok(());
            }
            if self.resume_chain(res, max_rows) {
                return Ok(());
            }
        }

        if self.prefetch {
            self.advance_fresh::<true>(res, max_rows);
        } else {
            self.advance_fresh::<false>(res, max_rows);
        }

        Ok(())
    }
}

struct EarlyFilteringProbeStream<
    'a,
    Key: FixedKey + HashtableKeyable,
    S: FixedKeySource<Key>,
    const MATCHED: bool,
    const MATCH_FIRST: bool,
> {
    idx: usize,
    pointers: &'a [u64],
    prefetch: bool,
    probe_entry_ptr: u64,
    keys: S,
    selections: &'a [u32],
    unmatched_selection: &'a [u32],
    matched_num_rows: usize,
    returned_unmatched: bool,
    _marker: std::marker::PhantomData<Key>,
}

impl<
    'a,
    Key: FixedKey + HashtableKeyable,
    S: FixedKeySource<Key> + 'a,
    const MATCHED: bool,
    const MATCH_FIRST: bool,
> EarlyFilteringProbeStream<'a, Key, S, MATCHED, MATCH_FIRST>
{
    fn create(
        pointers: &'a [u64],
        keys: S,
        prefetch: bool,
        selections: &'a [u32],
        unmatched_selection: &'a [u32],
    ) -> Box<dyn ProbeStream + 'a> {
        Box::new(EarlyFilteringProbeStream::<Key, S, MATCHED, MATCH_FIRST> {
            keys,
            pointers,
            prefetch,
            selections,
            unmatched_selection,
            idx: 0,
            probe_entry_ptr: 0,
            matched_num_rows: 0,
            returned_unmatched: false,
            _marker: std::marker::PhantomData,
        })
    }

    fn resume_chain(&mut self, res: &mut ProbedRows, max_rows: usize) -> bool {
        let key_idx = self.selections[self.idx] as usize;
        let key = unsafe { self.keys.key_unchecked(key_idx) };
        let mut entry_ptr = self.probe_entry_ptr;
        while entry_ptr != 0 {
            let raw_entry = unsafe { &*(entry_ptr as *const RawEntry<Key>) };
            let next_ptr = raw_entry.next;
            if key == raw_entry.key {
                res.matched_probe.push(key_idx as u64);
                res.matched_build.push(raw_entry.row_ptr);
                self.matched_num_rows += 1;

                if MATCH_FIRST {
                    self.probe_entry_ptr = 0;
                    self.idx += 1;
                    self.matched_num_rows = 0;
                    return res.matched_probe.len() == max_rows;
                }

                if res.matched_probe.len() == max_rows {
                    self.probe_entry_ptr = next_ptr;
                    if self.probe_entry_ptr == 0 {
                        self.idx += 1;
                        self.matched_num_rows = 0;
                    }
                    return true;
                }
            }
            entry_ptr = next_ptr;
        }

        if !MATCHED && self.matched_num_rows == 0 {
            res.unmatched.push(key_idx as u64);
        }
        self.probe_entry_ptr = 0;
        self.idx += 1;
        self.matched_num_rows = 0;
        false
    }

    fn advance_fresh<const PREFETCH: bool>(&mut self, res: &mut ProbedRows, max_rows: usize) {
        let sel_len = self.selections.len();
        let mut idx = self.idx;
        let mut matched_len = res.matched_probe.len();
        let mut unmatched_len = res.unmatched.len();

        if idx >= sel_len || matched_len == max_rows || (!MATCHED && unmatched_len >= max_rows) {
            return;
        }

        let selections = self.selections;
        let pointers = self.pointers;
        if PREFETCH {
            let prime_end = (idx + PREFETCH_DISTANCE).min(sel_len);
            for i in idx..prime_end {
                // SAFETY: `selections[i] < pointers.len()`, and every selected slot passed
                // `early_filtering` so its entry pointer is non-zero.
                unsafe {
                    let k = *selections.get_unchecked(i) as usize;
                    prefetch_entry_non_null(*pointers.get_unchecked(k));
                }
            }
        }

        let matched_probe_ptr = res.matched_probe.as_mut_ptr();
        let matched_build_ptr = res.matched_build.as_mut_ptr();
        let unmatched_ptr = res.unmatched.as_mut_ptr();

        while idx < sel_len && matched_len < max_rows && (MATCHED || unmatched_len < max_rows) {
            if PREFETCH && idx + PREFETCH_DISTANCE < sel_len {
                // SAFETY: `idx + PREFETCH_DISTANCE < sel_len`, `ahead < pointers.len()`, non-zero.
                unsafe {
                    let ahead = *selections.get_unchecked(idx + PREFETCH_DISTANCE) as usize;
                    prefetch_entry_non_null(*pointers.get_unchecked(ahead));
                }
            }

            // SAFETY: `idx < sel_len`, `key_idx < pointers.len() == self.keys.len()`.
            let key_idx = unsafe { *selections.get_unchecked(idx) as usize };
            let mut entry_ptr = unsafe { *pointers.get_unchecked(key_idx) };
            if entry_ptr == 0 {
                idx += 1;
                continue;
            }

            // SAFETY: `key_idx < self.keys.len()`.
            let key = unsafe { self.keys.key_unchecked(key_idx) };
            let mut row_matched = false;

            while entry_ptr != 0 {
                // SAFETY: non-zero pointers from `pointers` and `raw_entry.next` refer to live
                // `RawEntry<Key>` entries in `BasicHashJoinState::arenas`.
                let raw_entry = unsafe { &*(entry_ptr as *const RawEntry<Key>) };
                let next_ptr = raw_entry.next;

                if key == raw_entry.key {
                    // SAFETY: `matched_len < max_rows <= capacity` for both output vectors.
                    unsafe {
                        *matched_probe_ptr.add(matched_len) = key_idx as u64;
                        *matched_build_ptr.add(matched_len) = raw_entry.row_ptr;
                    }
                    matched_len += 1;
                    row_matched = true;

                    if MATCH_FIRST {
                        break;
                    }

                    if matched_len == max_rows {
                        self.probe_entry_ptr = next_ptr;
                        if next_ptr == 0 {
                            self.idx = idx + 1;
                            self.matched_num_rows = 0;
                        } else {
                            self.idx = idx;
                            self.matched_num_rows = 1;
                        }
                        // SAFETY: lengths reflect initialized elements within reserved capacity.
                        unsafe {
                            res.matched_probe.set_len(matched_len);
                            res.matched_build.set_len(matched_len);
                            if !MATCHED {
                                res.unmatched.set_len(unmatched_len);
                            }
                        }
                        return;
                    }
                }

                entry_ptr = next_ptr;
            }

            if !MATCHED && !row_matched {
                // SAFETY: `unmatched_len < max_rows <= res.unmatched.capacity()`.
                unsafe { *unmatched_ptr.add(unmatched_len) = key_idx as u64 };
                unmatched_len += 1;
            }

            idx += 1;
        }

        self.idx = idx;
        self.probe_entry_ptr = 0;
        self.matched_num_rows = 0;
        // SAFETY: lengths reflect initialized elements within reserved capacity.
        unsafe {
            res.matched_probe.set_len(matched_len);
            res.matched_build.set_len(matched_len);
            if !MATCHED {
                res.unmatched.set_len(unmatched_len);
            }
        }
    }
}

impl<
    'a,
    Key: FixedKey + HashtableKeyable,
    S: FixedKeySource<Key> + 'a,
    const MATCHED: bool,
    const MATCH_FIRST: bool,
> ProbeStream for EarlyFilteringProbeStream<'a, Key, S, MATCHED, MATCH_FIRST>
{
    fn advance(&mut self, res: &mut ProbedRows, max_rows: usize) -> Result<()> {
        if !MATCHED && !self.returned_unmatched {
            self.returned_unmatched = true;
            res.unmatched
                .extend(self.unmatched_selection.iter().map(|x| *x as u64));
        }

        if max_rows == 0 {
            return Ok(());
        }

        res.matched_probe
            .reserve(max_rows.saturating_sub(res.matched_probe.len()));
        res.matched_build
            .reserve(max_rows.saturating_sub(res.matched_build.len()));
        if !MATCHED {
            res.unmatched
                .reserve(max_rows.saturating_sub(res.unmatched.len()));
        }

        if self.probe_entry_ptr != 0 {
            if res.matched_probe.len() == max_rows || (!MATCHED && res.unmatched.len() >= max_rows)
            {
                return Ok(());
            }
            if self.resume_chain(res, max_rows) {
                return Ok(());
            }
        }

        if self.prefetch {
            self.advance_fresh::<true>(res, max_rows);
        } else {
            self.advance_fresh::<false>(res, max_rows);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::Mutex;

    use databend_common_column::bitmap::Bitmap;
    use databend_common_column::bitmap::MutableBitmap;
    use databend_common_expression::FromData;
    use databend_common_expression::types::DateType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::TimestampType;
    use databend_common_expression::types::UInt32Type;
    use databend_common_expression::types::UInt64Type;

    use super::*;
    use crate::pipelines::processors::transforms::hash_join::hashtable::ProbeHashStatistics;

    #[test]
    fn composite_key_packing_matches_hash_method_bit_for_bit() -> Result<()> {
        let n = 128usize;
        let i64_a: Vec<i64> = (0..n)
            .map(|i| match i {
                0 => i64::MIN,
                1 => -1,
                2 => 0,
                3 => 1,
                4 => i64::MAX,
                _ => ((i as i64).wrapping_mul(-7_919)) ^ 0x55AA_1234,
            })
            .collect();
        let i64_b: Vec<i64> = (0..n)
            .map(|i| match i {
                0 => i64::MAX,
                1 => i64::MIN,
                2 => -42,
                3 => 0,
                _ => (i as i64).wrapping_mul(1_047_291),
            })
            .collect();
        let i32_a: Vec<i32> = (0..n)
            .map(|i| match i {
                0 => i32::MIN,
                1 => -1,
                2 => 0,
                3 => i32::MAX,
                _ => (i as i32).wrapping_mul(-31_337),
            })
            .collect();
        let u32_b: Vec<u32> = (0..n)
            .map(|i| (i as u32).wrapping_mul(2_654_435_761))
            .collect();
        let u64_b: Vec<u64> = i64_b.iter().map(|&v| v as u64).collect();

        // 1. (Int64, Int64) -> u128
        {
            let block = DataBlock::new_from_columns(vec![
                Int64Type::from_data(i64_a.clone()),
                Int64Type::from_data(i64_b.clone()),
            ]);
            let method = HashMethodFixedKeys::<u128>::default();
            let expected_state =
                method.build_keys_state(ProjectedBlock::from(block.columns()), n)?;
            let expected_buf = u128::downcast(&expected_state).unwrap();
            let mut expected_hashes = Vec::new();
            method.build_keys_hashes(&expected_state, &mut expected_hashes);

            let resolved = u128::resolve_keys(&method, block.columns(), n)?;
            let ResolvedFixedKeys::PairU64U64(pair) = resolved else {
                panic!("expected PairU64U64 fast path");
            };
            let mut got_hashes = Vec::new();
            pair.fill_hashes(&mut got_hashes);
            assert_eq!(got_hashes, expected_hashes);
            for i in 0..n {
                assert_eq!(unsafe { pair.key_unchecked(i) }, expected_buf[i]);
            }
        }

        // 2. (Int32, UInt32) and (Date, Int32) -> u64
        for cols in [
            vec![
                Int32Type::from_data(i32_a.clone()),
                UInt32Type::from_data(u32_b.clone()),
            ],
            vec![
                DateType::from_data(i32_a.clone()),
                Int32Type::from_data(i32_a.clone()),
            ],
        ] {
            let block = DataBlock::new_from_columns(cols);
            let method = HashMethodFixedKeys::<u64>::default();
            let expected_state =
                method.build_keys_state(ProjectedBlock::from(block.columns()), n)?;
            let expected_buf = u64::downcast(&expected_state).unwrap();
            let mut expected_hashes = Vec::new();
            method.build_keys_hashes(&expected_state, &mut expected_hashes);

            let resolved = u64::resolve_keys(&method, block.columns(), n)?;
            let ResolvedFixedKeys::PairU32U32(pair) = resolved else {
                panic!("expected PairU32U32 fast path");
            };
            let mut got_hashes = Vec::new();
            pair.fill_hashes(&mut got_hashes);
            assert_eq!(got_hashes, expected_hashes);
            for i in 0..n {
                assert_eq!(unsafe { pair.key_unchecked(i) }, expected_buf[i]);
            }
        }

        // 3. Mixed (Int32, Int64), reversed (Int64, Int32), and (Date, Timestamp) -> u128
        for cols in [
            vec![
                Int32Type::from_data(i32_a.clone()),
                Int64Type::from_data(i64_b.clone()),
            ],
            vec![
                Int64Type::from_data(i64_b.clone()),
                Int32Type::from_data(i32_a.clone()),
            ],
            vec![
                DateType::from_data(i32_a.clone()),
                TimestampType::from_data(i64_a.clone()),
            ],
            vec![
                UInt64Type::from_data(u64_b.clone()),
                UInt32Type::from_data(u32_b.clone()),
            ],
        ] {
            let block = DataBlock::new_from_columns(cols);
            let method = HashMethodFixedKeys::<u128>::default();
            let expected_state =
                method.build_keys_state(ProjectedBlock::from(block.columns()), n)?;
            let expected_buf = u128::downcast(&expected_state).unwrap();
            let mut expected_hashes = Vec::new();
            method.build_keys_hashes(&expected_state, &mut expected_hashes);

            let resolved = u128::resolve_keys(&method, block.columns(), n)?;
            let ResolvedFixedKeys::PairU32U64(pair) = resolved else {
                panic!("expected PairU32U64 fast path");
            };
            let mut got_hashes = Vec::new();
            pair.fill_hashes(&mut got_hashes);
            assert_eq!(got_hashes, expected_hashes);
            for i in 0..n {
                assert_eq!(unsafe { pair.key_unchecked(i) }, expected_buf[i]);
            }
        }

        Ok(())
    }

    fn verify_composite_u128_concurrent_parity<const UNIQUE: bool>() -> Result<()> {
        const THREADS: usize = 16;
        const PER_CHUNK: usize = 512;
        const TOTAL: usize = THREADS * PER_CHUNK;

        let table = Arc::new(FixedKeyHashJoinHashTable::<u128, UNIQUE>::new(
            HashJoinHashMap::<u128, UNIQUE>::with_forced_partitioned_build(TOTAL, THREADS),
            HashMethodFixedKeys::default(),
        ));
        let arenas: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));

        let mut expected_map: HashMap<(i64, i64), Vec<RowPtr>> = HashMap::new();
        let build_chunks: Vec<(Vec<i64>, Vec<i64>)> = (0..THREADS)
            .map(|t| {
                let mut k0 = Vec::with_capacity(PER_CHUNK);
                let mut k1 = Vec::with_capacity(PER_CHUNK);
                for i in 0..PER_CHUNK {
                    let pair = if i % 8 == 0 {
                        // Heavy duplicates across all 16 threads
                        ((i % 16) as i64, ((i / 16) % 4) as i64)
                    } else {
                        ((t * PER_CHUNK + i) as i64, (t as i64) * 1000 + (i as i64))
                    };
                    expected_map.entry(pair).or_default().push(RowPtr {
                        chunk_index: t as u32,
                        row_index: i as u32,
                    });
                    k0.push(pair.0);
                    k1.push(pair.1);
                }
                (k0, k1)
            })
            .collect();

        std::thread::scope(|s| {
            for (t, (k0, k1)) in build_chunks.iter().enumerate() {
                let tbl = table.clone();
                let arenas = arenas.clone();
                s.spawn(move || {
                    let block = DataBlock::new_from_columns(vec![
                        Int64Type::from_data(k0.clone()),
                        Int64Type::from_data(k1.clone()),
                    ]);
                    let mut arena = Vec::new();
                    let mut hashes = Vec::new();
                    let staged = tbl
                        .insert_or_stage(block, t, &mut arena, &mut hashes)
                        .unwrap();
                    arenas.lock().unwrap().push(arena);
                    tbl.publish_staged_chunk(staged);
                    while tbl.build_next_partition() {}
                });
            }
        });

        // Probe in two rounds:
        // Round 0 runs `FixedKeyProbeStream` (`probed_rows == 0`) with low selectivity
        // so Round 1 automatically switches to `EarlyFilteringProbeStream` (< 0.8 match rate).
        // Small `max_rows = 7` stresses mid-chain `resume_chain()` cutoffs.
        let probe_len = 256usize;
        let mut p0 = Vec::with_capacity(probe_len);
        let mut p1 = Vec::with_capacity(probe_len);
        let mut valid_bm = MutableBitmap::with_capacity(probe_len);
        for i in 0..probe_len {
            valid_bm.push(i % 9 != 0);
            if i % 6 == 0 {
                // Duplicate chain hit
                p0.push((i % 16) as i64);
                p1.push(((i / 16) % 4) as i64);
            } else if i % 6 == 1 {
                // Unique hit
                let t = i % THREADS;
                let row = (i * 3) % PER_CHUNK;
                let row = if row % 8 == 0 { row + 1 } else { row };
                p0.push((t * PER_CHUNK + row) as i64);
                p1.push((t as i64) * 1000 + (row as i64));
            } else {
                // Miss (drives selectivity well below 0.8 so round 1 uses EarlyFilteringProbeStream)
                p0.push(999_000 + i as i64);
                p1.push(-999_000 - i as i64);
            }
        }
        let valids: Bitmap = valid_bm.into();

        let probe_block = DataBlock::new_from_columns(vec![
            Int64Type::from_data(p0.clone()),
            Int64Type::from_data(p1.clone()),
        ]);

        for matched_only in [true, false] {
            let mut stats = ProbeHashStatistics::new(probe_len);
            for round in 0..2 {
                stats.clear(probe_len);
                let data = ProbeData::new(probe_block.clone(), Some(valids.clone()), &mut stats);
                let mut stream = if matched_only {
                    table.probe_matched(data)?
                } else {
                    table.probe(data)?
                };

                let mut got_matches: HashMap<u64, Vec<RowPtr>> = HashMap::new();
                let mut got_unmatched: Vec<u64> = Vec::new();
                let mut out = ProbedRows::new(Vec::new(), Vec::new(), Vec::new());

                loop {
                    out.clear();
                    stream.advance(&mut out, 7)?;
                    if out.is_empty() {
                        break;
                    }
                    assert!(out.matched_probe.len() <= 7);
                    for (&pr, &br) in out.matched_probe.iter().zip(out.matched_build.iter()) {
                        got_matches.entry(pr).or_default().push(br);
                    }
                    got_unmatched.extend_from_slice(&out.unmatched);
                }

                let mut expected_unmatched = Vec::new();
                for i in 0..probe_len {
                    let key = (p0[i], p1[i]);
                    let is_valid = valids.get_bit(i);
                    let want = is_valid.then(|| expected_map.get(&key)).flatten();
                    match want {
                        Some(rows) => {
                            let got = got_matches.get(&(i as u64)).unwrap_or_else(|| {
                                panic!("missing match at row {i} round {round}")
                            });
                            if UNIQUE {
                                assert_eq!(got.len(), 1);
                                assert!(rows.contains(&got[0]));
                            } else {
                                let mut got_sorted: Vec<_> =
                                    got.iter().map(|r| (r.chunk_index, r.row_index)).collect();
                                let mut want_sorted: Vec<_> =
                                    rows.iter().map(|r| (r.chunk_index, r.row_index)).collect();
                                got_sorted.sort_unstable();
                                want_sorted.sort_unstable();
                                assert_eq!(got_sorted, want_sorted);
                            }
                        }
                        None => {
                            assert!(!got_matches.contains_key(&(i as u64)));
                            if !matched_only {
                                expected_unmatched.push(i as u64);
                            }
                        }
                    }
                }

                if matched_only {
                    assert!(got_unmatched.is_empty());
                } else {
                    got_unmatched.sort_unstable();
                    expected_unmatched.sort_unstable();
                    assert_eq!(got_unmatched, expected_unmatched);
                }
            }
        }

        drop(arenas);
        Ok(())
    }

    #[test]
    fn composite_u128_concurrent_build_and_probe_parity() -> Result<()> {
        verify_composite_u128_concurrent_parity::<false>()?;
        verify_composite_u128_concurrent_parity::<true>()?;
        Ok(())
    }
}
