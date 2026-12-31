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

use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::HashMethod;
use databend_common_expression::HashMethodSerializer;
use databend_common_expression::KeyAccessor;
use databend_common_expression::KeysState;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::types::BinaryColumn;
use databend_common_expression::types::NarrowBuffer;
use databend_common_hashtable::hash_join_fast_string_hash;

use crate::pipelines::processors::transforms::hash_join::hashtable::ProbeData;
use crate::pipelines::processors::transforms::hash_join::hashtable::SerializerHashJoinHashTable;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::AllUnmatchedProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::EmptyProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::hash_join_table::BinaryHashJoinHashMap;
use crate::pipelines::processors::transforms::hash_join_table::HashJoinHashtableLike;
use crate::pipelines::processors::transforms::hash_join_table::PREFETCH_DISTANCE;
use crate::pipelines::processors::transforms::hash_join_table::RowPtr;
use crate::pipelines::processors::transforms::hash_join_table::STRING_EARLY_SIZE;
use crate::pipelines::processors::transforms::hash_join_table::StagedChunk;
use crate::pipelines::processors::transforms::hash_join_table::StringRawEntry;
use crate::pipelines::processors::transforms::hash_join_table::prefetch_entry;
use crate::pipelines::processors::transforms::hash_join_table::prefetch_entry_non_null;
use crate::pipelines::processors::transforms::hash_join_table::should_prefetch;

#[inline(always)]
unsafe fn string_entry_equals(raw_entry: &StringRawEntry, key: &[u8]) -> bool {
    let key_len = key.len();
    if raw_entry.length as usize != key_len {
        return false;
    }
    let min_len = std::cmp::min(STRING_EARLY_SIZE, key_len);
    if key[0..min_len] != raw_entry.early[0..min_len] {
        return false;
    }
    if key_len <= STRING_EARLY_SIZE {
        return true;
    }
    let key_ref = unsafe { std::slice::from_raw_parts(raw_entry.key as *const u8, key_len) };
    key[STRING_EARLY_SIZE..] == key_ref[STRING_EARLY_SIZE..]
}

fn binary_keys_space_size(keys_state: &KeysState) -> usize {
    match keys_state {
        KeysState::Column(Column::Bitmap(col)) => col.data().len(),
        KeysState::Column(Column::Binary(col)) => col.data().len(),
        KeysState::Column(Column::Variant(col)) => col.data().len(),
        KeysState::Column(Column::String(col)) => col.total_bytes_len(),
        _ => unreachable!(),
    }
}

pub(super) fn insert_binary_keys<M, const UNIQUE: bool>(
    hash_table: &BinaryHashJoinHashMap<UNIQUE>,
    hash_method: &M,
    keys: DataBlock,
    chunk: usize,
    arena: &mut Vec<u8>,
) -> Result<()>
where
    M: HashMethod<HashKey = [u8]>,
    for<'a> M::HashKeyIter<'a>: Clone,
{
    let num_rows = keys.num_rows();
    if num_rows == 0 {
        return Ok(());
    }
    let keys = ProjectedBlock::from(keys.columns());
    let keys_state = hash_method.build_keys_state(keys, num_rows)?;
    let build_keys_iter = hash_method.build_keys_iter(&keys_state)?;
    let space_size = binary_keys_space_size(&keys_state);

    const ENTRY_SIZE: usize = std::mem::size_of::<StringRawEntry>();
    arena.reserve(num_rows * ENTRY_SIZE + space_size);

    let (mut raw_entry_ptr, mut string_local_space_ptr) = unsafe {
        (
            arena.as_mut_ptr().cast::<StringRawEntry>(),
            arena.as_mut_ptr().add(num_rows * ENTRY_SIZE),
        )
    };
    let mut hashes =
        hash_table.bucket_prefetcher(build_keys_iter.clone().map(hash_join_fast_string_hash));

    for (row_index, key) in build_keys_iter.enumerate() {
        let row_ptr = RowPtr {
            chunk_index: chunk as u32,
            row_index: row_index as u32,
        };

        // SAFETY: `arena` has capacity `>= num_rows * ENTRY_SIZE + space_size`.
        unsafe {
            (*raw_entry_ptr).row_ptr = row_ptr;
            (*raw_entry_ptr).length = key.len() as u32;
            (*raw_entry_ptr).next = 0;
            (*raw_entry_ptr).key = string_local_space_ptr;
            std::ptr::copy_nonoverlapping(
                key.as_ptr(),
                (*raw_entry_ptr).early.as_mut_ptr(),
                std::cmp::min(STRING_EARLY_SIZE, key.len()),
            );
            std::ptr::copy_nonoverlapping(key.as_ptr(), string_local_space_ptr, key.len());
            string_local_space_ptr = string_local_space_ptr.add(key.len());
            hash_table.insert_hashed(hashes.next_hash(), raw_entry_ptr);
            raw_entry_ptr = raw_entry_ptr.add(1);
        }
    }

    Ok(())
}

pub(super) fn insert_or_stage_binary_keys<M, const UNIQUE: bool>(
    hash_table: &BinaryHashJoinHashMap<UNIQUE>,
    hash_method: &M,
    keys: DataBlock,
    chunk: usize,
    arena: &mut Vec<u8>,
    hashes_buf: &mut Vec<u64>,
) -> Result<Option<StagedChunk>>
where
    M: HashMethod<HashKey = [u8]>,
    for<'a> M::HashKeyIter<'a>: Clone,
{
    if !hash_table.is_partitioned() {
        insert_binary_keys(hash_table, hash_method, keys, chunk, arena)?;
        return Ok(None);
    }

    let num_rows = keys.num_rows();
    if num_rows == 0 {
        return Ok(None);
    }
    let keys = ProjectedBlock::from(keys.columns());
    let keys_state = hash_method.build_keys_state(keys, num_rows)?;
    let build_keys_iter = hash_method.build_keys_iter(&keys_state)?;
    let space_size = binary_keys_space_size(&keys_state);

    const ENTRY_SIZE: usize = std::mem::size_of::<StringRawEntry>();
    arena.reserve(num_rows * ENTRY_SIZE + space_size);

    let base_ptr = arena.as_mut_ptr().cast::<StringRawEntry>();
    let mut raw_entry_ptr = base_ptr;
    let mut string_local_space_ptr = unsafe { arena.as_mut_ptr().add(num_rows * ENTRY_SIZE) };

    hashes_buf.clear();
    hashes_buf.reserve(num_rows);
    let hashes_out = hashes_buf.as_mut_ptr();

    for (row_index, key) in build_keys_iter.enumerate() {
        let row_ptr = RowPtr {
            chunk_index: chunk as u32,
            row_index: row_index as u32,
        };

        // SAFETY: `arena` and `hashes_buf` have capacity for all `num_rows` entries and bytes.
        unsafe {
            (*raw_entry_ptr).row_ptr = row_ptr;
            (*raw_entry_ptr).length = key.len() as u32;
            (*raw_entry_ptr).next = 0;
            (*raw_entry_ptr).key = string_local_space_ptr;
            std::ptr::copy_nonoverlapping(
                key.as_ptr(),
                (*raw_entry_ptr).early.as_mut_ptr(),
                std::cmp::min(STRING_EARLY_SIZE, key.len()),
            );
            std::ptr::copy_nonoverlapping(key.as_ptr(), string_local_space_ptr, key.len());
            string_local_space_ptr = string_local_space_ptr.add(key.len());
            hashes_out
                .add(row_index)
                .write(hash_join_fast_string_hash(key));
            raw_entry_ptr = raw_entry_ptr.add(1);
        }
    }
    // SAFETY: all `num_rows` hashes were written above.
    unsafe { hashes_buf.set_len(num_rows) };

    // SAFETY: `base_ptr` holds `num_rows` initialized `StringRawEntry`s with `next == 0`.
    Ok(Some(unsafe {
        hash_table.scatter_chunk(base_ptr, hashes_buf)
    }))
}

impl<const UNIQUE: bool> SerializerHashJoinHashTable<UNIQUE> {
    pub fn new(
        hash_table: BinaryHashJoinHashMap<UNIQUE>,
        hash_method: HashMethodSerializer,
    ) -> SerializerHashJoinHashTable<UNIQUE> {
        SerializerHashJoinHashTable {
            hash_table,
            hash_method,
        }
    }

    pub fn insert(&self, keys: DataBlock, chunk: usize, arena: &mut Vec<u8>) -> Result<()> {
        insert_binary_keys(&self.hash_table, &self.hash_method, keys, chunk, arena)
    }

    pub(crate) fn insert_or_stage(
        &self,
        keys: DataBlock,
        chunk: usize,
        arena: &mut Vec<u8>,
        hashes_buf: &mut Vec<u64>,
    ) -> Result<Option<StagedChunk>> {
        insert_or_stage_binary_keys(
            &self.hash_table,
            &self.hash_method,
            keys,
            chunk,
            arena,
            hashes_buf,
        )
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

    pub fn probe_matched<'a>(&'a self, data: ProbeData<'a>) -> Result<Box<dyn ProbeStream + 'a>> {
        let num_rows = data.num_rows();
        let hash_method = &self.hash_method;

        let probed_rows = data.non_null_rows();
        let (keys_block, valids, ctx) = data.into_raw();

        ctx.hashes.clear();
        let keys = Self::probe_keys(hash_method, keys_block.columns(), num_rows, &mut ctx.hashes)?;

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
            _ => match enable_early_filtering {
                true => Ok(EarlyFilteringProbeStream::<true, UNIQUE>::create(
                    ctx.hashes.as_slice(),
                    keys,
                    prefetch,
                    &ctx.selection,
                    &[],
                )),
                false => Ok(BinaryKeyProbeStream::<true, UNIQUE>::create(
                    ctx.hashes.as_slice(),
                    keys,
                    prefetch,
                )),
            },
        }
    }

    pub fn probe<'a>(&'a self, data: ProbeData<'a>) -> Result<Box<dyn ProbeStream + 'a>> {
        let num_rows = data.num_rows();
        let hash_method = &self.hash_method;

        let probed_rows = data.non_null_rows();
        let (keys_block, valids, ctx) = data.into_raw();

        ctx.hashes.clear();
        let keys = Self::probe_keys(hash_method, keys_block.columns(), num_rows, &mut ctx.hashes)?;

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
            _ => match enable_early_filtering {
                true => Ok(EarlyFilteringProbeStream::<false, UNIQUE>::create(
                    ctx.hashes.as_slice(),
                    keys,
                    prefetch,
                    &ctx.selection,
                    &ctx.unmatched_selection,
                )),
                false => Ok(BinaryKeyProbeStream::<false, UNIQUE>::create(
                    ctx.hashes.as_slice(),
                    keys,
                    prefetch,
                )),
            },
        }
    }
}

impl<const UNIQUE: bool> SerializerHashJoinHashTable<UNIQUE> {
    /// The keys of the probe rows and their hashes. A single dictionary encoded key is
    /// serialized and hashed once per dictionary value; its rows look them up by key.
    fn probe_keys(
        hash_method: &HashMethodSerializer,
        columns: &[BlockEntry],
        num_rows: usize,
        hashes: &mut Vec<u64>,
    ) -> Result<Box<dyn KeyAccessor<Key = [u8]>>> {
        if let [BlockEntry::Column(Column::Encoded(encoded))] = columns
            && let Some(dict) = encoded.as_dict()
            && dict.values.len() < num_rows
        {
            let values = [BlockEntry::from(dict.values.clone())];
            let state = hash_method.build_keys_state((&values).into(), dict.values.len())?;
            let mut value_hashes = Vec::with_capacity(dict.values.len());
            hash_method.build_keys_hashes(&state, &mut value_hashes);
            hashes.extend(dict.keys.iter().map(|key| value_hashes[key as usize]));
            let KeysState::Column(Column::Binary(values)) = state else {
                unreachable!("HashMethodSerializer serializes keys into a binary column")
            };
            return Ok(Box::new(DictKeys {
                keys: dict.keys.clone(),
                values,
            }));
        }
        let state = hash_method.build_keys_state(ProjectedBlock::from(columns), num_rows)?;
        hash_method.build_keys_hashes(&state, hashes);
        hash_method.build_keys_accessor(state)
    }
}

/// The serialized key of each row of a dictionary encoded key: `values[keys[row]]`.
struct DictKeys {
    keys: NarrowBuffer,
    values: BinaryColumn,
}

impl KeyAccessor for DictKeys {
    type Key = [u8];

    unsafe fn key_unchecked(&self, index: usize) -> &[u8] {
        unsafe {
            let key = self.keys.get_unchecked(index);
            self.values.index_unchecked(key as usize)
        }
    }

    fn len(&self) -> usize {
        self.keys.len()
    }
}

pub struct BinaryKeyProbeStream<'a, const MATCHED: bool, const MATCH_FIRST: bool> {
    key_idx: usize,
    pointers: &'a [u64],
    prefetch: bool,
    keys: Box<dyn KeyAccessor<Key = [u8]>>,
    probe_entry_ptr: u64,
    matched_num_rows: usize,
}

impl<'a, const MATCHED: bool, const MATCH_FIRST: bool>
    BinaryKeyProbeStream<'a, MATCHED, MATCH_FIRST>
{
    pub fn create(
        pointers: &'a [u64],
        keys: Box<dyn KeyAccessor<Key = [u8]>>,
        prefetch: bool,
    ) -> Box<dyn ProbeStream + 'a> {
        Box::new(BinaryKeyProbeStream::<'a, MATCHED, MATCH_FIRST> {
            keys,
            pointers,
            prefetch,
            key_idx: 0,
            probe_entry_ptr: 0,
            matched_num_rows: 0,
        })
    }

    fn resume_chain(&mut self, res: &mut ProbedRows, max_rows: usize) -> bool {
        let key = unsafe { self.keys.key_unchecked(self.key_idx) };
        let mut entry_ptr = self.probe_entry_ptr;
        while entry_ptr != 0 {
            let raw_entry = unsafe { &*(entry_ptr as *const StringRawEntry) };
            let next_ptr = raw_entry.next;
            if unsafe { string_entry_equals(raw_entry, key) } {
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
                prefetch_entry(unsafe { *pointers.get_unchecked(i) });
            }
        }

        let matched_probe_ptr = res.matched_probe.as_mut_ptr();
        let matched_build_ptr = res.matched_build.as_mut_ptr();
        let unmatched_ptr = res.unmatched.as_mut_ptr();

        while key_idx < len && matched_len < max_rows && (MATCHED || unmatched_len < max_rows) {
            if PREFETCH && key_idx + PREFETCH_DISTANCE < len {
                prefetch_entry(unsafe { *pointers.get_unchecked(key_idx + PREFETCH_DISTANCE) });
            }

            let mut entry_ptr = unsafe { *pointers.get_unchecked(key_idx) };
            if entry_ptr == 0 {
                if !MATCHED {
                    unsafe { *unmatched_ptr.add(unmatched_len) = key_idx as u64 };
                    unmatched_len += 1;
                }
                key_idx += 1;
                continue;
            }

            let key = unsafe { self.keys.key_unchecked(key_idx) };
            let mut row_matched = false;

            while entry_ptr != 0 {
                let raw_entry = unsafe { &*(entry_ptr as *const StringRawEntry) };
                let next_ptr = raw_entry.next;

                if unsafe { string_entry_equals(raw_entry, key) } {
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
                unsafe { *unmatched_ptr.add(unmatched_len) = key_idx as u64 };
                unmatched_len += 1;
            }

            key_idx += 1;
        }

        self.key_idx = key_idx;
        self.probe_entry_ptr = 0;
        self.matched_num_rows = 0;
        unsafe {
            res.matched_probe.set_len(matched_len);
            res.matched_build.set_len(matched_len);
            if !MATCHED {
                res.unmatched.set_len(unmatched_len);
            }
        }
    }
}

impl<'a, const MATCHED: bool, const MATCH_FIRST: bool> ProbeStream
    for BinaryKeyProbeStream<'a, MATCHED, MATCH_FIRST>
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

pub struct EarlyFilteringProbeStream<'a, const MATCHED: bool, const MATCH_FIRST: bool> {
    idx: usize,
    pointers: &'a [u64],
    prefetch: bool,
    keys: Box<dyn KeyAccessor<Key = [u8]>>,
    probe_entry_ptr: u64,
    selections: &'a [u32],
    unmatched_selection: &'a [u32],
    matched_num_rows: usize,
    returned_unmatched: bool,
}

impl<'a, const MATCHED: bool, const MATCH_FIRST: bool>
    EarlyFilteringProbeStream<'a, MATCHED, MATCH_FIRST>
{
    pub fn create(
        pointers: &'a [u64],
        keys: Box<dyn KeyAccessor<Key = [u8]>>,
        prefetch: bool,
        selections: &'a [u32],
        unmatched_selection: &'a [u32],
    ) -> Box<dyn ProbeStream + 'a> {
        Box::new(EarlyFilteringProbeStream::<'a, MATCHED, MATCH_FIRST> {
            keys,
            pointers,
            prefetch,
            selections,
            unmatched_selection,
            idx: 0,
            probe_entry_ptr: 0,
            matched_num_rows: 0,
            returned_unmatched: false,
        })
    }

    fn resume_chain(&mut self, res: &mut ProbedRows, max_rows: usize) -> bool {
        let key_idx = self.selections[self.idx] as usize;
        let key = unsafe { self.keys.key_unchecked(key_idx) };
        let mut entry_ptr = self.probe_entry_ptr;
        while entry_ptr != 0 {
            let raw_entry = unsafe { &*(entry_ptr as *const StringRawEntry) };
            let next_ptr = raw_entry.next;
            if unsafe { string_entry_equals(raw_entry, key) } {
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
                unsafe {
                    let ahead = *selections.get_unchecked(idx + PREFETCH_DISTANCE) as usize;
                    prefetch_entry_non_null(*pointers.get_unchecked(ahead));
                }
            }

            let key_idx = unsafe { *selections.get_unchecked(idx) as usize };
            let mut entry_ptr = unsafe { *pointers.get_unchecked(key_idx) };
            if entry_ptr == 0 {
                if !MATCHED {
                    unsafe { *unmatched_ptr.add(unmatched_len) = key_idx as u64 };
                    unmatched_len += 1;
                }
                idx += 1;
                continue;
            }

            let key = unsafe { self.keys.key_unchecked(key_idx) };
            let mut row_matched = false;

            while entry_ptr != 0 {
                let raw_entry = unsafe { &*(entry_ptr as *const StringRawEntry) };
                let next_ptr = raw_entry.next;

                if unsafe { string_entry_equals(raw_entry, key) } {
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
                unsafe { *unmatched_ptr.add(unmatched_len) = key_idx as u64 };
                unmatched_len += 1;
            }

            idx += 1;
        }

        self.idx = idx;
        self.probe_entry_ptr = 0;
        self.matched_num_rows = 0;
        unsafe {
            res.matched_probe.set_len(matched_len);
            res.matched_build.set_len(matched_len);
            if !MATCHED {
                res.unmatched.set_len(unmatched_len);
            }
        }
    }
}

impl<'a, const MATCHED: bool, const MATCH_FIRST: bool> ProbeStream
    for EarlyFilteringProbeStream<'a, MATCHED, MATCH_FIRST>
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
    use databend_common_expression::types::StringType;

    use super::*;
    use crate::pipelines::processors::transforms::hash_join::hashtable::ProbeHashStatistics;

    #[test]
    fn serializer_string_concurrent_partitioned_build_and_probe_streams() -> Result<()> {
        const THREADS: usize = 8;
        let table = Arc::new(SerializerHashJoinHashTable::<false>::new(
            BinaryHashJoinHashMap::<false>::with_forced_partitioned_build(THREADS * 64, THREADS),
            HashMethodSerializer::default(),
        ));
        let arenas: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));

        let mut expected: HashMap<String, Vec<RowPtr>> = HashMap::new();
        let build_chunks: Vec<Vec<String>> = (0..THREADS)
            .map(|t| {
                let mut rows = vec![
                    "".to_string(),
                    "X".to_string(),
                    "US".to_string(),
                    "ABCD".to_string(),
                    "dup_long_key".to_string(),
                ];
                for i in 0..32 {
                    rows.push(format!("pref_{t}_{i:03}"));
                }
                for (row_idx, s) in rows.iter().enumerate() {
                    expected.entry(s.clone()).or_default().push(RowPtr {
                        chunk_index: t as u32,
                        row_index: row_idx as u32,
                    });
                }
                rows
            })
            .collect();

        std::thread::scope(|s| {
            for (t, rows) in build_chunks.iter().enumerate() {
                let tbl = table.clone();
                let arenas = arenas.clone();
                s.spawn(move || {
                    let blk = DataBlock::new_from_columns(vec![StringType::from_data(
                        rows.iter().map(String::as_str).collect::<Vec<_>>(),
                    )]);
                    let mut arena = Vec::new();
                    let mut hashes = Vec::new();
                    let staged = tbl
                        .insert_or_stage(blk, t, &mut arena, &mut hashes)
                        .unwrap();
                    arenas.lock().unwrap().push(arena);
                    tbl.publish_staged_chunk(staged);
                    while tbl.build_next_partition() {}
                });
            }
        });

        let mut probe_strs = vec![
            "".to_string(),
            "X".to_string(),
            "Y".to_string(),
            "US".to_string(),
            "EU".to_string(),
            "ABCD".to_string(),
            "ABCE".to_string(),
            "dup_long_key".to_string(),
            "pref_0_000".to_string(),
            "pref_7_031".to_string(),
        ];
        for i in 0..64 {
            probe_strs.push(format!("miss_key_{i:03}"));
        }
        let mut valid_bm = MutableBitmap::with_capacity(probe_strs.len());
        for i in 0..probe_strs.len() {
            valid_bm.push(i % 7 != 0);
        }
        let valids: Bitmap = valid_bm.into();
        let probe_blk = DataBlock::new_from_columns(vec![StringType::from_data(
            probe_strs.iter().map(String::as_str).collect::<Vec<_>>(),
        )]);

        for matched_only in [true, false] {
            let mut stats = ProbeHashStatistics::new(probe_strs.len());
            for _round in 0..2 {
                stats.clear(probe_strs.len());
                let data = ProbeData::new(probe_blk.clone(), Some(valids.clone()), &mut stats);
                let mut stream = if matched_only {
                    table.probe_matched(data)?
                } else {
                    table.probe(data)?
                };
                let mut got_matches: HashMap<u64, Vec<RowPtr>> = HashMap::new();
                let mut got_unmatched = Vec::new();
                let mut out = ProbedRows::new(Vec::new(), Vec::new(), Vec::new());
                loop {
                    out.clear();
                    stream.advance(&mut out, 5)?;
                    if out.is_empty() {
                        break;
                    }
                    assert!(out.matched_probe.len() <= 5);
                    for (&pr, &br) in out.matched_probe.iter().zip(out.matched_build.iter()) {
                        got_matches.entry(pr).or_default().push(br);
                    }
                    got_unmatched.extend_from_slice(&out.unmatched);
                }

                let mut want_unmatched = Vec::new();
                for (i, s) in probe_strs.iter().enumerate() {
                    let want = valids.get_bit(i).then(|| expected.get(s)).flatten();
                    match want {
                        Some(rows) => {
                            let mut got_sorted: Vec<_> = got_matches[&(i as u64)]
                                .iter()
                                .map(|r| (r.chunk_index, r.row_index))
                                .collect();
                            let mut want_sorted: Vec<_> =
                                rows.iter().map(|r| (r.chunk_index, r.row_index)).collect();
                            got_sorted.sort_unstable();
                            want_sorted.sort_unstable();
                            assert_eq!(got_sorted, want_sorted);
                        }
                        None => {
                            assert!(!got_matches.contains_key(&(i as u64)));
                            if !matched_only {
                                want_unmatched.push(i as u64);
                            }
                        }
                    }
                }
                if matched_only {
                    assert!(got_unmatched.is_empty());
                } else {
                    got_unmatched.sort_unstable();
                    want_unmatched.sort_unstable();
                    assert_eq!(got_unmatched, want_unmatched);
                }
            }
        }

        drop(arenas);
        Ok(())
    }
}
