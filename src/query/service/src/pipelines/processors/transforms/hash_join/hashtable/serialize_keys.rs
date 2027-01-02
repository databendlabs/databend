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
use crate::pipelines::processors::transforms::hash_join::hashtable::probe_stream::ProbeKeys;
use crate::pipelines::processors::transforms::hash_join::hashtable::probe_stream::create_probe_stream;
use crate::pipelines::processors::transforms::hash_join_table::BinaryHashJoinHashMap;
use crate::pipelines::processors::transforms::hash_join_table::HashJoinHashtableLike;
use crate::pipelines::processors::transforms::hash_join_table::RowPtr;
use crate::pipelines::processors::transforms::hash_join_table::STRING_EARLY_SIZE;
use crate::pipelines::processors::transforms::hash_join_table::StagedChunk;
use crate::pipelines::processors::transforms::hash_join_table::StringRawEntry;
use crate::pipelines::processors::transforms::hash_join_table::should_prefetch;

fn binary_keys_space_size(keys_state: &KeysState) -> usize {
    match keys_state {
        KeysState::Column(Column::Bitmap(col)) => col.data().len(),
        KeysState::Column(Column::Binary(col)) => col.data().len(),
        KeysState::Column(Column::Variant(col)) => col.data().len(),
        KeysState::Column(Column::String(col)) => col.total_bytes_len(),
        _ => unreachable!(),
    }
}

/// Fills one entry per key at the start of `arena` and copies the key bytes behind them, calling
/// `on_entry` with each key and its entry in row order. Returns the first entry.
fn fill_binary_entries<'a>(
    keys: impl Iterator<Item = &'a [u8]>,
    num_rows: usize,
    space_size: usize,
    chunk: usize,
    arena: &mut Vec<u8>,
    mut on_entry: impl FnMut(&[u8], *mut StringRawEntry),
) -> *mut StringRawEntry {
    const ENTRY_SIZE: usize = std::mem::size_of::<StringRawEntry>();
    arena.reserve(num_rows * ENTRY_SIZE + space_size);

    let base_ptr = arena.as_mut_ptr().cast::<StringRawEntry>();
    let mut raw_entry_ptr = base_ptr;
    let mut string_local_space_ptr = unsafe { arena.as_mut_ptr().add(num_rows * ENTRY_SIZE) };

    for (row_index, key) in keys.enumerate() {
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
            on_entry(key, raw_entry_ptr);
            raw_entry_ptr = raw_entry_ptr.add(1);
        }
    }

    base_ptr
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
    let num_rows = keys.num_rows();
    if num_rows == 0 {
        return Ok(None);
    }
    let keys = ProjectedBlock::from(keys.columns());
    let keys_state = hash_method.build_keys_state(keys, num_rows)?;
    let keys = hash_method.build_keys_iter(&keys_state)?;
    let space_size = binary_keys_space_size(&keys_state);

    if !hash_table.is_partitioned() {
        let mut hashes = hash_table.bucket_prefetcher(keys.clone().map(hash_join_fast_string_hash));
        fill_binary_entries(keys, num_rows, space_size, chunk, arena, |_, entry_ptr| {
            // SAFETY: the cloned iterator yields hashes in the same order as the entries, and
            // `arena` keeps `entry_ptr` alive through the probe phase.
            unsafe { hash_table.insert_hashed(hashes.next_hash(), entry_ptr) }
        });
        return Ok(None);
    }

    hashes_buf.clear();
    hashes_buf.reserve(num_rows);
    let base_ptr = fill_binary_entries(keys, num_rows, space_size, chunk, arena, |key, _| {
        hashes_buf.push(hash_join_fast_string_hash(key))
    });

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

    #[cfg(test)]
    pub(crate) fn insert(&self, keys: DataBlock, chunk: usize, arena: &mut Vec<u8>) -> Result<()> {
        let staged = self.insert_or_stage(keys, chunk, arena, &mut Vec::new())?;
        assert!(staged.is_none());
        Ok(())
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
            _ => Ok(create_probe_stream::<_, true, UNIQUE>(
                ctx.hashes.as_slice(),
                BinaryProbeKeys(keys),
                prefetch,
                enable_early_filtering.then_some((ctx.selection.as_slice(), &[][..])),
            )),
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
            _ => Ok(create_probe_stream::<_, false, UNIQUE>(
                ctx.hashes.as_slice(),
                BinaryProbeKeys(keys),
                prefetch,
                enable_early_filtering
                    .then_some((ctx.selection.as_slice(), ctx.unmatched_selection.as_slice())),
            )),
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

/// Probe keys compared with the key bytes each `StringRawEntry` points to.
pub(super) struct BinaryProbeKeys(pub(super) Box<dyn KeyAccessor<Key = [u8]>>);

impl ProbeKeys for BinaryProbeKeys {
    type Entry = StringRawEntry;
    type Key<'k> = &'k [u8];

    #[inline(always)]
    fn len(&self) -> usize {
        self.0.len()
    }

    #[inline(always)]
    unsafe fn key_unchecked(&self, row: usize) -> &[u8] {
        unsafe { self.0.key_unchecked(row) }
    }

    #[inline(always)]
    unsafe fn matches(key: &&[u8], entry: &StringRawEntry) -> bool {
        unsafe { entry.key_equals(key) }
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
    use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbedRows;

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
