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

use std::ops::Deref;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;

use databend_common_base::base::ProgressValues;
use databend_common_column::bitmap::Bitmap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_expression::HashMethodSerializer;
use databend_common_expression::HashMethodSingleBinary;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::with_join_hash_method;
use databend_common_settings::Settings;
use databend_common_sql::plans::JoinType;
use ethnum::U256;

use super::left_join_mark::build_mark_nulls;
use super::mark::non_null_keys;
use super::single_row::SingleRowProbeStream;
use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::transforms::hash_join::common::SquashBlocks;
use crate::pipelines::processors::transforms::hash_join::hashtable::FixedKeyHashJoinHashTable;
use crate::pipelines::processors::transforms::hash_join::hashtable::HashJoinHashTable;
use crate::pipelines::processors::transforms::hash_join::hashtable::ProbeData;
use crate::pipelines::processors::transforms::hash_join::hashtable::SerializerHashJoinHashTable;
use crate::pipelines::processors::transforms::hash_join::hashtable::SingleBinaryHashJoinHashTable;
use crate::pipelines::processors::transforms::hash_join::hashtable::UniqueFixedKeyHashJoinHashTable;
use crate::pipelines::processors::transforms::hash_join::hashtable::UniqueSerializerHashJoinHashTable;
use crate::pipelines::processors::transforms::hash_join::hashtable::UniqueSingleBinaryHashJoinHashTable;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbeStream;
use crate::pipelines::processors::transforms::hash_join::hashtable::basic::ProbedRows;
use crate::pipelines::processors::transforms::hash_join::memory::BasicHashJoinState;
use crate::pipelines::processors::transforms::hash_join::performance::BatchRowLimit;
use crate::pipelines::processors::transforms::hash_join::performance::PerformanceContext;
use crate::pipelines::processors::transforms::hash_join::performance::avg_block_row_bytes;
use crate::pipelines::processors::transforms::hash_join::performance::column_vec_unshared_bytes;
use crate::pipelines::processors::transforms::hash_join_table::BinaryHashJoinHashMap;
use crate::pipelines::processors::transforms::hash_join_table::HashJoinHashMap;
use crate::pipelines::processors::transforms::hash_join_table::RowPtr;
use crate::pipelines::processors::transforms::hash_join_table::StagedChunk;

pub(crate) struct PreparedProbe<'a> {
    pub desc: Arc<HashJoinDesc>,
    pub state: Arc<BasicHashJoinState>,
    pub probe_block: DataBlock,
    /// For a mark join that takes NULL marks from its key, the probe rows whose key is not NULL
    /// (`None` when no key is NULL).
    pub non_null_keys: Option<Bitmap>,
    pub probe_stream: Box<dyn ProbeStream + 'a>,
    pub probed_rows: &'a mut ProbedRows,
    pub filter_executor: Option<&'a mut FilterExecutor>,
    pub both_batch_limit: BatchRowLimit,
    pub probe_batch_limit: BatchRowLimit,
    pub full_batch_limit: BatchRowLimit,
    /// `probe_stream` already marks every matched build row in `scan_map`.
    pub scan_map_marked: bool,
}

pub struct BasicHashJoin {
    pub(crate) desc: Arc<HashJoinDesc>,
    pub(crate) squash_block: SquashBlocks,

    pub(crate) method: HashMethodKind,
    pub(crate) function_ctx: FunctionContext,
    pub(crate) state: Arc<BasicHashJoinState>,
    pub(crate) performance_context: PerformanceContext,
    table_initialized: bool,
    build_hashes: Vec<u64>,
}

struct ChunkStageGuard {
    state: Arc<BasicHashJoinState>,
    armed: bool,
}

impl Drop for ChunkStageGuard {
    fn drop(&mut self) {
        if self.armed {
            with_join_hash_method!(|T| match self.state.hash_table.deref() {
                HashJoinHashTable::T(v) => v.abort_partitioned_build(),
                HashJoinHashTable::Null => (),
            });
        }
    }
}

impl BasicHashJoin {
    pub fn create(
        settings: &Settings,
        function_ctx: FunctionContext,
        method: HashMethodKind,
        desc: Arc<HashJoinDesc>,
        state: Arc<BasicHashJoinState>,
    ) -> Result<Self> {
        let max_block_size = settings.get_max_block_size()? as usize;
        let max_block_bytes = settings.get_max_block_bytes()? as usize;
        let squash_block = SquashBlocks::new(max_block_size, max_block_bytes);
        let performance_context = PerformanceContext::create(
            max_block_size,
            max_block_bytes,
            desc.clone(),
            function_ctx.clone(),
        );

        Ok(BasicHashJoin {
            desc,
            state,
            method,
            function_ctx,
            squash_block,
            performance_context,
            table_initialized: false,
            build_hashes: Vec::new(),
        })
    }

    pub(crate) fn reset(&mut self) {
        self.table_initialized = false;
        self.build_hashes.clear();
        self.performance_context.clear();
        self.state.reset();
    }

    #[inline]
    pub(crate) fn probe_batch_limit(&self, probe_block: &DataBlock) -> BatchRowLimit {
        self.performance_context
            .batch_limit(avg_block_row_bytes(probe_block))
    }

    #[inline]
    pub(crate) fn build_batch_limit(&self) -> BatchRowLimit {
        self.performance_context
            .batch_limit(self.state.projected_row_bytes())
    }

    pub(crate) fn prepare_probe<'a, const MATCHED_ONLY: bool>(
        &'a mut self,
        data: DataBlock,
    ) -> Result<PreparedProbe<'a>> {
        self.finalize_chunks();

        let mut keys = self.desc.probe_keys(&data, &self.function_ctx)?;
        let non_null_keys = match self.desc.mark_nulls_from_key {
            true => non_null_keys(keys.get_by_offset(0)),
            false => None,
        };
        let valids = self.desc.build_valids_by_keys(&keys)?;
        self.desc.remove_keys_nullable(&mut keys);
        let probe_block = data.project(&self.desc.probe_projection);

        let probe_row_bytes = avg_block_row_bytes(&probe_block);
        let build_row_bytes = self.state.projected_row_bytes();
        let both_batch_limit = self
            .performance_context
            .batch_limit(probe_row_bytes + build_row_bytes);
        let probe_batch_limit = self.performance_context.batch_limit(probe_row_bytes);
        let full_batch_limit = self.performance_context.full_batch_limit();

        let desc = self.desc.clone();
        let state = self.state.clone();

        let BasicHashJoin {
            state: state_ref,
            performance_context,
            ..
        } = self;

        if !MATCHED_ONLY {
            performance_context
                .probe_result
                .unmatched
                .reserve(probe_block.num_rows());
        }

        let PerformanceContext {
            probe_result,
            filter_executor,
            probe_hash_statistics,
            ..
        } = performance_context;

        probe_hash_statistics.clear(probe_block.num_rows());
        let probe_stream = with_join_hash_method!(|T| match state_ref.hash_table.deref() {
            HashJoinHashTable::T(table) => {
                let probe_data = ProbeData::new(keys, valids, probe_hash_statistics);
                if MATCHED_ONLY {
                    table.probe_matched(probe_data)
                } else {
                    table.probe(probe_data)
                }
            }
            HashJoinHashTable::Null => Err(ErrorCode::Internal("Hash join table is uninitialized")),
        })?;
        let probe_stream =
            SingleRowProbeStream::wrap(&desc, &state, probe_block.num_rows(), probe_stream);
        let scan_map_marked = SingleRowProbeStream::marks_build_rows(&desc);

        Ok(PreparedProbe {
            desc,
            state,
            probe_block,
            non_null_keys,
            probe_stream,
            probed_rows: probe_result,
            filter_executor: filter_executor.as_mut(),
            both_batch_limit,
            probe_batch_limit,
            full_batch_limit,
            scan_map_marked,
        })
    }

    pub(crate) fn add_block(&mut self, mut data: Option<DataBlock>) -> Result<()> {
        let mut squashed_block = match data.take() {
            None => self.squash_block.finalize()?,
            Some(data_block) => self.squash_block.add_block(data_block)?,
        };

        if let Some(squashed_block) = squashed_block.take() {
            self.state.push_chunk(squashed_block);
        }

        Ok(())
    }

    pub(crate) fn final_build<const SCAN_MAP: bool>(&mut self) -> Result<Option<ProgressValues>> {
        if !self.table_initialized {
            self.init_memory_hash_table();
        }

        let Some(chunk_index) = self.state.steal_chunk_index() else {
            let built_partition = with_join_hash_method!(|T| match self.state.hash_table.deref() {
                HashJoinHashTable::T(v) => v.build_next_partition(),
                HashJoinHashTable::Null => false,
            });
            if !built_partition {
                self.build_hashes = Vec::new();
                return Ok(None);
            }
            return Ok(Some(ProgressValues::default()));
        };

        // Ensure sibling workers waiting on partitioned build are unblocked if chunk prep fails.
        let mut stage_guard = ChunkStageGuard {
            state: self.state.clone(),
            armed: true,
        };

        // A join converted from RIGHT SINGLE marks its build rows to find a second match.
        let scan_map = SCAN_MAP || SingleRowProbeStream::marks_build_rows(&self.desc);

        // These rows match nothing, but an outer join or a cache scan still outputs them.
        let keep_null_keys = scan_map || self.desc.build_side_cached;

        let mut chunk_block = DataBlock::empty();

        // take storage block
        {
            let chunks = self.state.chunks.as_mut();
            std::mem::swap(&mut chunks[chunk_index], &mut chunk_block);
        }

        let mut keys_block = self.desc.build_keys(&chunk_block, &self.function_ctx)?;

        let mut row_id_block = self.desc.broadcast_row_id_offset.map(|offset| {
            DataBlock::new(
                vec![chunk_block.get_by_offset(offset).clone()],
                chunk_block.num_rows(),
            )
        });

        chunk_block = chunk_block.project(&self.desc.build_projection);
        if let Some(bitmap) = self.desc.build_valids_by_keys(&keys_block)? {
            if bitmap.true_count() != bitmap.len() {
                keys_block = keys_block.filter_with_bitmap(&bitmap)?;

                chunk_block = match keep_null_keys {
                    true => {
                        let null_keys = chunk_block.clone().filter_with_bitmap(&(!(&bitmap)))?;
                        DataBlock::concat(&[chunk_block.filter_with_bitmap(&bitmap)?, null_keys])?
                    }
                    false => chunk_block.filter_with_bitmap(&bitmap)?,
                };

                if let Some(id_blk) = row_id_block.take() {
                    row_id_block = Some(match keep_null_keys {
                        true => {
                            let null_ids = id_blk.clone().filter_with_bitmap(&(!(&bitmap)))?;
                            DataBlock::concat(&[id_blk.filter_with_bitmap(&bitmap)?, null_ids])?
                        }
                        false => id_blk.filter_with_bitmap(&bitmap)?,
                    });
                }
            }
        }

        self.desc.remove_keys_nullable(&mut keys_block);

        let num_rows = chunk_block.num_rows();
        let num_bytes = chunk_block.memory_size();

        // restore storage block
        {
            let chunks = self.state.chunks.as_mut();

            if scan_map {
                let mut flags = vec![0; chunk_block.num_rows()];
                let scan_maps = self.state.scan_map.as_mut();
                std::mem::swap(&mut scan_maps[chunk_index], &mut flags);

                if self.desc.join_type == JoinType::LeftMark {
                    self.state.mark_nulls.as_mut()[chunk_index] =
                        build_mark_nulls(&self.desc, &keys_block, num_rows);
                }

                if let Some(id_blk) = row_id_block {
                    let mut ids = id_blk
                        .get_by_offset(0)
                        .to_column()
                        .into_number()
                        .expect("broadcast_row_id must be number column")
                        .into_u_int64()
                        .expect("broadcast_row_id must be UInt64 column");
                    let row_id_chunks = self.state.broadcast_row_ids.as_mut();
                    std::mem::swap(&mut row_id_chunks[chunk_index], &mut ids);
                }
            }

            std::mem::swap(&mut chunks[chunk_index], &mut chunk_block);
        }

        self.build_hash_table(keys_block, chunk_index, &mut stage_guard)?;

        Ok(Some(ProgressValues {
            rows: num_rows,
            bytes: num_bytes,
        }))
    }

    pub(crate) fn finalize_chunks(&mut self) {
        if self.desc.build_projection.is_empty()
            || self.state.columns_finalized.load(Ordering::Acquire)
        {
            return;
        }

        let locked = self.state.mutex.lock();
        let _locked = locked.unwrap_or_else(PoisonError::into_inner);

        if self.state.columns_finalized.load(Ordering::Relaxed) {
            return;
        }
        if let Some(block) = self.state.chunks.first() {
            *self.state.column_types.as_mut() = (0..self.desc.build_projection.len())
                .map(|offset| block.get_by_offset(offset).data_type())
                .collect();
        } else {
            self.state.columns_finalized.store(true, Ordering::Release);
            return;
        };

        let total_rows: usize = self.state.chunks.iter().map(|b| b.num_rows()).sum();
        let mut total_bytes = 0usize;
        let mut columns = Vec::with_capacity(self.desc.build_projection.len());
        for offset in 0..self.desc.build_projection.len() {
            let full_columns = self
                .state
                .chunks
                .iter()
                .map(|block| block.get_by_offset(offset).to_column())
                .collect::<Vec<_>>();

            let col_vec = Column::take_downcast_column_vec(&full_columns);
            total_bytes += column_vec_unshared_bytes(&col_vec);
            columns.push(col_vec);
        }

        *self.state.projected_row_bytes.as_mut() = if total_rows == 0 {
            0
        } else {
            total_bytes.div_ceil(total_rows)
        };
        *self.state.columns.as_mut() = columns;
        self.state.columns_finalized.store(true, Ordering::Release);
    }

    fn init_memory_hash_table(&mut self) {
        let locked = self.state.mutex.lock();
        let _locked = locked.unwrap_or_else(PoisonError::into_inner);

        if !matches!(self.state.hash_table.deref(), HashJoinHashTable::Null) {
            self.table_initialized = true;
            return;
        }

        let unique_entry = matches!(
            self.desc.join_type,
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::RightMark
        ) && self.desc.other_predicate.is_none();

        let build_num_rows = *self.state.build_rows.deref();
        let num_chunks = self.state.build_queue.len();
        *self.state.hash_table.as_mut() = match (self.method.clone(), unique_entry) {
            (HashMethodKind::Serializer(_), false) => {
                HashJoinHashTable::Serializer(SerializerHashJoinHashTable::new(
                    BinaryHashJoinHashMap::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    HashMethodSerializer::default(),
                ))
            }
            (HashMethodKind::Serializer(_), true) => {
                HashJoinHashTable::UniqueSerializer(UniqueSerializerHashJoinHashTable::new(
                    BinaryHashJoinHashMap::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    HashMethodSerializer::default(),
                ))
            }
            (HashMethodKind::SingleBinary(_), false) => {
                HashJoinHashTable::SingleBinary(SingleBinaryHashJoinHashTable::new(
                    BinaryHashJoinHashMap::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    HashMethodSingleBinary::default(),
                ))
            }
            (HashMethodKind::SingleBinary(_), true) => {
                HashJoinHashTable::UniqueSingleBinary(UniqueSingleBinaryHashJoinHashTable::new(
                    BinaryHashJoinHashMap::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    HashMethodSingleBinary::default(),
                ))
            }
            (HashMethodKind::KeysU8(hash_method), false) => {
                HashJoinHashTable::KeysU8(FixedKeyHashJoinHashTable::new(
                    HashJoinHashMap::<u8>::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    hash_method,
                ))
            }
            (HashMethodKind::KeysU8(hash_method), true) => {
                HashJoinHashTable::UniqueKeysU8(UniqueFixedKeyHashJoinHashTable::new(
                    HashJoinHashMap::<u8, true>::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    hash_method,
                ))
            }
            (HashMethodKind::KeysU16(hash_method), false) => {
                HashJoinHashTable::KeysU16(FixedKeyHashJoinHashTable::new(
                    HashJoinHashMap::<u16>::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    hash_method,
                ))
            }
            (HashMethodKind::KeysU16(hash_method), true) => {
                HashJoinHashTable::UniqueKeysU16(UniqueFixedKeyHashJoinHashTable::new(
                    HashJoinHashMap::<u16, true>::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    hash_method,
                ))
            }
            (HashMethodKind::KeysU32(hash_method), false) => {
                HashJoinHashTable::KeysU32(FixedKeyHashJoinHashTable::new(
                    HashJoinHashMap::<u32>::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    hash_method,
                ))
            }
            (HashMethodKind::KeysU32(hash_method), true) => {
                HashJoinHashTable::UniqueKeysU32(UniqueFixedKeyHashJoinHashTable::new(
                    HashJoinHashMap::<u32, true>::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    hash_method,
                ))
            }
            (HashMethodKind::KeysU64(hash_method), false) => {
                HashJoinHashTable::KeysU64(FixedKeyHashJoinHashTable::new(
                    HashJoinHashMap::<u64>::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    hash_method,
                ))
            }
            (HashMethodKind::KeysU64(hash_method), true) => {
                HashJoinHashTable::UniqueKeysU64(UniqueFixedKeyHashJoinHashTable::new(
                    HashJoinHashMap::<u64, true>::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    hash_method,
                ))
            }
            (HashMethodKind::KeysU128(hash_method), false) => {
                HashJoinHashTable::KeysU128(FixedKeyHashJoinHashTable::new(
                    HashJoinHashMap::<u128>::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    hash_method,
                ))
            }
            (HashMethodKind::KeysU128(hash_method), true) => {
                HashJoinHashTable::UniqueKeysU128(UniqueFixedKeyHashJoinHashTable::new(
                    HashJoinHashMap::<u128, true>::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    hash_method,
                ))
            }
            (HashMethodKind::KeysU256(hash_method), false) => {
                HashJoinHashTable::KeysU256(FixedKeyHashJoinHashTable::new(
                    HashJoinHashMap::<U256>::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    hash_method,
                ))
            }
            (HashMethodKind::KeysU256(hash_method), true) => {
                HashJoinHashTable::UniqueKeysU256(UniqueFixedKeyHashJoinHashTable::new(
                    HashJoinHashMap::<U256, true>::with_build_row_num_and_chunks(
                        build_num_rows,
                        num_chunks,
                    ),
                    hash_method,
                ))
            }
        };
        self.table_initialized = true;
    }

    fn build_hash_table(
        &mut self,
        keys: DataBlock,
        chunk_idx: usize,
        stage_guard: &mut ChunkStageGuard,
    ) -> Result<()> {
        let mut arena = Vec::with_capacity(0);

        let staged: Option<StagedChunk> =
            with_join_hash_method!(|T| match self.state.hash_table.deref() {
                HashJoinHashTable::T(v) => {
                    v.insert_or_stage(keys, chunk_idx, &mut arena, &mut self.build_hashes)?
                }
                HashJoinHashTable::Null => None,
            });

        if arena.capacity() != 0 {
            let locked = self.state.mutex.lock();
            let _locked = locked.unwrap_or_else(PoisonError::into_inner);
            self.state.arenas.as_mut().push(arena);
        }

        // Publish only after `arena` is stored in `self.state.arenas` so Phase 2 threads
        // observe a stable allocation address for `staged.base_ptr`.
        stage_guard.armed = false;
        with_join_hash_method!(|T| match self.state.hash_table.deref() {
            HashJoinHashTable::T(v) => v.publish_staged_chunk(staged),
            HashJoinHashTable::Null => (),
        });

        Ok(())
    }
}

fn column_slice_avoids_over_retaining(col: &Column) -> bool {
    match col {
        Column::Null { .. }
        | Column::EmptyArray { .. }
        | Column::EmptyMap { .. }
        | Column::Boolean(_)
        | Column::Number(_)
        | Column::Decimal(_)
        | Column::Date(_)
        | Column::Timestamp(_)
        | Column::TimestampTz(_)
        | Column::TimestampNtz(_)
        | Column::Interval(_) => true,
        Column::Nullable(nullable) => column_slice_avoids_over_retaining(nullable.column()),
        _ => false,
    }
}

/// Returns true if `DataBlock::slice` shrinks every column's reported `memory_size()`
/// proportionally (no shared variable-length data buffer retained from the parent block).
/// The slice still keeps the fixed-width buffers of the parent block alive.
fn slice_avoids_over_retaining(probe_block: &DataBlock) -> bool {
    probe_block.columns().iter().all(|entry| match entry {
        BlockEntry::Const(..) => true,
        BlockEntry::Column(col) => column_slice_avoids_over_retaining(col),
    })
}

/// Gather rows from `probe_block`, reusing `probe_block` (zero-copy `clone`/`slice`) when
/// `indices` is a contiguous 1-to-1 run without retaining oversized variable-length buffers.
/// A run shorter than half the block is copied: a slice would keep the whole block alive while
/// reporting only its own rows to operators that buffer by `memory_size()`.
pub(super) fn take_probe_block(probe_block: &DataBlock, indices: &[u64]) -> Result<DataBlock> {
    let len = indices.len();
    if len == 0 {
        return Ok(probe_block.slice(0..0));
    }
    let num_rows = probe_block.num_rows();
    let first = indices[0] as usize;
    let last = indices[len - 1] as usize;
    if len * 2 >= num_rows
        && first.checked_add(len - 1) == Some(last)
        && last < num_rows
        && indices
            .iter()
            .enumerate()
            .all(|(i, &row)| row as usize == first + i)
    {
        if first == 0 && len == num_rows {
            return Ok(probe_block.clone());
        }
        if slice_avoids_over_retaining(probe_block) {
            return Ok(probe_block.slice(first..first + len));
        }
    }
    DataBlock::take(probe_block, indices)
}

/// Mark a matched build row in `scan_map` using a read-before-write relaxed atomic store so
/// repeated hits to the same build row stay in shared cache state without bouncing cache lines.
#[inline(always)]
pub(super) fn mark_scan_map_row(scan_map: &mut [Vec<u8>], row_ptr: RowPtr) {
    let slot = &mut scan_map[row_ptr.chunk_index as usize][row_ptr.row_index as usize];
    // SAFETY: During probe, `scan_map` chunks are fixed-length and only transitioned 0 -> 1 via
    // relaxed atomic stores before the post-probe pipeline barrier.
    let flag = unsafe { AtomicU8::from_ptr(slot) };
    if flag.load(Ordering::Relaxed) == 0 {
        flag.store(1, Ordering::Relaxed);
    }
}

pub(super) fn final_result_block(
    desc: &HashJoinDesc,
    probe_block: Option<DataBlock>,
    build_block: Option<DataBlock>,
    num_rows: usize,
) -> DataBlock {
    let mut result_block = match (probe_block, build_block) {
        (Some(mut probe_block), Some(build_block)) => {
            probe_block.merge_block(build_block);
            probe_block
        }
        (Some(probe_block), None) => probe_block,
        (None, Some(build_block)) => build_block,
        (None, None) => DataBlock::new(vec![], num_rows),
    };

    for &(index, (is_probe_nullable, is_build_nullable)) in &desc.probe_to_build {
        let entry = match (is_probe_nullable, is_build_nullable) {
            (true, true) | (false, false) => result_block.get_by_offset(index).clone(),
            (true, false) => result_block.get_by_offset(index).clone().remove_nullable(),
            (false, true) => {
                let entry = result_block.get_by_offset(index);
                if entry.data_type().is_nullable_or_null() {
                    entry.clone()
                } else if let BlockEntry::Const(scalar, data_type, len) = entry {
                    BlockEntry::new_const_column(data_type.wrap_nullable(), scalar.clone(), *len)
                } else {
                    BlockEntry::from(entry.to_column().wrap_nullable(None))
                }
            }
        };
        result_block.add_entry(entry);
    }
    result_block
}

pub(super) fn null_block(types: &[DataType], num_rows: usize) -> Option<DataBlock> {
    (!types.is_empty()).then(|| {
        let columns = types
            .iter()
            .map(|column_type| {
                BlockEntry::new_const_column(column_type.wrap_nullable(), Scalar::Null, num_rows)
            })
            .collect();
        DataBlock::new(columns, num_rows)
    })
}

#[cfg(test)]
mod tests {
    use databend_common_column::buffer::Buffer;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchema;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::ArgType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::encoded::DictColumn;
    use databend_common_expression::types::encoded::EncodedColumn;
    use databend_common_expression::types::encoded::NarrowBuffer;
    use databend_common_meta_app::tenant::Tenant;

    use super::*;
    use crate::physical_plans::ConstantTableScan;
    use crate::physical_plans::HashJoin;
    use crate::physical_plans::PhysicalPlan;
    use crate::physical_plans::PhysicalPlanMeta;

    fn make_basic_join(sample: &DataBlock) -> Result<(BasicHashJoin, Arc<BasicHashJoinState>)> {
        let settings = Settings::create(Tenant::new_literal("test"));
        settings.set_setting("max_block_size".into(), "65536".into())?;
        settings.set_setting("max_block_bytes".into(), (1024 * 1024).to_string())?;

        let int64 = DataType::Number(NumberDataType::Int64);
        let fields = sample
            .columns()
            .iter()
            .enumerate()
            .map(|(i, e)| DataField::new(&format!("c{i}"), e.data_type()))
            .collect();
        let scan = PhysicalPlan::new(ConstantTableScan {
            meta: PhysicalPlanMeta::new("ConstantTableScan"),
            values: sample.columns().iter().map(|e| e.to_column()).collect(),
            num_rows: sample.num_rows(),
            output_schema: Arc::new(DataSchema::new(fields)),
        });
        let key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: int64.clone(),
            display_name: "k".into(),
        })
        .as_remote_expr();
        let hj = HashJoin {
            meta: PhysicalPlanMeta::new("HashJoin"),
            projections: (0..sample.num_columns() * 2).collect(),
            probe_projections: (0..sample.num_columns()).collect(),
            build_projections: (0..sample.num_columns()).collect(),
            probe: scan.clone(),
            build: scan,
            probe_keys: vec![key.clone()],
            build_keys: vec![key],
            is_null_equal: vec![false],
            non_equi_conditions: vec![],
            join_type: JoinType::Inner,
            marker_index: None,
            mark_nulls_from_key: false,
            probe_to_build: vec![],
            output_schema: Arc::new(DataSchema::empty()),
            stat_info: None,
            single_to_inner: None,
            build_side_cache_info: None,
            runtime_filter: Default::default(),
            broadcast_id: None,
            broadcast_right_sync_id: None,
            broadcast_row_id_offset: None,
        };
        let desc = Arc::new(HashJoinDesc::create(&hj)?);
        let method = DataBlock::choose_hash_method_with_types(&[int64])?;
        let state = Arc::new(BasicHashJoinState::create());
        let join = BasicHashJoin::create(
            &settings,
            FunctionContext::default(),
            method,
            desc,
            state.clone(),
        )?;
        Ok((join, state))
    }

    #[test]
    fn test_finalize_chunks_const_expansion_shared_dict_and_reset() -> Result<()> {
        // 1. BlockEntry::Const on build side expands in finalize_chunks and must be reflected in
        //    projected_row_bytes (and build_batch_limit), then cleared on reset().
        let const_block = DataBlock::new(
            vec![
                Int64Type::from_data((0..160i64).collect::<Vec<_>>()).into(),
                BlockEntry::new_const_column(
                    DataType::String,
                    Scalar::String("C".repeat(16 * 1024)),
                    160,
                ),
            ],
            160,
        );
        let (mut join, state) = make_basic_join(&const_block)?;
        join.add_block(Some(const_block))?;
        join.add_block(None)?;
        while join.final_build::<false>()?.is_some() {}
        join.finalize_chunks();

        assert!(state.projected_row_bytes() >= 16 * 1024);
        assert!(join.build_batch_limit().max_rows() <= 64);

        join.reset();
        assert_eq!(state.projected_row_bytes(), 0);
        assert_eq!(*state.build_rows, 0);
        assert!(state.columns.is_empty());

        // 2. Merged ColumnVec::Dict excludes the shared 2 MiB dictionary from projected_row_bytes.
        let dict_vals: Vec<String> = (0..128)
            .map(|i| format!("{i:04}{}", "D".repeat(16 * 1024 - 4)))
            .collect();
        let values_col =
            StringType::from_data(dict_vals.iter().map(String::as_str).collect::<Vec<_>>());
        let keys = NarrowBuffer::pack((0..500usize).map(|i| (i % 128) as u64), 127);
        let dict_col = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
            keys, values_col,
        ))));
        let dict_block = DataBlock::new(
            vec![
                BlockEntry::Column(Int64Type::from_data((0..500i64).collect::<Vec<_>>())),
                BlockEntry::Column(dict_col),
            ],
            500,
        );
        join.add_block(Some(dict_block))?;
        join.add_block(None)?;
        while join.final_build::<false>()?.is_some() {}
        join.finalize_chunks();

        assert!(
            state.projected_row_bytes() <= 16,
            "shared dictionary leaked into projected_row_bytes: {}",
            state.projected_row_bytes()
        );
        assert_eq!(join.build_batch_limit().max_rows(), 65_536);
        Ok(())
    }

    #[test]
    fn test_take_probe_block_contiguous_and_gathered() -> Result<()> {
        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_data((10..20i64).collect::<Vec<_>>()),
            StringType::from_data((10..20).map(|i| format!("v{i}")).collect::<Vec<_>>()),
        ]);
        let cols =
            |b: &DataBlock| -> Vec<Column> { b.columns().iter().map(|e| e.to_column()).collect() };

        // Empty
        let empty = take_probe_block(&block, &[])?;
        assert_eq!(empty.num_rows(), 0);

        // Full identity slice (zero-copy clone)
        let full = take_probe_block(&block, &(0..10u64).collect::<Vec<_>>())?;
        assert_eq!(cols(&full), cols(&block));

        // Contiguous subrange
        let sub = take_probe_block(&block, &[3, 4, 5, 6])?;
        assert_eq!(cols(&sub), cols(&block.slice(3..7)));

        // A short run must not keep the probe block alive; long runs share its buffer.
        const ROWS: u64 = 65_536;
        let values = Buffer::from((0..ROWS as i64).collect::<Vec<_>>());
        let fixed = DataBlock::new_from_columns(vec![Int64Type::upcast_column(values.clone())]);
        for (rows, zero_copy) in [
            (12_345..12_346, false),
            (100..100 + ROWS / 2 - 1, false),
            (100..100 + ROWS / 2, true),
            (0..ROWS, true),
        ] {
            let owners = values.shared_count_strong();
            let taken = take_probe_block(&fixed, &rows.clone().collect::<Vec<_>>())?;
            let column = Int64Type::try_downcast_column(&taken.get_by_offset(0).to_column())?;
            let (start, end) = (rows.start as usize, rows.end as usize);
            assert_eq!(column.as_slice(), &values[start..end]);
            assert_eq!(column.as_ptr() == values[start..].as_ptr(), zero_copy);
            drop(column);
            assert_eq!(values.shared_count_strong() > owners, zero_copy);
        }

        // Contiguous subrange compacts variable-length string buffers so memory_size() shrinks.
        let wide = DataBlock::new_from_columns(vec![StringType::from_data(
            (0..8).map(|i| format!("{i:0>1024}")).collect::<Vec<_>>(),
        )]);
        let wide_sub = take_probe_block(&wide, &[2, 3, 4, 5])?;
        assert_eq!(cols(&wide_sub), cols(&wide.slice(2..6)));
        assert!(wide_sub.memory_size() < wide.memory_size() * 3 / 4);

        // Non-contiguous gather & duplicate indices
        let idx: &[u64] = &[9, 2, 2, 0];
        let gathered = take_probe_block(&block, idx)?;
        assert_eq!(cols(&gathered), cols(&DataBlock::take(&block, idx)?));
        Ok(())
    }

    #[test]
    fn test_parallel_basic_hash_join_partitioned_composite_u128_and_reset() -> Result<()> {
        const THREADS: usize = 8;
        const ROWS_PER_CHUNK: usize = 40_000;
        const TOTAL_BUILD: usize = THREADS * ROWS_PER_CHUNK; // 320,000 > PARTITION_BUILD_MIN_ROWS

        let settings = Settings::create(Tenant::new_literal("test"));
        settings.set_setting("max_block_size".into(), "65536".into())?;
        settings.set_setting("max_block_bytes".into(), (64 * 1024 * 1024).to_string())?;

        let int64 = DataType::Number(NumberDataType::Int64);
        let schema = Arc::new(DataSchema::new(vec![
            DataField::new("k0", int64.clone()),
            DataField::new("k1", int64.clone()),
            DataField::new("val", int64.clone()),
        ]));
        let sample = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![0i64]),
            Int64Type::from_data(vec![0i64]),
            Int64Type::from_data(vec![0i64]),
        ]);
        let scan = PhysicalPlan::new(ConstantTableScan {
            meta: PhysicalPlanMeta::new("ConstantTableScan"),
            values: sample.columns().iter().map(|e| e.to_column()).collect(),
            num_rows: 1,
            output_schema: schema,
        });
        let key0 = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: int64.clone(),
            display_name: "k0".into(),
        })
        .as_remote_expr();
        let key1 = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 1,
            data_type: int64.clone(),
            display_name: "k1".into(),
        })
        .as_remote_expr();
        let probe_key0 = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: int64.wrap_nullable(),
            display_name: "k0".into(),
        })
        .as_remote_expr();
        let probe_key1 = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 1,
            data_type: int64.wrap_nullable(),
            display_name: "k1".into(),
        })
        .as_remote_expr();
        let hj = HashJoin {
            meta: PhysicalPlanMeta::new("HashJoin"),
            projections: (0..6).collect(),
            probe_projections: (0..3).collect(),
            build_projections: (0..3).collect(),
            probe: scan.clone(),
            build: scan,
            probe_keys: vec![probe_key0, probe_key1],
            build_keys: vec![key0, key1],
            is_null_equal: vec![false, false],
            non_equi_conditions: vec![],
            join_type: JoinType::Right,
            marker_index: None,
            mark_nulls_from_key: false,
            probe_to_build: vec![],
            output_schema: Arc::new(DataSchema::empty()),
            stat_info: None,
            single_to_inner: None,
            build_side_cache_info: None,
            runtime_filter: Default::default(),
            broadcast_id: None,
            broadcast_right_sync_id: None,
            broadcast_row_id_offset: None,
        };
        let desc = Arc::new(HashJoinDesc::create(&hj)?);
        let method = DataBlock::choose_hash_method_with_types(&[int64.clone(), int64])?;
        let state = Arc::new(BasicHashJoinState::create());

        // Run two full cycles (build -> probe -> reset -> build -> probe) to verify reset cleanliness.
        for cycle in 0..2 {
            let num_rows = if cycle == 0 { TOTAL_BUILD } else { 4096 };
            let chunk_rows = num_rows / THREADS;
            for t in 0..THREADS {
                let base = (t * chunk_rows) as i64;
                let blk = DataBlock::new_from_columns(vec![
                    Int64Type::from_data((base..base + chunk_rows as i64).collect::<Vec<_>>()),
                    Int64Type::from_data(
                        (base..base + chunk_rows as i64)
                            .map(|v| v * 7)
                            .collect::<Vec<_>>(),
                    ),
                    Int64Type::from_data((base..base + chunk_rows as i64).collect::<Vec<_>>()),
                ]);
                state.push_chunk(blk);
            }

            let mut joins: Vec<BasicHashJoin> = (0..THREADS)
                .map(|_| {
                    BasicHashJoin::create(
                        &settings,
                        FunctionContext::default(),
                        method.clone(),
                        desc.clone(),
                        state.clone(),
                    )
                    .unwrap()
                })
                .collect();

            // Parallel build across 8 threads
            std::thread::scope(|s| {
                for join in &mut joins {
                    s.spawn(
                        move || {
                            while join.final_build::<true>().unwrap().is_some() {}
                        },
                    );
                }
            });

            if cycle == 0 {
                let HashJoinHashTable::KeysU128(tbl) = state.hash_table.deref() else {
                    panic!("expected KeysU128 hash table");
                };
                assert!(tbl.hash_table.is_partitioned());
            }

            // Parallel probe across 8 threads + concurrent atomic scan_map marking
            let total_matched = std::sync::atomic::AtomicUsize::new(0);
            std::thread::scope(|s| {
                for (t, join) in joins.iter_mut().enumerate() {
                    let total_matched = &total_matched;
                    s.spawn(move || {
                        let start = (t * 200) as i64;
                        // Half hits, half misses
                        let k0: Vec<i64> = (start..start + 400)
                            .map(|v| if v % 2 == 0 { v } else { 10_000_000 + v })
                            .collect();
                        let k1: Vec<i64> = k0.iter().map(|&v| v * 7).collect();
                        let probe_blk = DataBlock::new_from_columns(vec![
                            Int64Type::from_data(k0),
                            Int64Type::from_data(k1.clone()),
                            Int64Type::from_data(k1),
                        ]);
                        let mut prepared = join.prepare_probe::<true>(probe_blk).unwrap();
                        let mut matched = 0usize;
                        loop {
                            prepared.probed_rows.clear();
                            prepared
                                .probe_stream
                                .advance(prepared.probed_rows, 64)
                                .unwrap();
                            if prepared.probed_rows.is_empty() {
                                break;
                            }
                            let scan_map = prepared.state.scan_map.as_mut();
                            for &rp in &prepared.probed_rows.matched_build {
                                mark_scan_map_row(scan_map, rp);
                            }
                            matched += prepared.probed_rows.matched_build.len();
                        }
                        assert_eq!(matched, 200);
                        total_matched.fetch_add(matched, Ordering::Relaxed);
                    });
                }
            });

            assert_eq!(total_matched.load(Ordering::Relaxed), THREADS * 200);
            let marked: usize = state
                .scan_map
                .iter()
                .flat_map(|v| v.iter())
                .map(|&b| b as usize)
                .sum();
            assert_eq!(marked, 900);

            for join in &mut joins {
                join.reset();
            }
        }

        Ok(())
    }
}
