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

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;

use databend_common_base::hints::assume;
use databend_common_column::buffer::Buffer;
use databend_common_exception::Result;
use databend_common_expression::ColumnVec;
use databend_common_expression::DataBlock;
use databend_common_expression::types::DataType;
use databend_common_pipeline::core::check_interrupt;

use crate::pipelines::processors::transforms::hash_join::common::CStyleCell;
use crate::pipelines::processors::transforms::hash_join::hashtable::HashJoinHashTable;
use crate::pipelines::processors::transforms::hash_join_table::RowPtr;

pub struct BasicHashJoinState {
    pub mutex: Mutex<()>,
    pub build_rows: CStyleCell<usize>,
    pub projected_row_bytes: CStyleCell<usize>,
    pub columns_finalized: AtomicBool,
    pub chunks: CStyleCell<Vec<DataBlock>>,
    pub columns: CStyleCell<Vec<ColumnVec>>,
    pub column_types: CStyleCell<Vec<DataType>>,
    pub build_queue: CStyleCell<VecDeque<usize>>,

    pub arenas: CStyleCell<Vec<Vec<u8>>>,
    pub hash_table: CStyleCell<HashJoinHashTable>,

    pub scan_map: CStyleCell<Vec<Vec<u8>>>,
    /// Why the mark of each build row is NULL, if it is. Only a LEFT MARK join fills it.
    pub mark_nulls: CStyleCell<Vec<Vec<u8>>>,
    pub scan_queue: CStyleCell<VecDeque<usize>>,
    pub broadcast_row_ids: CStyleCell<Vec<Buffer<u64>>>,
}

impl BasicHashJoinState {
    pub fn create() -> Self {
        BasicHashJoinState {
            mutex: Mutex::new(()),
            build_rows: CStyleCell::new(0),
            projected_row_bytes: CStyleCell::new(0),
            columns_finalized: AtomicBool::new(false),
            chunks: CStyleCell::new(Vec::new()),
            columns: CStyleCell::new(Vec::new()),
            column_types: CStyleCell::new(Vec::new()),
            build_queue: CStyleCell::new(VecDeque::new()),
            arenas: CStyleCell::new(Vec::new()),
            hash_table: CStyleCell::new(HashJoinHashTable::Null),
            scan_map: CStyleCell::new(Vec::new()),
            mark_nulls: CStyleCell::new(Vec::new()),
            scan_queue: CStyleCell::new(VecDeque::new()),
            broadcast_row_ids: CStyleCell::new(Vec::new()),
        }
    }

    /// Clears the state for the next build and returns the rows it held.
    pub fn take_chunks(&self) -> Vec<DataBlock> {
        let locked = self.mutex.lock();
        let _locked = locked.unwrap_or_else(PoisonError::into_inner);

        self.columns_finalized.store(false, Ordering::Release);
        *self.build_rows.as_mut() = 0;
        *self.projected_row_bytes.as_mut() = 0;
        self.columns.as_mut().clear();
        self.column_types.as_mut().clear();
        self.arenas.as_mut().clear();
        self.build_queue.as_mut().clear();
        self.scan_map.as_mut().clear();
        self.mark_nulls.as_mut().clear();
        self.scan_queue.as_mut().clear();
        self.broadcast_row_ids.as_mut().clear();
        *self.hash_table.as_mut() = HashJoinHashTable::Null;
        std::mem::take(self.chunks.as_mut())
    }

    pub fn reset(&self) {
        drop(self.take_chunks());
    }

    #[inline]
    pub fn projected_row_bytes(&self) -> usize {
        if self.columns_finalized.load(Ordering::Acquire) {
            *self.projected_row_bytes
        } else {
            0
        }
    }

    /// The `scan_map` byte of a build row, shared by the threads that probe.
    #[inline]
    pub(super) fn scan_flag(&self, row_ptr: RowPtr) -> &AtomicU8 {
        atomic_flag(&self.scan_map, row_ptr)
    }

    /// The `mark_nulls` byte of a build row, shared by the threads that probe.
    #[inline]
    pub(super) fn mark_null_flag(&self, row_ptr: RowPtr) -> &AtomicU8 {
        atomic_flag(&self.mark_nulls, row_ptr)
    }

    #[inline]
    pub fn take_build_block(&self, row_ptrs: &[RowPtr]) -> Option<DataBlock> {
        (!self.columns.is_empty()).then(|| {
            DataBlock::take_column_vec(
                self.columns.as_slice(),
                self.column_types.as_slice(),
                row_ptrs,
            )
        })
    }

    pub fn collect_scan_rows<const MATCH_FLAG: u8>(
        &self,
        scan_progress: &mut Option<(usize, usize)>,
        scan_idx: &mut Vec<RowPtr>,
        max_rows: usize,
    ) -> Result<()> {
        scan_idx.reserve(max_rows.saturating_sub(scan_idx.len()));
        while let Some((chunk_idx, row_idx)) = scan_progress.take() {
            check_interrupt()?;

            let scan_map = &self.scan_map[chunk_idx];
            let remain_rows = (max_rows - scan_idx.len()).min(scan_map.len() - row_idx);

            for idx in (row_idx..scan_map.len()).take(remain_rows) {
                assume(idx < scan_map.len());
                assume(scan_idx.len() < scan_idx.capacity());

                if scan_map[idx] == MATCH_FLAG {
                    scan_idx.push(RowPtr {
                        chunk_index: chunk_idx as u32,
                        row_index: idx as u32,
                    });
                }
            }

            let new_row_idx = row_idx + remain_rows;
            *scan_progress = if new_row_idx >= scan_map.len() {
                self.steal_scan_chunk_index()
            } else {
                Some((chunk_idx, new_row_idx))
            };

            if scan_idx.len() >= max_rows {
                break;
            }
        }
        Ok(())
    }

    pub(crate) fn push_chunk(&self, chunk: DataBlock) {
        let locked = self.mutex.lock();
        let _locked = locked.unwrap_or_else(PoisonError::into_inner);

        *self.build_rows.as_mut() += chunk.num_rows();
        let chunk_index = self.chunks.len();
        self.chunks.as_mut().push(chunk);
        self.build_queue.as_mut().push_back(chunk_index);
        self.scan_map.as_mut().push(vec![]);
        self.mark_nulls.as_mut().push(vec![]);
        self.scan_queue.as_mut().push_back(chunk_index);
        self.broadcast_row_ids.as_mut().push(Buffer::default());
    }

    /// Takes back the last chunk added by `push_chunk`.
    pub(crate) fn pop_chunk(&self) -> Option<DataBlock> {
        let locked = self.mutex.lock();
        let _locked = locked.unwrap_or_else(PoisonError::into_inner);

        let chunk = self.chunks.as_mut().pop()?;
        *self.build_rows.as_mut() -= chunk.num_rows();
        self.build_queue.as_mut().pop_back();
        self.scan_map.as_mut().pop();
        self.mark_nulls.as_mut().pop();
        self.scan_queue.as_mut().pop_back();
        self.broadcast_row_ids.as_mut().pop();
        Some(chunk)
    }

    pub fn steal_scan_chunk_index(&self) -> Option<(usize, usize)> {
        let locked = self.mutex.lock();
        let _locked = locked.unwrap_or_else(PoisonError::into_inner);
        self.scan_queue.as_mut().pop_front().map(|x| (x, 0))
    }

    pub fn steal_chunk_index(&self) -> Option<usize> {
        let locked = self.mutex.lock();
        let _locked = locked.unwrap_or_else(PoisonError::into_inner);
        self.build_queue.as_mut().pop_front()
    }
}

#[inline]
fn atomic_flag(flags: &[Vec<u8>], row_ptr: RowPtr) -> &AtomicU8 {
    let chunk = &flags[row_ptr.chunk_index as usize];
    let row = row_ptr.row_index as usize;
    assert!(row < chunk.len());
    // Safety: `row` is in bounds, and the heap pointer comes from the `Vec` without a reference to
    // its bytes. While a join that uses these flags probes, the lengths are frozen and every
    // access to the bytes is atomic.
    unsafe { AtomicU8::from_ptr(chunk.as_ptr().cast_mut().add(row)) }
}

/// Stores `value` unless the flag already has it, so that threads marking the same build row do
/// not keep taking its cache line from each other.
#[inline]
pub(super) fn set_flag(flag: &AtomicU8, value: u8) {
    if flag.load(Ordering::Relaxed) != value {
        flag.store(value, Ordering::Relaxed);
    }
}
