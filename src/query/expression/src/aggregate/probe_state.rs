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

use std::ops::Index;
use std::ops::IndexMut;

use super::BATCH_SIZE;
use super::StateAddr;
use super::row_ptr::RowPtr;

pub type SelectVector = [RowID; BATCH_SIZE];

/// Maximum distinct groups per batch tracked in [`ProbeState::dense_group_places`].
pub const MAX_DENSE_GROUPS: usize = 64;

/// ProbeState is the state to probe HT
/// It could be reuse during multiple probe process
#[derive(Debug)]
pub struct ProbeState {
    pub(super) group_hashes: [u64; BATCH_SIZE],
    pub(super) addresses: [RowPtr; BATCH_SIZE],
    /// The ids of the rows of the groups a probe round found or created, decoded into
    /// `addresses` and `state_places` once the round has matched every row.
    pub(super) row_ids: [u64; BATCH_SIZE],
    pub(super) page_index: [usize; BATCH_SIZE],
    /// The states of the groups of the rows: a probe sets them with `addresses`.
    pub(super) state_places: [StateAddr; BATCH_SIZE],
    /// Per-row dense group index (`0..dense_group_count`) when a batch touches at most
    /// [`MAX_DENSE_GROUPS`] distinct groups.
    pub(super) dense_group_ids: [u8; BATCH_SIZE],
    /// Distinct group state addresses present in the current batch (`0..dense_group_count`).
    pub(super) dense_group_places: [StateAddr; MAX_DENSE_GROUPS],
    pub(super) dense_group_count: usize,

    pub(super) empty_vector: SelectVector,

    pub(super) group_compare_vector: [RowID; BATCH_SIZE],
    pub(super) no_match_vector: [RowID; BATCH_SIZE],
    pub(super) slots: [usize; BATCH_SIZE],
    // The rows that created a group, set when probing with source states.
    pub(super) new_groups: [bool; BATCH_SIZE],

    pub(super) partition_entries: Vec<(u16, SelectVector)>,
}

impl Default for ProbeState {
    fn default() -> Self {
        Self {
            group_hashes: [0; BATCH_SIZE],
            addresses: [RowPtr::null(); BATCH_SIZE],
            row_ids: [0; BATCH_SIZE],
            page_index: [0; BATCH_SIZE],
            state_places: [StateAddr::null(); BATCH_SIZE],
            dense_group_ids: [0; BATCH_SIZE],
            dense_group_places: [StateAddr::null(); MAX_DENSE_GROUPS],
            dense_group_count: 0,
            group_compare_vector: [RowID::default(); BATCH_SIZE],
            no_match_vector: [RowID::default(); BATCH_SIZE],
            empty_vector: [RowID::default(); BATCH_SIZE],
            slots: [0; BATCH_SIZE],
            new_groups: [false; BATCH_SIZE],
            partition_entries: vec![],
        }
    }
}

unsafe impl Send for ProbeState {}
unsafe impl Sync for ProbeState {}

impl ProbeState {
    /// A state like `default()`, built in place on the heap without moving its arrays through
    /// the stack.
    pub fn new_boxed() -> Box<ProbeState> {
        let mut state = Box::<ProbeState>::new_zeroed();
        // SAFETY: all zeros is the value `default()` gives every field but `partition_entries`:
        // hashes, ids, indices and slots of 0, null row and state addresses, rows of
        // `RowID(0)` and `false`. Write that one before the box is taken as initialized.
        unsafe {
            std::ptr::addr_of_mut!((*state.as_mut_ptr()).partition_entries).write(Vec::new());
            state.assume_init()
        }
    }

    pub(super) fn reset_partitions(&mut self, partition_count: usize) {
        if partition_count > self.partition_entries.capacity() {
            self.partition_entries
                .reserve(partition_count - self.partition_entries.capacity());
        }
        unsafe {
            self.partition_entries.set_len(partition_count);
        }
        for (count, _) in &mut self.partition_entries {
            *count = 0;
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RowID(pub u16);

impl RowID {
    #[inline]
    pub fn to_usize(self) -> usize {
        self.0 as usize
    }
}

impl<T> Index<RowID> for [T] {
    type Output = T;

    fn index(&self, index: RowID) -> &T {
        let i = index.0 as usize;
        debug_assert!(
            i < self.len(),
            "RowID out of bounds: index={} len={}",
            i,
            self.len()
        );
        unsafe { self.get_unchecked(i) }
    }
}

impl<T> IndexMut<RowID> for [T] {
    fn index_mut(&mut self, index: RowID) -> &mut T {
        let i = index.0 as usize;
        debug_assert!(
            i < self.len(),
            "RowID out of bounds: index={} len={}",
            i,
            self.len()
        );
        unsafe { self.get_unchecked_mut(i) }
    }
}

impl<T> Index<RowID> for Vec<T> {
    type Output = T;

    fn index(&self, index: RowID) -> &T {
        let i = index.0 as usize;
        debug_assert!(
            i < self.len(),
            "RowID out of bounds: index={} len={}",
            i,
            self.len()
        );
        unsafe { self.get_unchecked(i) }
    }
}

impl From<usize> for RowID {
    fn from(v: usize) -> Self {
        RowID(v as u16)
    }
}
