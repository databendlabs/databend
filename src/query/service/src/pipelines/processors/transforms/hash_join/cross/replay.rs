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
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use crate::pipelines::processors::transforms::hash_join::common::SpillMetadata;
use crate::pipelines::processors::transforms::hash_join::memory::BasicHashJoinState;

/// Probe data that every round reads again.
#[derive(Clone)]
pub(super) enum ProbeSource {
    File(SpillMetadata),
    /// Rows without columns, which Parquet cannot store.
    Rows(usize),
}

#[derive(Default)]
struct Replay {
    /// Build files no processor has opened yet.
    build: VecDeque<SpillMetadata>,
    /// Build row groups no round has loaded yet, those of opened files included.
    unread_build_row_groups: usize,
    probe: Vec<ProbeSource>,
    /// The next entry of `probe` to read in this round.
    next_probe: usize,
    /// Rounds opened so far.
    rounds: usize,
    finished: bool,
}

/// The spill state shared by all processors of one cross join.
///
/// Without keys there is nothing to partition by. The join instead runs in rounds: each round
/// loads some of the build row groups and probes them with the whole probe side.
#[derive(Default)]
pub struct CrossReplayState {
    spilled: AtomicBool,
    replay: Mutex<Replay>,
}

impl CrossReplayState {
    fn replay(&self) -> MutexGuard<'_, Replay> {
        self.replay.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn is_spilled(&self) -> bool {
        self.spilled.load(Ordering::Acquire)
    }

    pub(super) fn set_spilled(&self) {
        self.spilled.store(true, Ordering::Release);
    }

    pub(super) fn add_build_file(&self, file: SpillMetadata) {
        let mut replay = self.replay();
        replay.unread_build_row_groups += file.row_groups.len();
        replay.build.push_back(file);
    }

    pub(super) fn add_probe_source(&self, source: ProbeSource) {
        self.replay().probe.push(source);
    }

    /// Enters round `round`, or returns false if every pair has been joined. A barrier separates
    /// the rounds, so the first processor to enter can drop the chunks of the previous one.
    pub(super) fn enter_round(&self, round: usize, basic_state: &BasicHashJoinState) -> bool {
        let mut replay = self.replay();
        if replay.rounds == round {
            replay.rounds += 1;
            replay.next_probe = 0;
            replay.finished = replay.unread_build_row_groups == 0 || replay.probe.is_empty();
            basic_state.reset();
        }
        !replay.finished
    }

    pub(super) fn steal_build_file(&self) -> Option<SpillMetadata> {
        self.replay().build.pop_front()
    }

    pub(super) fn finish_build_row_group(&self) {
        self.replay().unread_build_row_groups -= 1;
    }

    pub(super) fn steal_probe_source(&self) -> Option<ProbeSource> {
        let mut replay = self.replay();
        let source = replay.probe.get(replay.next_probe).cloned()?;
        replay.next_probe += 1;
        Some(source)
    }
}
