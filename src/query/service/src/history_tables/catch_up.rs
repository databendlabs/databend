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

// Must fit in memory without relying on retries: a busy deployment writes about 5 MB per
// batch, and batches get several times larger when `log_history` is loaded slowly.
const MAX_BATCHES: u64 = 512;
const MIN_BATCHES: u64 = 64;
// Retrying a size that has failed can hit the memory limit of the whole process.
const SUCCESSES_TO_GROW: u32 = 32;

#[derive(Debug)]
pub struct CatchUpWindow {
    batches: u64,
    successes: u32,
}

impl Default for CatchUpWindow {
    fn default() -> Self {
        Self {
            batches: MAX_BATCHES,
            successes: 0,
        }
    }
}

impl CatchUpWindow {
    pub fn end(&self, begin: u64, head: u64) -> u64 {
        head.min(begin.saturating_add(self.batches))
    }

    pub fn on_success(&mut self, batches: u64) {
        if batches < self.batches || self.batches == MAX_BATCHES {
            return;
        }
        self.successes += 1;
        if self.successes == SUCCESSES_TO_GROW {
            self.successes = 0;
            self.batches = (self.batches * 2).min(MAX_BATCHES);
        }
    }

    pub fn on_failure(&mut self, batches: u64) {
        self.successes = 0;
        // Fewer batches than the window may have been available.
        self.batches = (batches / 2).max(MIN_BATCHES);
    }
}
