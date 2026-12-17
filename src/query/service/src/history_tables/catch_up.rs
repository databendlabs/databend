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
        self.batches = (batches / 2).max(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catch_up(head: u64, fits: u64) -> (u64, u64, u64) {
        let mut window = CatchUpWindow::default();
        let (mut checkpoint, mut transforms, mut failures, mut largest) = (0, 0, 0, 0);
        while checkpoint < head {
            let end = window.end(checkpoint, head);
            assert!(end > checkpoint && end <= head);
            let batches = end - checkpoint;
            transforms += 1;
            assert!(transforms < 1_000_000, "does not converge");
            if batches > fits {
                failures += 1;
                window.on_failure(batches);
            } else {
                window.on_success(batches);
                largest = largest.max(batches);
                checkpoint = end;
            }
        }
        (transforms, failures, largest)
    }

    #[test]
    fn test_window_stays_bounded_while_transforms_succeed() {
        assert_eq!(catch_up(64_000, u64::MAX), (125, 0, 512));
    }

    #[test]
    fn test_window_converges_when_large_transforms_fail() {
        for fits in [1, 3, 10, 63, 511] {
            let (transforms, failures, largest) = catch_up(10_000, fits);
            assert!(largest <= fits);
            assert!(
                failures <= (MAX_BATCHES.ilog2() + transforms as u32 / SUCCESSES_TO_GROW) as u64,
                "fits {fits}: {failures} of {transforms} failed"
            );
        }
    }

    #[test]
    fn test_window_recovers_after_transient_failures() {
        let mut window = CatchUpWindow::default();
        assert_eq!(window.end(100, 110), 110);
        window.on_failure(10);
        assert_eq!(window.end(100, 1000), 105);
        for _ in 0..10 {
            window.on_failure(window.end(100, 1000) - 100);
        }
        assert_eq!(window.end(100, 1000), 101);
        for _ in 0..9 * 32 {
            window.on_success(window.end(100, 1000) - 100);
        }
        assert_eq!(window.end(100, 1000), 612);
    }
}
