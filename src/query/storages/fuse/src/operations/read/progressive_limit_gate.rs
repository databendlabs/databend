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

use std::pin::pin;
use std::sync::Arc;

use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use parking_lot::Mutex;
use tokio::sync::Notify;

/// Row-limit threshold (`limit + offset`) below which scans and pruning use
/// progressive wave dispatch instead of launching full parallelism eagerly.
pub const PROGRESSIVE_LIMIT_THRESHOLD: usize = 10_000;

/// Blocks let through one at a time once the emitted rows reach the limit,
/// see [`ProgressiveLimitGate`].
const EMITTED_ROW_THROTTLE_GRACE_BLOCKS: usize = 2;

/// Whether a scan or pruning pipeline should use progressive wave dispatch.
///
/// Disabled for `EXPLAIN` dry runs (which must collect full statistics) and
/// for runtime TopN scans (which intentionally schedule ranked batches).
pub fn should_use_progressive_limit(
    runtime_scan_filters: &RuntimeScanFilters,
    dry_run: bool,
) -> bool {
    !dry_run
        && runtime_scan_filters.preferred_filter().is_none()
        && runtime_scan_filters
            .row_limit()
            .is_some_and(|limit| limit <= PROGRESSIVE_LIMIT_THRESHOLD)
}

/// Reorders segments or partitions for unordered `LIMIT` queries: the newest entry
/// first, then a bit-reversal (Van der Corput) walk that samples the whole range
/// (`~n/2`, `~3n/4`, `~n/4`, ...). A cluster of matching rows covering a fraction
/// `f` of the entries is hit within `O(1/f)` probes wherever it is.
pub fn reorder_for_progressive_limit<T>(items: &mut Vec<T>) {
    let n = items.len();
    if n <= 2 {
        items.reverse();
        return;
    }
    let bits = usize::BITS - (n - 1).leading_zeros();
    let mut slots: Vec<Option<T>> = items.drain(..).map(Some).collect();
    items.extend(
        (0..1usize << bits)
            .map(|k| k.reverse_bits() >> (usize::BITS - bits))
            .filter(|&rev| rev < n)
            .filter_map(|rev| slots[n - 1 - rev].take()),
    );
}

/// Concurrency ramp (`1 -> 2 -> 4 -> ... -> max`) for low-`LIMIT` scans.
///
/// The first wave reads a single block, so a selective `LIMIT` stops after one or two
/// blocks instead of launching every Parquet read at once. Blocks that do not satisfy
/// the limit double the concurrency. Once the emitted rows reach `row_limit`, the gate
/// lets one block through at a time for a few blocks, giving `TransformLimit` the time
/// to finish the scan; after that, a filter downstream discarded the rows and the ramp
/// resumes.
pub struct ProgressiveLimitGate {
    max_concurrency: usize,
    row_limit: Option<usize>,
    state: Mutex<GateState>,
    notify: Notify,
}

#[derive(Default)]
struct GateState {
    active: usize,
    completed: usize,
    emitted_rows: usize,
    throttled: usize,
}

pub struct ProgressiveLimitPermit {
    gate: Arc<ProgressiveLimitGate>,
    emitted_rows: usize,
}

impl ProgressiveLimitPermit {
    /// Records rows of this block emitted downstream (after prewhere).
    pub fn record_emitted_rows(&mut self, rows: usize) {
        self.emitted_rows += rows;
    }
}

impl ProgressiveLimitGate {
    pub fn new(max_concurrency: usize, row_limit: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            max_concurrency: max_concurrency.max(1),
            row_limit,
            state: Mutex::new(GateState::default()),
            notify: Notify::new(),
        })
    }

    fn should_throttle(&self, state: &GateState) -> bool {
        self.row_limit
            .is_some_and(|limit| limit > 0 && state.emitted_rows >= limit)
            && state.throttled < EMITTED_ROW_THROTTLE_GRACE_BLOCKS
    }

    fn allowed(&self, state: &GateState) -> usize {
        if self.should_throttle(state) {
            return 1;
        }
        let completed = state.completed.min(self.max_concurrency);
        (completed + 1)
            .next_power_of_two()
            .min(self.max_concurrency)
    }

    /// Waits for a slot; `None` once `runtime_scan_filters` finishes the scan.
    pub async fn acquire(
        self: &Arc<Self>,
        runtime_scan_filters: &RuntimeScanFilters,
    ) -> Option<ProgressiveLimitPermit> {
        loop {
            // Register before checking the state so a released slot cannot be missed.
            let mut released = pin!(self.notify.notified());
            released.as_mut().enable();
            if runtime_scan_filters.is_finished() {
                return None;
            }
            {
                let mut state = self.state.lock();
                if state.active < self.allowed(&state) {
                    state.active += 1;
                    return Some(ProgressiveLimitPermit {
                        gate: self.clone(),
                        emitted_rows: 0,
                    });
                }
            }
            runtime_scan_filters.run_until_finished(released).await?;
        }
    }
}

impl Drop for ProgressiveLimitPermit {
    fn drop(&mut self) {
        {
            let mut state = self.gate.state.lock();
            state.active -= 1;
            state.emitted_rows += self.emitted_rows;
            if self.gate.should_throttle(&state) {
                state.throttled += 1;
            } else {
                state.completed += 1;
            }
        }
        self.gate.notify.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use databend_common_catalog::runtime_filter_info::RuntimeLimitFilter;

    use super::*;

    #[tokio::test]
    async fn progressive_gate_ramps_exponentially_and_cancels_on_finish() {
        let limit_filter = Arc::new(RuntimeLimitFilter::with_limit(50));
        let mut filters = RuntimeScanFilters::default();
        filters.push(limit_filter.clone());
        assert!(should_use_progressive_limit(&filters, false));
        assert!(!should_use_progressive_limit(&filters, true));

        let gate = ProgressiveLimitGate::new(8, Some(50));

        // Wave 1: only 1 permit can be active while completed == 0.
        let p1 = gate.acquire(&filters).await.unwrap();
        let blocked = tokio::time::timeout(Duration::from_millis(20), gate.acquire(&filters)).await;
        assert!(blocked.is_err(), "second permit must wait during wave 1");

        // Dropping p1 with 0 emitted rows advances completed -> 1, unlocking wave 2 (2 active).
        drop(p1);
        let p2 = gate.acquire(&filters).await.unwrap();
        let p3 = gate.acquire(&filters).await.unwrap();

        // A third concurrent acquire must block until a permit drops or limit finishes.
        let gate_clone = gate.clone();
        let filters_clone = filters.clone();
        let waiter = databend_common_base::runtime::spawn(async move {
            gate_clone.acquire(&filters_clone).await
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!waiter.is_finished());

        limit_filter.finish();
        let res = tokio::time::timeout(Duration::from_millis(200), waiter)
            .await
            .unwrap()
            .unwrap();
        assert!(
            res.is_none(),
            "waiter must cancel immediately when RuntimeLimitFilter finishes"
        );
        drop(p2);
        drop(p3);
    }

    #[tokio::test]
    async fn progressive_gate_throttles_on_emitted_rows_then_resumes_ramp() {
        let limit_filter = Arc::new(RuntimeLimitFilter::with_limit(50));
        let mut filters = RuntimeScanFilters::default();
        filters.push(limit_filter);

        let gate = ProgressiveLimitGate::new(8, Some(50));

        // Wave 1 emits 500 rows (>= limit 50): next wave stays clamped to 1.
        let mut p1 = gate.acquire(&filters).await.unwrap();
        p1.record_emitted_rows(500);
        drop(p1);

        let p2 = gate.acquire(&filters).await.unwrap();
        let blocked = tokio::time::timeout(Duration::from_millis(20), gate.acquire(&filters)).await;
        assert!(
            blocked.is_err(),
            "gate must hold concurrency at 1 while emitted rows satisfy limit"
        );
        drop(p2);

        // After 2 grace blocks without Limit finishing (e.g. residual Filter dropped all rows),
        // normal exponential ramp resumes.
        let p3 = gate.acquire(&filters).await.unwrap();
        drop(p3);
        let p4 = gate.acquire(&filters).await.unwrap();
        let p5 = gate.acquire(&filters).await.unwrap();
        drop(p4);
        drop(p5);
    }

    #[test]
    fn reorder_for_progressive_limit_is_bijection_and_newest_first() {
        for n in [0, 1, 2, 3, 7, 8, 9, 64, 545] {
            let mut v: Vec<usize> = (0..n).collect();
            reorder_for_progressive_limit(&mut v);
            assert_eq!(v.len(), n);
            if n > 0 {
                assert_eq!(v[0], n - 1, "must probe newest entry first for n={n}");
            }
            let mut sorted = v.clone();
            sorted.sort_unstable();
            assert_eq!(sorted, (0..n).collect::<Vec<_>>());
        }

        // For n=545, the first 6 entries should cover all quartiles.
        let mut v: Vec<usize> = (0..545).collect();
        reorder_for_progressive_limit(&mut v);
        let first6 = &v[..6];
        assert!(first6.iter().any(|&x| x >= 450));
        assert!(first6.iter().any(|&x| (250..450).contains(&x)));
        assert!(first6.iter().any(|&x| (100..250).contains(&x)));
        assert!(first6.iter().any(|&x| x < 100));
    }
}
