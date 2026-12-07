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

use std::sync::Arc;

use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use parking_lot::Mutex;
use tokio::sync::Notify;

/// Row-limit threshold (`limit + offset`) below which scans and pruning use
/// progressive wave dispatch instead of launching full parallelism eagerly.
pub const PROGRESSIVE_LIMIT_THRESHOLD: usize = 10_000;

/// Maximum number of grace blocks held at concurrency 1 once emitted rows
/// already reach `row_limit`, giving downstream `TransformLimit` time to
/// consume buffered batches from `Resize` and fire `RuntimeLimitFilter::finish()`
/// without launching speculative waves `2 -> 4 -> 8`. If a residual downstream
/// `Filter` discards those rows, normal exponential ramp resumes after the grace
/// blocks so there is zero deadlock or slowdown.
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

/// Reorders segments or partitions using a newest-biased Van der Corput
/// (dyadic bit-reversal) permutation for unordered `LIMIT` queries.
///
/// Always probes the newest entry (`n - 1`) first (ideal for `status = 'active'`
/// or recent data at the tail of append-only tables), then samples uniformly
/// across the full range (`~n/2`, `~3n/4`, `~n/4`, ...). Any matching cluster
/// of fraction `f` anywhere in the table (beginning, middle, or end) is hit
/// within `O(1/f)` probes instead of scanning up to `(1 - f) * n` cold entries.
pub fn reorder_for_progressive_limit<T>(items: &mut Vec<T>) {
    let n = items.len();
    if n <= 2 {
        items.reverse();
        return;
    }

    let bits = (usize::BITS - (n - 1).leading_zeros()).max(1);
    let max_val = 1usize << bits;
    let mut slots: Vec<Option<T>> = items.drain(..).map(Some).collect();
    let mut out = Vec::with_capacity(n);
    for k in 0..max_val {
        let rev = k.reverse_bits() >> (usize::BITS - bits);
        if rev < n {
            if let Some(item) = slots[n - 1 - rev].take() {
                out.push(item);
            }
        }
    }
    *items = out;
}

/// Exponential concurrency ramp-up gate (`1 -> 2 -> 4 -> 8 -> ... -> max`)
/// for low-`LIMIT` scans.
///
/// Wave 1 probes a single block so selective or high-hit-rate `LIMIT` queries
/// stop after reading 1-2 blocks instead of eagerly launching 48-64 parallel
/// Parquet reads. Empty/under-limit blocks ramp concurrency exponentially up to
/// `max_concurrency`, while once emitted rows reach `row_limit` concurrency
/// briefly clamps back to `1` so downstream `TransformLimit` can finish without
/// speculative overshoot.
pub struct ProgressiveLimitGate {
    initial: usize,
    max_concurrency: usize,
    row_limit: Option<usize>,
    state: Mutex<GateState>,
    notify: Notify,
}

struct GateState {
    active: usize,
    completed: usize,
    emitted_rows: usize,
    throttle_grace: usize,
}

pub struct ProgressiveLimitPermit {
    gate: Arc<ProgressiveLimitGate>,
    emitted_rows: usize,
}

impl ProgressiveLimitPermit {
    /// Record rows actually emitted downstream by this block (after prewhere).
    #[inline]
    pub fn record_emitted_rows(&mut self, rows: usize) {
        self.emitted_rows = self.emitted_rows.saturating_add(rows);
    }
}

impl ProgressiveLimitGate {
    pub fn new(initial: usize, max_concurrency: usize, row_limit: Option<usize>) -> Arc<Self> {
        let max_concurrency = max_concurrency.max(1);
        let initial = initial.clamp(1, max_concurrency);
        Arc::new(Self {
            initial,
            max_concurrency,
            row_limit,
            state: Mutex::new(GateState {
                active: 0,
                completed: 0,
                emitted_rows: 0,
                throttle_grace: 0,
            }),
            notify: Notify::new(),
        })
    }

    #[inline]
    fn should_throttle(&self, state: &GateState) -> bool {
        self.row_limit
            .is_some_and(|limit| limit > 0 && state.emitted_rows >= limit)
            && state.throttle_grace < EMITTED_ROW_THROTTLE_GRACE_BLOCKS
    }

    #[inline]
    fn allowed(&self, state: &GateState) -> usize {
        if self.should_throttle(state) {
            return 1;
        }
        if state.completed >= self.max_concurrency {
            return self.max_concurrency;
        }
        let step = state.completed.saturating_add(1).next_power_of_two();
        step.max(self.initial).min(self.max_concurrency)
    }

    /// Wait until a concurrency slot opens or `runtime_scan_filters` finishes.
    ///
    /// Returns `None` once `runtime_scan_filters.is_finished()` is true so
    /// waiting workers exit immediately without starting more I/O.
    pub async fn acquire(
        self: &Arc<Self>,
        runtime_scan_filters: &RuntimeScanFilters,
    ) -> Option<ProgressiveLimitPermit> {
        loop {
            if runtime_scan_filters.is_finished() {
                return None;
            }

            // Register waiter notifications before inspecting state to avoid
            // any lost wakeup between state check and awaiting.
            let gate_notified = self.notify.notified();
            tokio::pin!(gate_notified);
            gate_notified.as_mut().enable();

            let rechecks = runtime_scan_filters.recheck_notified();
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

            if rechecks.is_empty() {
                gate_notified.await;
            } else {
                tokio::select! {
                    _ = gate_notified => {}
                    _ = futures::future::select_all(rechecks) => {}
                }
            }
        }
    }
}

impl Drop for ProgressiveLimitPermit {
    fn drop(&mut self) {
        {
            let mut state = self.gate.state.lock();
            state.active = state.active.saturating_sub(1);
            if self.emitted_rows > 0 {
                state.emitted_rows = state.emitted_rows.saturating_add(self.emitted_rows);
            }
            if self.gate.should_throttle(&state) {
                state.throttle_grace += 1;
            } else {
                state.completed = state.completed.saturating_add(1);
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

        let gate = ProgressiveLimitGate::new(1, 8, Some(50));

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

        let gate = ProgressiveLimitGate::new(1, 8, Some(50));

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
