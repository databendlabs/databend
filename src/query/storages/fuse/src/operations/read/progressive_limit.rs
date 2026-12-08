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

//! Progressive concurrency gate for unordered `LIMIT` scans.
//!
//! Without throttling, a Fuse scan launches up to `max_io_requests` (64)
//! parallel block reads per node at `t = 0`. For selective or small `LIMIT`
//! queries whose first block already satisfies the limit, the remaining 63*N
//! object-storage reads are wasted work.
//!
//! [`ProgressiveLimitGate`] applies barrier-free slow start: it begins with an
//! in-flight budget of 1 block and doubles `budget` (up to `max_concurrency`)
//! whenever a block finishes decoding without triggering
//! [`RuntimeScanFilters::is_finished`]. Dense `LIMIT` queries stop after the
//! first block, while sparse or 0-row scans ramp to full I/O concurrency in
//! ~2 round-trips without waiting on wave stragglers.

use std::sync::Arc;

use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use parking_lot::Mutex;
use tokio::sync::watch;

struct GateState {
    in_flight: usize,
    budget: usize,
}

pub struct ProgressiveLimitGate {
    max_concurrency: usize,
    runtime_scan_filters: RuntimeScanFilters,
    state: Mutex<GateState>,
    state_tx: watch::Sender<u64>,
}

impl ProgressiveLimitGate {
    pub fn new(max_concurrency: usize, runtime_scan_filters: RuntimeScanFilters) -> Arc<Self> {
        let (state_tx, _) = watch::channel(0u64);
        Arc::new(Self {
            max_concurrency: max_concurrency.max(1),
            runtime_scan_filters,
            state: Mutex::new(GateState {
                in_flight: 0,
                budget: 1,
            }),
            state_tx,
        })
    }

    /// Wait for an in-flight block slot, or return `None` once the LIMIT filter
    /// marks the scan finished.
    pub async fn acquire(self: &Arc<Self>) -> Option<ProgressiveLimitPermit> {
        loop {
            if self.runtime_scan_filters.is_finished() {
                return None;
            }
            // Subscribe before inspecting state so no wakeup between checking
            // and awaiting can be missed.
            let mut state_rx = self.state_tx.subscribe();
            let rechecks = self.runtime_scan_filters.recheck_notified();

            {
                if self.runtime_scan_filters.is_finished() {
                    return None;
                }
                let mut state = self.state.lock();
                if state.in_flight < state.budget {
                    state.in_flight += 1;
                    return Some(ProgressiveLimitPermit {
                        gate: self.clone(),
                        completed: false,
                    });
                }
            }

            if rechecks.is_empty() {
                let _ = state_rx.changed().await;
            } else {
                tokio::select! {
                    _ = state_rx.changed() => {}
                    _ = futures::future::select_all(rechecks) => {}
                }
            }
        }
    }

    fn release(&self, completed: bool) {
        {
            let mut state = self.state.lock();
            state.in_flight = state.in_flight.saturating_sub(1);
            if completed && state.budget < self.max_concurrency {
                state.budget = state.budget.saturating_mul(2).min(self.max_concurrency);
            }
        }
        self.state_tx
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }
}

/// RAII slot guarding one in-flight block through read and deserialization.
pub struct ProgressiveLimitPermit {
    gate: Arc<ProgressiveLimitGate>,
    completed: bool,
}

impl ProgressiveLimitPermit {
    /// Mark this block as fully decoded and consumed downstream without
    /// satisfying the LIMIT, allowing the gate to ramp concurrency.
    pub fn mark_completed(&mut self) {
        self.completed = true;
    }
}

impl Drop for ProgressiveLimitPermit {
    fn drop(&mut self) {
        self.gate.release(self.completed);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_catalog::runtime_filter_info::RuntimeLimitFilter;

    use super::*;

    fn make_gate(max_concurrency: usize) -> (Arc<ProgressiveLimitGate>, Arc<RuntimeLimitFilter>) {
        let limit = Arc::new(RuntimeLimitFilter::new());
        let mut filters = RuntimeScanFilters::default();
        filters.push(limit.clone());
        (ProgressiveLimitGate::new(max_concurrency, filters), limit)
    }

    #[tokio::test]
    async fn test_wave1_stops_waiters_when_limit_finishes() {
        let (gate, limit) = make_gate(16);
        let p1 = gate.acquire().await.expect("wave 1 permit");
        let acquired = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..4 {
            let g = gate.clone();
            let a = acquired.clone();
            handles.push(databend_common_base::runtime::spawn(async move {
                if let Some(_p) = g.acquire().await {
                    a.fetch_add(1, Ordering::SeqCst);
                }
            }));
        }

        tokio::task::yield_now().await;
        assert_eq!(acquired.load(Ordering::SeqCst), 0);

        // Limit satisfied during wave 1: finish wakes every waiter with None.
        limit.finish();
        for h in handles {
            h.await.unwrap();
        }
        assert_eq!(acquired.load(Ordering::SeqCst), 0);
        drop(p1);
        assert_eq!(gate.state.lock().in_flight, 0);
    }

    #[tokio::test]
    async fn test_slow_start_ramps_without_wave_barrier() {
        let (gate, _limit) = make_gate(10);

        // Initial budget = 1; completing 1 block doubles budget to 2.
        let mut p1 = gate.acquire().await.unwrap();
        assert_eq!(gate.state.lock().budget, 1);
        p1.mark_completed();
        drop(p1);
        assert_eq!(gate.state.lock().budget, 2);

        // Acquire 2; completing just the first doubles budget to 4 immediately
        // without waiting on the second straggler.
        let mut p2a = gate.acquire().await.unwrap();
        let mut p2b = gate.acquire().await.unwrap();
        p2a.mark_completed();
        drop(p2a);
        assert_eq!(gate.state.lock().budget, 4);

        // Completing the second doubles budget to 8; one more caps at 10.
        p2b.mark_completed();
        drop(p2b);
        assert_eq!(gate.state.lock().budget, 8);

        let mut p3 = gate.acquire().await.unwrap();
        p3.mark_completed();
        drop(p3);
        assert_eq!(gate.state.lock().budget, 10);
        assert_eq!(gate.state.lock().in_flight, 0);
    }

    #[tokio::test]
    async fn test_cancel_drop_releases_without_ramping() {
        let (gate, _limit) = make_gate(8);
        let p = gate.acquire().await.unwrap();
        // Dropped without mark_completed (e.g., cancelled or pruned mid-read).
        drop(p);
        assert_eq!(gate.state.lock().in_flight, 0);
        assert_eq!(gate.state.lock().budget, 1);
        // Subsequent acquire still succeeds cleanly.
        let p2 = gate.acquire().await.unwrap();
        drop(p2);
    }
}
