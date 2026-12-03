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

//! The `debug_memory_pressure` setting, a debug/testing knob: while a query runs, add external
//! memory pressure to the process memory tracker, as other queries on the node would.
//!
//! The setting is a list of points, e.g. `p30=0,p30.01=0.7`: the injected bytes as a fraction of
//! `max_memory_usage`, by progress in percent (`p`, rows scanned / rows planned to scan) or by
//! milliseconds since the query started (`t`), linear between points, 0 before the first one and
//! the last level after the last one.
//!
//! A thread sets the injected bytes to `min(target, max_memory_usage - process usage)` every
//! 100 ms. The bytes are accounted, not allocated: they are recorded on a `MemStat` of their own
//! under `GLOBAL_MEM_STAT`, so they count toward the global spill checks and the global limit but
//! not toward the query's own `MemStat`. RSS, cgroup memory and the page cache are not squeezed.
//! Everything is given back when the query ends. The query's memory and spill over time are
//! logged by `memory_series`.
//!
//! The injector starts before the query builds its pipeline, which already runs this node's
//! non-root fragments of a distributed query; remote fragments get no injector. With an empty
//! setting, nothing is started.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

use databend_common_base::base::Progress;
use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::LimitMemGuard;
use databend_common_base::runtime::MemStat;
use databend_common_base::runtime::ParentMemStat;
use databend_common_base::runtime::Thread;
use databend_common_base::runtime::ThreadJoinHandle;
use databend_common_base::runtime::ThreadTracker;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::always_callback;
use log::warn;

use crate::sessions::QueryContext;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextSettings;

const TICK: Duration = Duration::from_millis(100);

#[derive(Clone, Copy, PartialEq)]
enum Anchor {
    Progress,
    Time,
}

struct Schedule {
    anchor: Anchor,
    /// `(anchor, level)`, sorted by anchor.
    points: Vec<(f64, f64)>,
}

impl Schedule {
    /// `p30=0,p30.01=0.7`, or with `t` for time; `None` when malformed or mixing `p` and `t`.
    fn parse(text: &str) -> Option<Schedule> {
        let mut anchor = None;
        let mut points = Vec::new();
        for point in text.split(',') {
            let (key, level) = point.trim().split_once('=')?;
            let (point_anchor, x) = match key.split_at_checked(1)? {
                ("p", x) => (Anchor::Progress, x),
                ("t", x) => (Anchor::Time, x),
                _ => return None,
            };
            if *anchor.get_or_insert(point_anchor) != point_anchor {
                return None;
            }
            points.push((x.parse().ok()?, level.parse().ok()?));
        }
        points.sort_by(|a: &(f64, f64), b| a.0.total_cmp(&b.0));
        Some(Schedule {
            anchor: anchor?,
            points,
        })
    }

    fn level_at(&self, x: f64) -> f64 {
        let points = &self.points;
        let level = match points.iter().position(|(anchor, _)| *anchor > x) {
            Some(0) => 0.0,
            Some(i) => {
                let ((x0, y0), (x1, y1)) = (points[i - 1], points[i]);
                y0 + (y1 - y0) * (x - x0) / (x1 - x0)
            }
            None => points.last().map_or(0.0, |(_, level)| *level),
        };
        level.clamp(0.0, 1.0)
    }
}

/// Starts the injector of a query when `debug_memory_pressure` is set.
pub fn start_memory_pressure(ctx: &Arc<QueryContext>) -> Result<Option<MemoryPressure>> {
    let settings = ctx.get_settings();
    let text = settings.get_debug_memory_pressure()?;
    if text.is_empty() {
        return Ok(None);
    }
    let schedule = Schedule::parse(&text).ok_or_else(|| {
        ErrorCode::BadArguments(format!(
            "Invalid debug_memory_pressure {text:?}, expected e.g. 'p30=0,p30.01=0.7'"
        ))
    })?;
    let node_limit = settings.get_max_memory_usage()? as usize;

    let total_scan_rows = Arc::new(AtomicUsize::new(0));
    let sources = Sources {
        total_scan_rows: total_scan_rows.clone(),
        scan_progress: ctx.get_scan_progress(),
    };

    // Anonymous, so that the queries memory manager never makes it wait or kills it.
    let mem_stat = MemStat::create_child(None, 0, ParentMemStat::StaticRef(&GLOBAL_MEM_STAT));
    // The thread inherits the query's tracking; its own few allocations are not the query's.
    let mut payload = ThreadTracker::new_tracking_payload();
    payload.mem_stat = None;
    let (stop, stopped) = mpsc::channel();
    let thread = Thread::named_spawn(Some("debug-memory-pressure".to_string()), move || {
        let _tracking = ThreadTracker::tracking(payload);
        run(schedule, node_limit, sources, mem_stat, stopped)
    });

    Ok(Some(MemoryPressure {
        total_scan_rows,
        stop: Some(stop),
        thread: Some(thread),
    }))
}

/// A running injector. Stops it when the query's pipeline finishes, or when dropped before.
pub struct MemoryPressure {
    total_scan_rows: Arc<AtomicUsize>,
    stop: Option<mpsc::Sender<()>>,
    thread: Option<ThreadJoinHandle<()>>,
}

impl MemoryPressure {
    /// Once the pipeline is built: the progress clock gets the rows planned to scan, and the
    /// injector stops when the pipeline finishes.
    pub fn attach(self, ctx: &QueryContext, pipeline: &mut Pipeline) {
        self.total_scan_rows
            .store(ctx.get_total_scan_value().rows, Ordering::Relaxed);
        let mut this = self;
        pipeline.set_on_finished(always_callback(move |_: &ExecutionInfo| {
            this.finish();
            Ok(())
        }));
    }

    fn finish(&mut self) {
        let Some(thread) = self.thread.take() else {
            return;
        };
        // Dropping the sender stops the thread.
        self.stop.take();
        if let Err(cause) = thread.join() {
            warn!("[MEMORY-PRESSURE] Injector thread failed: {}", cause);
        }
    }
}

impl Drop for MemoryPressure {
    fn drop(&mut self) {
        self.finish();
    }
}

struct Sources {
    /// 0 until the pipeline is built, and for a query without planned scan rows.
    total_scan_rows: Arc<AtomicUsize>,
    scan_progress: Arc<Progress>,
}

impl Sources {
    fn progress(&self) -> Option<f64> {
        let total = self.total_scan_rows.load(Ordering::Relaxed);
        (total != 0).then(|| (self.scan_progress.get_values().rows as f64 / total as f64).min(1.0))
    }
}

/// The bytes injected on the injector's `MemStat`. Dropping it gives them all back.
struct Injected {
    mem_stat: Arc<MemStat>,
    bytes: usize,
}

impl Injected {
    /// Sets the injected bytes to `target`, or to as much of it as keeps the process within
    /// `node_limit`.
    fn adjust(&mut self, target: usize, node_limit: usize) {
        if self.bytes > target {
            self.mem_stat.rollback((self.bytes - target) as i64);
            self.bytes = target;
        }
        let room = node_limit.saturating_sub(GLOBAL_MEM_STAT.get_memory_usage());
        let added = (target - self.bytes).min(room);
        if added > 0 {
            // Within the limit by the check above: do not wait, fail or reclaim caches.
            let _guard = LimitMemGuard::enter_unlimited();
            if self
                .mem_stat
                .record_memory::<true>(added as i64, added as i64)
                .is_ok()
            {
                self.bytes += added;
            }
        }
    }
}

impl Drop for Injected {
    fn drop(&mut self) {
        self.mem_stat.rollback(self.bytes as i64);
    }
}

fn run(
    schedule: Schedule,
    node_limit: usize,
    sources: Sources,
    mem_stat: Arc<MemStat>,
    stopped: mpsc::Receiver<()>,
) {
    let mut injected = Injected { mem_stat, bytes: 0 };
    let start = Instant::now();
    loop {
        let level = match schedule.anchor {
            Anchor::Progress => sources
                .progress()
                .map_or(0.0, |progress| schedule.level_at(progress * 100.0)),
            Anchor::Time => schedule.level_at(start.elapsed().as_secs_f64() * 1000.0),
        };
        injected.adjust((level * node_limit as f64) as usize, node_limit);
        if !matches!(
            stopped.recv_timeout(TICK),
            Err(mpsc::RecvTimeoutError::Timeout)
        ) {
            return;
        }
    }
}
