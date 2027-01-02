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

//! The memory and spill of a query over time, for debugging.
//!
//! Every `query_memory_series_interval_ms` (default 1000, 0 turns it off) a timer task samples
//! the query's memory, the bytes of its spill files, of all operators, and the memory of the whole
//! process, which concurrent queries share. When
//! the query's pipeline finishes, the series are logged in the format of the time series
//! profiles, with their target `databend::log::time_series`, as the plan `QUERY_PLAN_ID` and
//! with time in units of `interval_ms` since the epoch. A query that ends within one interval
//! logs nothing.
//!
//! Spill bytes appear when a spill file is closed: sort and materialized CTE close files while
//! they read their input; hash join, final aggregate and window partition only at the end of an
//! input or when restoring.

use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::MemStat;
use databend_common_base::runtime::compress_time_point;
use databend_common_exception::Result;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::always_callback;
use log::info;
use serde_json::json;
use tokio::sync::oneshot;

use crate::sessions::QueryContext;
use crate::sessions::TableContextQueryIdentity;
use crate::sessions::TableContextSettings;

/// The plan id of the query-level series, which no plan of a query has.
const QUERY_PLAN_ID: u32 = u32::MAX;
const SERIES: [&str; 3] = ["QueryMemory", "SpillBytes", "ProcessMemory"];

/// Starts sampling the query's memory and spill and the process memory, unless the interval is 0.
pub fn start_memory_series(ctx: &Arc<QueryContext>) -> Result<Option<MemorySeries>> {
    let interval_ms = ctx.get_settings().get_query_memory_series_interval_ms()?;
    if interval_ms == 0 {
        return Ok(None);
    }
    let sources = Sources {
        ctx: Arc::downgrade(ctx),
        query_mem_stat: ctx.get_query_memory_tracking(),
    };
    let query_id = ctx.get_id();
    let (stop, stopped) = oneshot::channel::<()>();
    GlobalIORuntime::instance().spawn(async move {
        let interval = Duration::from_millis(interval_ms);
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut series = Series::default();
        tokio::pin!(stopped);
        loop {
            tokio::select! {
                _ = ticks.tick() => series.sample(&sources, interval_ms),
                // Stopped, or the handle dropped.
                _ = &mut stopped => break,
            }
        }
        // Nothing for a query that ended within one interval.
        if !series.points[0].is_empty() {
            series.sample(&sources, interval_ms);
            series.log(&query_id, interval_ms);
        }
    });
    Ok(Some(MemorySeries { stop }))
}

/// Stops the sampling when the query's pipeline finishes, or when dropped before.
pub struct MemorySeries {
    stop: oneshot::Sender<()>,
}

impl MemorySeries {
    pub fn attach(self, pipeline: &mut Pipeline) {
        pipeline.set_on_finished(always_callback(move |_: &ExecutionInfo| {
            let _ = self.stop.send(());
            Ok(())
        }));
    }
}

struct Sources {
    ctx: Weak<QueryContext>,
    query_mem_stat: Option<Arc<MemStat>>,
}

/// One point per interval of each of `SERIES`, as `(intervals since the epoch, value)`.
#[derive(Default)]
struct Series {
    points: [Vec<(usize, usize)>; SERIES.len()],
}

impl Series {
    fn sample(&mut self, sources: &Sources, interval_ms: u64) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| (since.as_millis() as u64 / interval_ms) as usize);
        if self.points[0].last().is_some_and(|(slot, _)| *slot == now) {
            return;
        }
        let values = [
            sources
                .query_mem_stat
                .as_ref()
                .map_or(0, |mem_stat| mem_stat.get_memory_usage()),
            sources
                .ctx
                .upgrade()
                .map_or(0, |ctx| ctx.get_spill_file_stats(None).bytes),
            GLOBAL_MEM_STAT.get_memory_usage(),
        ];
        for (points, value) in self.points.iter_mut().zip(values) {
            points.push((now, value));
        }
    }

    fn log(&self, query_id: &str, interval_ms: u64) {
        let data = self
            .points
            .iter()
            .map(|points| compress_time_point(points))
            .collect::<Vec<_>>();
        let desc = SERIES
            .iter()
            .enumerate()
            .map(|(index, name)| json!({"name": name, "index": index}))
            .collect::<Vec<_>>();
        let record = json!({
            "query_id": query_id,
            "interval_ms": interval_ms,
            "plans": [{"plan_id": QUERY_PLAN_ID, "data": data}],
            "desc": desc,
        });
        info!(target: "databend::log::time_series", "{}", record);
    }
}
