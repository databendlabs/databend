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

databend_common_tracing::register_module_tag!("[FUSE-REFRESH]");

use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::StringType;
use databend_common_expression::types::UInt64Type;
use databend_common_storages_fuse::operations::ComponentBlockCounts;
use log::info;
use log::warn;
use parking_lot::Mutex;

use crate::sessions::QueryContext;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextTelemetry;

pub(super) const REFRESH_STATUS_TICK_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub(super) struct RefreshRowSummary {
    pub database: String,
    pub object: String,
    pub kind: &'static str,
    pub components: String,
    pub refreshed_blocks: u64,
    pub read_bytes: u64,
    pub written_bytes: u64,
    pub status: &'static str,
    pub duration_ms: u64,
    pub error: Option<String>,
}

pub(super) fn build_scalar_data_block(refreshed_blocks: u64) -> DataBlock {
    DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![refreshed_blocks])])
}

pub(super) fn build_summary_data_block(rows: &[RefreshRowSummary]) -> DataBlock {
    let databases: Vec<&str> = rows.iter().map(|r| r.database.as_str()).collect();
    let objects: Vec<&str> = rows.iter().map(|r| r.object.as_str()).collect();
    let kinds: Vec<&str> = rows.iter().map(|r| r.kind).collect();
    let components: Vec<&str> = rows.iter().map(|r| r.components.as_str()).collect();
    let blocks: Vec<u64> = rows.iter().map(|r| r.refreshed_blocks).collect();
    let read_bytes: Vec<u64> = rows.iter().map(|r| r.read_bytes).collect();
    let written_bytes: Vec<u64> = rows.iter().map(|r| r.written_bytes).collect();
    let statuses: Vec<&str> = rows.iter().map(|r| r.status).collect();
    let durations: Vec<u64> = rows.iter().map(|r| r.duration_ms).collect();
    let errors: Vec<Option<&str>> = rows.iter().map(|r| r.error.as_deref()).collect();

    let cols: Vec<Column> = vec![
        StringType::from_data(databases),
        StringType::from_data(objects),
        StringType::from_data(kinds),
        StringType::from_data(components),
        UInt64Type::from_data(blocks),
        UInt64Type::from_data(read_bytes),
        UInt64Type::from_data(written_bytes),
        StringType::from_data(statuses),
        UInt64Type::from_data(durations),
        StringType::from_opt_data(errors),
    ];
    DataBlock::new_from_columns(cols)
}

/// Live refresh execution state shared between the scheduler and the 5s `SHOW PROCESSLIST` ticker.
pub(super) struct RefreshTelemetry {
    scope_label: String,
    tier_label: Mutex<&'static str>,
    wave: AtomicUsize,
    active_targets: AtomicUsize,
    fast_skipped_objects: AtomicUsize,
    completed_objects: AtomicUsize,
    failed_objects: AtomicUsize,
    current_object: Mutex<String>,
    total_blocks: AtomicU64,
    stored_blocks: AtomicU64,
    index_blocks: AtomicU64,
    virtual_blocks: AtomicU64,
    fused_blocks: AtomicU64,
    started_at: Instant,
}

impl RefreshTelemetry {
    pub fn new(scope_label: String) -> Self {
        Self {
            scope_label,
            tier_label: Mutex::new("discover"),
            wave: AtomicUsize::new(0),
            active_targets: AtomicUsize::new(0),
            fast_skipped_objects: AtomicUsize::new(0),
            completed_objects: AtomicUsize::new(0),
            failed_objects: AtomicUsize::new(0),
            current_object: Mutex::new("-".to_string()),
            total_blocks: AtomicU64::new(0),
            stored_blocks: AtomicU64::new(0),
            index_blocks: AtomicU64::new(0),
            virtual_blocks: AtomicU64::new(0),
            fused_blocks: AtomicU64::new(0),
            started_at: Instant::now(),
        }
    }

    pub fn set_phase(&self, tier: &'static str, wave: usize, current: String) {
        *self.tier_label.lock() = tier;
        self.wave.store(wave, Ordering::Relaxed);
        *self.current_object.lock() = current;
    }

    pub fn add_targets(&self, count: usize) {
        self.active_targets.fetch_add(count, Ordering::Relaxed);
    }

    pub fn inc_fast_skipped(&self, count: usize) {
        self.fast_skipped_objects
            .fetch_add(count, Ordering::Relaxed);
    }

    pub fn inc_completed(&self) {
        self.completed_objects.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_failed(&self) {
        self.failed_objects.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_quantum_counts(&self, refreshed_blocks: u64, counts: ComponentBlockCounts) {
        self.total_blocks
            .fetch_add(refreshed_blocks, Ordering::Relaxed);
        self.stored_blocks
            .fetch_add(counts.stored_blocks, Ordering::Relaxed);
        self.index_blocks
            .fetch_add(counts.index_blocks, Ordering::Relaxed);
        self.virtual_blocks
            .fetch_add(counts.virtual_blocks, Ordering::Relaxed);
        self.fused_blocks
            .fetch_add(counts.fused_blocks, Ordering::Relaxed);
    }

    pub fn format_status(&self, ctx: &QueryContext) -> String {
        let scan = ctx.get_scan_progress().get_values();
        let write = ctx.get_write_progress().get_values();
        let tier = *self.tier_label.lock();
        let cur = self.current_object.lock().clone();
        format!(
            "[FUSE-REFRESH] scope={} tier={} wave={} objects={}/{}(fast_skip={},fail={}) cur={} blocks={}(stored={},idx={},vc={},fused={}) read_bytes={} write_bytes={} elapsed_ms={}",
            self.scope_label,
            tier,
            self.wave.load(Ordering::Relaxed),
            self.completed_objects.load(Ordering::Relaxed),
            self.active_targets.load(Ordering::Relaxed),
            self.fast_skipped_objects.load(Ordering::Relaxed),
            self.failed_objects.load(Ordering::Relaxed),
            cur,
            self.total_blocks.load(Ordering::Relaxed),
            self.stored_blocks.load(Ordering::Relaxed),
            self.index_blocks.load(Ordering::Relaxed),
            self.virtual_blocks.load(Ordering::Relaxed),
            self.fused_blocks.load(Ordering::Relaxed),
            scan.bytes,
            write.bytes,
            self.started_at.elapsed().as_millis(),
        )
    }

    pub fn emit_status(&self, ctx: &QueryContext) {
        ctx.set_status_info(&self.format_status(ctx));
    }

    pub fn log_discovery(
        &self,
        total_scanned: usize,
        base_candidates: usize,
        mv_candidates: usize,
        external_candidates: usize,
        fast_skipped: usize,
    ) {
        info!(
            event = "refresh.discovery",
            scope = self.scope_label.as_str(),
            scanned_objects = total_scanned,
            tier1_tables = base_candidates,
            tier2_mvs = mv_candidates,
            tier3_external = external_candidates,
            fast_skipped_objects = fast_skipped;
            "Unified refresh discovery finished"
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub fn log_quantum_committed(
        &self,
        database: &str,
        object: &str,
        wave: usize,
        blocks: u64,
        counts: ComponentBlockCounts,
        read_bytes: u64,
        write_bytes: u64,
        duration_ms: u64,
    ) {
        info!(
            event = "refresh.quantum_committed",
            scope = self.scope_label.as_str(),
            database = database,
            object = object,
            wave = wave,
            refreshed_blocks = blocks,
            stored_blocks = counts.stored_blocks,
            index_blocks = counts.index_blocks,
            virtual_blocks = counts.virtual_blocks,
            fused_blocks = counts.fused_blocks,
            read_bytes = read_bytes,
            written_bytes = write_bytes,
            duration_ms = duration_ms;
            "Refresh quantum committed"
        );
    }

    pub fn log_object_converged(&self, row: &RefreshRowSummary) {
        info!(
            event = "refresh.object_converged",
            scope = self.scope_label.as_str(),
            database = row.database.as_str(),
            object = row.object.as_str(),
            kind = row.kind,
            components = row.components.as_str(),
            refreshed_blocks = row.refreshed_blocks,
            read_bytes = row.read_bytes,
            written_bytes = row.written_bytes,
            status = row.status,
            duration_ms = row.duration_ms;
            "Refresh object converged"
        );
    }

    pub fn log_object_failed(&self, database: &str, object: &str, kind: &str, err_msg: &str) {
        warn!(
            event = "refresh.object_failed",
            scope = self.scope_label.as_str(),
            database = database,
            object = object,
            kind = kind,
            error = err_msg;
            "Refresh object failed (isolated)"
        );
    }

    pub fn log_summary(&self, ctx: &QueryContext) {
        let scan = ctx.get_scan_progress().get_values();
        let write = ctx.get_write_progress().get_values();
        info!(
            event = "refresh.summary",
            scope = self.scope_label.as_str(),
            completed_objects = self.completed_objects.load(Ordering::Relaxed),
            fast_skipped_objects = self.fast_skipped_objects.load(Ordering::Relaxed),
            failed_objects = self.failed_objects.load(Ordering::Relaxed),
            refreshed_blocks = self.total_blocks.load(Ordering::Relaxed),
            stored_blocks = self.stored_blocks.load(Ordering::Relaxed),
            index_blocks = self.index_blocks.load(Ordering::Relaxed),
            virtual_blocks = self.virtual_blocks.load(Ordering::Relaxed),
            fused_blocks = self.fused_blocks.load(Ordering::Relaxed),
            read_bytes = scan.bytes,
            written_bytes = write.bytes,
            elapsed_ms = self.started_at.elapsed().as_millis() as u64;
            "Unified refresh finished"
        );
    }
}
