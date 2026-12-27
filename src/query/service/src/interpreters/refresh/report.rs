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

use std::time::Duration;
use std::time::Instant;

use databend_common_base::base::ProgressValues;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RefreshStatus {
    /// Nothing was missing.
    Clean,
    Refreshed,
    /// `LIMIT` left blocks to refresh.
    PartialLimit,
    /// Another batch on this node refreshes the table.
    SkippedBusy,
    Failed,
}

impl RefreshStatus {
    fn as_str(&self) -> &'static str {
        match self {
            RefreshStatus::Clean => "CLEAN",
            RefreshStatus::Refreshed => "REFRESHED",
            RefreshStatus::PartialLimit => "PARTIAL_LIMIT",
            RefreshStatus::SkippedBusy => "SKIPPED_BUSY",
            RefreshStatus::Failed => "FAILED",
        }
    }
}

/// What a refresh did to one table: a row of the result.
#[derive(Clone, Debug)]
pub(super) struct TableReport {
    pub database: String,
    pub table: String,
    pub status: RefreshStatus,
    pub blocks: u64,
    pub components: ComponentBlockCounts,
    pub read_bytes: u64,
    pub written_bytes: u64,
    pub elapsed: Duration,
    pub error: Option<String>,
}

impl TableReport {
    pub fn new(database: &str, table: &str, status: RefreshStatus) -> Self {
        Self {
            database: database.to_string(),
            table: table.to_string(),
            status,
            blocks: 0,
            components: Default::default(),
            read_bytes: 0,
            written_bytes: 0,
            elapsed: Duration::ZERO,
            error: None,
        }
    }

    pub fn failed(database: &str, table: &str, error: String) -> Self {
        Self {
            error: Some(error),
            ..Self::new(database, table, RefreshStatus::Failed)
        }
    }
}

pub(super) fn scalar_block(refreshed_blocks: u64) -> DataBlock {
    DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![refreshed_blocks])])
}

/// The columns of `RefreshPlan::schema`.
pub(super) fn report_block(reports: &[TableReport]) -> DataBlock {
    let strings = |value: fn(&TableReport) -> String| {
        StringType::from_data(reports.iter().map(value).collect::<Vec<_>>())
    };
    let numbers = |value: fn(&TableReport) -> u64| {
        UInt64Type::from_data(reports.iter().map(value).collect::<Vec<_>>())
    };
    DataBlock::new_from_columns(vec![
        strings(|r| r.database.clone()),
        strings(|r| r.table.clone()),
        strings(|r| r.components.format_components()),
        numbers(|r| r.blocks),
        numbers(|r| r.read_bytes),
        numbers(|r| r.written_bytes),
        strings(|r| r.status.as_str().to_string()),
        numbers(|r| r.elapsed.as_millis() as u64),
        StringType::from_opt_data(reports.iter().map(|r| r.error.clone()).collect::<Vec<_>>()),
    ])
}

/// Measures the time and the IO of the query from its creation on.
pub(super) struct Meter {
    start: Instant,
    scan: ProgressValues,
    write: ProgressValues,
}

impl Meter {
    pub fn start(ctx: &QueryContext) -> Self {
        Self {
            start: Instant::now(),
            scan: ctx.get_scan_progress().get_values(),
            write: ctx.get_write_progress().get_values(),
        }
    }

    pub fn stop(&self, ctx: &QueryContext, report: &mut TableReport) {
        let bytes = |now: ProgressValues, base: &ProgressValues| {
            now.bytes.saturating_sub(base.bytes) as u64
        };
        report.read_bytes = bytes(ctx.get_scan_progress().get_values(), &self.scan);
        report.written_bytes = bytes(ctx.get_write_progress().get_values(), &self.write);
        report.elapsed = self.start.elapsed();
    }
}

#[derive(Default)]
struct ProgressState {
    current: String,
    tables: usize,
    clean: usize,
    done: usize,
    failed: usize,
    blocks: u64,
    components: ComponentBlockCounts,
}

/// The progress over all tables of the statement, shown as the query status and logged.
#[derive(Default)]
pub(super) struct RefreshProgress {
    state: Mutex<ProgressState>,
}

impl RefreshProgress {
    /// `clean` tables are known to miss nothing without a look at their blocks.
    pub fn discovered(&self, tables: usize, clean: usize) {
        let mut state = self.state.lock();
        state.tables = tables;
        state.clean = clean;
        info!("Refresh discovered tables={tables} known_clean={clean}");
    }

    pub fn enter(&self, ctx: &QueryContext, table: String) {
        self.state.lock().current = table;
        self.publish(ctx);
    }

    pub fn publish(&self, ctx: &QueryContext) {
        ctx.set_status_info(&self.status_line(ctx));
    }

    pub fn finish(&self, report: &TableReport) {
        {
            let mut state = self.state.lock();
            if report.status == RefreshStatus::Failed {
                state.failed += 1;
            } else {
                state.done += 1;
            }
            state.blocks += report.blocks;
            state.components.merge(report.components);
        }
        let TableReport {
            database, table, ..
        } = report;
        match &report.error {
            Some(error) => warn!("Refresh of {database}.{table} failed: {error}"),
            None => info!(
                "Refresh of {database}.{table} finished: status={} components={} blocks={} read_bytes={} written_bytes={} elapsed_ms={}",
                report.status.as_str(),
                report.components.format_components(),
                report.blocks,
                report.read_bytes,
                report.written_bytes,
                report.elapsed.as_millis(),
            ),
        }
    }

    fn status_line(&self, ctx: &QueryContext) -> String {
        let state = self.state.lock();
        let ComponentBlockCounts {
            stored_blocks,
            index_blocks,
            virtual_blocks,
            ..
        } = state.components;
        format!(
            "refresh: table={} tables={}/{} known_clean={} failed={} blocks={} (stored={stored_blocks}, index={index_blocks}, virtual={virtual_blocks}) read_bytes={} written_bytes={}",
            state.current,
            state.done + state.failed,
            state.tables,
            state.clean,
            state.failed,
            state.blocks,
            ctx.get_scan_progress().get_values().bytes,
            ctx.get_write_progress().get_values().bytes,
        )
    }
}
