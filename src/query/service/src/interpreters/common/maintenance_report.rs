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
use std::time::Instant;

use databend_common_base::base::ProgressValues;
use databend_common_catalog::table::Table;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::StringType;
use databend_common_expression::types::UInt64Type;
use databend_common_storages_fuse::operations::ComponentBlockCounts;
use log::info;
use log::warn;

use crate::sessions::QueryContext;
use crate::sessions::TableContextProgress;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MaintenanceStatus {
    /// Nothing was to do.
    Clean,
    Done,
    /// `LIMIT` left blocks to refresh.
    PartialLimit,
    /// Another batch on this node refreshes the table.
    SkippedBusy,
    Failed,
}

impl MaintenanceStatus {
    fn as_str(&self) -> &'static str {
        match self {
            MaintenanceStatus::Clean => "CLEAN",
            MaintenanceStatus::Done => "DONE",
            MaintenanceStatus::PartialLimit => "PARTIAL_LIMIT",
            MaintenanceStatus::SkippedBusy => "SKIPPED_BUSY",
            MaintenanceStatus::Failed => "FAILED",
        }
    }
}

/// What one action did to one table: a result row of `OPTIMIZE`.
#[derive(Clone, Debug)]
pub(crate) struct MaintenanceReport {
    pub database: String,
    pub table: String,
    pub action: &'static str,
    pub status: MaintenanceStatus,
    pub blocks_before: u64,
    pub blocks_after: u64,
    pub refreshed_blocks: u64,
    pub components: ComponentBlockCounts,
    pub read_bytes: u64,
    pub written_bytes: u64,
    pub duration_ms: u64,
    pub error: Option<String>,
}

impl MaintenanceReport {
    pub fn new(
        database: &str,
        table: &str,
        action: &'static str,
        status: MaintenanceStatus,
    ) -> Self {
        Self {
            database: database.to_string(),
            table: table.to_string(),
            action,
            status,
            blocks_before: 0,
            blocks_after: 0,
            refreshed_blocks: 0,
            components: Default::default(),
            read_bytes: 0,
            written_bytes: 0,
            duration_ms: 0,
            error: None,
        }
    }

    pub fn failed(database: &str, table: &str, action: &'static str, error: String) -> Self {
        Self {
            error: Some(error),
            ..Self::new(database, table, action, MaintenanceStatus::Failed)
        }
    }

    pub fn log(&self) {
        let Self {
            database,
            table,
            action,
            ..
        } = self;
        match &self.error {
            Some(error) => warn!("[OPTIMIZE] {action} of {database}.{table} failed: {error}"),
            None => info!("[OPTIMIZE] {action} of {database}.{table} finished: {self:?}"),
        }
    }

    /// The columns of `maintenance_report_schema`.
    pub fn to_block(reports: &[Self]) -> DataBlock {
        let strings = |value: fn(&Self) -> String| {
            StringType::from_data(reports.iter().map(value).collect::<Vec<_>>())
        };
        let numbers = |value: fn(&Self) -> u64| {
            UInt64Type::from_data(reports.iter().map(value).collect::<Vec<_>>())
        };
        DataBlock::new_from_columns(vec![
            strings(|r| r.database.clone()),
            strings(|r| r.table.clone()),
            strings(|r| r.action.to_string()),
            strings(|r| r.status.as_str().to_string()),
            numbers(|r| r.blocks_before),
            numbers(|r| r.blocks_after),
            numbers(|r| r.refreshed_blocks),
            strings(|r| r.components.format_components()),
            numbers(|r| r.read_bytes),
            numbers(|r| r.written_bytes),
            numbers(|r| r.duration_ms),
            StringType::from_opt_data(reports.iter().map(|r| r.error.clone()).collect::<Vec<_>>()),
        ])
    }
}

/// Measures the time and the IO of an action.
pub(crate) struct MaintenanceMeter {
    start: Instant,
    scan: ProgressValues,
    write: ProgressValues,
}

impl MaintenanceMeter {
    pub fn start(ctx: &QueryContext) -> Self {
        Self {
            start: Instant::now(),
            scan: ctx.get_scan_progress_value(),
            write: ctx.get_write_progress_value(),
        }
    }

    pub fn stop(&self, ctx: &QueryContext, report: &mut MaintenanceReport) {
        let bytes = |now: ProgressValues, base: &ProgressValues| {
            now.bytes.saturating_sub(base.bytes) as u64
        };
        report.read_bytes = bytes(ctx.get_scan_progress_value(), &self.scan);
        report.written_bytes = bytes(ctx.get_write_progress_value(), &self.write);
        report.duration_ms = self.start.elapsed().as_millis() as u64;
    }
}

/// The blocks of the current snapshot, from the table metadata.
pub(crate) fn block_count(table: &Arc<dyn Table>) -> u64 {
    let statistics = &table.get_table_info().meta.statistics;
    statistics.number_of_blocks.unwrap_or_default()
}
