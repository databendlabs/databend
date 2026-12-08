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

use std::collections::HashMap;
use std::collections::HashSet;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_settings::Settings;

use crate::ColumnSet;
use crate::IndexType;
use crate::Symbol;
use crate::optimizer::ir::ColumnStat;
use crate::optimizer::ir::Memo;
use crate::optimizer::ir::PExpr;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::StatContext;
use crate::optimizer::ir::StatInfo;
use crate::plans::JoinType;
use crate::plans::MemoOperator;
use crate::plans::PhysicalRelOperator;
use crate::plans::RelOperator;
use crate::plans::Scan;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

/// Per-row hash-table overhead (hash bucket entry + row pointer / metadata).
const BASE_HASH_ROW_OVERHEAD_BYTES: f64 = 16.0;
/// Conservative width estimate for a VARIANT column when table byte stats are absent.
const VARIANT_AVG_BYTES: f64 = 4096.0;
const STRING_AVG_BYTES: f64 = 64.0;
const WIDE_ROW_BYTES_THRESHOLD: f64 = 512.0;
const WIDE_COLUMN_COUNT_THRESHOLD: usize = 32;

/// Conservative fraction of the base-table row bound used when non-spillable RIGHT*
/// broadcast build cardinality is uncertain (imprecise filtered/joined subtree).
const UNCERTAIN_RIGHT_BROADCAST_FRACTION: f64 = 0.05;
/// Conservative fraction of the base-table row bound used when spillable broadcast
/// build cardinality is imprecise zero or a filtered wide-column subtree.
const UNCERTAIN_WIDE_BROADCAST_FRACTION: f64 = 0.01;

#[derive(Debug, Clone, Copy)]
pub(crate) struct BroadcastBuildDecision {
    pub allowed_by_budget: bool,
    pub effective_build_rows: f64,
    #[allow(dead_code)]
    pub estimated_build_bytes: f64,
    #[allow(dead_code)]
    pub budget_bytes: f64,
}

#[derive(Default)]
struct BuildSideSummary {
    column_types: HashMap<Symbol, DataType>,
    /// For each scanned column: `(table_avg_row_bytes, table_avg_col_bytes)` derived from
    /// `TableStatistics::{data_size, num_rows}` and table column count.
    scan_row_and_col_bytes: HashMap<Symbol, (f64, f64)>,
    has_filter: bool,
    has_join: bool,
    base_row_bound: Option<f64>,
}

pub(crate) fn is_non_spillable_right_broadcast(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Right | JoinType::RightAnti | JoinType::RightSemi
    )
}

pub(crate) fn estimate_data_type_bytes(data_type: &DataType) -> f64 {
    match data_type {
        DataType::Null | DataType::EmptyArray | DataType::EmptyMap => 1.0,
        DataType::Boolean => 1.0,
        DataType::Number(num) => match num {
            NumberDataType::Int8 | NumberDataType::UInt8 => 1.0,
            NumberDataType::Int16 | NumberDataType::UInt16 => 2.0,
            NumberDataType::Int32 | NumberDataType::UInt32 | NumberDataType::Float32 => 4.0,
            NumberDataType::Int64 | NumberDataType::UInt64 | NumberDataType::Float64 => 8.0,
        },
        DataType::Date => 4.0,
        DataType::Timestamp
        | DataType::TimestampTz
        | DataType::TimestampNtz
        | DataType::Interval => 8.0,
        DataType::Decimal(_) => 16.0,
        DataType::String | DataType::Binary | DataType::StageLocation => STRING_AVG_BYTES,
        DataType::Variant => VARIANT_AVG_BYTES,
        DataType::Array(inner) => (32.0 + 4.0 * estimate_data_type_bytes(inner)).max(128.0),
        DataType::Map(inner) => (64.0 + 4.0 * estimate_data_type_bytes(inner)).max(256.0),
        DataType::Tuple(fields) => fields
            .iter()
            .map(estimate_data_type_bytes)
            .sum::<f64>()
            .max(32.0),
        DataType::Nullable(inner) => 1.0 + estimate_data_type_bytes(inner),
        DataType::Bitmap | DataType::Geometry | DataType::Geography => 256.0,
        DataType::Vector(_) => 512.0,
        _ => 32.0,
    }
}

fn is_variable_width_type(data_type: &DataType) -> bool {
    matches!(
        data_type.remove_nullable(),
        DataType::Variant
            | DataType::String
            | DataType::Binary
            | DataType::Array(_)
            | DataType::Map(_)
            | DataType::Tuple(_)
            | DataType::Geometry
            | DataType::Geography
            | DataType::Bitmap
            | DataType::Vector(_)
    )
}

fn is_wide_type(data_type: &DataType) -> bool {
    matches!(
        data_type.remove_nullable(),
        DataType::Variant
            | DataType::Array(_)
            | DataType::Map(_)
            | DataType::Tuple(_)
            | DataType::Geometry
            | DataType::Geography
            | DataType::Bitmap
            | DataType::Vector(_)
    )
}

fn record_scan_info(scan: &Scan, summary: &mut BuildSideSummary) -> Option<f64> {
    if scan.prewhere.is_some()
        || scan
            .push_down_predicates
            .as_ref()
            .is_some_and(|preds| !preds.is_empty())
        || scan
            .secure_predicates
            .as_ref()
            .is_some_and(|preds| !preds.is_empty())
    {
        summary.has_filter = true;
    }

    for (&col, data_type) in &scan.statistics.column_data_types {
        summary
            .column_types
            .entry(col)
            .or_insert_with(|| data_type.clone());
    }

    let table_rows = scan
        .statistics
        .table_stats
        .as_ref()
        .and_then(|stats| stats.num_rows);
    let table_bytes = scan
        .statistics
        .table_stats
        .as_ref()
        .and_then(|stats| stats.data_size);
    if let (Some(rows), Some(bytes)) = (table_rows, table_bytes)
        && rows > 0
        && bytes > 0
    {
        let avg_row_bytes = bytes as f64 / rows as f64;
        let total_cols = scan
            .statistics
            .total_table_columns
            .max(scan.statistics.column_data_types.len())
            .max(scan.columns.len())
            .max(1) as f64;
        let avg_col_bytes = (avg_row_bytes / total_cols).max(1.0);
        for &col in &scan.columns {
            summary
                .scan_row_and_col_bytes
                .entry(col)
                .and_modify(|existing| {
                    existing.0 = existing.0.max(avg_row_bytes);
                    existing.1 = existing.1.max(avg_col_bytes);
                })
                .or_insert((avg_row_bytes, avg_col_bytes));
        }
    }

    if let Some(limit) = scan.limit {
        let limit = limit as f64;
        Some(table_rows.map_or(limit, |rows| (rows as f64).min(limit)))
    } else {
        table_rows.map(|rows| rows as f64)
    }
}

fn combine_join_bound(join_type: JoinType, left: Option<f64>, right: Option<f64>) -> Option<f64> {
    match join_type {
        JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi | JoinType::InnerAny => {
            match (left, right) {
                (Some(l), Some(r)) => Some(l.min(r)),
                (Some(b), None) | (None, Some(b)) => Some(b),
                (None, None) => None,
            }
        }
        JoinType::Left
        | JoinType::LeftAnti
        | JoinType::LeftMark
        | JoinType::LeftSingle
        | JoinType::LeftAny
        | JoinType::LeftAsof
        | JoinType::Asof => left,
        JoinType::Right
        | JoinType::RightAnti
        | JoinType::RightMark
        | JoinType::RightSingle
        | JoinType::RightAny
        | JoinType::RightAsof => right,
        JoinType::Full | JoinType::FullAsof => match (left, right) {
            (Some(l), Some(r)) => Some(l + r),
            _ => None,
        },
        JoinType::Cross => match (left, right) {
            (Some(l), Some(r)) => Some(l * r),
            _ => None,
        },
    }
}

#[recursive::recursive]
fn walk_p_expr(expr: &PExpr, summary: &mut BuildSideSummary) -> Option<f64> {
    match expr.plan() {
        PhysicalRelOperator::Scan(scan) => record_scan_info(scan, summary),
        PhysicalRelOperator::ConstantTableScan(scan) => Some(scan.num_rows as f64),
        PhysicalRelOperator::DummyTableScan(_) => Some(1.0),
        PhysicalRelOperator::Filter(_) => {
            summary.has_filter = true;
            expr.children().next().and_then(|c| walk_p_expr(c, summary))
        }
        PhysicalRelOperator::EvalScalar(eval) => {
            for item in &eval.items {
                summary
                    .column_types
                    .entry(item.index)
                    .or_insert_with(|| item.scalar.data_type().into_owned());
            }
            expr.children().next().and_then(|c| walk_p_expr(c, summary))
        }
        PhysicalRelOperator::Limit(limit) => {
            let child = expr.children().next().and_then(|c| walk_p_expr(c, summary));
            match limit.limit {
                Some(n) => Some(child.map_or(n as f64, |c| c.min(n as f64))),
                None => child,
            }
        }
        PhysicalRelOperator::TopN(top_n) => {
            let child = expr.children().next().and_then(|c| walk_p_expr(c, summary));
            Some(child.map_or(top_n.limit as f64, |c| c.min(top_n.limit as f64)))
        }
        PhysicalRelOperator::Aggregate(agg) => {
            let child = expr.children().next().and_then(|c| walk_p_expr(c, summary));
            if agg.aggregate.group_items.is_empty() {
                Some(1.0)
            } else {
                child
            }
        }
        PhysicalRelOperator::Join(join) => {
            summary.has_join = true;
            let left = expr.child(0).ok().and_then(|c| walk_p_expr(c, summary));
            let right = expr.child(1).ok().and_then(|c| walk_p_expr(c, summary));
            combine_join_bound(join.join_type, left, right)
        }
        PhysicalRelOperator::UnionAll(_) => {
            let mut total = 0.0;
            for child in expr.children() {
                total += walk_p_expr(child, summary)?;
            }
            Some(total)
        }
        PhysicalRelOperator::Sort(_)
        | PhysicalRelOperator::Window(_)
        | PhysicalRelOperator::WindowGroup(_)
        | PhysicalRelOperator::Exchange(_)
        | PhysicalRelOperator::Udf(_)
        | PhysicalRelOperator::AsyncFunction(_) => {
            expr.children().next().and_then(|c| walk_p_expr(c, summary))
        }
        _ => None,
    }
}

#[recursive::recursive]
fn walk_s_expr(expr: &SExpr, summary: &mut BuildSideSummary) -> Option<f64> {
    match expr.plan() {
        RelOperator::Scan(scan) => record_scan_info(scan, summary),
        RelOperator::ConstantTableScan(scan) => Some(scan.num_rows as f64),
        RelOperator::DummyTableScan(_) => Some(1.0),
        RelOperator::Filter(_) => {
            summary.has_filter = true;
            expr.children().next().and_then(|c| walk_s_expr(c, summary))
        }
        RelOperator::EvalScalar(eval) => {
            for item in &eval.items {
                summary
                    .column_types
                    .entry(item.index)
                    .or_insert_with(|| item.scalar.data_type().into_owned());
            }
            expr.children().next().and_then(|c| walk_s_expr(c, summary))
        }
        RelOperator::Limit(limit) => {
            let child = expr.children().next().and_then(|c| walk_s_expr(c, summary));
            match limit.limit {
                Some(n) => Some(child.map_or(n as f64, |c| c.min(n as f64))),
                None => child,
            }
        }
        RelOperator::TopN(top_n) => {
            let child = expr.children().next().and_then(|c| walk_s_expr(c, summary));
            Some(child.map_or(top_n.limit as f64, |c| c.min(top_n.limit as f64)))
        }
        RelOperator::Aggregate(agg) => {
            let child = expr.children().next().and_then(|c| walk_s_expr(c, summary));
            if agg.group_items.is_empty() {
                Some(1.0)
            } else {
                child
            }
        }
        RelOperator::Join(join) => {
            summary.has_join = true;
            let left = expr.child(0).ok().and_then(|c| walk_s_expr(c, summary));
            let right = expr.child(1).ok().and_then(|c| walk_s_expr(c, summary));
            combine_join_bound(join.join_type, left, right)
        }
        RelOperator::UnionAll(_) => {
            let mut total = 0.0;
            for child in expr.children() {
                total += walk_s_expr(child, summary)?;
            }
            Some(total)
        }
        RelOperator::Sort(_)
        | RelOperator::Window(_)
        | RelOperator::WindowGroup(_)
        | RelOperator::Udf(_)
        | RelOperator::AsyncFunction(_) => {
            expr.children().next().and_then(|c| walk_s_expr(c, summary))
        }
        _ => None,
    }
}

#[recursive::recursive]
fn walk_memo_group(
    memo: &Memo,
    group_index: IndexType,
    visited: &mut HashSet<IndexType>,
    summary: &mut BuildSideSummary,
) -> Option<f64> {
    if !visited.insert(group_index) {
        return None;
    }
    let group = memo.group(group_index).ok()?;
    // Prefer the canonical logical expression (or first non-Exchange physical expression)
    // inserted for this group so summary extraction is deterministic across exploration.
    let m_expr = group
        .m_exprs
        .iter()
        .find(|expr| expr.plan.is_logical())
        .or_else(|| {
            group.m_exprs.iter().find(|expr| {
                !matches!(
                    expr.plan.physical().map(|op| op.as_ref()),
                    Some(PhysicalRelOperator::Exchange(_))
                )
            })
        })
        .or_else(|| group.m_exprs.first())?;

    let result = match &m_expr.plan {
        MemoOperator::Logical(op) => match op.as_ref() {
            RelOperator::Scan(scan) => record_scan_info(scan, summary),
            RelOperator::ConstantTableScan(scan) => Some(scan.num_rows as f64),
            RelOperator::DummyTableScan(_) => Some(1.0),
            RelOperator::Filter(_) => {
                summary.has_filter = true;
                m_expr
                    .children
                    .first()
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary))
            }
            RelOperator::EvalScalar(eval) => {
                for item in &eval.items {
                    summary
                        .column_types
                        .entry(item.index)
                        .or_insert_with(|| item.scalar.data_type().into_owned());
                }
                m_expr
                    .children
                    .first()
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary))
            }
            RelOperator::Limit(limit) => {
                let child = m_expr
                    .children
                    .first()
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary));
                match limit.limit {
                    Some(n) => Some(child.map_or(n as f64, |c| c.min(n as f64))),
                    None => child,
                }
            }
            RelOperator::TopN(top_n) => {
                let child = m_expr
                    .children
                    .first()
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary));
                Some(child.map_or(top_n.limit as f64, |c| c.min(top_n.limit as f64)))
            }
            RelOperator::Aggregate(agg) => {
                let child = m_expr
                    .children
                    .first()
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary));
                if agg.group_items.is_empty() {
                    Some(1.0)
                } else {
                    child
                }
            }
            RelOperator::Join(join) => {
                summary.has_join = true;
                let left = m_expr
                    .children
                    .first()
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary));
                let right = m_expr
                    .children
                    .get(1)
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary));
                combine_join_bound(join.join_type, left, right)
            }
            RelOperator::UnionAll(_) => {
                let mut total = 0.0;
                for &c in &m_expr.children {
                    total += walk_memo_group(memo, c, visited, summary)?;
                }
                Some(total)
            }
            RelOperator::Sort(_)
            | RelOperator::Window(_)
            | RelOperator::WindowGroup(_)
            | RelOperator::Udf(_)
            | RelOperator::AsyncFunction(_) => m_expr
                .children
                .first()
                .and_then(|&c| walk_memo_group(memo, c, visited, summary)),
            _ => None,
        },
        MemoOperator::Physical(op) => match op.as_ref() {
            PhysicalRelOperator::Scan(scan) => record_scan_info(scan, summary),
            PhysicalRelOperator::ConstantTableScan(scan) => Some(scan.num_rows as f64),
            PhysicalRelOperator::DummyTableScan(_) => Some(1.0),
            PhysicalRelOperator::Filter(_) => {
                summary.has_filter = true;
                m_expr
                    .children
                    .first()
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary))
            }
            PhysicalRelOperator::EvalScalar(eval) => {
                for item in &eval.items {
                    summary
                        .column_types
                        .entry(item.index)
                        .or_insert_with(|| item.scalar.data_type().into_owned());
                }
                m_expr
                    .children
                    .first()
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary))
            }
            PhysicalRelOperator::Limit(limit) => {
                let child = m_expr
                    .children
                    .first()
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary));
                match limit.limit {
                    Some(n) => Some(child.map_or(n as f64, |c| c.min(n as f64))),
                    None => child,
                }
            }
            PhysicalRelOperator::TopN(top_n) => {
                let child = m_expr
                    .children
                    .first()
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary));
                Some(child.map_or(top_n.limit as f64, |c| c.min(top_n.limit as f64)))
            }
            PhysicalRelOperator::Aggregate(agg) => {
                let child = m_expr
                    .children
                    .first()
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary));
                if agg.aggregate.group_items.is_empty() {
                    Some(1.0)
                } else {
                    child
                }
            }
            PhysicalRelOperator::Join(join) => {
                summary.has_join = true;
                let left = m_expr
                    .children
                    .first()
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary));
                let right = m_expr
                    .children
                    .get(1)
                    .and_then(|&c| walk_memo_group(memo, c, visited, summary));
                combine_join_bound(join.join_type, left, right)
            }
            PhysicalRelOperator::UnionAll(_) => {
                let mut total = 0.0;
                for &c in &m_expr.children {
                    total += walk_memo_group(memo, c, visited, summary)?;
                }
                Some(total)
            }
            PhysicalRelOperator::Sort(_)
            | PhysicalRelOperator::Window(_)
            | PhysicalRelOperator::WindowGroup(_)
            | PhysicalRelOperator::Exchange(_)
            | PhysicalRelOperator::Udf(_)
            | PhysicalRelOperator::AsyncFunction(_) => m_expr
                .children
                .first()
                .and_then(|&c| walk_memo_group(memo, c, visited, summary)),
            _ => None,
        },
    };
    visited.remove(&group_index);
    result
}

fn summarize_build_child(rel_expr: &RelExpr) -> BuildSideSummary {
    let mut summary = BuildSideSummary::default();
    let base_row_bound = match rel_expr {
        RelExpr::PExpr { expr } => expr
            .child(1)
            .ok()
            .and_then(|c| walk_p_expr(c, &mut summary)),
        RelExpr::SExpr { expr } => expr
            .child(1)
            .ok()
            .and_then(|c| walk_s_expr(c, &mut summary)),
        RelExpr::MExpr { expr, memo } | RelExpr::OptContext { expr, memo, .. } => {
            expr.children.get(1).and_then(|&group_index| {
                let mut visited = HashSet::new();
                walk_memo_group(memo, group_index, &mut visited, &mut summary)
            })
        }
    };
    summary.base_row_bound = base_row_bound;
    summary
}

fn estimate_build_row_bytes(
    output_columns: &ColumnSet,
    stat_info: &StatInfo,
    summary: &BuildSideSummary,
) -> (f64, bool) {
    let mut type_bytes = BASE_HASH_ROW_OVERHEAD_BYTES;
    let mut max_wide_scan_avg = 0.0_f64;
    let mut has_wide_type = false;

    for col in output_columns {
        if let Some(ty) = summary.column_types.get(col) {
            if is_wide_type(ty) {
                has_wide_type = true;
                type_bytes += estimate_data_type_bytes(ty);
                if let Some(&(avg_row_bytes, _)) = summary.scan_row_and_col_bytes.get(col) {
                    // Wide columns (VARIANT/Array/Map) typically dominate the table row size.
                    max_wide_scan_avg = max_wide_scan_avg.max(avg_row_bytes);
                }
            } else if is_variable_width_type(ty) {
                // For ordinary String/Binary base columns, use the table's measured per-column
                // average width when available (avoids overcharging narrow VARCHAR code columns).
                let col_bytes = summary
                    .scan_row_and_col_bytes
                    .get(col)
                    .map(|&(_, avg_col_bytes)| avg_col_bytes.max(8.0))
                    .unwrap_or_else(|| estimate_data_type_bytes(ty));
                type_bytes += col_bytes;
            } else {
                type_bytes += estimate_data_type_bytes(ty);
            }
        } else if let Some(col_stat) = stat_info.statistics.column_stats.get(col) {
            match col_stat {
                ColumnStat::Bytes { .. } => {
                    let col_bytes = summary
                        .scan_row_and_col_bytes
                        .get(col)
                        .map(|&(_, avg_col_bytes)| avg_col_bytes.max(8.0))
                        .unwrap_or(STRING_AVG_BYTES);
                    type_bytes += col_bytes;
                }
                _ => {
                    type_bytes += 8.0;
                }
            }
        } else {
            type_bytes += 16.0;
            // Columns lacking scalar column stats (e.g., VARIANT/Array/Map when column_data_types
            // is absent) may account for most of the average row byte size of the scan.
            if let Some(&(avg_row_bytes, _)) = summary.scan_row_and_col_bytes.get(col) {
                max_wide_scan_avg = max_wide_scan_avg.max(avg_row_bytes);
            }
        }
    }

    let estimated_row_bytes = type_bytes.max(max_wide_scan_avg);
    let has_wide_payload = has_wide_type
        || estimated_row_bytes >= WIDE_ROW_BYTES_THRESHOLD
        || output_columns.len() >= WIDE_COLUMN_COUNT_THRESHOLD;
    (estimated_row_bytes, has_wide_payload)
}

fn effective_broadcast_rows(
    join_type: JoinType,
    stat_info: &StatInfo,
    summary: &BuildSideSummary,
    has_wide_payload: bool,
) -> f64 {
    let estimated_rows = stat_info.cardinality.max(0.0);
    if stat_info.statistics.precise_cardinality.is_some() {
        return estimated_rows;
    }

    let is_non_spillable_right = is_non_spillable_right_broadcast(join_type);
    if let Some(base_bound) = summary.base_row_bound
        && base_bound > 0.0
    {
        if estimated_rows == 0.0 {
            // An imprecise 0.0 estimate (e.g., stale min/max stats or range compounding) does not
            // prove the build side is empty. Guard against broadcasting a massive subtree.
            let frac = if is_non_spillable_right {
                UNCERTAIN_RIGHT_BROADCAST_FRACTION
            } else {
                UNCERTAIN_WIDE_BROADCAST_FRACTION
            };
            return (base_bound * frac).max(1.0);
        }
        if is_non_spillable_right && (summary.has_filter || summary.has_join) {
            // Non-spillable RIGHT* broadcast OOMs if true build size exceeds node RAM; enforce a
            // conservative floor against the bounded base input size.
            return estimated_rows.max(base_bound * UNCERTAIN_RIGHT_BROADCAST_FRACTION);
        }
        if has_wide_payload && summary.has_filter {
            return estimated_rows.max(base_bound * UNCERTAIN_WIDE_BROADCAST_FRACTION);
        }
    }

    estimated_rows
}

fn broadcast_byte_budget(settings: &Settings, join_type: JoinType) -> Result<f64> {
    let max_memory_usage = settings.get_max_memory_usage()?;
    let budget = if is_non_spillable_right_broadcast(join_type) {
        // Non-spillable RIGHT* broadcast cannot fall back to Grace spill, so enforce a
        // strict per-node byte cap (6.25% of max_memory_usage, clamped to [64 MiB, 2 GiB]).
        if max_memory_usage > 0 {
            (max_memory_usage / 16).clamp(64 * MIB, 2 * GIB)
        } else {
            GIB
        }
    } else {
        // Spillable joins (INNER/LEFT/SEMI/ANTI/CROSS) can spill safely, so allow larger
        // narrow builds (e.g. against multi-billion-row probes) while still rejecting huge
        // wide/VARIANT builds (tens/hundreds of GiB).
        if max_memory_usage > 0 {
            (max_memory_usage / 4).clamp(8 * GIB, 16 * GIB)
        } else {
            8 * GIB
        }
    };
    Ok(budget as f64)
}

/// Evaluates whether broadcasting child 1 (the build side) of `join_type` is within the
/// per-node memory byte budget, accounting for column widths (including VARIANT/String/Array/Map
/// and scan byte statistics) and uncertain cardinality on non-spillable RIGHT* or wide subtrees.
pub(crate) fn evaluate_broadcast_build(
    ctx: &dyn TableContext,
    rel_expr: &RelExpr,
    join_type: JoinType,
) -> Result<BroadcastBuildDecision> {
    let settings = ctx.get_settings();
    let stat_ctx = StatContext::new(ctx.get_function_context()?, &settings);
    let build_stat = rel_expr.derive_cardinality_child(1, &stat_ctx)?;
    let build_rel_prop = rel_expr.derive_relational_prop_child(1)?;
    let summary = summarize_build_child(rel_expr);
    let (estimated_row_bytes, has_wide_payload) =
        estimate_build_row_bytes(&build_rel_prop.output_columns, &build_stat, &summary);
    let effective_build_rows =
        effective_broadcast_rows(join_type, &build_stat, &summary, has_wide_payload);
    let estimated_build_bytes = effective_build_rows * estimated_row_bytes;
    let budget_bytes = broadcast_byte_budget(&settings, join_type)?;

    Ok(BroadcastBuildDecision {
        allowed_by_budget: estimated_build_bytes <= budget_bytes,
        effective_build_rows,
        estimated_build_bytes,
        budget_bytes,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_catalog::table::TableStatistics;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::NumberScalar;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::Visibility;
    use crate::optimizer::ir::Statistics as OpStatistics;
    use crate::plans::BoundColumnRef;
    use crate::plans::ConstantExpr;
    use crate::plans::EvalScalar;
    use crate::plans::Filter;
    use crate::plans::FunctionCall;
    use crate::plans::Join;
    use crate::plans::ScalarExpr;
    use crate::plans::ScalarItem;
    use crate::plans::Statistics as ScanStatistics;

    fn make_scan_pexpr(
        table_index: usize,
        num_rows: u64,
        data_size: Option<u64>,
        cols: Vec<(usize, DataType)>,
    ) -> PExpr {
        let mut column_set = ColumnSet::new();
        let mut column_data_types = HashMap::new();
        for (sym, ty) in cols {
            column_set.insert(Symbol::new(sym));
            column_data_types.insert(Symbol::new(sym), ty);
        }
        let scan = Scan {
            table_index,
            columns: column_set,
            statistics: Arc::new(ScanStatistics {
                table_stats: Some(TableStatistics {
                    num_rows: Some(num_rows),
                    data_size,
                    ..Default::default()
                }),
                column_data_types,
                ..Default::default()
            }),
            ..Default::default()
        };
        PExpr::create_leaf(Arc::new(PhysicalRelOperator::Scan(scan)))
    }

    fn dummy_stat_info(cardinality: f64, precise: Option<u64>) -> StatInfo {
        StatInfo {
            cardinality,
            statistics: OpStatistics {
                precise_cardinality: precise,
                ..Default::default()
            },
        }
    }

    #[test]
    fn test_variant_and_wide_row_width_estimation() {
        assert!(estimate_data_type_bytes(&DataType::Variant) >= 4096.0);
        assert!(estimate_data_type_bytes(&DataType::String) >= 64.0);
        assert!(estimate_data_type_bytes(&DataType::Array(Box::new(DataType::String))) >= 128.0);
        assert!(estimate_data_type_bytes(&DataType::Map(Box::new(DataType::String))) >= 256.0);
        assert_eq!(
            estimate_data_type_bytes(&DataType::Number(NumberDataType::Int64)),
            8.0
        );
    }

    #[test]
    fn test_refuses_huge_wide_right_outer_broadcast_even_when_underestimated() {
        // 17.12M rows x 120 wide string/variant columns (~136 GiB).
        let base_scan = make_scan_pexpr(1, 17_120_000, Some(17_120_000 * 8_192), vec![
            (10, DataType::Number(NumberDataType::Int64)),
            (11, DataType::Variant),
        ]);
        let items: Vec<ScalarItem> = (0..120)
            .map(|i| ScalarItem {
                scalar: ScalarExpr::ConstantExpr(ConstantExpr {
                    span: None,
                    value: Scalar::String("payload".to_string()),
                }),
                index: Symbol::new(100 + i),
            })
            .collect();
        let output_cols: ColumnSet = items.iter().map(|it| it.index).collect();
        let filtered = PExpr::create_unary(
            Arc::new(PhysicalRelOperator::Filter(Filter {
                predicates: vec![ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        "c".to_string(),
                        Symbol::new(10),
                        Box::new(DataType::Boolean),
                        Visibility::Visible,
                    )
                    .build(),
                })],
            })),
            Arc::new(base_scan),
        );
        let wide_build = PExpr::create_unary(
            Arc::new(PhysicalRelOperator::EvalScalar(EvalScalar { items })),
            Arc::new(filtered),
        );

        let mut summary = BuildSideSummary::default();
        summary.base_row_bound = walk_p_expr(&wide_build, &mut summary);
        let (row_bytes, has_wide) =
            estimate_build_row_bytes(&output_cols, &dummy_stat_info(17_120_000.0, None), &summary);
        assert!(has_wide);
        assert!(
            row_bytes > 7_000.0,
            "expected wide row width, got {row_bytes}"
        );

        // Full estimate: ~136 GiB -> must exceed 2 GiB RIGHT* budget.
        let eff_full = effective_broadcast_rows(
            JoinType::Right,
            &dummy_stat_info(17_120_000.0, None),
            &summary,
            has_wide,
        );
        assert!(eff_full * row_bytes > (2 * GIB) as f64);

        // Even if CBO severely underestimated to 0.0 (imprecise), RIGHT* budget must reject it.
        let eff_zero = effective_broadcast_rows(
            JoinType::Right,
            &dummy_stat_info(0.0, None),
            &summary,
            has_wide,
        );
        assert!(
            eff_zero * row_bytes > (2 * GIB) as f64,
            "imprecise-zero wide build must still exceed non-spillable RIGHT* budget: {} bytes",
            eff_zero * row_bytes
        );
    }

    #[test]
    fn test_refuses_filtered_508m_variant_table_even_at_imprecise_zero() {
        // 508M rows x 32 KiB raw JSONB VARIANT table with range filters estimating 0.0 imprecise.
        let scan = make_scan_pexpr(1, 508_000_000, Some(508_000_000_u64 * 32_768), vec![
            (1, DataType::Number(NumberDataType::Int64)),
            (2, DataType::Variant),
        ]);
        let filtered = PExpr::create_unary(
            Arc::new(PhysicalRelOperator::Filter(Filter {
                predicates: vec![ScalarExpr::FunctionCall(
                    FunctionCall::new(None, "gt".to_string(), vec![], vec![
                        ScalarExpr::BoundColumnRef(BoundColumnRef {
                            span: None,
                            column: ColumnBindingBuilder::new(
                                "id".to_string(),
                                Symbol::new(1),
                                Box::new(DataType::Number(NumberDataType::Int64)),
                                Visibility::Visible,
                            )
                            .build(),
                        }),
                        ScalarExpr::ConstantExpr(ConstantExpr {
                            span: None,
                            value: Scalar::Number(NumberScalar::Int64(0)),
                        }),
                    ])
                    .unwrap(),
                )],
            })),
            Arc::new(scan),
        );

        let output_cols = ColumnSet::from([Symbol::new(1), Symbol::new(2)]);
        let mut summary = BuildSideSummary::default();
        summary.base_row_bound = walk_p_expr(&filtered, &mut summary);
        let stat_zero = dummy_stat_info(0.0, None);
        let (row_bytes, has_wide) = estimate_build_row_bytes(&output_cols, &stat_zero, &summary);
        assert!(has_wide);
        assert!(
            row_bytes >= 32_768.0,
            "expected >= 32 KiB from table data_size/num_rows, got {row_bytes}"
        );
        let eff = effective_broadcast_rows(JoinType::Inner, &stat_zero, &summary, has_wide);
        assert!(
            eff * row_bytes > (16 * GIB) as f64,
            "508M VARIANT filtered table must exceed broadcast budget even at 0.0 imprecise estimate"
        );
    }

    #[test]
    fn test_allows_medium_and_small_right_outer_builds() {
        // Case 1: 164K-row medium build joined with a 500M-row table (e.g. key-driven staging).
        let big_feed = make_scan_pexpr(1, 500_000_000, Some(500_000_000_u64 * 8_192), vec![
            (1, DataType::Number(NumberDataType::Int64)),
            (2, DataType::Variant),
        ]);
        let small_keys = make_scan_pexpr(2, 164_000, Some(164_000 * 32), vec![(
            3,
            DataType::Number(NumberDataType::Int64),
        )]);
        let inner_join = PExpr::create_binary(
            Arc::new(PhysicalRelOperator::Join(Join {
                join_type: JoinType::Inner,
                ..Default::default()
            })),
            Arc::new(big_feed),
            Arc::new(small_keys),
        );
        // 30 narrow/string projected columns (~1 KiB/row -> ~164 MiB total << 1-2 GiB budget).
        let items: Vec<ScalarItem> = (0..30)
            .map(|i| ScalarItem {
                scalar: ScalarExpr::ConstantExpr(ConstantExpr {
                    span: None,
                    value: Scalar::Number(NumberScalar::Int64(i as i64)),
                }),
                index: Symbol::new(50 + i),
            })
            .collect();
        let output_cols: ColumnSet = items.iter().map(|it| it.index).collect();
        let staging = PExpr::create_unary(
            Arc::new(PhysicalRelOperator::EvalScalar(EvalScalar { items })),
            Arc::new(inner_join),
        );

        let mut summary = BuildSideSummary::default();
        summary.base_row_bound = walk_p_expr(&staging, &mut summary);
        assert_eq!(summary.base_row_bound, Some(164_000.0));
        let stat_164k = dummy_stat_info(164_000.0, None);
        let (row_bytes, has_wide) = estimate_build_row_bytes(&output_cols, &stat_164k, &summary);
        let eff = effective_broadcast_rows(JoinType::Right, &stat_164k, &summary, has_wide);
        assert!(
            eff * row_bytes < GIB as f64,
            "164K medium staging build must fit within RIGHT* broadcast budget: {} bytes",
            eff * row_bytes
        );

        // Case 2: 100K narrow rows RIGHT OUTER build -> easily allowed.
        let narrow = make_scan_pexpr(3, 100_000, Some(100_000 * 48), vec![
            (1, DataType::Number(NumberDataType::Int64)),
            (2, DataType::String),
        ]);
        let narrow_cols = ColumnSet::from([Symbol::new(1), Symbol::new(2)]);
        let mut narrow_summary = BuildSideSummary::default();
        narrow_summary.base_row_bound = walk_p_expr(&narrow, &mut narrow_summary);
        let stat_100k = dummy_stat_info(100_000.0, Some(100_000));
        let (narrow_bytes, narrow_wide) =
            estimate_build_row_bytes(&narrow_cols, &stat_100k, &narrow_summary);
        let eff_narrow =
            effective_broadcast_rows(JoinType::Right, &stat_100k, &narrow_summary, narrow_wide);
        assert!(eff_narrow * narrow_bytes < (64 * MIB) as f64);
    }
}
