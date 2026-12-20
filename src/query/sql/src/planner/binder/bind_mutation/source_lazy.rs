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

use databend_common_exception::Result;
use databend_common_expression::ROW_ID_COL_NAME;
use databend_common_expression::ROW_ID_COLUMN_ID;
use databend_common_expression::types::DataType;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION_FIXED_FLAG;
use databend_storages_common_table_meta::table::OPT_KEY_TABLE_ATTACHED_DATA_URI;

use crate::ColumnEntry;
use crate::ColumnSet;
use crate::MetadataRef;
use crate::binder::INTERNAL_COLUMN_FACTORY;
use crate::binder::MutationStrategy;
use crate::optimizer::cost::row_width::ty_width;
use crate::optimizer::ir::PExpr;
use crate::optimizer::ir::SExpr;
use crate::plans::JoinType;
use crate::plans::MatchedEvaluator;
use crate::plans::Operator;
use crate::plans::PhysicalRelOperator;
use crate::plans::RelOperator;
use crate::plans::SourceLazyTable;
use crate::plans::UnmatchedEvaluator;
use crate::plans::all_matched_clauses_guarded;

/// Minimum deferred column count to justify source-side RowFetch even when all deferred
/// columns are fixed-width scalars (avoids extra read pass on narrow 1-3 column tables).
const MIN_SOURCE_LAZY_COLS: usize = 4;

/// Minimum estimated deferred payload bytes to justify source-side RowFetch for 1-3 columns.
const MIN_SOURCE_LAZY_BYTES: f64 = 128.0;

/// Unified view over logical (`SExpr`) and physical (`PExpr`) operator trees for counting
/// scans and walking row-identity-preserving, non-null-producing source paths.
enum PreservedStep<'a, N> {
    Scan { change_free: bool },
    Unary(&'a N),
    Binary(&'a N, &'a N),
    Stop,
}

trait PreservedScanNode: Sized {
    fn scan_table_index(&self) -> Option<usize>;
    fn preserved_step(&self) -> PreservedStep<'_, Self>;
    fn visit_children(&self, f: &mut dyn FnMut(&Self));
}

fn classify_join<'a, N>(
    join_type: JoinType,
    left: Option<&'a N>,
    right: Option<&'a N>,
) -> PreservedStep<'a, N> {
    match join_type {
        JoinType::Inner | JoinType::Cross => match (left, right) {
            (Some(l), Some(r)) => PreservedStep::Binary(l, r),
            _ => PreservedStep::Stop,
        },
        JoinType::Left
        | JoinType::LeftSemi
        | JoinType::LeftAnti
        | JoinType::RightMark
        | JoinType::LeftSingle => left.map_or(PreservedStep::Stop, PreservedStep::Unary),
        JoinType::Right
        | JoinType::RightSemi
        | JoinType::RightAnti
        | JoinType::LeftMark
        | JoinType::RightSingle => right.map_or(PreservedStep::Stop, PreservedStep::Unary),
        _ => PreservedStep::Stop,
    }
}

impl PreservedScanNode for SExpr {
    fn scan_table_index(&self) -> Option<usize> {
        match self.plan() {
            RelOperator::Scan(scan) => Some(scan.table_index),
            _ => None,
        }
    }

    fn preserved_step(&self) -> PreservedStep<'_, Self> {
        match self.plan() {
            RelOperator::Scan(scan) => PreservedStep::Scan {
                change_free: scan.change_type.is_none(),
            },
            RelOperator::Filter(_)
            | RelOperator::EvalScalar(_)
            | RelOperator::Window(_)
            | RelOperator::WindowGroup(_)
            | RelOperator::Sort(_)
            | RelOperator::Udf(_)
            | RelOperator::AsyncFunction(_) => self
                .child(0)
                .map_or(PreservedStep::Stop, PreservedStep::Unary),
            RelOperator::Limit(limit) if limit.lazy_columns.is_empty() => self
                .child(0)
                .map_or(PreservedStep::Stop, PreservedStep::Unary),
            RelOperator::TopN(top_n) if top_n.lazy_columns.is_empty() => self
                .child(0)
                .map_or(PreservedStep::Stop, PreservedStep::Unary),
            RelOperator::Join(join) => {
                classify_join(join.join_type, self.child(0).ok(), self.child(1).ok())
            }
            _ => PreservedStep::Stop,
        }
    }

    fn visit_children(&self, f: &mut dyn FnMut(&Self)) {
        for child in self.children() {
            f(child);
        }
    }
}

impl PreservedScanNode for PExpr {
    fn scan_table_index(&self) -> Option<usize> {
        match self.plan() {
            PhysicalRelOperator::Scan(scan) => Some(scan.table_index),
            _ => None,
        }
    }

    fn preserved_step(&self) -> PreservedStep<'_, Self> {
        match self.plan() {
            PhysicalRelOperator::Scan(scan) => PreservedStep::Scan {
                change_free: scan.change_type.is_none(),
            },
            PhysicalRelOperator::Filter(_)
            | PhysicalRelOperator::EvalScalar(_)
            | PhysicalRelOperator::Window(_)
            | PhysicalRelOperator::WindowGroup(_)
            | PhysicalRelOperator::Sort(_)
            | PhysicalRelOperator::Udf(_)
            | PhysicalRelOperator::AsyncFunction(_)
            | PhysicalRelOperator::Exchange(_) => self
                .child(0)
                .map_or(PreservedStep::Stop, PreservedStep::Unary),
            PhysicalRelOperator::Limit(limit) if limit.lazy_columns.is_empty() => self
                .child(0)
                .map_or(PreservedStep::Stop, PreservedStep::Unary),
            PhysicalRelOperator::TopN(top_n) if top_n.lazy_columns.is_empty() => self
                .child(0)
                .map_or(PreservedStep::Stop, PreservedStep::Unary),
            PhysicalRelOperator::Join(join) => {
                classify_join(join.join_type, self.child(0).ok(), self.child(1).ok())
            }
            _ => PreservedStep::Stop,
        }
    }

    fn visit_children(&self, f: &mut dyn FnMut(&Self)) {
        for child in self.children() {
            f(child);
        }
    }
}

fn count_all_scans<N: PreservedScanNode>(node: &N, counts: &mut HashMap<usize, usize>) {
    if let Some(table_index) = node.scan_table_index() {
        *counts.entry(table_index).or_default() += 1;
    }
    node.visit_children(&mut |child| count_all_scans(child, counts));
}

fn walk_preserved_scans<'a, N: PreservedScanNode>(node: &'a N, on_scan: &mut impl FnMut(&'a N)) {
    match node.preserved_step() {
        PreservedStep::Scan { change_free: true } => on_scan(node),
        PreservedStep::Scan { change_free: false } | PreservedStep::Stop => {}
        PreservedStep::Unary(child) => walk_preserved_scans(child, on_scan),
        PreservedStep::Binary(left, right) => {
            walk_preserved_scans(left, on_scan);
            walk_preserved_scans(right, on_scan);
        }
    }
}

/// Collect source `Scan`s reachable along row-identity-preserving, non-null-producing paths.
fn collect_preserved_source_scans(
    expr: &SExpr,
    target_table_index: usize,
    out: &mut Vec<(usize, ColumnSet)>,
) {
    walk_preserved_scans(expr, &mut |leaf| {
        if let RelOperator::Scan(scan) = leaf.plan()
            && scan.table_index != target_table_index
        {
            out.push((scan.table_index, scan.columns.clone()));
        }
    });
}

/// Re-verifies candidate `SourceLazyTable`s against a finalized physical `PExpr`
/// (for example after constant-scan folding or MV rewrite) and returns active lazy tables
/// together with all deferred column symbols.
pub fn verify_pexpr_source_lazy_tables(
    input: &PExpr,
    candidates: &[SourceLazyTable],
) -> (Vec<SourceLazyTable>, ColumnSet) {
    if candidates.is_empty() {
        return (vec![], ColumnSet::new());
    }
    let mut scan_counts = HashMap::new();
    count_all_scans(input, &mut scan_counts);
    let mut preserved = std::collections::BTreeSet::new();
    walk_preserved_scans(input, &mut |leaf| {
        if let Some(table_index) = leaf.scan_table_index() {
            preserved.insert(table_index);
        }
    });

    let mut active = Vec::new();
    let mut lazy_cols = ColumnSet::new();
    for src in candidates {
        if preserved.contains(&src.table_index)
            && scan_counts.get(&src.table_index).copied().unwrap_or(0) == 1
        {
            lazy_cols.extend(src.lazy_columns.iter().copied());
            active.push(src.clone());
        }
    }
    (active, lazy_cols)
}

/// Collect every column actively referenced by operators inside the MERGE input subtree
/// (join keys, filter predicates, non-identity eval expressions, window/sort keys, UDF inputs, etc.).
fn collect_input_eager_columns(expr: &SExpr, eager: &mut ColumnSet) {
    match expr.plan() {
        RelOperator::EvalScalar(eval) => {
            for item in &eval.items {
                // Skip pure identity pass-through projections emitted by `SELECT *` / subqueries.
                if matches!(
                    &item.scalar,
                    crate::ScalarExpr::BoundColumnRef(c) if c.column.index == item.index
                ) {
                    continue;
                }
                item.scalar.collect_used_columns(eager);
            }
        }
        other => {
            for scalar in other.scalar_expr_iter() {
                scalar.collect_used_columns(eager);
            }
        }
    }
    match expr.plan() {
        RelOperator::Sort(sort) => {
            for item in &sort.items {
                eager.insert(item.index);
            }
        }
        RelOperator::TopN(top_n) => {
            for item in &top_n.items {
                eager.insert(item.index);
            }
        }
        RelOperator::Window(window) => {
            for item in &window.arguments {
                eager.insert(item.index);
            }
            for item in &window.partition_by {
                eager.insert(item.index);
            }
            for item in &window.order_by {
                eager.insert(item.order_by_item.index);
            }
        }
        RelOperator::WindowGroup(wg) => {
            for item in &wg.scalar_items {
                eager.insert(item.index);
            }
            for window in &wg.windows {
                for item in &window.arguments {
                    eager.insert(item.index);
                }
                for item in &window.partition_by {
                    eager.insert(item.index);
                }
                for item in &window.order_by {
                    eager.insert(item.order_by_item.index);
                }
            }
        }
        RelOperator::Udf(udf) => {
            for item in &udf.items {
                item.scalar.collect_used_columns(eager);
            }
        }
        RelOperator::AsyncFunction(af) => {
            for item in &af.items {
                item.scalar.collect_used_columns(eager);
            }
        }
        RelOperator::Join(join) => {
            if let Some(cache_info) = &join.build_side_cache_info {
                eager.extend(cache_info.columns.iter().copied());
            }
        }
        _ => {}
    }
    for child in expr.children() {
        collect_input_eager_columns(child, eager);
    }
}

/// Discover MERGE source Fuse tables whose wide payload columns are only needed after the join
/// (and matched guard filter), attach `_row_id` to their scans, and return the `SourceLazyTable`
/// descriptors for `Mutation`.
pub(super) fn prepare_merge_source_lazy_tables(
    metadata: &MetadataRef,
    input: &mut SExpr,
    target_table_index: usize,
    strategy: &MutationStrategy,
    matched_evaluators: &[MatchedEvaluator],
    unmatched_evaluators: &[UnmatchedEvaluator],
) -> Result<Vec<SourceLazyTable>> {
    let mut scan_counts = HashMap::new();
    count_all_scans(input, &mut scan_counts);

    let mut candidates = Vec::new();
    collect_preserved_source_scans(input, target_table_index, &mut candidates);
    if candidates.is_empty() {
        return Ok(vec![]);
    }

    let mut eager_cols = ColumnSet::new();
    collect_input_eager_columns(input, &mut eager_cols);

    // Keep source columns referenced by pushable WHEN MATCHED conditions eager so
    // `pre_row_fetch_guard` drops stale matched rows before fetching wide source columns.
    if all_matched_clauses_guarded(strategy, matched_evaluators) {
        for evaluator in matched_evaluators {
            if let Some(cond) = &evaluator.condition {
                cond.collect_used_columns(&mut eager_cols);
            }
        }
    }

    let mut clause_cols = ColumnSet::new();
    for evaluator in matched_evaluators {
        if let Some(cond) = &evaluator.condition {
            cond.collect_used_columns(&mut clause_cols);
        }
        if let Some(update) = &evaluator.update {
            for expr in update.values() {
                expr.collect_used_columns(&mut clause_cols);
            }
        }
    }
    for evaluator in unmatched_evaluators {
        if let Some(cond) = &evaluator.condition {
            cond.collect_used_columns(&mut clause_cols);
        }
        for expr in &evaluator.values {
            expr.collect_used_columns(&mut clause_cols);
        }
    }

    let mut result = Vec::new();
    for (table_index, scan_columns) in candidates {
        if scan_counts.get(&table_index).copied().unwrap_or(0) != 1 {
            continue;
        }

        let lazy_columns = {
            let meta = metadata.read();
            let table = meta.table(table_index).table();
            if !table.supported_lazy_materialize()
                || !table.supported_internal_column(ROW_ID_COLUMN_ID)
            {
                continue;
            }
            let opts = table.get_table_info().options();
            if opts.contains_key(OPT_KEY_TABLE_ATTACHED_DATA_URI)
                && !opts.contains_key(OPT_KEY_SNAPSHOT_LOCATION_FIXED_FLAG)
            {
                continue;
            }

            let mut lazy = ColumnSet::new();
            let mut est_bytes = 0.0_f64;
            let mut has_wide_type = false;

            for &col in &scan_columns {
                if !clause_cols.contains(&col) || eager_cols.contains(&col) {
                    continue;
                }
                let entry = meta.column(col);
                if entry.is_stream_column() {
                    continue;
                }
                let ColumnEntry::BaseTableColumn(base_col) = entry else {
                    continue;
                };
                if base_col.table_index != table_index || base_col.virtual_expr.is_some() {
                    continue;
                }
                let dt = DataType::from(&base_col.data_type);
                let (w, kind) = ty_width(&dt);
                est_bytes += w;
                has_wide_type |= kind == 2;
                lazy.insert(col);
            }

            // Zero-config profitability gate: skip narrow 1-3 scalar column sources where
            // replacing a few bytes with an 8-byte `_row_id` + second read pass does not pay off.
            if lazy.is_empty()
                || (lazy.len() < MIN_SOURCE_LAZY_COLS
                    && est_bytes < MIN_SOURCE_LAZY_BYTES
                    && !has_wide_type)
            {
                continue;
            }
            lazy
        };

        let row_id_index = {
            let mut meta = metadata.write();
            let idx = match meta.row_id_index_by_table_index(table_index) {
                Some(idx) => idx,
                None => match meta.internal_column_index(table_index, ROW_ID_COLUMN_ID) {
                    Some(idx) => idx,
                    None => {
                        let internal_col = INTERNAL_COLUMN_FACTORY
                            .get_internal_column(ROW_ID_COL_NAME)
                            .expect("row_id internal column must exist");
                        meta.add_internal_column(table_index, internal_col)
                    }
                },
            };
            meta.set_table_row_id_index(table_index, idx);
            idx
        };

        *input = input.add_column_index_to_scans(table_index, row_id_index);
        result.push(SourceLazyTable {
            table_index,
            row_id_index,
            lazy_columns,
        });
    }

    Ok(result)
}
