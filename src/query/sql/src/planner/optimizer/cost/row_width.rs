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
use std::sync::Arc;

use databend_common_expression::types::*;

use crate::optimizer::ir::*;
use crate::plans::*;
use crate::*;

/// Baseline per-row cost floor (bytes) for hash-table entries and network frames.
/// Projected rows at or below this size receive width factor `1.0` so narrow and typical
/// multi-string/small-array plans stay identical to row-count costing, while truly wide
/// rows (such as VARIANT, wide STRING/BINARY, or wide schemas >= 512 B) scale linearly.
pub(crate) const BASE_ROW_BYTES: f64 = 512.0;

#[derive(Clone, Default)]
pub(crate) struct SubtreeSummary {
    pub(crate) column_types: HashMap<Symbol, DataType>,
    /// Exact per-column uncompressed bytes (`in_memory_size / num_rows`) when recorded
    /// by storage column statistics (e.g., Fuse leaf columns including VARIANT/STRING).
    pub(crate) exact_col_bytes: HashMap<Symbol, f64>,
    /// Fallback `(avg_row_bytes, var_col_bytes)` estimated from table-level `data_size / num_rows`
    /// when per-column `in_memory_size` is unavailable.
    pub(crate) column_widths: HashMap<Symbol, (f64, f64)>,
    pub(crate) has_filter: bool,
    pub(crate) has_join: bool,
    pub(crate) base_rows: Option<f64>,
}

impl SubtreeSummary {
    fn merge_from(&mut self, child: &SubtreeSummary) {
        self.has_filter |= child.has_filter;
        self.has_join |= child.has_join;
        for (&col, ty) in &child.column_types {
            self.column_types.entry(col).or_insert_with(|| ty.clone());
        }
        for (&col, &exact) in &child.exact_col_bytes {
            self.exact_col_bytes
                .entry(col)
                .and_modify(|v| *v = v.max(exact))
                .or_insert(exact);
        }
        for (&col, &width) in &child.column_widths {
            self.column_widths
                .entry(col)
                .and_modify(|v| *v = (v.0.max(width.0), v.1.max(width.1)))
                .or_insert(width);
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RowWidthEstimate {
    /// Total estimated row bytes including 16 B row header (and wide-row floor).
    pub(crate) row_bytes: f64,
    pub(crate) is_wide: bool,
}

/// Dimensionless cost multiplier `>= 1.0` for a projected row width.
#[inline]
pub(crate) fn row_width_factor(row_bytes: f64) -> f64 {
    if !row_bytes.is_finite() || row_bytes <= BASE_ROW_BYTES {
        1.0
    } else {
        row_bytes / BASE_ROW_BYTES
    }
}

/// Returns `(estimated_bytes, width_kind)` where `kind`:
/// - `0`: fixed-width scalar
/// - `1`: variable-width bytes/string
/// - `2`: wide / semi-structured / nested type
pub(crate) fn ty_width(ty: &DataType) -> (f64, u8) {
    use DataType::*;
    use NumberDataType::*;
    let w = |t| ty_width(t).0;
    match ty {
        Null | EmptyArray | EmptyMap | Boolean | Number(Int8 | UInt8) => (1.0, 0),
        Number(Int16 | UInt16) => (2.0, 0),
        Number(Int32 | UInt32 | Float32) | Date => (4.0, 0),
        Number(_) | Timestamp | TimestampTz | TimestampNtz | Interval => (8.0, 0),
        Decimal(_) => (16.0, 0),
        String | Binary => (64.0, 1),
        StageLocation => (64.0, 0),
        Variant => (4096.0, 2),
        Array(i) => ((32.0 + 4.0 * w(i)).max(128.0), 2),
        Map(i) => ((64.0 + 4.0 * w(i)).max(256.0), 2),
        Tuple(fs) => (fs.iter().map(w).sum::<f64>().max(32.0), 2),
        Nullable(i) => {
            let (width, kind) = ty_width(i);
            (1.0 + width, kind)
        }
        Bitmap | Geometry | Geography => (256.0, 2),
        Vector(_) => (512.0, 2),
        _ => (32.0, 0),
    }
}

fn record_scan(scan: &Scan, sum: &mut SubtreeSummary) -> Option<f64> {
    let has_preds = |p: &Option<Vec<ScalarExpr>>| p.as_ref().is_some_and(|v| !v.is_empty());
    let has_scan_filter = scan.prewhere.is_some() || has_preds(&scan.push_down_predicates);
    sum.has_filter |= has_scan_filter || has_preds(&scan.secure_predicates);
    let st = &scan.statistics;
    for (&col, ty) in &st.column_data_types {
        sum.column_types.entry(col).or_insert_with(|| ty.clone());
    }
    let ts = st.table_stats.as_ref();
    let rows = ts.and_then(|s| s.num_rows);

    if let Some(num_rows) = rows.filter(|&r| r > 0) {
        let num_rows_f = num_rows as f64;
        for (&col, col_stat) in &st.column_stats {
            if let Some(col_stat) = col_stat {
                let mem_size = col_stat.basic.in_memory_size();
                if mem_size > 0 {
                    let per_row = (mem_size as f64 / num_rows_f).max(1.0);
                    sum.exact_col_bytes
                        .entry(col)
                        .and_modify(|v| *v = v.max(per_row))
                        .or_insert(per_row);
                }
            }
        }
    }

    if let Some((num_rows, data_size)) = rows
        .zip(ts.and_then(|s| s.data_size))
        .filter(|&(r, b)| r > 0 && b > 0)
    {
        let avg_row_bytes = data_size as f64 / num_rows as f64;
        let num_cols = if st.total_table_columns > 0 {
            st.total_table_columns
        } else {
            st.column_data_types.len()
        };
        let avg_col_bytes =
            (avg_row_bytes / num_cols.max(scan.columns.len()).max(1) as f64).max(1.0);

        // When table types are known, attribute residual bytes beyond fixed-width columns
        // to the variable/wide columns so a single wide VARCHAR/VARIANT isn't diluted across
        // dozens of fixed-width columns.
        let var_col_bytes = if !st.column_data_types.is_empty() {
            let mut fixed_sum = 0.0_f64;
            let mut var_count = 0usize;
            for (col, ty) in &st.column_data_types {
                if st.virtual_columns.contains(col) {
                    continue;
                }
                let (w, kind) = ty_width(ty);
                if kind == 0 {
                    fixed_sum += w;
                } else {
                    var_count += 1;
                }
            }
            if var_count > 0 {
                let residual = (avg_row_bytes - fixed_sum).max(0.0) / var_count as f64;
                residual.max(avg_col_bytes)
            } else {
                avg_col_bytes
            }
        } else {
            avg_col_bytes
        };

        for &col in &scan.columns {
            if st.virtual_columns.contains(&col) {
                let subfield_bytes = var_col_bytes.clamp(8.0, 64.0);
                sum.exact_col_bytes
                    .entry(col)
                    .and_modify(|v| *v = v.max(subfield_bytes))
                    .or_insert(subfield_bytes);
                let capped = (avg_row_bytes.min(64.0), var_col_bytes.min(64.0));
                let entry = sum.column_widths.entry(col).or_insert(capped);
                *entry = (entry.0.max(capped.0), entry.1.max(capped.1));
            } else {
                let entry = sum
                    .column_widths
                    .entry(col)
                    .or_insert((avg_row_bytes, var_col_bytes));
                *entry = (entry.0.max(avg_row_bytes), entry.1.max(var_col_bytes));
            }
        }
    } else {
        for &col in &scan.columns {
            if st.virtual_columns.contains(&col) {
                sum.exact_col_bytes
                    .entry(col)
                    .and_modify(|v| *v = v.max(64.0))
                    .or_insert(64.0);
            }
        }
    }
    let row_count = rows.map(|r| r as f64);
    let limit = scan.limit.map(|x| x as f64);
    row_count
        .zip(limit)
        .map(|(r, l)| r.min(l))
        .or(row_count)
        .or(limit)
}

fn derived_wide_expr_bytes(scalar: &ScalarExpr, sum: &SubtreeSummary, depth: usize) -> Option<f64> {
    if depth >= 8 {
        return None;
    }
    match scalar {
        ScalarExpr::BoundColumnRef(col_ref) => {
            let src = col_ref.column.index;
            if let Some(ty) = sum.column_types.get(&src) {
                let (w, kind) = ty_width(ty);
                if kind == 0 {
                    return Some(w);
                }
            }
            sum.exact_col_bytes
                .get(&src)
                .copied()
                .or_else(|| sum.column_widths.get(&src).map(|w| w.1))
                .or_else(|| sum.column_types.get(&src).map(|ty| ty_width(ty).0))
        }
        ScalarExpr::ConstantExpr(c) | ScalarExpr::TypedConstantExpr(c, _) => match &c.value {
            databend_common_expression::Scalar::Null => Some(1.0),
            databend_common_expression::Scalar::String(s) => {
                Some((s.len() as f64).clamp(16.0, 4096.0))
            }
            _ => Some(16.0),
        },
        ScalarExpr::CastExpr(cast) => {
            let target_ty = scalar.data_type();
            let (w, kind) = ty_width(target_ty.as_ref());
            if kind == 0 {
                return Some(w);
            }
            derived_wide_expr_bytes(cast.argument.as_ref(), sum, depth + 1)
        }
        ScalarExpr::LambdaFunction(lambda) => {
            let mut total = 0.0_f64;
            for arg in &lambda.args {
                match derived_wide_expr_bytes(arg, sum, depth + 1) {
                    Some(b) => total += b,
                    None if ty_width(arg.data_type().as_ref()).1 == 2 => return None,
                    None => {}
                }
            }
            Some(total.max(128.0))
        }
        ScalarExpr::FunctionCall(fc) => match fc.func_name.as_str() {
            "get" | "get_ignore_case" | "get_path" | "get_by_keypath" => {
                let parent_col = fc.arguments.first().and_then(|arg| match arg {
                    ScalarExpr::BoundColumnRef(c) => Some(c.column.index),
                    _ => None,
                });
                let cap = if depth > 0 { 24.0 } else { 64.0 };
                let subfield_bytes = parent_col
                    .and_then(|src| {
                        sum.exact_col_bytes
                            .get(&src)
                            .copied()
                            .or_else(|| sum.column_widths.get(&src).map(|w| w.1))
                    })
                    .map_or(cap, |b| b.clamp(8.0, cap));
                Some(subfield_bytes)
            }
            "object_construct"
            | "object_construct_keep_null"
            | "try_object_construct"
            | "try_object_construct_keep_null" => {
                let mut total = 16.0_f64;
                for pair in fc.arguments.chunks(2) {
                    let key_bytes = pair
                        .first()
                        .and_then(|k| derived_wide_expr_bytes(k, sum, depth + 1))
                        .unwrap_or(8.0)
                        .clamp(4.0, 64.0);
                    let val_bytes = match pair.get(1) {
                        None => 0.0,
                        Some(v) => match derived_wide_expr_bytes(v, sum, depth + 1) {
                            Some(b) => b,
                            None => {
                                let (w, kind) = ty_width(v.data_type().as_ref());
                                if kind == 2 {
                                    return None;
                                }
                                w.min(32.0)
                            }
                        },
                    };
                    total += key_bytes + val_bytes;
                }
                Some(total.max(48.0))
            }
            "array" | "array_flatten" | "array_remove" | "array_distinct" | "array_compact"
            | "array_concat" | "array_slice" => {
                let mut total = 0.0_f64;
                for arg in &fc.arguments {
                    match derived_wide_expr_bytes(arg, sum, depth + 1) {
                        Some(b) => total += b,
                        None if ty_width(arg.data_type().as_ref()).1 == 2 => return None,
                        None => {}
                    }
                }
                Some(total.max(128.0))
            }
            "if" | "multi_if"
                if fc.arguments.len() >= 3 && !fc.arguments.len().is_multiple_of(2) =>
            {
                let mut best: Option<f64> = None;
                let last = fc.arguments.len() - 1;
                for idx in (1..last).step_by(2).chain(std::iter::once(last)) {
                    let b = derived_wide_expr_bytes(&fc.arguments[idx], sum, depth + 1)?;
                    best = Some(best.map_or(b, |cur| cur.max(b)));
                }
                best
            }
            "coalesce" | "ifnull" if !fc.arguments.is_empty() => {
                let mut best: Option<f64> = None;
                for arg in &fc.arguments {
                    let b = derived_wide_expr_bytes(arg, sum, depth + 1)?;
                    best = Some(best.map_or(b, |cur| cur.max(b)));
                }
                best
            }
            "parse_json" | "try_parse_json" => fc
                .arguments
                .first()
                .and_then(|arg| derived_wide_expr_bytes(arg, sum, depth + 1)),
            _ => None,
        },
        _ => None,
    }
}

fn propagate_scalar_alias(target: Symbol, scalar: &ScalarExpr, sum: &mut SubtreeSummary) {
    let target_ty = scalar.data_type().into_owned();
    sum.column_types
        .entry(target)
        .or_insert_with(|| target_ty.clone());
    match scalar {
        ScalarExpr::BoundColumnRef(col_ref) => {
            let src = col_ref.column.index;
            if let Some(&exact) = sum.exact_col_bytes.get(&src) {
                sum.exact_col_bytes
                    .entry(target)
                    .and_modify(|v| *v = v.max(exact))
                    .or_insert(exact);
            }
            if let Some(&width) = sum.column_widths.get(&src) {
                sum.column_widths
                    .entry(target)
                    .and_modify(|v| *v = (v.0.max(width.0), v.1.max(width.1)))
                    .or_insert(width);
            }
        }
        ScalarExpr::CastExpr(cast)
            if ty_width(&target_ty).1 != 0
                && matches!(cast.argument.as_ref(), ScalarExpr::BoundColumnRef(_)) =>
        {
            if let ScalarExpr::BoundColumnRef(col_ref) = cast.argument.as_ref() {
                let src = col_ref.column.index;
                if let Some(&exact) = sum.exact_col_bytes.get(&src) {
                    sum.exact_col_bytes
                        .entry(target)
                        .and_modify(|v| *v = v.max(exact))
                        .or_insert(exact);
                }
                if let Some(&width) = sum.column_widths.get(&src) {
                    sum.column_widths
                        .entry(target)
                        .and_modify(|v| *v = (v.0.max(width.0), v.1.max(width.1)))
                        .or_insert(width);
                }
            }
        }
        ScalarExpr::FunctionCall(fc)
            if matches!(
                fc.func_name.as_str(),
                "get" | "get_ignore_case" | "get_path" | "get_by_keypath"
            ) =>
        {
            // Subfield extraction from a VARIANT/JSON column yields a leaf field rather than a
            // full 4 KB root document; cap by the source column width and 64 B subfield estimate.
            let parent_col = fc.arguments.first().and_then(|arg| match arg {
                ScalarExpr::BoundColumnRef(c) => Some(c.column.index),
                _ => None,
            });
            let subfield_bytes = parent_col
                .and_then(|src| {
                    sum.exact_col_bytes
                        .get(&src)
                        .copied()
                        .or_else(|| sum.column_widths.get(&src).map(|w| w.1))
                })
                .map_or(64.0, |b| b.clamp(8.0, 64.0));
            sum.exact_col_bytes
                .entry(target)
                .and_modify(|v| *v = v.max(subfield_bytes))
                .or_insert(subfield_bytes);
            if let Some(src) = parent_col
                && let Some(&width) = sum.column_widths.get(&src)
            {
                let capped = (width.0.min(64.0), width.1.min(64.0));
                sum.column_widths
                    .entry(target)
                    .and_modify(|v| *v = (v.0.max(capped.0), v.1.max(capped.1)))
                    .or_insert(capped);
            }
        }
        other if ty_width(&target_ty).1 == 2 => {
            // Synthesized semi-structured expressions (OBJECT_CONSTRUCT, array_transform, CASE
            // returning OBJECT_CONSTRUCT, TRY_CAST(... AS VARIANT)) have no base-table storage
            // stats; estimate from the constructor shape rather than multiplying each output column
            // by the 4 KiB unmeasured root-document fallback.
            if let Some(bytes) = derived_wide_expr_bytes(other, sum, 0) {
                sum.exact_col_bytes
                    .entry(target)
                    .and_modify(|v| *v = v.max(bytes))
                    .or_insert(bytes);
            }
        }
        _ => {}
    }
}

fn propagate_union_all(union_all: &UnionAll, sum: &mut SubtreeSummary) {
    for (idx, &out_col) in union_all.output_indexes.iter().enumerate() {
        let left_col = union_all.left_outputs.get(idx).map(|(c, _)| *c);
        let right_col = union_all.right_outputs.get(idx).map(|(c, _)| *c);
        for src in [left_col, right_col].into_iter().flatten() {
            if let Some(ty) = sum.column_types.get(&src).cloned() {
                sum.column_types.entry(out_col).or_insert(ty);
            }
            if let Some(&exact) = sum.exact_col_bytes.get(&src) {
                sum.exact_col_bytes
                    .entry(out_col)
                    .and_modify(|v| *v = v.max(exact))
                    .or_insert(exact);
            }
            if let Some(&width) = sum.column_widths.get(&src) {
                sum.column_widths
                    .entry(out_col)
                    .and_modify(|v| *v = (v.0.max(width.0), v.1.max(width.1)))
                    .or_insert(width);
            }
        }
    }
}

fn record_cte_ref(cte_ref: &MaterializedCTERef, sum: &mut SubtreeSummary) -> Option<f64> {
    let mut def_sum = SubtreeSummary::default();
    let rows = walk_s(&cte_ref.def, &mut def_sum);
    sum.has_filter |= def_sum.has_filter;
    sum.has_join |= def_sum.has_join;
    for (col, ty) in def_sum.column_types {
        if let Some(&mapped) = cte_ref.column_mapping.get(&col) {
            sum.column_types.entry(mapped).or_insert_with(|| ty.clone());
        }
        sum.column_types.entry(col).or_insert(ty);
    }
    for (col, exact) in def_sum.exact_col_bytes {
        if let Some(&mapped) = cte_ref.column_mapping.get(&col) {
            sum.exact_col_bytes
                .entry(mapped)
                .and_modify(|v| *v = v.max(exact))
                .or_insert(exact);
        }
        sum.exact_col_bytes
            .entry(col)
            .and_modify(|v| *v = v.max(exact))
            .or_insert(exact);
    }
    for (col, width) in def_sum.column_widths {
        if let Some(&mapped) = cte_ref.column_mapping.get(&col) {
            sum.column_widths
                .entry(mapped)
                .and_modify(|v| *v = (v.0.max(width.0), v.1.max(width.1)))
                .or_insert(width);
        }
        sum.column_widths
            .entry(col)
            .and_modify(|v| *v = (v.0.max(width.0), v.1.max(width.1)))
            .or_insert(width);
    }
    rows
}

pub(crate) fn combine_join_rows(
    join_type: JoinType,
    left: Option<f64>,
    right: Option<f64>,
) -> Option<f64> {
    use JoinType::*;
    match join_type {
        Inner | LeftSemi | RightSemi | InnerAny => {
            left.zip(right).map(|(a, b)| a.min(b)).or(left).or(right)
        }
        Right | RightAnti | RightMark | RightSingle | RightAny | RightAsof => right,
        Full | FullAsof => left.zip(right).map(|(a, b)| a + b),
        Cross => left.zip(right).map(|(a, b)| a * b),
        _ => left,
    }
}

fn apply_limit_rows(child_rows: Option<f64>, limit: Option<usize>) -> Option<f64> {
    limit.map_or(child_rows, |n| child_rows.map(|v| v.min(n as f64)))
}

fn walk_logical_op<C>(
    op: &RelOperator,
    children: &[C],
    sum: &mut SubtreeSummary,
    walk_child: &mut impl FnMut(&C, &mut SubtreeSummary) -> Option<f64>,
) -> Option<f64> {
    match op {
        RelOperator::Scan(s) => record_scan(s, sum),
        RelOperator::ConstantTableScan(s) => Some(s.num_rows as f64),
        RelOperator::DummyTableScan(_) => Some(1.0),
        RelOperator::MaterializedCTERef(cte_ref) => record_cte_ref(cte_ref, sum),
        RelOperator::Filter(_) => {
            sum.has_filter = true;
            children.first().and_then(|c| walk_child(c, sum))
        }
        RelOperator::EvalScalar(e) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            for item in &e.items {
                propagate_scalar_alias(item.index, &item.scalar, sum);
            }
            rows
        }
        RelOperator::Limit(l) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            apply_limit_rows(rows, l.limit)
        }
        RelOperator::TopN(t) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            apply_limit_rows(rows, Some(t.limit))
        }
        RelOperator::Aggregate(a) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            for item in &a.group_items {
                propagate_scalar_alias(item.index, &item.scalar, sum);
            }
            for item in &a.aggregate_functions {
                sum.column_types
                    .entry(item.index)
                    .or_insert_with(|| item.scalar.data_type().into_owned());
            }
            if a.group_items.is_empty() {
                Some(1.0)
            } else {
                rows
            }
        }
        RelOperator::UnionAll(u) => {
            let mut total = Some(0.0_f64);
            for c in children {
                let child_rows = walk_child(c, sum);
                total = total.zip(child_rows).map(|(acc, r)| acc + r);
            }
            propagate_union_all(u, sum);
            total
        }
        RelOperator::Join(j) => {
            sum.has_join = true;
            let left = children.first().and_then(|c| walk_child(c, sum));
            let right = children.get(1).and_then(|c| walk_child(c, sum));
            combine_join_rows(j.join_type, left, right)
        }
        RelOperator::Sort(_)
        | RelOperator::Window(_)
        | RelOperator::WindowGroup(_)
        | RelOperator::Udf(_)
        | RelOperator::AsyncFunction(_)
        | RelOperator::MaterializedCTE(_) => children.first().and_then(|c| walk_child(c, sum)),
        _ => None,
    }
}

fn walk_physical_op<C>(
    op: &PhysicalRelOperator,
    children: &[C],
    sum: &mut SubtreeSummary,
    walk_child: &mut impl FnMut(&C, &mut SubtreeSummary) -> Option<f64>,
) -> Option<f64> {
    match op {
        PhysicalRelOperator::Scan(s) => record_scan(s, sum),
        PhysicalRelOperator::ConstantTableScan(s) => Some(s.num_rows as f64),
        PhysicalRelOperator::DummyTableScan(_) => Some(1.0),
        PhysicalRelOperator::MaterializedCTERef(cte_ref) => record_cte_ref(cte_ref, sum),
        PhysicalRelOperator::Filter(_) => {
            sum.has_filter = true;
            children.first().and_then(|c| walk_child(c, sum))
        }
        PhysicalRelOperator::EvalScalar(e) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            for item in &e.items {
                propagate_scalar_alias(item.index, &item.scalar, sum);
            }
            rows
        }
        PhysicalRelOperator::Limit(l) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            apply_limit_rows(rows, l.limit)
        }
        PhysicalRelOperator::TopN(t) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            apply_limit_rows(rows, Some(t.limit))
        }
        PhysicalRelOperator::Aggregate(a) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            for item in &a.aggregate.group_items {
                propagate_scalar_alias(item.index, &item.scalar, sum);
            }
            for item in &a.aggregate.aggregate_functions {
                sum.column_types
                    .entry(item.index)
                    .or_insert_with(|| item.scalar.data_type().into_owned());
            }
            if a.aggregate.group_items.is_empty() {
                Some(1.0)
            } else {
                rows
            }
        }
        PhysicalRelOperator::UnionAll(u) => {
            let mut total = Some(0.0_f64);
            for c in children {
                let child_rows = walk_child(c, sum);
                total = total.zip(child_rows).map(|(acc, r)| acc + r);
            }
            propagate_union_all(u, sum);
            total
        }
        PhysicalRelOperator::Join(j) => {
            sum.has_join = true;
            let left = children.first().and_then(|c| walk_child(c, sum));
            let right = children.get(1).and_then(|c| walk_child(c, sum));
            combine_join_rows(j.join_type, left, right)
        }
        PhysicalRelOperator::Sort(_)
        | PhysicalRelOperator::Window(_)
        | PhysicalRelOperator::WindowGroup(_)
        | PhysicalRelOperator::Udf(_)
        | PhysicalRelOperator::AsyncFunction(_)
        | PhysicalRelOperator::MaterializedCTE(_)
        | PhysicalRelOperator::Exchange(_) => children.first().and_then(|c| walk_child(c, sum)),
        _ => None,
    }
}

#[recursive::recursive]
pub(crate) fn walk_p(expr: &PExpr, sum: &mut SubtreeSummary) -> Option<f64> {
    let children: Vec<_> = expr.children().collect();
    walk_physical_op(expr.plan(), &children, sum, &mut |c, s| walk_p(c, s))
}

#[recursive::recursive]
pub(crate) fn walk_s(expr: &SExpr, sum: &mut SubtreeSummary) -> Option<f64> {
    let children: Vec<_> = expr.children().collect();
    walk_logical_op(expr.plan(), &children, sum, &mut |c, s| walk_s(c, s))
}

#[recursive::recursive]
fn summarize_memo_group_visited(
    memo: &Memo,
    group_id: IndexType,
    visited: &mut HashSet<IndexType>,
) -> Arc<SubtreeSummary> {
    use MemoOperator::*;
    use PhysicalRelOperator::Exchange;
    let Ok(group) = memo.group(group_id) else {
        return Arc::new(SubtreeSummary::default());
    };
    if let Some(cached) = group.subtree_summary.get() {
        return cached.clone();
    }
    if !visited.insert(group_id) {
        return Arc::new(SubtreeSummary::default());
    }
    let m_exprs = &group.m_exprs;
    let is_exchange = |e: &MExpr| matches!(&e.plan, Physical(p) if matches!(**p, Exchange(_)));
    let logical = m_exprs.iter().find(|e| e.plan.is_logical());
    let chosen = logical
        .or_else(|| m_exprs.iter().find(|e| !is_exchange(e)))
        .or(m_exprs.first());
    let mut sum = SubtreeSummary::default();
    if let Some(chosen) = chosen {
        let base_rows = match &chosen.plan {
            Logical(op) => {
                walk_logical_op(op.as_ref(), &chosen.children, &mut sum, &mut |&c, s| {
                    let child_sum = summarize_memo_group_visited(memo, c, visited);
                    s.merge_from(&child_sum);
                    child_sum.base_rows
                })
            }
            Physical(op) => {
                walk_physical_op(op.as_ref(), &chosen.children, &mut sum, &mut |&c, s| {
                    let child_sum = summarize_memo_group_visited(memo, c, visited);
                    s.merge_from(&child_sum);
                    child_sum.base_rows
                })
            }
        };
        sum.base_rows = base_rows;
    }
    visited.remove(&group_id);
    let summary = Arc::new(sum);
    let _ = group.subtree_summary.set(summary.clone());
    summary
}

pub(crate) fn summarize_s_expr(expr: &SExpr) -> SubtreeSummary {
    let mut sum = SubtreeSummary::default();
    sum.base_rows = walk_s(expr, &mut sum);
    sum
}

pub(crate) fn summarize_p_expr(expr: &PExpr) -> SubtreeSummary {
    let mut sum = SubtreeSummary::default();
    sum.base_rows = walk_p(expr, &mut sum);
    sum
}

pub(crate) fn summarize_memo_group(memo: &Memo, group_id: IndexType) -> Arc<SubtreeSummary> {
    if let Ok(group) = memo.group(group_id)
        && let Some(cached) = group.subtree_summary.get()
    {
        return cached.clone();
    }
    summarize_memo_group_visited(memo, group_id, &mut HashSet::new())
}

fn estimate_row_width_inner(
    cols: &ColumnSet,
    stat: Option<&StatInfo>,
    sum: &SubtreeSummary,
    conservative_wide_floor: bool,
) -> RowWidthEstimate {
    let (mut payload_bytes, mut max_wide_row, mut wide) = (0.0_f64, 0.0_f64, cols.len() >= 32);
    for col in cols {
        let (avg_row_bytes, var_col_bytes) =
            sum.column_widths.get(col).copied().unwrap_or((0.0, 0.0));
        let exact = sum.exact_col_bytes.get(col).copied();
        let var_bytes = |default_w: f64| {
            if var_col_bytes > 0.0 {
                var_col_bytes.max(8.0)
            } else {
                default_w
            }
        };
        let col_stat = stat.and_then(|st| st.statistics.column_stats.get(col));
        let (col_bytes, wide_row) = match (sum.column_types.get(col), col_stat) {
            (Some(ty), _) => {
                let (w, kind) = ty_width(ty);
                wide |= kind == 2;
                if let Some(measured) = exact {
                    let b = match kind {
                        0 => measured.max(w),
                        2 if conservative_wide_floor => measured.max(w),
                        _ => measured.max(1.0),
                    };
                    let row_floor = if kind == 2 && conservative_wide_floor {
                        avg_row_bytes
                    } else {
                        0.0
                    };
                    (b, row_floor)
                } else {
                    let b = match kind {
                        1 => var_bytes(w),
                        2 if conservative_wide_floor => var_bytes(w).max(w),
                        2 => var_bytes(w),
                        _ => w,
                    };
                    (b, if kind == 2 { avg_row_bytes } else { 0.0 })
                }
            }
            (None, Some(ColumnStat::Bytes { .. })) => {
                (exact.unwrap_or_else(|| var_bytes(64.0)), 0.0)
            }
            (None, Some(_)) => (exact.unwrap_or(8.0), 0.0),
            (None, None) => (
                exact.unwrap_or(16.0),
                if exact.is_some() { 0.0 } else { avg_row_bytes },
            ),
        };
        payload_bytes += col_bytes;
        max_wide_row = max_wide_row.max(wide_row);
    }
    let row_bytes = (16.0 + payload_bytes).max(max_wide_row);
    let is_wide = wide || row_bytes >= 512.0;
    RowWidthEstimate { row_bytes, is_wide }
}

pub(crate) fn estimate_row_width(
    cols: &ColumnSet,
    stat: Option<&StatInfo>,
    sum: &SubtreeSummary,
) -> RowWidthEstimate {
    estimate_row_width_inner(cols, stat, sum, false)
}

/// Conservative row-width estimator for broadcast OOM memory budgets: retains the type width floor
/// (`ty_width`) for complex/semi-structured types (`VARIANT`, `ARRAY`, `MAP`, `VECTOR`, ...) even
/// when small sample tables report tiny average sizes.
pub(crate) fn estimate_broadcast_row_width(
    cols: &ColumnSet,
    stat: Option<&StatInfo>,
    sum: &SubtreeSummary,
) -> RowWidthEstimate {
    estimate_row_width_inner(cols, stat, sum, true)
}

/// Effective row count for cost/order decisions. Guards against stale-max filter estimates
/// collapsing a non-empty base table to `0.0` while preserving `proven_empty` (`Some(0)`),
/// unknown-stats tables, and small positive estimates (e.g., PK lookups with `est = 1.0`).
pub(crate) fn effective_cost_rows(st: &StatInfo, sum: &SubtreeSummary) -> f64 {
    let est = st.cardinality.max(0.0);
    if est == 0.0
        && sum.has_filter
        && st.statistics.precise_cardinality.is_none()
        && let Some(b) = sum.base_rows.filter(|&v| v > 0.0)
    {
        return (b * 0.01).max(1.0);
    }
    est
}

/// Width-weighted build/exchange row count (`effective_rows * row_width_factor`).
/// Identical to `st.cardinality` for narrow tables (`<= BASE_ROW_BYTES`) with positive estimates.
pub(crate) fn build_weight(st: &StatInfo, cols: &ColumnSet, sum: &SubtreeSummary) -> f64 {
    let eff_rows = effective_cost_rows(st, sum);
    let width = estimate_row_width(cols, Some(st), sum);
    eff_rows * row_width_factor(width.row_bytes)
}

/// Width-weighted build cost for the preserved side of an equi outer join (`LEFT` / `RIGHT`).
///
/// Building on the preserved side (`RIGHT OUTER`) hashes only the join keys while keeping wide
/// non-key columns in block buffers by `Arc`, and enables runtime join filters (`bloom`,
/// `inlist`, `min_max`) against the null-supplying probe table—which `LEFT OUTER` forfeits
/// completely. Damp non-key width excess logarithmically so a smaller wide streaming view still
/// builds and filters a much larger narrow target table, while narrow tables (`width_factor == 1.0`)
/// stay identical to [`build_weight`].
pub(crate) fn outer_preserved_build_weight(
    st: &StatInfo,
    cols: &ColumnSet,
    sum: &SubtreeSummary,
) -> f64 {
    let eff_rows = effective_cost_rows(st, sum);
    let width = estimate_row_width(cols, Some(st), sum);
    let wf = row_width_factor(width.row_bytes);
    let damped_wf = if wf <= 1.0 {
        1.0
    } else {
        const OUTER_BUILD_SOFT_CAP_BYTES: f64 = 2.0 * 1024.0 * 1024.0 * 1024.0;
        let spill_excess = (eff_rows * width.row_bytes / OUTER_BUILD_SOFT_CAP_BYTES - 1.0).max(0.0);
        (1.0 + 0.25 * (wf - 1.0).ln_1p() + spill_excess).min(wf)
    };
    eff_rows * damped_wf
}
