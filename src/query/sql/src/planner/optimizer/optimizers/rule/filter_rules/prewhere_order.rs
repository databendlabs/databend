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

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::collections::HashMap;

use databend_common_expression::ConstantFolder;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::conversion::classify_conversion;
use databend_common_expression::stat_distribution::StatCardinality;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::Symbol;
use crate::binder::ColumnBinding;
use crate::optimizer::ir::ColumnStatSet;
use crate::optimizer::ir::CountMinSketchSet;
use crate::optimizer::ir::SelectivityEstimator;
use crate::optimizer::ir::TopNSet;
use crate::plans::ComparisonOp;
use crate::plans::ScalarExpr;
use crate::plans::Scan;

const DEFAULT_EQ_SELECTIVITY: f64 = 0.05;
const DEFAULT_COL_EQ_SELECTIVITY: f64 = 0.10;
const DEFAULT_RANGE_SELECTIVITY: f64 = 0.30;
const DEFAULT_COL_RANGE_SELECTIVITY: f64 = 0.50;
const DEFAULT_NOTEQ_SELECTIVITY: f64 = 0.90;
const DEFAULT_IS_NULL_SELECTIVITY: f64 = 0.05;
const DEFAULT_IS_NOT_NULL_SELECTIVITY: f64 = 0.95;
const DEFAULT_BOOL_SELECTIVITY: f64 = 0.50;
/// Estimated decoded byte width for string columns without a recorded size when ranking
/// selective string equality / small IN predicates alongside fixed-width predicates.
const ESTIMATED_STRING_BYTE_WIDTH: f64 = 16.0;
/// Maximum number of values in a string `IN` / equality-`OR` list eligible for promotion.
const MAX_PROMOTABLE_STRING_IN_LEN: usize = 8;
/// A predicate group estimated to keep at least this ratio of the rows is not promoted: reading
/// its columns for every row costs more than the few rows it drops save. Without statistics,
/// `<>` and `IS NOT NULL` are such predicates.
const MIN_UNPROMOTED_KEPT_RATIO: f64 = DEFAULT_NOTEQ_SELECTIVITY;

/// Order conjunctive single-table prewhere predicates so selective, narrow predicates
/// execute before wider or complex predicates.
///
/// Safety invariant:
/// - Only pure, known-infallible predicates are promoted and ranked:
///   - plain fixed-width comparisons, lossless fixed-width casts (such as `Date -> Timestamp`),
///     fixed-width `IN` lists, single-column fixed-width equality-`OR` lists, and `IS [NOT] NULL`;
///   - single-column `String` equality (`col = 'c'`) and small `IN` / equality-`OR` lists
///     (ranked with the recorded width of the column, or [`ESTIMATED_STRING_BYTE_WIDTH`]).
/// - The casts that type checking adds count too: comparing a `UInt64` with an `Int64` column
///   casts the former to `Int64` and fails above `i64::MAX`, so it is not promoted.
/// - Promoted predicates estimated to drop hardly any row keep their place among the others.
/// - General/compound disjunctions (such as `OR`-of-`AND`s, range `OR`s, or multi-column `OR`s),
///   `LIKE`, arithmetic, division, lossy/string casts, UDFs, and other complex expressions stay
///   AFTER every promoted predicate and keep their exact original relative order. Because every
///   promoted predicate is infallible and every predicate that originally preceded a potentially
///   fallible predicate still executes before it, no fallible expression is ever evaluated on any
///   additional row.
/// - If any predicate is non-deterministic, the original order is returned unchanged.
pub(crate) fn order_prewhere_predicates(
    predicates: Vec<ScalarExpr>,
    scan: &Scan,
    func_ctx: &FunctionContext,
) -> Vec<ScalarExpr> {
    if predicates.len() <= 1 || !predicates.iter().all(ScalarExpr::is_deterministic) {
        return predicates;
    }

    // Flatten top-level `and`/`and_filters` so conjuncts wrapped inside a single
    // AND expression can still be grouped and ranked individually.
    let mut flat = Vec::with_capacity(predicates.len());
    for pred in predicates {
        flatten_and(pred, &mut flat);
    }
    if flat.len() <= 1 {
        return flat;
    }

    let num_predicates = flat.len();
    let mut range_groups: HashMap<Symbol, usize> = HashMap::new();
    let mut promotable_groups: Vec<PredicateGroup> = Vec::new();
    // The predicates that are not promoted, with their written positions.
    let mut deferred: Vec<(usize, ScalarExpr)> = Vec::new();

    for (position, pred) in flat.into_iter().enumerate() {
        if !is_safe_promotable_predicate(&pred, func_ctx) {
            deferred.push((position, pred));
            continue;
        }

        let range_column = single_column_range_target(&pred);
        if let Some(col) = range_column {
            if let Some(&idx) = range_groups.get(&col) {
                promotable_groups[idx].positions.push(position);
                promotable_groups[idx].predicates.push(pred);
                continue;
            }
            range_groups.insert(col, promotable_groups.len());
        }
        promotable_groups.push(PredicateGroup {
            range_column,
            positions: vec![position],
            predicates: vec![pred],
        });
    }

    // Rank promoted groups by descending `estimated_drop_ratio / byte_width`,
    // preserving written order on ties.
    let mut ranked: Vec<(f64, PredicateGroup)> = Vec::with_capacity(promotable_groups.len());
    for group in promotable_groups {
        let Some(gain) = estimate_group_gain(&group, scan, func_ctx) else {
            deferred.extend(group.positions.into_iter().zip(group.predicates));
            continue;
        };
        let pos = ranked
            .iter()
            .position(|(g, _)| *g < gain)
            .unwrap_or(ranked.len());
        ranked.insert(pos, (gain, group));
    }

    deferred.sort_by_key(|(position, _)| *position);

    let mut ordered = Vec::with_capacity(num_predicates);
    for (_, group) in ranked {
        ordered.extend(group.predicates);
    }
    ordered.extend(deferred.into_iter().map(|(_, pred)| pred));
    ordered
}

struct PredicateGroup {
    range_column: Option<Symbol>,
    /// Written positions of `predicates`.
    positions: Vec<usize>,
    predicates: Vec<ScalarExpr>,
}

fn flatten_and(expr: ScalarExpr, out: &mut Vec<ScalarExpr>) {
    match expr {
        ScalarExpr::FunctionCall(call)
            if matches!(call.func_name.as_str(), "and" | "and_filters")
                && !call.arguments.is_empty() =>
        {
            for arg in call.arguments {
                flatten_and(arg, out);
            }
        }
        other => out.push(other),
    }
}

fn fixed_width_byte_size(dt: &DataType) -> Option<f64> {
    let base = dt.remove_nullable();
    if let Some(n) = base.numeric_byte_size() {
        return Some(n as f64);
    }
    match base {
        DataType::Boolean => Some(1.0),
        DataType::TimestampTz => Some(12.0),
        _ => None,
    }
}

fn estimated_column_byte_width(col: Symbol, dt: &DataType, scan: &Scan) -> Option<f64> {
    if let Some(w) = fixed_width_byte_size(dt) {
        return Some(w);
    }
    match dt.remove_nullable() {
        DataType::String => Some(
            scan.statistics
                .column_bytes_per_row(col)
                .unwrap_or(ESTIMATED_STRING_BYTE_WIDTH),
        ),
        _ => None,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PromotableValueKind {
    FixedWidth,
    String,
}

fn is_infallible_string_cast(cast: &crate::plans::CastExpr) -> bool {
    if cast.is_try {
        return false;
    }
    let src = cast.argument.data_type();
    let dest = cast.target_type.as_ref();
    src.remove_nullable() == DataType::String
        && dest.remove_nullable() == DataType::String
        && (!src.is_nullable() || dest.is_nullable())
}

fn plain_string_column(expr: &ScalarExpr) -> Option<Symbol> {
    match expr {
        ScalarExpr::BoundColumnRef(col)
            if col.column.data_type.remove_nullable() == DataType::String =>
        {
            Some(col.column.index)
        }
        ScalarExpr::CastExpr(cast) if is_infallible_string_cast(cast) => {
            plain_string_column(&cast.argument)
        }
        _ => None,
    }
}

fn is_non_null_string_constant(expr: &ScalarExpr) -> bool {
    match expr {
        ScalarExpr::ConstantExpr(c) => matches!(c.value, Scalar::String(_)),
        ScalarExpr::TypedConstantExpr(c, dt) => {
            matches!(c.value, Scalar::String(_)) && dt.remove_nullable() == DataType::String
        }
        ScalarExpr::CastExpr(cast) if is_infallible_string_cast(cast) => {
            is_non_null_string_constant(&cast.argument)
        }
        _ => false,
    }
}

fn const_string_array_len(expr: &ScalarExpr) -> Option<usize> {
    match expr {
        ScalarExpr::ConstantExpr(c) => match &c.value {
            Scalar::Array(col) if col.data_type().remove_nullable() == DataType::String => {
                Some(col.len())
            }
            _ => None,
        },
        ScalarExpr::TypedConstantExpr(c, dt) => match (&c.value, dt.remove_nullable()) {
            (Scalar::Array(col), DataType::Array(elem))
                if elem.remove_nullable() == DataType::String =>
            {
                Some(col.len())
            }
            _ => None,
        },
        ScalarExpr::FunctionCall(call)
            if call.func_name == "array_distinct" && call.arguments.len() == 1 =>
        {
            const_string_array_len(&call.arguments[0])
        }
        ScalarExpr::FunctionCall(call) if call.func_name == "array" => {
            if call.arguments.iter().all(is_non_null_string_constant) {
                Some(call.arguments.len())
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Whether `expr` is a plain fixed-width column, constant, or known-infallible lossless
/// cast over one (such as `Date -> Timestamp` or widening integer/nullability casts).
fn is_plain_fixed_width(expr: &ScalarExpr) -> bool {
    match expr {
        ScalarExpr::BoundColumnRef(col) => fixed_width_byte_size(&col.column.data_type).is_some(),
        ScalarExpr::ConstantExpr(c) => {
            fixed_width_byte_size(&c.value.as_ref().infer_data_type()).is_some()
        }
        ScalarExpr::TypedConstantExpr(_, dt) => fixed_width_byte_size(dt).is_some(),
        ScalarExpr::CastExpr(cast) => {
            is_infallible_fixed_width_cast(cast) && is_plain_fixed_width(&cast.argument)
        }
        _ => false,
    }
}

fn is_infallible_fixed_width_cast(cast: &crate::plans::CastExpr) -> bool {
    if cast.is_try {
        return false;
    }
    let src = cast.argument.data_type();
    let dest = cast.target_type.as_ref();
    if fixed_width_byte_size(&src).is_none() || fixed_width_byte_size(dest).is_none() {
        return false;
    }
    // `Nullable(T) -> T` throws on NULL rows at runtime.
    if src.is_nullable() && !dest.is_nullable() {
        return false;
    }
    (src.remove_nullable() == DataType::Date && dest.remove_nullable() == DataType::Timestamp)
        || classify_conversion(&src, dest).is_lossless_injective()
}

/// Extract the underlying column symbol from a plain fixed-width column expression
/// (unwrapping any infallible lossless casts).
fn plain_fixed_width_column(expr: &ScalarExpr) -> Option<Symbol> {
    match expr {
        ScalarExpr::BoundColumnRef(col)
            if fixed_width_byte_size(&col.column.data_type).is_some() =>
        {
            Some(col.column.index)
        }
        ScalarExpr::CastExpr(cast) if is_infallible_fixed_width_cast(cast) => {
            plain_fixed_width_column(&cast.argument)
        }
        _ => None,
    }
}

/// Whether `expr` is a non-NULL fixed-width constant (possibly wrapped in an infallible cast).
fn is_non_null_fixed_width_constant(expr: &ScalarExpr) -> bool {
    match expr {
        ScalarExpr::ConstantExpr(c) => {
            !matches!(c.value, Scalar::Null)
                && fixed_width_byte_size(&c.value.as_ref().infer_data_type()).is_some()
        }
        ScalarExpr::TypedConstantExpr(c, dt) => {
            !matches!(c.value, Scalar::Null) && fixed_width_byte_size(dt).is_some()
        }
        ScalarExpr::CastExpr(cast) if is_infallible_fixed_width_cast(cast) => {
            is_non_null_fixed_width_constant(&cast.argument)
        }
        _ => false,
    }
}

/// If `expr` is a constant fixed-width array (as used by `contains(array, col)` for `IN`),
/// returns its element count.
fn const_fixed_width_array_len(expr: &ScalarExpr) -> Option<usize> {
    match expr {
        ScalarExpr::ConstantExpr(c) => match &c.value {
            Scalar::Array(col) => fixed_width_byte_size(&col.data_type()).map(|_| col.len()),
            _ => None,
        },
        ScalarExpr::TypedConstantExpr(c, dt) => match (&c.value, dt.remove_nullable()) {
            (Scalar::Array(col), DataType::Array(elem)) => {
                fixed_width_byte_size(&elem).map(|_| col.len())
            }
            _ => None,
        },
        ScalarExpr::FunctionCall(call)
            if call.func_name == "array_distinct" && call.arguments.len() == 1 =>
        {
            const_fixed_width_array_len(&call.arguments[0])
        }
        ScalarExpr::FunctionCall(call) if call.func_name == "array" => {
            if call.arguments.iter().all(is_plain_fixed_width)
                && call
                    .arguments
                    .iter()
                    .all(|arg| plain_fixed_width_column(arg).is_none())
            {
                Some(call.arguments.len())
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Unwrap infallible `is_true(...)` and lossless `Boolean -> Boolean` casts around a predicate.
fn unwrap_bool_wrapper(mut expr: &ScalarExpr) -> Option<&ScalarExpr> {
    loop {
        match expr {
            ScalarExpr::CastExpr(cast) => {
                if !cast.is_try
                    && cast.argument.data_type().remove_nullable() == DataType::Boolean
                    && cast.target_type.remove_nullable() == DataType::Boolean
                    && (!cast.argument.data_type().is_nullable() || cast.target_type.is_nullable())
                {
                    expr = &cast.argument;
                } else {
                    return None;
                }
            }
            ScalarExpr::FunctionCall(call)
                if call.func_name == "is_true" && call.arguments.len() == 1 =>
            {
                expr = &call.arguments[0];
            }
            _ => return Some(expr),
        }
    }
}

/// If `expr` is a pure infallible single-column `col = const` comparison (fixed-width or
/// `String` against a non-NULL constant), returns `(col, value_kind)`.
fn extract_single_column_eq(expr: &ScalarExpr) -> Option<(Symbol, PromotableValueKind)> {
    let ScalarExpr::FunctionCall(call) = unwrap_bool_wrapper(expr)? else {
        return None;
    };
    if call.func_name != "eq" || call.arguments.len() != 2 {
        return None;
    }
    let (lhs, rhs) = (&call.arguments[0], &call.arguments[1]);
    if let Some(col) = plain_fixed_width_column(lhs)
        && is_non_null_fixed_width_constant(rhs)
    {
        return Some((col, PromotableValueKind::FixedWidth));
    }
    if let Some(col) = plain_fixed_width_column(rhs)
        && is_non_null_fixed_width_constant(lhs)
    {
        return Some((col, PromotableValueKind::FixedWidth));
    }
    if let Some(col) = plain_string_column(lhs)
        && is_non_null_string_constant(rhs)
    {
        return Some((col, PromotableValueKind::String));
    }
    if let Some(col) = plain_string_column(rhs)
        && is_non_null_string_constant(lhs)
    {
        return Some((col, PromotableValueKind::String));
    }
    None
}

/// If `expr` is a simple single-column equality-`OR` list (`col = c1 OR col = c2 ...`),
/// returns `(col, value_kind, branch_count)`. General disjunctions such as `OR`-of-`AND`s,
/// range `OR`s, or multi-column `OR`s return `None`.
fn extract_single_column_eq_or(expr: &ScalarExpr) -> Option<(Symbol, PromotableValueKind, usize)> {
    let ScalarExpr::FunctionCall(call) = unwrap_bool_wrapper(expr)? else {
        return None;
    };
    if !matches!(call.func_name.as_str(), "or" | "or_filters") || call.arguments.is_empty() {
        return None;
    }
    let mut target: Option<(Symbol, PromotableValueKind)> = None;
    let mut count = 0usize;
    let mut stack: Vec<&ScalarExpr> = call.arguments.iter().collect();
    while let Some(node) = stack.pop() {
        let inner = unwrap_bool_wrapper(node)?;
        if let ScalarExpr::FunctionCall(or_call) = inner
            && matches!(or_call.func_name.as_str(), "or" | "or_filters")
            && !or_call.arguments.is_empty()
        {
            stack.extend(or_call.arguments.iter());
            continue;
        }
        let eq = extract_single_column_eq(inner)?;
        match target {
            Some(prev) if prev != eq => return None,
            None => target = Some(eq),
            Some(_) => {}
        }
        count += 1;
    }
    target.map(|(col, kind)| (col, kind, count))
}

/// Whether `expr` is an atomic infallible fixed-width predicate (safe even under `NOT`,
/// without allowing `NOT(AND(...))` or compound disjunctions).
fn is_atomic_fixed_width_predicate(expr: &ScalarExpr) -> bool {
    let Some(inner) = unwrap_bool_wrapper(expr) else {
        return false;
    };
    match inner {
        ScalarExpr::BoundColumnRef(col) => {
            col.column.data_type.remove_nullable() == DataType::Boolean
        }
        ScalarExpr::FunctionCall(call) => match call.func_name.as_str() {
            "not" => {
                call.arguments.len() == 1 && is_atomic_fixed_width_predicate(&call.arguments[0])
            }
            "is_not_null" | "is_null" => {
                call.arguments.len() == 1 && is_plain_fixed_width(&call.arguments[0])
            }
            "eq" | "noteq" | "lt" | "lte" | "gt" | "gte" => {
                call.arguments.len() == 2
                    && is_plain_fixed_width(&call.arguments[0])
                    && is_plain_fixed_width(&call.arguments[1])
            }
            "contains" => {
                call.arguments.len() == 2
                    && const_fixed_width_array_len(&call.arguments[0]).is_some()
                    && is_plain_fixed_width(&call.arguments[1])
            }
            _ => false,
        },
        _ => false,
    }
}

/// Whether `expr` is a pure, infallible predicate eligible for promotion and cost-based
/// ranking ahead of later predicates without risking runtime errors on additional rows.
fn is_safe_promotable_predicate(expr: &ScalarExpr, func_ctx: &FunctionContext) -> bool {
    has_promotable_shape(expr)
        && expr
            .as_expr()
            .is_ok_and(|expr| has_only_infallible_casts(&expr, func_ctx))
}

/// Whether no cast in the type checked `expr` can fail. Binding leaves the implicit casts of
/// columns out of a `ScalarExpr`, so they are only visible here. A part without columns must
/// fold to a constant, which shows that its casts succeed.
fn has_only_infallible_casts(expr: &Expr<ColumnBinding>, func_ctx: &FunctionContext) -> bool {
    if expr.column_refs().is_empty() {
        let (folded, _) = ConstantFolder::fold(Cow::Borrowed(expr), func_ctx, &BUILTIN_FUNCTIONS);
        return matches!(folded.as_ref(), Expr::Constant(_));
    }
    match expr {
        Expr::ColumnRef(_) => true,
        Expr::Cast(cast) => {
            (cast.is_try
                || classify_conversion(cast.expr.data_type(), &cast.dest_type)
                    .is_lossless_injective())
                && has_only_infallible_casts(&cast.expr, func_ctx)
        }
        Expr::FunctionCall(call) => call
            .args
            .iter()
            .all(|arg| has_only_infallible_casts(arg, func_ctx)),
        _ => false,
    }
}

/// Whether `expr` is a predicate of the kinds that are promoted, leaving out the casts that type
/// checking adds.
fn has_promotable_shape(expr: &ScalarExpr) -> bool {
    let Some(inner) = unwrap_bool_wrapper(expr) else {
        return false;
    };
    match inner {
        ScalarExpr::BoundColumnRef(col) => {
            col.column.data_type.remove_nullable() == DataType::Boolean
        }
        ScalarExpr::FunctionCall(call) => match call.func_name.as_str() {
            "and" | "and_filters" => {
                !call.arguments.is_empty() && call.arguments.iter().all(has_promotable_shape)
            }
            "or" | "or_filters" => match extract_single_column_eq_or(inner) {
                Some((_, PromotableValueKind::FixedWidth, n)) => n >= 1,
                Some((_, PromotableValueKind::String, n)) => {
                    (1..=MAX_PROMOTABLE_STRING_IN_LEN).contains(&n)
                }
                None => false,
            },
            "not" => {
                call.arguments.len() == 1 && is_atomic_fixed_width_predicate(&call.arguments[0])
            }
            "is_not_null" | "is_null" => {
                call.arguments.len() == 1 && is_plain_fixed_width(&call.arguments[0])
            }
            "eq" => {
                call.arguments.len() == 2
                    && ((is_plain_fixed_width(&call.arguments[0])
                        && is_plain_fixed_width(&call.arguments[1]))
                        || extract_single_column_eq(inner).is_some())
            }
            "noteq" | "lt" | "lte" | "gt" | "gte" => {
                call.arguments.len() == 2
                    && is_plain_fixed_width(&call.arguments[0])
                    && is_plain_fixed_width(&call.arguments[1])
            }
            "contains" => {
                call.arguments.len() == 2
                    && ((const_fixed_width_array_len(&call.arguments[0]).is_some()
                        && is_plain_fixed_width(&call.arguments[1]))
                        || (const_string_array_len(&call.arguments[0])
                            .is_some_and(|n| (1..=MAX_PROMOTABLE_STRING_IN_LEN).contains(&n))
                            && plain_string_column(&call.arguments[1]).is_some()))
            }
            _ => false,
        },
        _ => false,
    }
}

/// If `expr` is a single-column range/equality comparison (`=`, `<`, `<=`, `>`, `>=`)
/// against a non-NULL constant, returns the constrained column so bounds on the same
/// column are grouped as one interval.
fn single_column_range_target(expr: &ScalarExpr) -> Option<Symbol> {
    let ScalarExpr::FunctionCall(call) = unwrap_bool_wrapper(expr)? else {
        return None;
    };
    let op = ComparisonOp::try_from_func_name(&call.func_name)?;
    if op == ComparisonOp::NotEqual || call.arguments.len() != 2 {
        return None;
    }
    let (lhs, rhs) = (&call.arguments[0], &call.arguments[1]);
    if let Some(col) = plain_fixed_width_column(lhs)
        && is_non_null_fixed_width_constant(rhs)
    {
        return Some(col);
    }
    if let Some(col) = plain_fixed_width_column(rhs)
        && is_non_null_fixed_width_constant(lhs)
    {
        return Some(col);
    }
    None
}

/// The estimated ratio of rows that `group` drops per byte it reads of each row, or `None` when
/// it drops too few rows to be promoted.
fn estimate_group_gain(
    group: &PredicateGroup,
    scan: &Scan,
    func_ctx: &FunctionContext,
) -> Option<f64> {
    let mut cols: BTreeSet<Symbol> = BTreeSet::new();
    let mut col_types: HashMap<Symbol, DataType> = HashMap::new();
    for pred in &group.predicates {
        collect_column_types(pred, &mut cols, &mut col_types);
    }

    let kept = estimate_group_selectivity(group, &cols, scan, func_ctx).clamp(0.0, 1.0);
    if kept >= MIN_UNPROMOTED_KEPT_RATIO {
        return None;
    }

    let width: f64 = cols
        .iter()
        .map(|col| {
            col_types
                .get(col)
                .or_else(|| scan.statistics.column_data_types.get(col))
                .and_then(|dt| estimated_column_byte_width(*col, dt, scan))
                .unwrap_or(8.0)
        })
        .sum::<f64>()
        .max(1.0);

    Some((1.0 - kept) / width)
}

fn collect_column_types(
    expr: &ScalarExpr,
    cols: &mut BTreeSet<Symbol>,
    col_types: &mut HashMap<Symbol, DataType>,
) {
    match expr {
        ScalarExpr::BoundColumnRef(col) => {
            cols.insert(col.column.index);
            col_types
                .entry(col.column.index)
                .or_insert_with(|| (*col.column.data_type).clone());
        }
        ScalarExpr::CastExpr(cast) => collect_column_types(&cast.argument, cols, col_types),
        ScalarExpr::FunctionCall(call) => {
            for arg in &call.arguments {
                collect_column_types(arg, cols, col_types);
            }
        }
        _ => {}
    }
}

fn estimate_group_selectivity(
    group: &PredicateGroup,
    cols: &BTreeSet<Symbol>,
    scan: &Scan,
    func_ctx: &FunctionContext,
) -> f64 {
    let heuristic = heuristic_group_selectivity(&group.predicates);

    // Only query `SelectivityEstimator` for single-column groups with table row counts
    // and column statistics; multi-column fixed-width predicates (e.g. `col1 < col2`)
    // fall back to `SelectivityEstimator`'s generic default which overstates selectivity.
    if cols.len() != 1 {
        return heuristic;
    }
    let col = *cols.iter().next().unwrap();
    let Some(num_rows) = scan
        .statistics
        .table_stats
        .as_ref()
        .and_then(|s| s.num_rows)
        .filter(|&rows| rows > 0)
    else {
        return heuristic;
    };
    let Some(Some(scan_col_stat)) = scan.statistics.column_stats.get(&col) else {
        return heuristic;
    };

    let histogram = scan.statistics.histograms.get(&col).cloned().flatten();
    let Ok(Some(column_stat)) = scan_col_stat.basic.to_column_stat(
        Some(num_rows),
        histogram.clone(),
        scan_col_stat.histogram_spacing_unit,
    ) else {
        return heuristic;
    };

    let has_rich_stats = column_stat.ndv().expected.is_some()
        || histogram.is_some()
        || scan.statistics.top_n.contains_key(&col)
        || scan.statistics.count_min_sketch.contains_key(&col);

    // When a Fuse table has min/max column statistics without ANALYZE histograms/NDV,
    // `SelectivityEstimator` falls back to a fixed 0.20 for in-range predicates. For
    // single-column range intervals, linearly interpolate against `[min, max]` directly
    // (after narrowing e.g. `CAST(Date AS Timestamp)`) so selectivity reflects actual
    // column span.
    if !has_rich_stats
        && group.range_column.is_some()
        && !is_point_equality_group(group)
        && let Some(est) =
            estimate_range_from_min_max(&group.predicates, &scan_col_stat.basic, num_rows, func_ctx)
    {
        return est;
    }

    let mut column_stats = ColumnStatSet::default();
    column_stats.insert(col, column_stat);
    let mut top_n = TopNSet::default();
    if let Some(t) = scan.statistics.top_n.get(&col) {
        top_n.insert(col, t.clone());
    }
    let mut cms = CountMinSketchSet::default();
    if let Some(c) = scan.statistics.count_min_sketch.get(&col) {
        cms.insert(col, c.clone());
    }

    let mut estimator = SelectivityEstimator::new(column_stats, StatCardinality::exact(num_rows))
        .with_top_n(top_n)
        .with_count_min_sketch(cms);
    let Ok(out_rows) = estimator.apply(&group.predicates, func_ctx) else {
        return heuristic;
    };
    let estimated = (out_rows / num_rows as f64).clamp(0.0, 1.0);

    // Without NDV/histogram/TopN/CMS, `SelectivityEstimator` falls back to 0.20 for
    // in-range point equality, `IN`, and single-column equality-`OR` lists, which would
    // flatten `=` vs multi-value `IN` and under-rank equality vs range predicates. Keep
    // exact empty/all-true results from min/max, otherwise prefer the heuristic.
    if is_equality_or_in_group(group) && !has_rich_stats && estimated > 0.0 && estimated < 1.0 {
        return heuristic;
    }

    estimated
}

fn estimate_range_from_min_max(
    predicates: &[ScalarExpr],
    basic: &databend_common_catalog::statistics::BasicColumnStatistics,
    num_rows: u64,
    func_ctx: &FunctionContext,
) -> Option<f64> {
    let col_min = basic.min()?.as_double().ok()?;
    let col_max = basic.max()?.as_double().ok()?;
    if !col_min.is_finite() || !col_max.is_finite() || col_max < col_min {
        return None;
    }

    let mut lo = col_min;
    let mut hi = col_max;
    let mut is_discrete = false;
    let mut matched_any = false;

    for pred in predicates {
        let expr = pred.as_expr().ok()?;
        let (folded, _) = ConstantFolder::fold(Cow::Owned(expr), func_ctx, &BUILTIN_FUNCTIONS);
        let Expr::FunctionCall(call) = folded.as_ref() else {
            return None;
        };
        let op = ComparisonOp::try_from_func_name(&call.function.signature.name)?;
        if op == ComparisonOp::NotEqual || call.args.len() != 2 {
            return None;
        }
        let (col_dt, op, scalar) = match (&call.args[0], &call.args[1]) {
            (Expr::ColumnRef(c), Expr::Constant(k)) => (&c.data_type, op, &k.scalar),
            (Expr::Constant(k), Expr::ColumnRef(c)) => (&c.data_type, op.reverse(), &k.scalar),
            _ => return None,
        };
        let bound = scalar.clone().to_datum()?.as_double().ok()?;
        if !bound.is_finite() {
            return None;
        }
        let discrete = matches!(
            col_dt.remove_nullable(),
            DataType::Date
                | DataType::Number(
                    databend_common_expression::types::NumberDataType::Int8
                        | databend_common_expression::types::NumberDataType::Int16
                        | databend_common_expression::types::NumberDataType::Int32
                        | databend_common_expression::types::NumberDataType::Int64
                        | databend_common_expression::types::NumberDataType::UInt8
                        | databend_common_expression::types::NumberDataType::UInt16
                        | databend_common_expression::types::NumberDataType::UInt32
                        | databend_common_expression::types::NumberDataType::UInt64
                )
        );
        is_discrete |= discrete;
        matched_any = true;
        let eps = if discrete { 1.0 } else { 0.0 };
        match op {
            ComparisonOp::GTE => lo = lo.max(bound),
            ComparisonOp::GT => lo = lo.max(bound + eps),
            ComparisonOp::LTE => hi = hi.min(bound),
            ComparisonOp::LT => hi = hi.min(bound - eps),
            ComparisonOp::Equal => {
                lo = lo.max(bound);
                hi = hi.min(bound);
            }
            ComparisonOp::NotEqual => return None,
        }
    }

    if !matched_any {
        return None;
    }
    let non_null_ratio =
        ((num_rows.saturating_sub(basic.null_count())) as f64 / num_rows as f64).clamp(0.0, 1.0);
    if lo > hi {
        return Some(0.0);
    }
    let frac = if is_discrete {
        ((hi - lo + 1.0) / (col_max - col_min + 1.0)).clamp(0.0, 1.0)
    } else if col_max == col_min {
        1.0
    } else {
        ((hi - lo) / (col_max - col_min)).clamp(0.0, 1.0)
    };
    Some((frac * non_null_ratio).clamp(0.0, 1.0))
}

fn is_point_equality_group(group: &PredicateGroup) -> bool {
    group.range_column.is_some()
        && group.predicates.iter().any(|p| {
            matches!(
                p,
                ScalarExpr::FunctionCall(call) if call.func_name == "eq"
            )
        })
}

fn is_equality_or_in_group(group: &PredicateGroup) -> bool {
    !group.predicates.is_empty()
        && group.predicates.iter().all(|p| {
            if extract_single_column_eq(p).is_some() || extract_single_column_eq_or(p).is_some() {
                return true;
            }
            matches!(
                unwrap_bool_wrapper(p),
                Some(ScalarExpr::FunctionCall(call))
                    if call.func_name == "contains" && call.arguments.len() == 2
            )
        })
}

fn heuristic_group_selectivity(predicates: &[ScalarExpr]) -> f64 {
    predicates
        .iter()
        .map(heuristic_expr_selectivity)
        .fold(1.0, |acc, s| acc * s)
}

fn heuristic_expr_selectivity(expr: &ScalarExpr) -> f64 {
    match expr {
        ScalarExpr::BoundColumnRef(_) => DEFAULT_BOOL_SELECTIVITY,
        ScalarExpr::CastExpr(cast) => heuristic_expr_selectivity(&cast.argument),
        ScalarExpr::FunctionCall(call) => match call.func_name.as_str() {
            "and" | "and_filters" => heuristic_group_selectivity(&call.arguments),
            "or" | "or_filters" => call
                .arguments
                .iter()
                .map(heuristic_expr_selectivity)
                .sum::<f64>()
                .min(1.0),
            "not" if call.arguments.len() == 1 => {
                (1.0 - heuristic_expr_selectivity(&call.arguments[0])).clamp(0.0, 1.0)
            }
            "is_true" if call.arguments.len() == 1 => {
                heuristic_expr_selectivity(&call.arguments[0])
            }
            "is_null" => DEFAULT_IS_NULL_SELECTIVITY,
            "is_not_null" => DEFAULT_IS_NOT_NULL_SELECTIVITY,
            "eq" if call.arguments.len() == 2 => {
                if extract_single_column_eq(expr).is_some() {
                    DEFAULT_EQ_SELECTIVITY
                } else {
                    DEFAULT_COL_EQ_SELECTIVITY
                }
            }
            "noteq" => DEFAULT_NOTEQ_SELECTIVITY,
            "lt" | "lte" | "gt" | "gte" if call.arguments.len() == 2 => {
                if is_col_vs_const(&call.arguments[0], &call.arguments[1]) {
                    DEFAULT_RANGE_SELECTIVITY
                } else {
                    DEFAULT_COL_RANGE_SELECTIVITY
                }
            }
            "contains" if call.arguments.len() == 2 => {
                let len = const_fixed_width_array_len(&call.arguments[0])
                    .or_else(|| const_string_array_len(&call.arguments[0]))
                    .unwrap_or(1);
                (DEFAULT_EQ_SELECTIVITY * len.max(1) as f64).min(0.50)
            }
            _ => DEFAULT_BOOL_SELECTIVITY,
        },
        _ => DEFAULT_BOOL_SELECTIVITY,
    }
}

fn is_col_vs_const(lhs: &ScalarExpr, rhs: &ScalarExpr) -> bool {
    (plain_fixed_width_column(lhs).is_some() && is_non_null_fixed_width_constant(rhs))
        || (plain_fixed_width_column(rhs).is_some() && is_non_null_fixed_width_constant(lhs))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_catalog::statistics::BasicColumnStatistics;
    use databend_common_catalog::table::TableStatistics;
    use databend_common_expression::FromData;
    use databend_common_expression::stat_distribution::NdvEstimate;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_statistics::Datum;

    use super::*;
    use crate::Visibility;
    use crate::plans::BoundColumnRef;
    use crate::plans::CastExpr;
    use crate::plans::ConstantExpr;
    use crate::plans::FunctionCall;
    use crate::plans::ScanColumnStatistics;
    use crate::plans::Statistics;

    fn col(index: usize, name: &str, data_type: DataType) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBinding {
                database_name: None,
                table_name: Some("t".to_string()),
                column_position: None,
                column_name: name.to_string(),
                column_name_lower: None,
                index: Symbol::new(index),
                data_type: Box::new(data_type),
                visibility: Visibility::Visible,
                table_index: Some(0),
                virtual_expr: None,
                is_srf: false,
            },
        })
    }

    fn const_scalar(value: Scalar) -> ScalarExpr {
        ScalarExpr::ConstantExpr(ConstantExpr { span: None, value })
    }

    fn call(name: &str, args: Vec<ScalarExpr>, return_type: DataType) -> ScalarExpr {
        ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: name.to_string(),
            params: vec![],
            arguments: args,
            return_type: Box::new(return_type),
        })
    }

    fn cast(arg: ScalarExpr, target_type: DataType, is_try: bool) -> ScalarExpr {
        ScalarExpr::CastExpr(CastExpr {
            span: None,
            is_try,
            argument: Box::new(arg),
            target_type: Box::new(target_type),
        })
    }

    fn empty_scan() -> Scan {
        Scan::default()
    }

    fn compare(name: &str, left: ScalarExpr, right: ScalarExpr) -> ScalarExpr {
        call(name, vec![left, right], DataType::Boolean)
    }

    fn string(value: &str) -> ScalarExpr {
        const_scalar(Scalar::String(value.to_string()))
    }

    fn number(value: NumberScalar) -> ScalarExpr {
        const_scalar(Scalar::Number(value))
    }

    /// A scan of 1,000,000 rows with the min, max, NDV and bytes per row of its columns.
    fn scan_with_stats(columns: Vec<(usize, Datum, Datum, f64, u64)>) -> Scan {
        let num_rows = 1_000_000;
        let column_stats = columns
            .into_iter()
            .map(|(index, min, max, ndv, bytes_per_row)| {
                let basic = BasicColumnStatistics::new(
                    Some(min),
                    Some(max),
                    0,
                    bytes_per_row * num_rows,
                    NdvEstimate::exact(ndv),
                    Some(num_rows),
                )
                .unwrap();
                (
                    Symbol::new(index),
                    Some(ScanColumnStatistics {
                        basic,
                        histogram_spacing_unit: 1.0,
                        sum: None,
                        null_count_lower_bound: false,
                    }),
                )
            })
            .collect();
        Scan {
            statistics: Arc::new(Statistics {
                table_stats: Some(TableStatistics {
                    num_rows: Some(num_rows),
                    ..Default::default()
                }),
                column_stats,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn order(predicates: &[&ScalarExpr], scan: &Scan) -> Vec<ScalarExpr> {
        order_prewhere_predicates(
            predicates.iter().copied().cloned().collect(),
            scan,
            &FunctionContext::default(),
        )
    }

    #[test]
    fn test_predicates_with_fallible_implicit_casts_are_not_promoted() {
        let u = col(1, "u", DataType::Number(NumberDataType::UInt64));
        let i = col(2, "i", DataType::Number(NumberDataType::Int64));
        let small = col(3, "small", DataType::Number(NumberDataType::UInt32));
        let s = col(4, "s", DataType::String);
        let d = col(5, "d", DataType::Date);
        let scan = scan_with_stats(vec![
            (1, Datum::UInt(0), Datum::UInt(u64::MAX), 1_000_000.0, 8),
            (2, Datum::Int(0), Datum::Int(1_000), 1_000.0, 8),
        ]);

        let like = compare("like", s, string("ok%"));
        let minus_one = || number(NumberScalar::Int64(-1));
        let five = || number(NumberScalar::UInt64(5));
        let u_eq = |value| compare("eq", u.clone(), value);
        let array = const_scalar(Scalar::Array(Int64Type::from_data(vec![-1, 5])));
        // Each casts `u` to `Int64`.
        for fallible in [
            compare("gt", u.clone(), i.clone()),
            compare("gt", i.clone(), u.clone()),
            compare("noteq", u.clone(), minus_one()),
            u_eq(minus_one()),
            compare("or", u_eq(minus_one()), u_eq(five())),
            compare("contains", array, u.clone()),
        ] {
            assert!(!is_safe_promotable_predicate(
                &fallible,
                &FunctionContext::default()
            ));
            for scan in [&empty_scan(), &scan] {
                assert_eq!(order(&[&like, &fallible], scan), vec![
                    like.clone(),
                    fallible.clone()
                ]);
            }
        }

        // The guard drops no row by the statistics, and still runs first.
        let guard = compare(
            "lte",
            u.clone(),
            number(NumberScalar::UInt64(i64::MAX as u64)),
        );
        let guarded = compare("gt", u.clone(), i.clone());
        let small_scan = scan_with_stats(vec![
            (1, Datum::UInt(0), Datum::UInt(1_000), 1_000.0, 8),
            (2, Datum::Int(0), Datum::Int(1_000), 1_000.0, 8),
        ]);
        assert_eq!(order(&[&guard, &guarded], &small_scan), vec![
            guard, guarded
        ]);

        // Implicit casts that cannot fail do not prevent the promotion.
        for infallible in [
            compare("gt", small.clone(), i),
            u_eq(five()),
            compare("or", u_eq(number(NumberScalar::UInt8(7))), u_eq(five())),
            compare("lt", d, const_scalar(Scalar::Timestamp(0))),
        ] {
            assert_eq!(order(&[&like, &infallible], &empty_scan()), vec![
                infallible,
                like.clone()
            ]);
        }
    }

    #[test]
    fn test_predicates_dropping_hardly_any_row_are_not_promoted() {
        let k = col(1, "k", DataType::Number(NumberDataType::Int64));
        let a = col(2, "a", DataType::Number(NumberDataType::Int64));
        let like = compare("like", col(3, "s", DataType::String), string("abc%"));
        let k_noteq = compare("noteq", k.clone(), number(NumberScalar::Int64(0)));
        let k_ge = compare("gte", k.clone(), number(NumberScalar::Int64(1)));
        let k_le = compare("lte", k, number(NumberScalar::Int64(1_000_000)));
        let a_eq = compare("eq", a, number(NumberScalar::Int64(7)));
        let scan = scan_with_stats(vec![
            (1, Datum::Int(1), Datum::Int(1_000_000), 1_000_000.0, 8),
            (2, Datum::Int(0), Datum::Int(999), 1_000.0, 8),
        ]);

        for scan in [&empty_scan(), &scan] {
            assert_eq!(order(&[&like, &k_noteq], scan), vec![
                like.clone(),
                k_noteq.clone()
            ]);
        }
        // Both bounds of the range keep their places, around and after the selective predicate.
        assert_eq!(order(&[&k_ge, &like, &k_le, &a_eq], &scan), vec![
            a_eq, k_ge, like, k_le
        ]);
    }

    #[test]
    fn test_string_predicates_are_ranked_by_recorded_width() {
        let amount = col(
            1,
            "amount",
            DataType::Decimal(DecimalSize::new(38, 0).unwrap()),
        );
        let note_eq = compare("eq", col(2, "note", DataType::String), string("x"));
        let amount_lt = compare("lt", amount, number(NumberScalar::Int64(300)));
        let scan = |note_bytes| {
            scan_with_stats(vec![
                (1, Datum::Int(0), Datum::Int(999), 1_000.0, 16),
                (
                    2,
                    Datum::Bytes(b"a".to_vec()),
                    Datum::Bytes(b"z".to_vec()),
                    1_000.0,
                    note_bytes,
                ),
            ])
        };

        assert_eq!(order(&[&note_eq, &amount_lt], &scan(2048)), vec![
            amount_lt.clone(),
            note_eq.clone()
        ]);
        // Without a recorded size, or with that of short strings, the string is read first.
        for note_bytes in [0, 16] {
            assert_eq!(order(&[&amount_lt, &note_eq], &scan(note_bytes)), vec![
                note_eq.clone(),
                amount_lt.clone()
            ]);
        }
    }

    #[test]
    fn test_fixed_width_promoted_before_string_preserving_string_order() {
        // Mirrors TPC-H Q12: string IN predicate precedes Date comparisons.
        let shipmode = col(1, "l_shipmode", DataType::String);
        let commitdate = col(2, "l_commitdate", DataType::Date);
        let receiptdate = col(3, "l_receiptdate", DataType::Date);
        let shipdate = col(4, "l_shipdate", DataType::Date);

        let p_shipmode = call(
            "or",
            vec![
                call(
                    "eq",
                    vec![
                        shipmode.clone(),
                        const_scalar(Scalar::String("MAIL".to_string())),
                    ],
                    DataType::Boolean,
                ),
                call(
                    "eq",
                    vec![shipmode, const_scalar(Scalar::String("SHIP".to_string()))],
                    DataType::Boolean,
                ),
            ],
            DataType::Boolean,
        );
        let p_commit_lt_receipt = call(
            "lt",
            vec![commitdate.clone(), receiptdate.clone()],
            DataType::Boolean,
        );
        let p_ship_lt_commit = call("lt", vec![shipdate, commitdate], DataType::Boolean);
        let p_receipt_ge = call(
            "gte",
            vec![receiptdate.clone(), const_scalar(Scalar::Date(8766))],
            DataType::Boolean,
        );
        let p_receipt_lt = call(
            "lt",
            vec![
                cast(receiptdate, DataType::Timestamp, false),
                const_scalar(Scalar::Timestamp(788_918_400_000_000)),
            ],
            DataType::Boolean,
        );

        let ordered = order_prewhere_predicates(
            vec![
                p_shipmode.clone(),
                p_commit_lt_receipt.clone(),
                p_ship_lt_commit.clone(),
                p_receipt_ge.clone(),
                p_receipt_lt.clone(),
            ],
            &empty_scan(),
            &FunctionContext::default(),
        );

        // Receiptdate interval (4B, 2 bounds) first, then col-vs-col date comparisons
        // in written order, then string predicate last.
        assert_eq!(ordered, vec![
            p_receipt_ge,
            p_receipt_lt,
            p_commit_lt_receipt,
            p_ship_lt_commit,
            p_shipmode,
        ]);
    }

    #[test]
    fn test_tpch_q6_ranks_by_drop_ratio_over_width_with_stats() {
        let dec64 = DataType::Decimal(DecimalSize::new(15, 2).unwrap());
        let shipdate = col(1, "l_shipdate", DataType::Date);
        let discount = col(2, "l_discount", dec64.clone());
        let quantity = col(3, "l_quantity", dec64.clone());

        let p_qty = call(
            "lt",
            vec![
                quantity,
                const_scalar(Scalar::Number(NumberScalar::Int64(24))),
            ],
            DataType::Boolean,
        );
        let p_disc_ge = call(
            "gte",
            vec![
                discount.clone(),
                const_scalar(Scalar::Number(NumberScalar::Int64(5))),
            ],
            DataType::Boolean,
        );
        let p_disc_le = call(
            "lte",
            vec![
                discount,
                const_scalar(Scalar::Number(NumberScalar::Int64(7))),
            ],
            DataType::Boolean,
        );
        let p_date_ge = call(
            "gte",
            vec![shipdate.clone(), const_scalar(Scalar::Date(8766))],
            DataType::Boolean,
        );
        let p_date_lt = call(
            "lt",
            vec![shipdate, const_scalar(Scalar::Date(9131))],
            DataType::Boolean,
        );

        // Without stats: 4B date interval > 8B discount interval > 8B single quantity bound.
        let ordered_no_stats = order_prewhere_predicates(
            vec![
                p_qty.clone(),
                p_disc_ge.clone(),
                p_date_ge.clone(),
                p_disc_le.clone(),
                p_date_lt.clone(),
            ],
            &empty_scan(),
            &FunctionContext::default(),
        );
        assert_eq!(ordered_no_stats, vec![
            p_date_ge.clone(),
            p_date_lt.clone(),
            p_disc_ge.clone(),
            p_disc_le.clone(),
            p_qty.clone(),
        ]);

        // With stats where `l_quantity < 24` is far more selective than `l_shipdate`
        // (e.g. narrow date table [1994-01-01, 1995-01-01], wide quantity [1, 1000]):
        // stats-driven ordering adapts accordingly.
        let mut stats = Statistics {
            table_stats: Some(TableStatistics {
                num_rows: Some(1_000_000),
                ..Default::default()
            }),
            ..Default::default()
        };
        stats.column_stats.insert(
            Symbol::new(1),
            Some(ScanColumnStatistics {
                basic: BasicColumnStatistics::new(
                    Some(Datum::Int(8766)),
                    Some(Datum::Int(9131)),
                    0,
                    4_000_000,
                    NdvEstimate::upper_bound(366.0),
                    Some(1_000_000),
                )
                .unwrap(),
                histogram_spacing_unit: 1.0,
                sum: None,
                null_count_lower_bound: false,
            }),
        );
        let int64_col = col(4, "k", DataType::Number(NumberDataType::Int64));
        stats.column_stats.insert(
            Symbol::new(4),
            Some(ScanColumnStatistics {
                basic: BasicColumnStatistics::new(
                    Some(Datum::Int(0)),
                    Some(Datum::Int(10_000)),
                    0,
                    8_000_000,
                    NdvEstimate::upper_bound(10_001.0),
                    Some(1_000_000),
                )
                .unwrap(),
                histogram_spacing_unit: 1.0,
                sum: None,
                null_count_lower_bound: false,
            }),
        );
        let scan = Scan {
            statistics: Arc::new(stats),
            ..Default::default()
        };

        let p_k_lt = call(
            "lt",
            vec![
                int64_col,
                const_scalar(Scalar::Number(NumberScalar::Int64(10))),
            ],
            DataType::Boolean,
        );
        let ordered_with_stats = order_prewhere_predicates(
            vec![p_date_ge.clone(), p_date_lt.clone(), p_k_lt.clone()],
            &scan,
            &FunctionContext::default(),
        );
        // `p_date_ge AND p_date_lt` spans ~100% of [8766, 9131] (drop ~0), while
        // `k < 10` drops 99.9% of [0, 10000] -> `k < 10` wins!
        assert_eq!(ordered_with_stats, vec![p_k_lt, p_date_ge, p_date_lt]);
    }

    #[test]
    fn test_fallible_expressions_never_moved_ahead_of_guard() {
        let a = col(1, "a", DataType::Number(NumberDataType::Int32));
        let b = col(2, "b", DataType::Number(NumberDataType::Int32));
        let s = col(3, "s", DataType::String);

        // `b <> 0 AND 10 / b > 1`: guard `b <> 0` MUST stay before `10 / b > 1`.
        let p_guard = call(
            "noteq",
            vec![
                b.clone(),
                const_scalar(Scalar::Number(NumberScalar::Int32(0))),
            ],
            DataType::Boolean,
        );
        let p_div = call(
            "gt",
            vec![
                call(
                    "div",
                    vec![
                        const_scalar(Scalar::Number(NumberScalar::Int32(10))),
                        b.clone(),
                    ],
                    DataType::Number(NumberDataType::Float64),
                ),
                const_scalar(Scalar::Number(NumberScalar::Int32(1))),
            ],
            DataType::Boolean,
        );
        let ordered = order_prewhere_predicates(
            vec![p_guard.clone(), p_div.clone()],
            &empty_scan(),
            &FunctionContext::default(),
        );
        assert_eq!(ordered, vec![p_guard.clone(), p_div.clone()]);

        // `s = 'valid' AND CAST(s AS Int32) > 5 AND a = 1`:
        // `a = 1` (infallible fixed-width) may move first; `s = 'valid'` MUST remain
        // before `CAST(s AS Int32) > 5`.
        let p_s_eq = call(
            "eq",
            vec![s.clone(), const_scalar(Scalar::String("valid".to_string()))],
            DataType::Boolean,
        );
        let p_cast_str = call(
            "gt",
            vec![
                cast(s, DataType::Number(NumberDataType::Int32), false),
                const_scalar(Scalar::Number(NumberScalar::Int32(5))),
            ],
            DataType::Boolean,
        );
        let p_a_eq = call(
            "eq",
            vec![a, const_scalar(Scalar::Number(NumberScalar::Int32(1)))],
            DataType::Boolean,
        );
        let ordered = order_prewhere_predicates(
            vec![p_s_eq.clone(), p_cast_str.clone(), p_a_eq.clone()],
            &empty_scan(),
            &FunctionContext::default(),
        );
        assert_eq!(ordered, vec![p_a_eq, p_s_eq, p_cast_str]);

        // Lossy narrowing cast (`Int64 -> Int32`) and `Nullable -> NonNull` cast are
        // potentially fallible and must NOT be promoted before an earlier guard.
        let big = col(4, "big", DataType::Number(NumberDataType::Int64));
        let nullable_d = col(5, "d", DataType::Date.wrap_nullable());
        let p_lossy = call(
            "eq",
            vec![
                cast(big, DataType::Number(NumberDataType::Int32), false),
                const_scalar(Scalar::Number(NumberScalar::Int32(1))),
            ],
            DataType::Boolean,
        );
        let p_from_nullable = call(
            "eq",
            vec![
                cast(nullable_d, DataType::Timestamp, false),
                const_scalar(Scalar::Timestamp(0)),
            ],
            DataType::Boolean,
        );
        let ordered = order_prewhere_predicates(
            vec![p_guard.clone(), p_lossy.clone(), p_from_nullable.clone()],
            &empty_scan(),
            &FunctionContext::default(),
        );
        assert_eq!(ordered, vec![p_guard, p_lossy, p_from_nullable]);
    }

    #[test]
    fn test_tpch_q19_keeps_compound_range_or_last_and_ranks_string_predicates() {
        let dec64 = DataType::Decimal(DecimalSize::new(15, 2).unwrap());
        let shipmode = col(1, "l_shipmode", DataType::String);
        let shipinstruct = col(2, "l_shipinstruct", DataType::String);
        let quantity = col(3, "l_quantity", dec64.clone());

        let p_shipmode_or = call(
            "or",
            vec![
                call(
                    "eq",
                    vec![
                        shipmode.clone(),
                        const_scalar(Scalar::String("AIR".to_string())),
                    ],
                    DataType::Boolean,
                ),
                call(
                    "eq",
                    vec![
                        shipmode.clone(),
                        const_scalar(Scalar::String("AIR REG".to_string())),
                    ],
                    DataType::Boolean,
                ),
            ],
            DataType::Boolean,
        );
        let p_shipinstruct_eq = call(
            "eq",
            vec![
                shipinstruct,
                const_scalar(Scalar::String("DELIVER IN PERSON".to_string())),
            ],
            DataType::Boolean,
        );
        let qty_between = |lo: i64, hi: i64| {
            call(
                "and",
                vec![
                    call(
                        "gte",
                        vec![
                            quantity.clone(),
                            const_scalar(Scalar::Number(NumberScalar::Int64(lo))),
                        ],
                        DataType::Boolean,
                    ),
                    call(
                        "lte",
                        vec![
                            quantity.clone(),
                            const_scalar(Scalar::Number(NumberScalar::Int64(hi))),
                        ],
                        DataType::Boolean,
                    ),
                ],
                DataType::Boolean,
            )
        };
        let p_qty_compound_or = call(
            "or",
            vec![
                call(
                    "or",
                    vec![qty_between(1, 11), qty_between(10, 20)],
                    DataType::Boolean,
                ),
                qty_between(20, 30),
            ],
            DataType::Boolean,
        );

        // Without stats: `l_shipinstruct = 'DELIVER IN PERSON'` (eq, 0.95/16) beats
        // `l_shipmode IN ('AIR', 'AIR REG')` (2-way eq-OR, 0.90/16), and the compound
        // 3-branch `l_quantity` range-OR stays deferred last.
        let ordered_no_stats = order_prewhere_predicates(
            vec![
                p_shipmode_or.clone(),
                p_shipinstruct_eq.clone(),
                p_qty_compound_or.clone(),
            ],
            &empty_scan(),
            &FunctionContext::default(),
        );
        assert_eq!(ordered_no_stats, vec![
            p_shipinstruct_eq.clone(),
            p_shipmode_or.clone(),
            p_qty_compound_or.clone(),
        ]);

        // With Fuse min/max-only statistics (no ANALYZE histograms/NDV), the recorded widths
        // count too: the values of `l_shipmode` are inlined in their 16-byte views, those of
        // `l_shipinstruct` mostly are not, so `l_shipmode` (0.90/16) is read first (0.95/24).
        let mut stats = Statistics {
            table_stats: Some(TableStatistics {
                num_rows: Some(600_000_000),
                ..Default::default()
            }),
            ..Default::default()
        };
        stats.column_stats.insert(
            Symbol::new(1),
            Some(ScanColumnStatistics {
                basic: BasicColumnStatistics::new(
                    Some(Datum::Bytes(b"AIR".to_vec())),
                    Some(Datum::Bytes(b"TRUCK".to_vec())),
                    0,
                    9_600_000_000,
                    NdvEstimate::upper_bound(600_000_000.0),
                    Some(600_000_000),
                )
                .unwrap(),
                histogram_spacing_unit: 1.0,
                sum: None,
                null_count_lower_bound: false,
            }),
        );
        stats.column_stats.insert(
            Symbol::new(2),
            Some(ScanColumnStatistics {
                basic: BasicColumnStatistics::new(
                    Some(Datum::Bytes(b"COLLECT COD".to_vec())),
                    Some(Datum::Bytes(b"TAKE BACK RETURN".to_vec())),
                    0,
                    14_400_000_000,
                    NdvEstimate::upper_bound(600_000_000.0),
                    Some(600_000_000),
                )
                .unwrap(),
                histogram_spacing_unit: 1.0,
                sum: None,
                null_count_lower_bound: false,
            }),
        );
        stats.column_stats.insert(
            Symbol::new(3),
            Some(ScanColumnStatistics {
                basic: BasicColumnStatistics::new(
                    Some(Datum::Int(1)),
                    Some(Datum::Int(50)),
                    0,
                    4_800_000_000,
                    NdvEstimate::upper_bound(50.0),
                    Some(600_000_000),
                )
                .unwrap(),
                histogram_spacing_unit: 1.0,
                sum: None,
                null_count_lower_bound: false,
            }),
        );
        let scan = Scan {
            statistics: Arc::new(stats),
            ..Default::default()
        };

        let ordered_with_minmax = order_prewhere_predicates(
            vec![
                p_shipmode_or.clone(),
                p_shipinstruct_eq.clone(),
                p_qty_compound_or.clone(),
            ],
            &scan,
            &FunctionContext::default(),
        );
        assert_eq!(ordered_with_minmax, vec![
            p_shipmode_or,
            p_shipinstruct_eq.clone(),
            p_qty_compound_or.clone(),
        ]);

        // The `contains(array_distinct(array(...)), l_shipmode)` form of IN ranks the same.
        let p_shipmode_contains = call(
            "contains",
            vec![
                call(
                    "array_distinct",
                    vec![call(
                        "array",
                        vec![
                            const_scalar(Scalar::String("AIR".to_string())),
                            const_scalar(Scalar::String("AIR REG".to_string())),
                        ],
                        DataType::Array(Box::new(DataType::String)),
                    )],
                    DataType::Array(Box::new(DataType::String)),
                ),
                shipmode.clone(),
            ],
            DataType::Boolean,
        );
        let ordered_contains = order_prewhere_predicates(
            vec![
                p_shipmode_contains.clone(),
                p_shipinstruct_eq.clone(),
                p_qty_compound_or.clone(),
            ],
            &scan,
            &FunctionContext::default(),
        );
        assert_eq!(ordered_contains, vec![
            p_shipmode_contains,
            p_shipinstruct_eq,
            p_qty_compound_or
        ]);

        // General ORs (range-OR, multi-column OR) and large string IN (>8 values) must NOT
        // be promoted ahead of earlier deferred predicates; simple fixed-width eq-OR IS promoted.
        let a = col(4, "a", DataType::Number(NumberDataType::Int32));
        let b = col(5, "b", DataType::Number(NumberDataType::Int32));
        let p_like = call(
            "like",
            vec![
                shipmode.clone(),
                const_scalar(Scalar::String("%AIR%".to_string())),
            ],
            DataType::Boolean,
        );
        let p_range_or = call(
            "or",
            vec![
                call(
                    "lt",
                    vec![
                        quantity.clone(),
                        const_scalar(Scalar::Number(NumberScalar::Int64(10))),
                    ],
                    DataType::Boolean,
                ),
                call(
                    "gt",
                    vec![
                        quantity,
                        const_scalar(Scalar::Number(NumberScalar::Int64(40))),
                    ],
                    DataType::Boolean,
                ),
            ],
            DataType::Boolean,
        );
        let p_multi_col_or = call(
            "or",
            vec![
                call(
                    "eq",
                    vec![
                        a.clone(),
                        const_scalar(Scalar::Number(NumberScalar::Int32(1))),
                    ],
                    DataType::Boolean,
                ),
                call(
                    "eq",
                    vec![b, const_scalar(Scalar::Number(NumberScalar::Int32(2)))],
                    DataType::Boolean,
                ),
            ],
            DataType::Boolean,
        );
        let p_large_str_in = call(
            "contains",
            vec![
                call(
                    "array",
                    (0..9)
                        .map(|i| const_scalar(Scalar::String(format!("v{i}"))))
                        .collect(),
                    DataType::Array(Box::new(DataType::String)),
                ),
                shipmode,
            ],
            DataType::Boolean,
        );
        let p_fixed_eq_or = call(
            "or",
            vec![
                call(
                    "eq",
                    vec![
                        a.clone(),
                        const_scalar(Scalar::Number(NumberScalar::Int32(1))),
                    ],
                    DataType::Boolean,
                ),
                call(
                    "eq",
                    vec![a, const_scalar(Scalar::Number(NumberScalar::Int32(2)))],
                    DataType::Boolean,
                ),
            ],
            DataType::Boolean,
        );

        let ordered_disjunctions = order_prewhere_predicates(
            vec![
                p_like.clone(),
                p_range_or.clone(),
                p_multi_col_or.clone(),
                p_large_str_in.clone(),
                p_fixed_eq_or.clone(),
            ],
            &empty_scan(),
            &FunctionContext::default(),
        );
        assert_eq!(ordered_disjunctions, vec![
            p_fixed_eq_or,
            p_like,
            p_range_or,
            p_multi_col_or,
            p_large_str_in,
        ]);
    }

    #[test]
    fn test_nondeterministic_predicates_not_reordered() {
        let a = col(1, "a", DataType::Number(NumberDataType::Int32));
        let p_rand = call(
            "gt",
            vec![
                call("rand", vec![], DataType::Number(NumberDataType::Float64)),
                const_scalar(Scalar::Number(NumberScalar::Float64(0.5.into()))),
            ],
            DataType::Boolean,
        );
        let p_a_eq = call(
            "eq",
            vec![a, const_scalar(Scalar::Number(NumberScalar::Int32(1)))],
            DataType::Boolean,
        );
        let ordered = order_prewhere_predicates(
            vec![p_rand.clone(), p_a_eq.clone()],
            &empty_scan(),
            &FunctionContext::default(),
        );
        assert_eq!(ordered, vec![p_rand, p_a_eq]);
    }
}
