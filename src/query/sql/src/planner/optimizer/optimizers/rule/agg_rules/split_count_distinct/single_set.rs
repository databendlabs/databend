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

//! Two-stage plan of an aggregate whose distinct calls share one key set, and the pieces
//! [`super::multi_set`] reuses:
//!
//! ```text
//! Aggregate: GROUP BY G; count(..) | sum0(hit) per distinct, merge(partial) per companion
//! └── [EvalScalar: hit flags]
//!     └── Aggregate: GROUP BY G ∪ extra_cols; partial companions
//! ```

use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;

use super::classify::ClassifiedAggregate;
use super::classify::CompanionCall;
use super::classify::DistinctCall;
use super::classify::SplitItem;
use crate::ColumnBindingBuilder;
use crate::MetadataRef;
use crate::Visibility;
use crate::optimizer::ir::SExpr;
use crate::plans::Aggregate;
use crate::plans::AggregateFunction;
use crate::plans::BoundColumnRef;
use crate::plans::CastExpr;
use crate::plans::ConstantExpr;
use crate::plans::EvalScalar;
use crate::plans::FunctionCall;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;

pub(super) const UINT64: DataType = DataType::Number(NumberDataType::UInt64);

pub(super) fn build_single_set_plan(
    agg: &Aggregate,
    classified: ClassifiedAggregate<'_>,
    child: Arc<SExpr>,
    metadata: &MetadataRef,
) -> Result<SExpr> {
    let mut inner = Aggregate {
        group_items: agg.group_items.clone(),
        ..Default::default()
    };
    inner
        .group_items
        .extend(classified.extra_cols.iter().map(|col| item_of(col)));

    let mut mid = Vec::new();
    let mut outer_aggs = Vec::with_capacity(classified.items.len());
    for item in classified.items {
        outer_aggs.push(match item {
            SplitItem::Distinct(dc) => {
                let nullable: Vec<&BoundColumnRef> = dc
                    .args
                    .iter()
                    .copied()
                    .filter(|col| col.column.data_type.is_nullable())
                    .collect();
                match (dc.args.as_slice(), &nullable[..]) {
                    // `count` skips the NULL of its only nullable argument.
                    ([col], _) | (_, [col]) => distinct_outer(&dc, "count", Some((*col).clone())),
                    (_, []) => distinct_outer(&dc, "count", None),
                    _ => {
                        let not_nulls = nullable
                            .iter()
                            .map(|col| call("is_not_null", vec![column(col)]));
                        let hit = hit_flag(&dc, not_nulls, &mut mid, metadata)?;
                        distinct_outer(&dc, "sum0", Some(hit))
                    }
                }
            }
            SplitItem::Companion(comp) => {
                let partial = companion_partial(&comp, &mut inner, metadata);
                companion_outer(&comp, &partial, &partial)
            }
        });
    }
    Ok(assemble(agg, inner, child, mid, outer_aggs))
}

/// Counts the deduplicated rows that satisfy all non-empty `conds`, for an outer `sum0`.
pub(super) fn hit_flag(
    dc: &DistinctCall<'_>,
    conds: impl IntoIterator<Item = Result<ScalarExpr>>,
    mid: &mut Vec<ScalarItem>,
    metadata: &MetadataRef,
) -> Result<BoundColumnRef> {
    let flag = call("if", vec![
        and_all(conds)?,
        literal(1u64.into()),
        literal(0u64.into()),
    ])?;
    let name = format!("__split_distinct_hit_{}", dc.output_index);
    Ok(eval_into(mid, metadata, name, UINT64, flag))
}

/// The outer `name(arg)` replacing a distinct call.
pub(super) fn distinct_outer(
    dc: &DistinctCall<'_>,
    name: &str,
    arg: Option<BoundColumnRef>,
) -> ScalarItem {
    let display_arg = arg.as_ref().map_or("", |c| c.column.column_name.as_str());
    let display_name = format!("{name}({display_arg})");
    ScalarItem {
        scalar: ScalarExpr::AggregateFunction(AggregateFunction {
            func_name: name.to_string(),
            distinct: false,
            params: vec![],
            args: arg.iter().map(column).collect(),
            return_type: Box::new(UINT64),
            sort_descs: vec![],
            display_name,
            ..dc.func.clone()
        }),
        index: dc.output_index,
    }
}

/// Adds the companion itself to `inner` as a partial aggregate.
pub(super) fn companion_partial(
    comp: &CompanionCall<'_>,
    inner: &mut Aggregate,
    metadata: &MetadataRef,
) -> BoundColumnRef {
    let name = format!(
        "__split_distinct_{}_{}",
        comp.func.func_name, comp.output_index
    );
    let partial = derive(metadata, name, comp.func.return_type.as_ref().clone());
    inner.aggregate_functions.push(ScalarItem {
        scalar: comp.raw_scalar.clone(),
        index: partial.column.index,
    });
    partial
}

/// The outer merge of a companion over `arg`, its partial or a masked partial.
pub(super) fn companion_outer(
    comp: &CompanionCall<'_>,
    partial: &BoundColumnRef,
    arg: &BoundColumnRef,
) -> ScalarItem {
    let name = comp.op.outer_func_name();
    ScalarItem {
        scalar: ScalarExpr::AggregateFunction(AggregateFunction {
            func_name: name.to_string(),
            args: vec![column(arg)],
            display_name: format!("{name}({})", partial.column.column_name),
            ..comp.func.clone()
        }),
        index: comp.output_index,
    }
}

/// `Aggregate(outer_aggs) <- [EvalScalar(mid)] <- inner <- child`.
pub(super) fn assemble(
    agg: &Aggregate,
    inner: Aggregate,
    child: Arc<SExpr>,
    mid: Vec<ScalarItem>,
    outer_aggs: Vec<ScalarItem>,
) -> SExpr {
    let mut plan = SExpr::create_unary(Arc::new(inner.into()), child);
    if !mid.is_empty() {
        plan = SExpr::create_unary(Arc::new(EvalScalar { items: mid }.into()), Arc::new(plan));
    }
    let outer = Aggregate {
        aggregate_functions: outer_aggs,
        ..agg.clone()
    };
    SExpr::create_unary(Arc::new(outer.into()), Arc::new(plan))
}

/// Derives a column computed by `scalar`, appended to `items`.
pub(super) fn eval_into(
    items: &mut Vec<ScalarItem>,
    metadata: &MetadataRef,
    name: String,
    ty: DataType,
    scalar: ScalarExpr,
) -> BoundColumnRef {
    let col = derive(metadata, name, ty);
    items.push(ScalarItem {
        index: col.column.index,
        scalar,
    });
    col
}

pub(super) fn derive(metadata: &MetadataRef, name: String, ty: DataType) -> BoundColumnRef {
    let index = metadata
        .write()
        .add_derived_column(name.clone(), ty.clone());
    BoundColumnRef {
        span: None,
        column: ColumnBindingBuilder::new(name, index, Box::new(ty), Visibility::Visible).build(),
    }
}

pub(super) fn item_of(col: &BoundColumnRef) -> ScalarItem {
    ScalarItem {
        index: col.column.index,
        scalar: column(col),
    }
}

pub(super) fn column(col: &BoundColumnRef) -> ScalarExpr {
    ScalarExpr::BoundColumnRef(col.clone())
}

pub(super) fn literal(value: Scalar) -> ScalarExpr {
    ScalarExpr::ConstantExpr(ConstantExpr { span: None, value })
}

pub(super) fn call(name: &str, args: Vec<ScalarExpr>) -> Result<ScalarExpr> {
    Ok(ScalarExpr::FunctionCall(FunctionCall::new(
        None,
        name,
        vec![],
        args,
    )?))
}

/// Left-deep `and` of non-empty `conds`.
fn and_all(conds: impl IntoIterator<Item = Result<ScalarExpr>>) -> Result<ScalarExpr> {
    let mut conds = conds.into_iter();
    let first = conds.next().expect("non-empty conditions")?;
    conds.try_fold(first, |acc, cond| call("and", vec![acc, cond?]))
}

pub(super) fn cast(expr: ScalarExpr, ty: DataType) -> ScalarExpr {
    ScalarExpr::CastExpr(CastExpr {
        span: None,
        is_try: false,
        argument: Box::new(expr),
        target_type: Box::new(ty),
    })
}

pub(super) fn to_nullable(expr: ScalarExpr, ty: &DataType) -> ScalarExpr {
    if ty.is_nullable_or_null() {
        expr
    } else {
        cast(expr, ty.wrap_nullable())
    }
}
