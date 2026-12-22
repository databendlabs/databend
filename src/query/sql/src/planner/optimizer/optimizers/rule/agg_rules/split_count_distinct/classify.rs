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

use databend_common_expression::types::DataType;

use crate::Symbol;
use crate::plans::Aggregate;
use crate::plans::AggregateFunction;
use crate::plans::BoundColumnRef;
use crate::plans::ScalarExpr;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CompanionOp {
    Count,
    Sum0,
    Sum,
    Min,
    Max,
}

impl CompanionOp {
    pub(super) fn outer_func_name(self) -> &'static str {
        match self {
            Self::Count | Self::Sum0 => "sum0",
            Self::Sum => "sum",
            Self::Min => "min",
            Self::Max => "max",
        }
    }
}

pub(super) struct DistinctCall<'a> {
    pub output_index: Symbol,
    pub func: &'a AggregateFunction,
    /// Unique arguments in call order; includes any argument also present in `GROUP BY` so
    /// NULL-skipping checks preserve multi-argument `COUNT(DISTINCT g, x)` semantics.
    pub args: Vec<&'a BoundColumnRef>,
    /// Index into [`ClassifiedAggregate::distinct_sets`].
    pub set_idx: usize,
}

pub(super) struct CompanionCall<'a> {
    pub output_index: Symbol,
    pub raw_scalar: &'a ScalarExpr,
    pub func: &'a AggregateFunction,
    pub op: CompanionOp,
}

pub(super) enum SplitItem<'a> {
    Distinct(DistinctCall<'a>),
    Companion(CompanionCall<'a>),
}

/// ```text
/// SELECT g, count(DISTINCT g, x), count(DISTINCT x, x), count(DISTINCT y), sum(v)
/// FROM t GROUP BY g
///
/// items         = [Distinct(args [g, x], set 0), Distinct(args [x], set 0),
///                  Distinct(args [y], set 1), Companion(Sum)]
/// extra_cols    = [x, y]          // distinct arguments outside GROUP BY
/// distinct_sets = [0b01, 0b10]    // masks over extra_cols: {x}, {y}
/// ```
pub(super) struct ClassifiedAggregate<'a> {
    pub items: Vec<SplitItem<'a>>,
    pub extra_cols: Vec<&'a BoundColumnRef>,
    pub distinct_sets: Vec<u32>,
}

pub(super) fn classify_aggregate_plan(agg: &Aggregate) -> Option<ClassifiedAggregate<'_>> {
    if agg.grouping_sets.is_some() || agg.rank_limit.is_some() {
        return None;
    }

    let group_columns = agg.group_items.iter().all(|group| {
        matches!(&group.scalar, ScalarExpr::BoundColumnRef(c) if c.column.index == group.index)
    });
    if !group_columns {
        return None;
    }

    let mut extra_cols: Vec<&BoundColumnRef> = Vec::new();
    let mut distinct_sets: Vec<u32> = Vec::new();
    let mut items = Vec::with_capacity(agg.aggregate_functions.len());

    for item in &agg.aggregate_functions {
        let ScalarExpr::AggregateFunction(func) = &item.scalar else {
            return None;
        };
        if !func.params.is_empty() || !func.sort_descs.is_empty() {
            return None;
        }

        let is_count_distinct = (func.func_name.eq_ignore_ascii_case("count") && func.distinct)
            || func.func_name.eq_ignore_ascii_case("count_distinct");
        if is_count_distinct {
            if func.args.is_empty() {
                return None;
            }
            let mut args: Vec<&BoundColumnRef> = Vec::with_capacity(func.args.len());
            for arg in &func.args {
                let ScalarExpr::BoundColumnRef(col) = arg else {
                    return None;
                };
                if matches!(
                    col.column.data_type.remove_nullable(),
                    DataType::Bitmap | DataType::Null
                ) {
                    return None;
                }
                if !args.iter().any(|a| a.column.index == col.column.index) {
                    args.push(col);
                }
            }

            let mut set = 0u32;
            for col in &args {
                if agg.group_items.iter().any(|g| g.index == col.column.index) {
                    continue;
                }
                let pos = match extra_cols
                    .iter()
                    .position(|c: &&BoundColumnRef| c.column.index == col.column.index)
                {
                    Some(pos) => pos,
                    // A set is a `u32` mask over `extra_cols`.
                    None if extra_cols.len() == u32::BITS as usize => return None,
                    None => {
                        extra_cols.push(*col);
                        extra_cols.len() - 1
                    }
                };
                set |= 1 << pos;
            }
            if set == 0 {
                return None;
            }
            let set_idx = match distinct_sets.iter().position(|&s| s == set) {
                Some(idx) => idx,
                None => {
                    distinct_sets.push(set);
                    distinct_sets.len() - 1
                }
            };

            items.push(SplitItem::Distinct(DistinctCall {
                output_index: item.index,
                func,
                args,
                set_idx,
            }));
            continue;
        }

        let op = classify_companion(func)?;
        items.push(SplitItem::Companion(CompanionCall {
            output_index: item.index,
            raw_scalar: &item.scalar,
            func,
            op,
        }));
    }

    if distinct_sets.is_empty() {
        return None;
    }

    Some(ClassifiedAggregate {
        items,
        extra_cols,
        distinct_sets,
    })
}

fn classify_companion(func: &AggregateFunction) -> Option<CompanionOp> {
    if func.distinct || matches!(func.return_type.as_ref(), DataType::Null) {
        return None;
    }
    if func.func_name.eq_ignore_ascii_case("count") && func.args.len() <= 1 {
        if let [arg] = func.args.as_slice()
            && matches!(arg.data_type().as_ref(), DataType::Null)
        {
            return None;
        }
        return Some(CompanionOp::Count);
    }
    let [arg] = func.args.as_slice() else {
        return None;
    };
    if matches!(arg.data_type().as_ref(), DataType::Null) {
        return None;
    }
    if func.func_name.eq_ignore_ascii_case("sum0") {
        Some(CompanionOp::Sum0)
    } else if func.func_name.eq_ignore_ascii_case("sum") {
        Some(CompanionOp::Sum)
    } else if func.func_name.eq_ignore_ascii_case("min") {
        Some(CompanionOp::Min)
    } else if func.func_name.eq_ignore_ascii_case("max") {
        Some(CompanionOp::Max)
    } else {
        None
    }
}
