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

pub(super) struct ClassifiedAggregate<'a> {
    pub items: Vec<SplitItem<'a>>,
    /// Canonical sets of extra non-group columns (`D_s \ G`), in first-seen order.
    pub distinct_sets: Vec<Vec<&'a BoundColumnRef>>,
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

    let group_key_set: HashSet<Symbol> = agg.group_items.iter().map(|g| g.index).collect();
    let mut distinct_sets: Vec<Vec<&BoundColumnRef>> = Vec::new();
    let mut set_index_by_key: HashMap<Vec<Symbol>, usize> = HashMap::new();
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
            let mut seen_in_call = HashSet::with_capacity(func.args.len());
            let mut args = Vec::with_capacity(func.args.len());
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
                if seen_in_call.insert(col.column.index) {
                    args.push(col);
                }
            }

            let extra_cols: Vec<&BoundColumnRef> = args
                .iter()
                .copied()
                .filter(|col| !group_key_set.contains(&col.column.index))
                .collect();
            if extra_cols.is_empty() {
                return None;
            }

            let mut canonical_key: Vec<Symbol> =
                extra_cols.iter().map(|col| col.column.index).collect();
            canonical_key.sort();
            let set_idx = match set_index_by_key.get(&canonical_key) {
                Some(&idx) => idx,
                None => {
                    let idx = distinct_sets.len();
                    distinct_sets.push(extra_cols);
                    set_index_by_key.insert(canonical_key, idx);
                    idx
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

        let Some(op) = classify_companion(func) else {
            return None;
        };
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

    // Multi-set expansion inserts a bottom EvalScalar for dedicated nullable grouping-set keys,
    // so any companion argument must be a BoundColumnRef that can be passed through.
    if distinct_sets.len() >= 2 {
        let valid_companion_args = items.iter().all(|it| match it {
            SplitItem::Companion(comp) => comp
                .func
                .args
                .iter()
                .all(|arg| matches!(arg, ScalarExpr::BoundColumnRef(_))),
            SplitItem::Distinct(_) => true,
        });
        if !valid_companion_args {
            return None;
        }
    }

    Some(ClassifiedAggregate {
        items,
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
