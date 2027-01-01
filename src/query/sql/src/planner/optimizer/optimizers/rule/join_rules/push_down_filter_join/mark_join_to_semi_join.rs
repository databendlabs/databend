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

use databend_common_exception::Result;

use crate::MetadataRef;
use crate::ScalarExpr;
use crate::optimizer::ir::SExpr;
use crate::plans::JoinType;
use crate::plans::RelOperator;

pub fn convert_mark_to_semi_join(s_expr: &SExpr, metadata: MetadataRef) -> Result<Option<SExpr>> {
    let RelOperator::Filter(filter) = s_expr.plan() else {
        return Ok(None);
    };
    let s_join_expr = s_expr.child(0)?;
    let RelOperator::Join(join) = s_join_expr.plan() else {
        return Ok(None);
    };

    let has_disjunction = filter.predicates.iter().any(
        |predicate| matches!(predicate, ScalarExpr::FunctionCall(func) if matches!(func.func_name.as_str(), "or" | "or_filters")),
    );

    if !join.join_type.is_mark_join() || has_disjunction {
        return Ok(None);
    }

    let Some(mark_index) = join.marker_index else {
        return Ok(None);
    };
    let mut mark_predicate = None;

    // remove mark index filter
    for (idx, predicate) in filter.predicates.iter().enumerate() {
        if !predicate.used_columns().contains(&mark_index) {
            continue;
        }

        if let ScalarExpr::BoundColumnRef(col) = predicate {
            if col.column.index == mark_index {
                mark_predicate = Some(idx);
                break;
            }
        }
        // Check if the predicate used mark, if so, we won't convert it to semi join
        return Ok(None);
    }

    let Some(mark_predicate) = mark_predicate else {
        // To be conservative, we do not convert
        return Ok(None);
    };
    let mut filter = filter.clone();
    filter.predicates.remove(mark_predicate);

    let mut join = join.clone();
    join.join_type = match join.join_type {
        JoinType::LeftMark => JoinType::RightSemi,
        JoinType::RightMark => JoinType::LeftSemi,
        _ => unreachable!(),
    };

    metadata.write().add_removed_mark_index(mark_index);

    // clear is null equal sign
    join.equi_conditions.iter_mut().for_each(|c| {
        c.is_null_equal = false;
    });

    let mut result = SExpr::create_binary(
        Arc::new(join.into()),
        s_join_expr.left_child_arc(),
        s_join_expr.right_child_arc(),
    );

    if !filter.predicates.is_empty() {
        result = SExpr::create_unary(Arc::new(filter.into()), Arc::new(result));
    }
    Ok(Some(result))
}
