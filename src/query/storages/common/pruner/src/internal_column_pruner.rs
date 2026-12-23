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
use std::collections::HashMap;
use std::sync::Arc;

use databend_common_expression::BLOCK_NAME_COL_NAME;
use databend_common_expression::Constant;
use databend_common_expression::ConstantFolder;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::SEGMENT_NAME_COL_NAME;
use databend_common_expression::Scalar;
use databend_common_expression::types::string::StringDomain;
use databend_common_functions::BUILTIN_FUNCTIONS;

/// What the values of `_segment_name` and `_block_name` alone tell about a filter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InternalColumnPruneResult {
    /// The filter is false for every row.
    Pruned,
    /// The filter has to be evaluated on the rows.
    Keep,
    /// The filter is true for every row.
    FullMatch,
}

/// Only support `_segment_name` and `_block_name` now.
pub struct InternalColumnPruner {
    func_ctx: FunctionContext,
    expr: Expr<String>,
    input_domains: HashMap<String, Domain>,
}

impl InternalColumnPruner {
    pub fn try_create(func_ctx: FunctionContext, expr: Option<&Expr<String>>) -> Option<Arc<Self>> {
        if let Some(expr) = expr {
            let exprs = expr.column_refs();
            if !exprs.contains_key(SEGMENT_NAME_COL_NAME)
                && !exprs.contains_key(BLOCK_NAME_COL_NAME)
            {
                None
            } else {
                let input_domains = exprs
                    .into_iter()
                    .map(|(name, ty)| (name, Domain::full(&ty)))
                    .collect();
                Some(Arc::new(InternalColumnPruner {
                    func_ctx,
                    expr: expr.clone(),
                    input_domains,
                }))
            }
        } else {
            None
        }
    }

    pub fn should_keep(&self, col_name: &str, value: &str) -> bool {
        self.eval(&[(col_name, value)]) != InternalColumnPruneResult::Pruned
    }

    /// Folds the expression with the given values of `_segment_name` and `_block_name`; the
    /// columns not given keep their full domains.
    pub fn eval(&self, values: &[(&str, &str)]) -> InternalColumnPruneResult {
        if !values
            .iter()
            .any(|(col_name, _)| self.input_domains.contains_key(*col_name))
        {
            return InternalColumnPruneResult::Keep;
        }
        let mut input_domains = self.input_domains.clone();
        for (col_name, value) in values {
            if let Some(domain) = input_domains.get_mut(*col_name) {
                *domain = Domain::String(StringDomain {
                    min: value.to_string(),
                    max: Some(value.to_string()),
                });
            }
        }

        let (folded_expr, _) = ConstantFolder::fold_with_domain(
            Cow::Borrowed(&self.expr),
            &input_domains,
            &self.func_ctx,
            &BUILTIN_FUNCTIONS,
        );

        match folded_expr.as_ref() {
            Expr::Constant(Constant {
                scalar: Scalar::Boolean(false),
                ..
            }) => InternalColumnPruneResult::Pruned,
            Expr::Constant(Constant {
                scalar: Scalar::Boolean(true),
                ..
            }) => InternalColumnPruneResult::FullMatch,
            _ => InternalColumnPruneResult::Keep,
        }
    }
}
