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
use databend_common_expression::TableSchema;
use databend_common_expression::types::string::StringDomain;
use databend_common_functions::BUILTIN_FUNCTIONS;

/// Only support `_segment_name` and `_block_name` now.
pub struct InternalColumnPruner {
    func_ctx: FunctionContext,
    expr: Expr<String>,
    input_domains: HashMap<String, Domain>,
}

impl InternalColumnPruner {
    /// `schema` is the schema of the table the filter `expr` applies to.
    pub fn try_create(
        func_ctx: FunctionContext,
        expr: Option<&Expr<String>>,
        schema: &TableSchema,
    ) -> Option<Arc<Self>> {
        // The filter refers to columns by name. A table column of the same name as an internal
        // column takes the name, and its values are not the names of segments and blocks.
        if [SEGMENT_NAME_COL_NAME, BLOCK_NAME_COL_NAME]
            .iter()
            .any(|name| schema.fields().iter().any(|field| field.name() == name))
        {
            return None;
        }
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
        if self.input_domains.contains_key(col_name) {
            let mut input_domains = self.input_domains.clone();
            let domain = Domain::String(StringDomain {
                min: value.to_string(),
                max: Some(value.to_string()),
            });
            input_domains.insert(col_name.to_string(), domain);

            let (folded_expr, _) = ConstantFolder::fold_with_domain(
                Cow::Borrowed(&self.expr),
                &input_domains,
                &self.func_ctx,
                &BUILTIN_FUNCTIONS,
            );

            !matches!(
                folded_expr.as_ref(),
                Expr::Constant(Constant {
                    scalar: Scalar::Boolean(false),
                    ..
                })
            )
        } else {
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::types::DataType;

    use super::*;

    #[test]
    fn test_table_column_named_as_internal_column() {
        let filter = Expr::ColumnRef(ColumnRef {
            span: None,
            id: BLOCK_NAME_COL_NAME.to_string(),
            data_type: DataType::Boolean,
            display_name: BLOCK_NAME_COL_NAME.to_string(),
        });
        let create = |fields| {
            InternalColumnPruner::try_create(
                FunctionContext::default(),
                Some(&filter),
                &TableSchema::new(fields),
            )
        };
        let a = TableField::new("a", TableDataType::String);
        assert!(create(vec![a.clone()]).is_some());
        let block_name = TableField::new(BLOCK_NAME_COL_NAME, TableDataType::Boolean);
        assert!(create(vec![a, block_name]).is_none());
    }
}
