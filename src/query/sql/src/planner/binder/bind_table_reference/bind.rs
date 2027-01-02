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

use databend_common_ast::ast::TableReference;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use crate::BindContext;
use crate::binder::Binder;
use crate::optimizer::ir::SExpr;

impl Binder {
    #[recursive::recursive]
    pub(crate) fn bind_table_reference(
        &mut self,
        bind_context: &mut BindContext,
        table_ref: &TableReference,
    ) -> Result<(SExpr, BindContext)> {
        self.debug_assert_definition_scope(bind_context);
        if self.definition_scope.is_udf_query()
            && let TableReference::TableFunction { span, .. }
            | TableReference::Location { span, .. } = table_ref
        {
            return Err(ErrorCode::SemanticError(
                "a SQL UDF body cannot read a table function or stage",
            )
            .set_span(*span));
        }
        let (s_expr, mut bind_context) = match table_ref {
            TableReference::Table {
                span,
                table,
                alias,
                temporal,
                pivot: _,
                unpivot: _,
                with_options,
                sample,
            } => self.bind_table(
                bind_context,
                span,
                table,
                alias,
                temporal,
                with_options,
                sample,
            ),
            TableReference::TableFunction {
                span,
                name,
                params,
                named_params,
                alias,
                sample,
                ..
            } => self.bind_table_function(
                bind_context,
                span,
                name,
                params,
                named_params,
                alias,
                sample,
            ),
            TableReference::Subquery {
                span: _,
                lateral,
                subquery,
                alias,
                pivot: _,
                unpivot: _,
            } => self.bind_subquery(bind_context, *lateral, subquery, alias),
            TableReference::Location {
                span: _,
                location,
                options,
                alias,
            } => self.bind_location(bind_context, location, options, alias),
            TableReference::Join { join, .. } => self.bind_join(bind_context, join),
        }?;
        // Some FROM items (SQL UDTFs, materialized views) build their output context
        // from scratch. Hand later items, such as lateral consumers, the caller's scope.
        bind_context.definition_scope = self.definition_scope.clone();

        if let Some(unpivot) = table_ref.unpivot() {
            self.bind_unpivot(s_expr, bind_context, unpivot)
        } else {
            Ok((s_expr, bind_context))
        }
    }
}
