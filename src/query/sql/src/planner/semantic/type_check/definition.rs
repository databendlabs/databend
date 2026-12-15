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

//! Definitions: expressions written once with parameters, such as masking
//! policies, and bound where they are applied with what the parameters stand
//! for there.
//!
//! The body of a definition is lowered and its names resolved on their own,
//! see `CoreExprArena::resolve_definition`: a name in it is a lambda
//! parameter or a parameter of the definition, `ResolvedRef::Parameter`,
//! never a name of the query it is applied in. Applying it binds the body
//! with the values of its parameters, see `TypeChecker::apply_definition`;
//! nothing of the body is copied or rewritten.
//!
//! A definition is a scalar expression with parameters referred to by
//! position, applied with input columns as its arguments, which are read as
//! they are: masking policies are the only definitions. It does not evaluate
//! arbitrary argument expressions, as a SQL UDF call would, nor cache a
//! definition across applications.

use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::types::DataType;

use super::AstPool;
use super::CoreExprArena;
use super::CoreExprId;
use super::TypeCheckAdapter;
use super::TypeChecker;
use crate::ColumnBinding;
use crate::binder::ParamId;
use crate::plans::BoundColumnRef;
use crate::plans::ScalarExpr;

/// The body of a definition, lowered, with its names resolved.
pub(super) struct CoreDefinition<'a> {
    arena: CoreExprArena<'a>,
    root: CoreExprId,
    /// The parameters, by normalized name.
    params: Arc<[String]>,
}

/// What the parameters of a definition stand for where it is applied, by
/// position: the input columns it reads, which are read as they are and not
/// masked again, or the error finding one, reported where the parameter is
/// bound.
pub(super) struct ParamValues {
    /// The parameters of the definition, by normalized name, which the
    /// expressions built while binding its body see, see
    /// `TypeChecker::resolve_names_here`.
    pub(super) params: Arc<[String]>,
    values: Vec<Result<ColumnBinding>>,
}

impl<'a, A> TypeChecker<'a, A>
where A: TypeCheckAdapter
{
    /// Lower `body`, the body of a definition whose parameters are `params`,
    /// by normalized name, and resolve its names.
    pub(super) fn lower_definition<'p>(
        &self,
        ast_pool: &'p AstPool,
        body: &'p Expr,
        params: Arc<[String]>,
    ) -> Result<CoreDefinition<'p>> {
        let mut arena = self.core_expr_arena(ast_pool);
        let root = arena.lower_ast_expr(body)?;
        arena.resolve_definition(root, &params, Vec::new(), self.name_resolution_ctx);
        Ok(CoreDefinition {
            arena,
            root,
            params,
        })
    }

    /// Bind `definition` with its parameters standing for `values`, by
    /// position.
    pub(super) fn apply_definition(
        &mut self,
        definition: &CoreDefinition<'_>,
        values: Vec<Result<ColumnBinding>>,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        let values = ParamValues {
            params: definition.params.clone(),
            values,
        };
        let outer_values = self.param_values.replace(values);
        // The nodes of the body are written in the definition, not where it
        // is applied.
        let outer_env = self.name_env.take();
        let result = self.resolve_checked_core(&definition.arena, definition.root);
        self.name_env = outer_env;
        self.param_values = outer_values;
        result
    }

    /// Bind `column_ref`, the parameter `param` of the definition being
    /// applied, to what it stands for, see `ParamValues`.
    pub(super) fn bind_parameter(
        &mut self,
        span: Span,
        column_ref: &ColumnRef,
        param: ParamId,
    ) -> Result<(ScalarExpr, DataType)> {
        let column = match self
            .param_values
            .as_ref()
            .and_then(|values| values.values.get(param.position()))
        {
            Some(Ok(column)) => column.clone(),
            Some(Err(err)) => return Err(err.clone().set_span(span)),
            None => {
                return Err(ErrorCode::Internal(format!(
                    "{column_ref} is a parameter of a definition that is not applied"
                ))
                .set_span(span));
            }
        };
        self.check_grouping_column(span, &column)?;
        let data_type = *column.data_type.clone();
        Ok((BoundColumnRef { span, column }.into(), data_type))
    }
}
