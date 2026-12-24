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

use std::convert::Infallible;

use databend_common_exception::Result;
use databend_common_expression::ColumnIndex;
use databend_common_expression::DataSchema;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FoldRules;
use databend_common_expression::FunctionContext;
use databend_common_expression::RawExpr;
use databend_common_expression::Scalar;
use databend_common_expression::type_check;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::ColumnBinding;
use crate::Metadata;
use crate::binder::DummyColumnType;
use crate::plans::ScalarExpr;
use crate::plans::resolve_call;

impl ScalarExpr {
    /// Lowering `Scalar` into `RawExpr` to utilize with `common_expression::types::type_check`.
    /// Specific variants will be replaced with a `RawExpr::ColumnRef` with a dummy name.
    pub fn as_raw_expr(&self) -> RawExpr<ColumnBinding> {
        self.as_raw_expr_with(&ColumnBinding::clone)
    }

    /// `as_raw_expr` with the column references identified by `column_id`.
    pub(crate) fn as_raw_expr_with<Index: ColumnIndex>(
        &self,
        column_id: &impl Fn(&ColumnBinding) -> Index,
    ) -> RawExpr<Index> {
        let Ok(raw_expr) = self
            .lower(&|column| Ok::<_, Infallible>((column_id(column), *column.data_type.clone())));
        raw_expr
    }

    /// The only lowering of `ScalarExpr`: `column` gives each column reference, including
    /// the dummy columns of aggregates, subqueries and UDFs, its id and its type.
    #[recursive::recursive]
    fn lower<Index: ColumnIndex, E>(
        &self,
        column: &impl Fn(&ColumnBinding) -> std::result::Result<(Index, DataType), E>,
    ) -> std::result::Result<RawExpr<Index>, E> {
        let dummy_column = |span, name: &str, data_type, column_type| {
            let binding =
                ColumnBinding::new_dummy_column(name.to_string(), Box::new(data_type), column_type);
            let (id, data_type) = column(&binding)?;
            Ok(RawExpr::ColumnRef {
                span,
                id,
                data_type,
                display_name: name.to_string(),
            })
        };
        Ok(match self {
            ScalarExpr::BoundColumnRef(column_ref) => {
                let (id, data_type) = column(&column_ref.column)?;
                RawExpr::ColumnRef {
                    span: column_ref.span,
                    id,
                    data_type,
                    display_name: format!(
                        "{}{} (#{})",
                        column_ref
                            .column
                            .table_name
                            .as_ref()
                            .map_or("".to_string(), |t| t.to_string() + "."),
                        column_ref.column.column_name,
                        column_ref.column.index
                    ),
                }
            }
            ScalarExpr::ConstantExpr(constant) => RawExpr::Constant {
                span: constant.span,
                scalar: constant.value.clone(),
                data_type: None,
            },
            ScalarExpr::TypedConstantExpr(constant, data_type) => RawExpr::Constant {
                span: constant.span,
                scalar: constant.value.clone(),
                data_type: Some(data_type.clone()),
            },
            ScalarExpr::WindowFunction(win) => dummy_column(
                None,
                &win.display_name,
                win.func.return_type(),
                DummyColumnType::WindowFunction,
            )?,
            ScalarExpr::AggregateFunction(agg) => dummy_column(
                None,
                &agg.display_name,
                (*agg.return_type).clone(),
                DummyColumnType::AggregateFunction,
            )?,
            ScalarExpr::LambdaFunction(func) => RawExpr::LambdaFunctionCall {
                span: None,
                name: func.func_name.clone(),
                args: func
                    .args
                    .iter()
                    .map(|arg| arg.lower(column))
                    .collect::<std::result::Result<_, _>>()?,
                lambda_expr: func.lambda_expr.clone(),
                lambda_display: func.lambda_display.clone(),
                return_type: (*func.return_type).clone(),
            },
            ScalarExpr::FunctionCall(func) => RawExpr::FunctionCall {
                span: func.span,
                name: func.func_name.clone(),
                params: func.params.clone(),
                args: func
                    .arguments
                    .iter()
                    .map(|arg| arg.lower(column))
                    .collect::<std::result::Result<_, _>>()?,
            },
            ScalarExpr::CastExpr(cast) => RawExpr::Cast {
                span: cast.span,
                is_try: cast.is_try,
                expr: Box::new(cast.argument.lower(column)?),
                dest_type: (*cast.target_type).clone(),
            },
            ScalarExpr::SubqueryExpr(subquery) => dummy_column(
                subquery.span,
                "DUMMY_SUBQUERY",
                subquery.output_data_type(),
                DummyColumnType::Subquery,
            )?,
            ScalarExpr::UDFCall(udf) => dummy_column(
                None,
                &udf.display_name,
                (*udf.return_type).clone(),
                DummyColumnType::UDF,
            )?,
            ScalarExpr::UDFLambdaCall(udf) => udf.scalar.lower(column)?,
            ScalarExpr::UDAFCall(udaf) => dummy_column(
                None,
                &udaf.display_name,
                (*udaf.return_type).clone(),
                DummyColumnType::UDF,
            )?,
            ScalarExpr::AsyncFunctionCall(async_func) => dummy_column(
                None,
                &async_func.display_name,
                (*async_func.return_type).clone(),
                DummyColumnType::AsyncFunction,
            )?,
        })
    }

    #[recursive::recursive]
    pub(crate) fn is_column_free(&self) -> bool {
        match self {
            ScalarExpr::ConstantExpr(_) | ScalarExpr::TypedConstantExpr(..) => true,
            ScalarExpr::BoundColumnRef(_)
            | ScalarExpr::WindowFunction(_)
            | ScalarExpr::AggregateFunction(_)
            | ScalarExpr::SubqueryExpr(_)
            | ScalarExpr::UDFCall(_)
            | ScalarExpr::UDAFCall(_)
            | ScalarExpr::AsyncFunctionCall(_) => false,
            ScalarExpr::LambdaFunction(func) => func.args.iter().all(Self::is_column_free),
            ScalarExpr::FunctionCall(func) => func.arguments.iter().all(Self::is_column_free),
            ScalarExpr::CastExpr(cast) => cast.argument.is_column_free(),
            ScalarExpr::UDFLambdaCall(udf) => udf.scalar.is_column_free(),
        }
    }

    pub(crate) fn placeholder(&self, index: usize, column_free: bool) -> RawExpr<usize> {
        let lowered = || {
            self.as_raw_expr_with(&|_: &ColumnBinding| -> usize {
                unreachable!("a column-free expression has no column reference")
            })
        };
        let column = |span, data_type| RawExpr::ColumnRef {
            span,
            id: index,
            data_type,
            display_name: format!("#{index}"),
        };
        match self {
            ScalarExpr::ConstantExpr(_) | ScalarExpr::TypedConstantExpr(..) => lowered(),
            _ if column_free => lowered(),
            ScalarExpr::CastExpr(cast) => RawExpr::Cast {
                span: cast.span,
                is_try: cast.is_try,
                expr: Box::new(column(
                    cast.argument.span(),
                    cast.argument.data_type().into_owned(),
                )),
                dest_type: (*cast.target_type).clone(),
            },
            _ => column(self.span(), self.data_type().into_owned()),
        }
    }

    #[recursive::recursive]
    fn check<Index: ColumnIndex>(
        &self,
        column: &impl Fn(&ColumnBinding) -> Result<(Index, DataType)>,
    ) -> Result<Expr<Index>> {
        match self {
            ScalarExpr::FunctionCall(func) => {
                let mut args = func
                    .arguments
                    .iter()
                    .map(|arg| arg.check(column))
                    .collect::<Result<Vec<_>>>()?;
                Ok(resolve_call(
                    func.span,
                    &func.func_name,
                    &func.params,
                    &mut args,
                    &mut func.resolved.clone(),
                )?
                .into_expr(func.span, args))
            }
            ScalarExpr::CastExpr(cast) => type_check::check_cast(
                cast.span,
                cast.is_try,
                cast.argument.check(column)?,
                &cast.target_type,
                &BUILTIN_FUNCTIONS,
            ),
            _ => type_check::check(self.lower(column)?, &BUILTIN_FUNCTIONS),
        }
    }

    pub fn as_expr(&self) -> Result<Expr<ColumnBinding>> {
        self.as_expr_with(&ColumnBinding::clone)
    }

    /// The value of an expression that must be a constant, such as a function
    /// parameter or a statement option. Bind-time folding has already turned
    /// most such expressions into constants. A column-free remainder is
    /// evaluated, e.g. a lambda UDF over constants, or an expression built
    /// after binding by replacing columns with values. Expressions that
    /// reference columns, including the dummy columns that aggregates,
    /// subqueries and UDFs lower to, are not constants.
    pub fn constant_value(&self, func_ctx: &FunctionContext) -> Option<(Scalar, DataType)> {
        match self {
            ScalarExpr::ConstantExpr(constant) => Some((
                constant.value.clone(),
                constant.value.as_ref().infer_data_type(),
            )),
            ScalarExpr::TypedConstantExpr(constant, data_type) => {
                Some((constant.value.clone(), data_type.clone()))
            }
            _ => {
                let expr = self.as_expr().ok()?;
                let value = FoldRules::eval_constant(func_ctx, &BUILTIN_FUNCTIONS, &expr)?;
                Some((value, expr.into_data_type()))
            }
        }
    }

    /// `as_expr` with the column references identified by `column_id`, keeping their
    /// bound types.
    pub fn as_expr_with<Index: ColumnIndex>(
        &self,
        column_id: &impl Fn(&ColumnBinding) -> Index,
    ) -> Result<Expr<Index>> {
        self.check(&|column| Ok((column_id(column), *column.data_type.clone())))
    }

    /// `as_expr_with` for a `column_id` that may fail.
    pub fn try_as_expr_with<Index: ColumnIndex>(
        &self,
        column_id: &impl Fn(&ColumnBinding) -> Result<Index>,
    ) -> Result<Expr<Index>> {
        self.check(&|column| Ok((column_id(column)?, *column.data_type.clone())))
    }

    /// The type checked expression, with the column references identified by `column_id`
    /// and typed by their entries in `metadata` instead of their bound types.
    pub fn type_check_with_metadata<Index: ColumnIndex>(
        &self,
        metadata: &Metadata,
        column_id: &impl Fn(&ColumnBinding) -> Result<Index>,
    ) -> Result<Expr<Index>> {
        self.check(&|column| {
            Ok((
                column_id(column)?,
                metadata.column(column.index).data_type(),
            ))
        })
    }

    /// The type checked expression over the output of an operator: a column reference is
    /// the offset of its field in `schema`, and has the type of that field.
    pub fn type_check_in(&self, schema: &DataSchema) -> Result<Expr<FieldIndex>> {
        self.check(&|column| {
            let offset = schema.index_of(&column.index.to_string())?;
            Ok((offset, schema.field(offset).data_type().clone()))
        })
    }

    pub fn is_column_ref(&self) -> bool {
        matches!(self, ScalarExpr::BoundColumnRef(_))
    }
}
