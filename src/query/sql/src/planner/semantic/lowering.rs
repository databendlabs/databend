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
use std::convert::Infallible;

use databend_common_exception::ErrorCode;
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
use crate::ColumnEntry;
use crate::Metadata;
use crate::Symbol;
use crate::binder::DummyColumnType;
use crate::plans::ScalarExpr;

pub trait TypeProvider<ColumnID: ColumnIndex> {
    fn get_type(&self, column_id: &ColumnID) -> Result<DataType>;
}

impl TypeProvider<Symbol> for Metadata {
    fn get_type(&self, column_id: &Symbol) -> Result<DataType> {
        let column_entry = self.column(*column_id);
        match column_entry {
            ColumnEntry::BaseTableColumn(column) => Ok(DataType::from(&column.data_type)),
            ColumnEntry::DerivedColumn(column) => Ok(column.data_type.clone()),
            ColumnEntry::InternalColumn(column) => Ok(column.internal_column.data_type()),
            ColumnEntry::VirtualColumn(column) => Ok(DataType::from(&column.data_type)),
        }
    }
}

impl TypeProvider<ColumnBinding> for Metadata {
    fn get_type(&self, column_id: &ColumnBinding) -> Result<DataType> {
        self.get_type(&column_id.index)
    }
}

impl TypeProvider<usize> for DataSchema {
    fn get_type(&self, column_id: &usize) -> Result<DataType> {
        let column = self.field_with_name(&column_id.to_string())?;
        Ok(column.data_type().clone())
    }
}

impl TypeProvider<Symbol> for DataSchema {
    fn get_type(&self, column_id: &Symbol) -> Result<DataType> {
        let column = self.field_with_name(&column_id.to_string())?;
        Ok(column.data_type().clone())
    }
}

impl TypeProvider<String> for DataSchema {
    fn get_type(&self, column_name: &String) -> Result<DataType> {
        let column = self.field_with_name(column_name)?;
        Ok(column.data_type().clone())
    }
}

impl<ColumnID: ColumnIndex> TypeProvider<ColumnID> for HashMap<ColumnID, DataType> {
    fn get_type(&self, column_id: &ColumnID) -> Result<DataType> {
        self.get(column_id).cloned().ok_or_else(|| {
            ErrorCode::Internal(format!(
                "Logical error: can not find column {:?}",
                column_id
            ))
        })
    }
}

fn update_column_type<ColumnID: ColumnIndex, TP: TypeProvider<ColumnID>>(
    raw_expr: RawExpr<ColumnID>,
    type_provider: &TP,
) -> Result<RawExpr<ColumnID>> {
    let update_args = |args: Vec<RawExpr<ColumnID>>| {
        args.into_iter()
            .map(|arg| update_column_type(arg, type_provider))
            .collect::<Result<Vec<_>>>()
    };
    Ok(match raw_expr {
        RawExpr::ColumnRef {
            span,
            id,
            display_name,
            ..
        } => RawExpr::ColumnRef {
            data_type: type_provider.get_type(&id)?,
            id,
            span,
            display_name,
        },
        RawExpr::Constant { .. } => raw_expr,
        RawExpr::Cast {
            span,
            is_try,
            expr,
            dest_type,
        } => RawExpr::Cast {
            span,
            is_try,
            expr: Box::new(update_column_type(*expr, type_provider)?),
            dest_type,
        },
        RawExpr::FunctionCall {
            span,
            name,
            params,
            args,
        } => RawExpr::FunctionCall {
            span,
            name,
            params,
            args: update_args(args)?,
        },
        RawExpr::LambdaFunctionCall {
            span,
            name,
            args,
            lambda_expr,
            lambda_display,
            return_type,
        } => RawExpr::LambdaFunctionCall {
            span,
            name,
            args: update_args(args)?,
            lambda_expr,
            lambda_display,
            return_type,
        },
    })
}

pub trait TypeCheck<Index: ColumnIndex> {
    /// Resolve data type with `LoweringContext` and perform type check.
    fn type_check(self, ctx: &impl TypeProvider<Index>) -> Result<Expr<Index>>;
}

impl<ColumnID: ColumnIndex> TypeCheck<ColumnID> for RawExpr<ColumnID> {
    fn type_check(self, type_provider: &impl TypeProvider<ColumnID>) -> Result<Expr<ColumnID>> {
        let raw_expr = update_column_type(self, type_provider)?;
        type_check::check(raw_expr, &BUILTIN_FUNCTIONS)
    }
}

impl TypeCheck<Symbol> for &ScalarExpr {
    fn type_check(self, type_provider: &impl TypeProvider<Symbol>) -> Result<Expr<Symbol>> {
        let raw_expr = self.as_raw_expr_with(&|col| col.index);
        let raw_expr = update_column_type(raw_expr, type_provider)?;
        type_check::check(raw_expr, &BUILTIN_FUNCTIONS)
    }
}

impl ScalarExpr {
    /// Lowering `Scalar` into `RawExpr` to utilize with `common_expression::types::type_check`.
    /// Specific variants will be replaced with a `RawExpr::ColumnRef` with a dummy name.
    pub fn as_raw_expr(&self) -> RawExpr<ColumnBinding> {
        self.as_raw_expr_with(&ColumnBinding::clone)
    }

    /// `as_raw_expr` with the column references identified by `column_id`, without
    /// lowering to `RawExpr<ColumnBinding>` and projecting it afterwards.
    pub fn as_raw_expr_with<Index: ColumnIndex>(
        &self,
        column_id: &impl Fn(&ColumnBinding) -> Index,
    ) -> RawExpr<Index> {
        let Ok(raw_expr) =
            self.try_as_raw_expr_with(&|column| Ok::<_, Infallible>(column_id(column)));
        raw_expr
    }

    /// `as_raw_expr_with` for a `column_id` that may fail.
    #[recursive::recursive]
    pub fn try_as_raw_expr_with<Index: ColumnIndex, E>(
        &self,
        column_id: &impl Fn(&ColumnBinding) -> std::result::Result<Index, E>,
    ) -> std::result::Result<RawExpr<Index>, E> {
        Ok(match self {
            ScalarExpr::BoundColumnRef(column_ref) => RawExpr::ColumnRef {
                span: column_ref.span,
                id: column_id(&column_ref.column)?,
                data_type: *column_ref.column.data_type.clone(),
                display_name: format!(
                    "{}{} (#{})",
                    column_ref
                        .column
                        .table_name
                        .as_ref()
                        .map_or("".to_string(), |t| t.to_string() + "."),
                    column_ref.column.column_name.clone(),
                    column_ref.column.index
                ),
            },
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
            ScalarExpr::WindowFunction(win) => RawExpr::ColumnRef {
                span: None,
                id: column_id(&ColumnBinding::new_dummy_column(
                    win.display_name.clone(),
                    Box::new(win.func.return_type()),
                    DummyColumnType::WindowFunction,
                ))?,
                data_type: win.func.return_type(),
                display_name: win.display_name.clone(),
            },
            ScalarExpr::AggregateFunction(agg) => RawExpr::ColumnRef {
                span: None,
                id: column_id(&ColumnBinding::new_dummy_column(
                    agg.display_name.clone(),
                    Box::new((*agg.return_type).clone()),
                    DummyColumnType::AggregateFunction,
                ))?,
                data_type: (*agg.return_type).clone(),
                display_name: agg.display_name.clone(),
            },
            ScalarExpr::LambdaFunction(func) => RawExpr::LambdaFunctionCall {
                span: None,
                name: func.func_name.clone(),
                args: func
                    .args
                    .iter()
                    .map(|arg| arg.try_as_raw_expr_with(column_id))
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
                    .map(|arg| arg.try_as_raw_expr_with(column_id))
                    .collect::<std::result::Result<_, _>>()?,
            },
            ScalarExpr::CastExpr(cast) => RawExpr::Cast {
                span: cast.span,
                is_try: cast.is_try,
                expr: Box::new(cast.argument.try_as_raw_expr_with(column_id)?),
                dest_type: (*cast.target_type).clone(),
            },
            ScalarExpr::SubqueryExpr(subquery) => RawExpr::ColumnRef {
                span: subquery.span,
                id: column_id(&ColumnBinding::new_dummy_column(
                    "DUMMY_SUBQUERY".to_string(),
                    Box::new(subquery.output_data_type()),
                    DummyColumnType::Subquery,
                ))?,
                data_type: subquery.output_data_type(),
                display_name: "DUMMY_SUBQUERY".to_string(),
            },
            ScalarExpr::UDFCall(udf) => RawExpr::ColumnRef {
                span: None,
                id: column_id(&ColumnBinding::new_dummy_column(
                    udf.display_name.clone(),
                    Box::new((*udf.return_type).clone()),
                    DummyColumnType::UDF,
                ))?,
                data_type: (*udf.return_type).clone(),
                display_name: udf.display_name.clone(),
            },

            ScalarExpr::UDFLambdaCall(udf) => {
                let scalar = &udf.scalar;
                scalar.try_as_raw_expr_with(column_id)?
            }

            ScalarExpr::UDAFCall(udaf) => RawExpr::ColumnRef {
                span: None,
                id: column_id(&ColumnBinding::new_dummy_column(
                    udaf.display_name.clone(),
                    Box::new(udaf.return_type.as_ref().clone()),
                    DummyColumnType::UDF,
                ))?,
                data_type: udaf.return_type.as_ref().clone(),
                display_name: udaf.display_name.clone(),
            },

            ScalarExpr::AsyncFunctionCall(async_func) => RawExpr::ColumnRef {
                span: None,
                id: column_id(&ColumnBinding::new_dummy_column(
                    async_func.display_name.clone(),
                    Box::new(async_func.return_type.as_ref().clone()),
                    DummyColumnType::AsyncFunction,
                ))?,
                data_type: async_func.return_type.as_ref().clone(),
                display_name: async_func.display_name.clone(),
            },
        })
    }

    pub fn as_expr(&self) -> Result<Expr<ColumnBinding>> {
        type_check::check(self.as_raw_expr(), &BUILTIN_FUNCTIONS)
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

    /// `as_expr` with the column references identified by `column_id`.
    pub fn as_expr_with<Index: ColumnIndex>(
        &self,
        column_id: &impl Fn(&ColumnBinding) -> Index,
    ) -> Result<Expr<Index>> {
        type_check::check(self.as_raw_expr_with(column_id), &BUILTIN_FUNCTIONS)
    }

    /// `as_expr_with` for a `column_id` that may fail.
    pub fn try_as_expr_with<Index: ColumnIndex>(
        &self,
        column_id: &impl Fn(&ColumnBinding) -> Result<Index>,
    ) -> Result<Expr<Index>> {
        type_check::check(self.try_as_raw_expr_with(column_id)?, &BUILTIN_FUNCTIONS)
    }

    pub fn as_symbol_expr(&self) -> Result<Expr<Symbol>> {
        self.as_expr_with(&|col| col.index)
    }

    pub fn as_field_index_expr(&self) -> Result<Expr<FieldIndex>> {
        self.as_expr_with(&|col| col.index.as_field_index())
    }

    pub fn is_column_ref(&self) -> bool {
        matches!(self, ScalarExpr::BoundColumnRef(_))
    }
}
