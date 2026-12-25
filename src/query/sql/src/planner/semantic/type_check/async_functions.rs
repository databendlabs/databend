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

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FunctionCall as ASTFunctionCall;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_functions::ASYNC_FUNCTIONS;
use unicase::Ascii;

use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprId;
use super::TypeCheckAdapter;
use super::TypeChecker;
use crate::binder::ExprContext;
use crate::binder::parse_stage_name;
use crate::binder::wrap_cast;
use crate::planner::semantic::normalize_identifier;
use crate::plans::AsyncFunctionArgument;
use crate::plans::AsyncFunctionCall;
use crate::plans::ConstantExpr;
use crate::plans::ScalarExpr;
use crate::plans::StageFileFunctionArgument;

pub(super) struct CoreAsyncFunctionArg {
    expr: CoreExprId,
    display: String,
}

pub(super) struct CoreReadFileFunction {
    pub(super) stage: Option<CoreAsyncFunctionArg>,
    location: CoreAsyncFunctionArg,
}

pub(super) struct CoreGetPresignedUrlFunction {
    stage: CoreAsyncFunctionArg,
    path: CoreAsyncFunctionArg,
    pub(super) expire: Option<CoreAsyncFunctionArg>,
}

pub(super) enum CoreAsyncFunction<'a> {
    NextVal { sequence: &'a ColumnRef },
    ReadFile(CoreReadFileFunction),
    GetPresignedUrl(CoreGetPresignedUrlFunction),
    Sleep(CoreAsyncFunctionArg),
}

impl CoreAsyncFunction<'_> {
    /// The argument expressions of the function.
    pub(super) fn args(&self) -> Vec<CoreExprId> {
        match self {
            CoreAsyncFunction::NextVal { .. } => vec![],
            CoreAsyncFunction::ReadFile(function) => function
                .stage
                .iter()
                .chain(std::iter::once(&function.location))
                .map(|arg| arg.expr)
                .collect(),
            CoreAsyncFunction::GetPresignedUrl(function) => {
                let mut args = vec![function.stage.expr, function.path.expr];
                if let Some(expire) = &function.expire {
                    args.push(expire.expr);
                }
                args
            }
            CoreAsyncFunction::Sleep(arg) => vec![arg.expr],
        }
    }
}

impl<'a> CoreExprArena<'a> {
    fn lower_async_function_arg(&mut self, expr: &'a Expr) -> Result<CoreAsyncFunctionArg> {
        Ok(CoreAsyncFunctionArg {
            expr: self.lower_ast_expr(expr)?,
            display: format!("{expr:#}"),
        })
    }

    pub(super) fn try_lower_async_function(
        &mut self,
        span: Span,
        func_name: &str,
        func: &'a ASTFunctionCall,
    ) -> Result<Option<CoreExprId>> {
        let func_name = Ascii::new(func_name);
        let Some(func_name) = ASYNC_FUNCTIONS
            .iter()
            .cloned()
            .find(|name| *name == func_name)
            .map(Ascii::into_inner)
        else {
            return Ok(None);
        };

        let function = match func_name {
            "sleep" => {
                let [duration] = func.args.as_slice() else {
                    return Err(
                        ErrorCode::SemanticError("sleep requires one argument").set_span(span)
                    );
                };
                CoreAsyncFunction::Sleep(self.lower_async_function_arg(duration)?)
            }
            "nextval" => {
                let [Expr::ColumnRef { column, .. }] = func.args.as_slice() else {
                    return Err(ErrorCode::SemanticError(
                        "nextval function argument don't support expr".to_string(),
                    )
                    .set_span(span));
                };
                CoreAsyncFunction::NextVal { sequence: column }
            }
            "read_file" => match func.args.as_slice() {
                [location] => CoreAsyncFunction::ReadFile(CoreReadFileFunction {
                    stage: None,
                    location: self.lower_async_function_arg(location)?,
                }),
                [stage, location] => CoreAsyncFunction::ReadFile(CoreReadFileFunction {
                    stage: Some(self.lower_async_function_arg(stage)?),
                    location: self.lower_async_function_arg(location)?,
                }),
                _ => {
                    return Err(ErrorCode::SemanticError(format!(
                        "read_file function need one or two arguments but got {}",
                        func.args.len()
                    ))
                    .set_span(span));
                }
            },
            "get_presigned_url" => match func.args.as_slice() {
                [stage, path] => CoreAsyncFunction::GetPresignedUrl(CoreGetPresignedUrlFunction {
                    stage: self.lower_async_function_arg(stage)?,
                    path: self.lower_async_function_arg(path)?,
                    expire: None,
                }),
                [stage, path, expire] => {
                    CoreAsyncFunction::GetPresignedUrl(CoreGetPresignedUrlFunction {
                        stage: self.lower_async_function_arg(stage)?,
                        path: self.lower_async_function_arg(path)?,
                        expire: Some(self.lower_async_function_arg(expire)?),
                    })
                }
                _ => {
                    return Err(ErrorCode::SemanticError(format!(
                        "get_presigned_url function need two or three arguments but got {}",
                        func.args.len()
                    ))
                    .set_span(span));
                }
            },
            _ => {
                return Err(ErrorCode::Internal(format!(
                    "async function {func_name} should have been classified before lowering",
                )));
            }
        };
        Ok(Some(self.alloc(CoreExpr::AsyncFunction { span, function })))
    }
}

impl<'a, A> TypeChecker<'a, A>
where A: TypeCheckAdapter
{
    pub(super) fn resolve_async_function(
        &mut self,
        arena: &CoreExprArena<'_>,
        span: Span,
        function: &CoreAsyncFunction<'_>,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        if matches!(self.bind_context.expr_context, ExprContext::InAsyncFunction) {
            return Err(
                ErrorCode::SemanticError("async functions cannot be nested".to_string())
                    .set_span(span),
            );
        }
        let original_context = self
            .bind_context
            .replace_expr_context(ExprContext::InAsyncFunction);
        let result = match function {
            CoreAsyncFunction::Sleep(argument) => {
                let (scalar, _) = *self.resolve_core(arena, argument.expr)?;
                let return_type = DataType::Number(NumberDataType::UInt8);
                Box::new((
                    AsyncFunctionCall {
                        span,
                        func_name: "sleep".to_string(),
                        display_name: format!("sleep({})", argument.display),
                        return_type: Box::new(return_type.clone()),
                        arguments: vec![wrap_cast(
                            &scalar,
                            &DataType::Number(NumberDataType::Float64),
                        )],
                        func_arg: AsyncFunctionArgument::Sleep,
                    }
                    .into(),
                    return_type,
                ))
            }
            // A sequence gives new values, and a stage file may change, so the
            // result of a query calling them is not cached.
            CoreAsyncFunction::NextVal { sequence } => {
                self.adapter.set_result_cache_uncacheable();
                self.resolve_nextval_async_function(span, sequence)?
            }
            CoreAsyncFunction::ReadFile(function) => {
                self.adapter.set_result_cache_uncacheable();
                self.resolve_read_file_async_function(arena, span, function)?
            }
            CoreAsyncFunction::GetPresignedUrl(function) => {
                self.adapter.set_result_cache_uncacheable();
                self.resolve_get_presigned_url_async_function(arena, span, function)?
            }
        };
        // Restore the original context
        self.bind_context.expr_context = original_context;
        self.bind_context.have_async_func = true;
        Ok(result)
    }

    fn resolve_nextval_async_function(
        &mut self,
        span: Span,
        sequence: &ColumnRef,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        let (sequence_name, display_name) = {
            if sequence.database.is_some() || sequence.table.is_some() {
                return Err(ErrorCode::SemanticError(
                    "nextval function argument identifier should only contain one part".to_string(),
                )
                .set_span(span));
            }
            match &sequence.column {
                ColumnID::Name(ident) => {
                    let ident = normalize_identifier(ident, self.object_names());
                    (ident.name.to_string(), format!("nextval({ident})"))
                }
                ColumnID::Position(pos) => {
                    return Err(ErrorCode::SemanticError(format!(
                        "nextval function argument don't support identifier {pos}"
                    ))
                    .set_span(span));
                }
            }
        };

        self.adapter.validate_sequence(&sequence_name)?;

        let return_type = DataType::Number(NumberDataType::UInt64);
        let async_func = AsyncFunctionCall {
            span,
            func_name: "nextval".to_string(),
            display_name,
            return_type: Box::new(return_type.clone()),
            arguments: vec![],
            func_arg: AsyncFunctionArgument::SequenceFunction(sequence_name),
        };

        Ok(Box::new((async_func.into(), return_type)))
    }

    fn resolve_stage_arg(
        &mut self,
        arena: &CoreExprArena<'_>,
        arg: &CoreAsyncFunctionArg,
    ) -> Result<(ScalarExpr, DataType)> {
        if let CoreExpr::StageLocation { span, location } = arena.get(arg.expr) {
            return Ok((
                ConstantExpr {
                    span: *span,
                    value: Scalar::String(format!("@{location}")),
                }
                .into(),
                DataType::String,
            ));
        }
        let deref!((scalar, data_type)) = self.resolve_core(arena, arg.expr)?;
        let scalar = cast_preserving_nullability(scalar, &data_type, DataType::String);
        Ok((scalar, data_type))
    }

    fn resolve_constant_stage_file_arg(
        &self,
        span: Span,
        stage_scalar: &ScalarExpr,
    ) -> Result<StageFileFunctionArgument> {
        let mut stage_arg = StageFileFunctionArgument {
            stage_name: None,
            stage_info: None,
        };
        if let ScalarExpr::ConstantExpr(constant) = stage_scalar
            && let Some(stage) = constant.value.as_string()
        {
            let stage_name = parse_stage_name(stage)
                .map_err(|err| ErrorCode::SemanticError(err.message()).set_span(span))?;
            let stage_info = self.adapter.resolve_stage_file_info(span, &stage_name)?;
            stage_arg.stage_name = Some(stage_name);
            stage_arg.stage_info = Some(Box::new(stage_info));
        }
        Ok(stage_arg)
    }

    fn resolve_read_file_async_function(
        &mut self,
        arena: &CoreExprArena<'_>,
        span: Span,
        function: &CoreReadFileFunction,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        let capacity = if function.stage.is_some() { 2 } else { 1 };
        let mut resolved_args = Vec::with_capacity(capacity);
        let mut has_nullable_arg = false;

        if let Some(stage) = function.stage.as_ref() {
            let (stage_scalar, stage_type) = self.resolve_stage_arg(arena, stage)?;
            has_nullable_arg |= stage_type.is_nullable_or_null();
            resolved_args.push(stage_scalar);
        }

        let (location_scalar, location_type) = if function.stage.is_none() {
            self.resolve_stage_arg(arena, &function.location)?
        } else {
            let deref!((scalar, data_type)) = self.resolve_core(arena, function.location.expr)?;
            (
                cast_preserving_nullability(scalar, &data_type, DataType::String),
                data_type,
            )
        };
        has_nullable_arg |= location_type.is_nullable_or_null();
        resolved_args.push(location_scalar);

        let read_file_arg = if function.stage.is_none() {
            if let ScalarExpr::ConstantExpr(constant) = &resolved_args[0]
                && let Some(location) = constant.value.as_string()
                && !location.starts_with('@')
            {
                return Err(ErrorCode::SemanticError(format!(
                    "stage path must start with @, but got {location}"
                ))
                .set_span(span));
            }
            StageFileFunctionArgument {
                stage_name: None,
                stage_info: None,
            }
        } else {
            self.resolve_constant_stage_file_arg(span, &resolved_args[0])?
        };

        let return_type = if has_nullable_arg {
            DataType::Nullable(Box::new(DataType::Binary))
        } else {
            DataType::Binary
        };

        let display_name = if let Some(stage) = function.stage.as_ref() {
            format!(
                "read_file({}, {})",
                stage.display, function.location.display
            )
        } else {
            format!("read_file({})", function.location.display)
        };
        Ok(Box::new((
            ScalarExpr::AsyncFunctionCall(AsyncFunctionCall {
                span,
                func_name: "read_file".to_string(),
                display_name,
                return_type: Box::new(return_type.clone()),
                arguments: resolved_args,
                func_arg: AsyncFunctionArgument::ReadFile(read_file_arg),
            }),
            return_type,
        )))
    }

    fn resolve_get_presigned_url_async_function(
        &mut self,
        arena: &CoreExprArena<'_>,
        span: Span,
        function: &CoreGetPresignedUrlFunction,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        let mut resolved_args = Vec::with_capacity(if function.expire.is_some() { 3 } else { 2 });
        let mut has_nullable_arg = false;

        let (stage_scalar, stage_type) = self.resolve_stage_arg(arena, &function.stage)?;
        has_nullable_arg |= stage_type.is_nullable_or_null();
        resolved_args.push(stage_scalar);

        let deref!((path_scalar, path_type)) = self.resolve_core(arena, function.path.expr)?;
        has_nullable_arg |= path_type.is_nullable_or_null();
        resolved_args.push(cast_preserving_nullability(
            path_scalar,
            &path_type,
            DataType::String,
        ));

        if let Some(expire) = function.expire.as_ref() {
            let deref!((expire_scalar, expire_type)) = self.resolve_core(arena, expire.expr)?;
            has_nullable_arg |= expire_type.is_nullable_or_null();
            let expire_scalar = cast_preserving_nullability(
                expire_scalar,
                &expire_type,
                DataType::Number(NumberDataType::Int64),
            );
            if let Some((Scalar::Number(NumberScalar::Int64(secs)), _)) =
                expire_scalar.constant_value(&self.func_ctx)
                && secs <= 0
            {
                return Err(ErrorCode::SemanticError(format!(
                    "get_presigned_url expiration time must be positive, got {secs}"
                ))
                .set_span(span));
            }
            resolved_args.push(expire_scalar);
        }

        let stage_arg = self.resolve_constant_stage_file_arg(span, &resolved_args[0])?;

        let return_type = if has_nullable_arg {
            DataType::Nullable(Box::new(DataType::String))
        } else {
            DataType::String
        };

        let display_name = if let Some(expire) = function.expire.as_ref() {
            format!(
                "get_presigned_url({}, {}, {})",
                function.stage.display, function.path.display, expire.display
            )
        } else {
            format!(
                "get_presigned_url({}, {})",
                function.stage.display, function.path.display
            )
        };
        Ok(Box::new((
            ScalarExpr::AsyncFunctionCall(AsyncFunctionCall {
                span,
                func_name: "get_presigned_url".to_string(),
                display_name,
                return_type: Box::new(return_type.clone()),
                arguments: resolved_args,
                func_arg: AsyncFunctionArgument::GetPresignedUrl(stage_arg),
            }),
            return_type,
        )))
    }
}

fn cast_preserving_nullability(
    scalar: ScalarExpr,
    data_type: &DataType,
    target_base: DataType,
) -> ScalarExpr {
    if data_type == &DataType::Null || data_type.remove_nullable() == target_base {
        scalar
    } else if data_type.is_nullable() {
        wrap_cast(&scalar, &target_base.wrap_nullable())
    } else {
        wrap_cast(&scalar, &target_base)
    }
}
