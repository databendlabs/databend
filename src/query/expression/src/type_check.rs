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

use std::borrow::Borrow;
use std::collections::HashMap;
use std::fmt::Display;
use std::fmt::Write;
use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use itertools::Itertools;
use smallvec::SmallVec;

use crate::AutoCastRules;
use crate::ColumnIndex;
use crate::DynamicCastRule;
use crate::ExprVisitor;
use crate::FoldRules;
use crate::FunctionContext;
use crate::Scalar;
use crate::auto_cast_rules::decimal_auto_cast;
use crate::auto_cast_rules::is_auto_try_cast;
use crate::cast_plan::CastStep;
use crate::cast_plan::RegisteredCast;
use crate::cast_plan::resolve_cast_plan;
use crate::cast_scalar;
use crate::expr::*;
use crate::expression::Expr;
use crate::expression::RawExpr;
use crate::function::Function;
use crate::function::FunctionID;
use crate::function::FunctionRegistry;
use crate::function::FunctionSignature;
use crate::function::NullableInput;
use crate::types::DataType;
use crate::types::Decimal;
use crate::types::Number;
use crate::types::decimal::DecimalSize;
use crate::types::i256;
use crate::visit_expr;

const MAX_FUNCTION_MISMATCH_HINT_CANDIDATES: usize = 10;
/// The candidates whose reasons of failure the error of a function call lists.
const MAX_CANDIDATE_FAIL_REASONS: usize = 3;

#[recursive::recursive]
pub fn check<Index: ColumnIndex>(
    expr: RawExpr<Index>,
    fn_registry: &FunctionRegistry,
) -> Result<Expr<Index>> {
    match expr {
        RawExpr::Constant {
            span,
            scalar,
            data_type,
        } => {
            let data_type = data_type.unwrap_or_else(|| scalar.as_ref().infer_data_type());
            Ok(Constant {
                span,
                scalar,
                data_type,
            }
            .into())
        }
        RawExpr::ColumnRef {
            span,
            id,
            data_type,
            display_name,
        } => Ok(ColumnRef {
            span,
            id,
            data_type,
            display_name,
        }
        .into()),
        RawExpr::Cast {
            span,
            is_try,
            expr,
            dest_type,
        } => {
            let expr = check(*expr, fn_registry)?;
            check_cast(span, is_try, expr, &dest_type, fn_registry)
        }
        RawExpr::FunctionCall {
            span,
            name,
            args,
            params,
        } => {
            let mut args_expr: Vec<_> = args
                .into_iter()
                .map(|arg| check(arg, fn_registry))
                .try_collect()?;
            if name == "eq" {
                cast_integer_literal_to_operand(&mut args_expr, fn_registry);
            }
            check_function(span, &name, &params, args_expr, fn_registry)
        }
        RawExpr::LambdaFunctionCall {
            span,
            name,
            args,
            lambda_expr,
            lambda_display,
            return_type,
        } => {
            let args: Vec<_> = args
                .into_iter()
                .map(|arg| check(arg, fn_registry))
                .try_collect()?;

            Ok(LambdaFunctionCall {
                span,
                name,
                args,
                lambda_expr: Box::new(lambda_expr.as_expr(fn_registry)),
                lambda_display,
                return_type,
            }
            .into())
        }
    }
}

/// In `eq` of an integer expression and an integer literal, cast the literal to the
/// type of the expression where it fits, so that `c = 12456` of an Int16 `c` compares
/// Int16 values instead of casting `c` to Int32, which bloom filters on `c` cannot use.
/// See https://github.com/datafuselabs/databend/issues/11541.
fn cast_integer_literal_to_operand<Index: ColumnIndex>(
    args: &mut [Expr<Index>],
    fn_registry: &FunctionRegistry,
) {
    let (operand, literal) = match args {
        [operand, Expr::Constant(literal)] | [Expr::Constant(literal), operand] => {
            (operand, literal)
        }
        _ => return,
    };
    let operand_type = operand.data_type().remove_nullable();
    if !operand_type.is_integer() || !literal.data_type.remove_nullable().is_integer() {
        return;
    }
    let is_nullable = literal.data_type.is_nullable();
    if let Ok(scalar) = cast_scalar(
        literal.span,
        literal.scalar.clone(),
        &operand_type,
        fn_registry,
    ) {
        let data_type = scalar.as_ref().infer_data_type();
        literal.data_type = if is_nullable {
            data_type.wrap_nullable()
        } else {
            data_type
        };
        literal.scalar = scalar;
    }
}

pub fn check_cast<Index: ColumnIndex>(
    span: Span,
    is_try: bool,
    expr: Expr<Index>,
    dest_type: &DataType,
    fn_registry: &FunctionRegistry,
) -> Result<Expr<Index>> {
    let dest_type = cast_type(span, is_try, expr.data_type(), dest_type, fn_registry)?;
    Ok(cast_to(span, is_try, expr, dest_type))
}

/// The type that `check_cast` casts a value of `src_type` to, or `None` if it keeps the
/// value. It depends on the types alone.
fn cast_type(
    span: Span,
    is_try: bool,
    src_type: &DataType,
    dest_type: &DataType,
    fn_registry: &FunctionRegistry,
) -> Result<Option<DataType>> {
    let wrapped_dest_type = if is_try {
        wrap_nullable_for_try_cast(span, dest_type)?
    } else {
        dest_type.clone()
    };

    if src_type == &DataType::String && dest_type.remove_nullable() == DataType::StageLocation {
        return Ok(None);
    }
    let source_aggregate_state = match src_type.remove_nullable() {
        DataType::AggregateState(state) => Some(state),
        _ => None,
    };
    let destination_aggregate_state = match wrapped_dest_type.remove_nullable() {
        DataType::AggregateState(state) => Some(state),
        _ => None,
    };
    if let (Some(source), Some(destination)) = (source_aggregate_state, destination_aggregate_state)
        && source != destination
    {
        return Err(ErrorCode::BadArguments(format!(
            "aggregate state metadata does not match: source {} version {}, destination {} version {}",
            source.function_name,
            source.state_version,
            destination.function_name,
            destination.state_version,
        ))
        .set_span(span));
    }
    // A cast type checks when it has a plan, and needs no node when its value already has the
    // layout of the destination.
    let Some(plan) = resolve_cast_plan(src_type, &wrapped_dest_type, fn_registry) else {
        return Err(ErrorCode::BadArguments(format!(
            "unable to cast type `{src_type}` to type `{dest_type}`",
        ))
        .set_span(span));
    };
    if matches!(plan.step, CastStep::Identity) {
        return Ok(None);
    }
    Ok(Some(wrapped_dest_type))
}

fn cast_to<Index: ColumnIndex>(
    span: Span,
    is_try: bool,
    expr: Expr<Index>,
    dest_type: Option<DataType>,
) -> Expr<Index> {
    match dest_type {
        None => expr,
        Some(dest_type) => Expr::Cast(Cast {
            span,
            is_try,
            expr: Box::new(expr),
            dest_type,
        }),
    }
}

/// The destination type of `TRY_CAST` to `ty`: nullable, with nullable array elements and tuple
/// fields, so that a failed element or field becomes NULL on its own.
///
/// Known issue: the values of a map are not made nullable, so a value that fails makes the whole
/// map NULL, e.g. `TRY_CAST({'a': 1000} AS MAP(STRING, INT8))`. The base type checked the same
/// destination, and failed at runtime instead; the type is kept so that the result types of
/// existing queries do not change.
#[recursive::recursive]
pub fn wrap_nullable_for_try_cast(span: Span, ty: &DataType) -> Result<DataType> {
    match ty {
        DataType::Null => Err(ErrorCode::from_string_no_backtrace(
            "TRY_CAST() to NULL is not supported".to_string(),
        )
        .set_span(span)),
        DataType::Nullable(ty) => wrap_nullable_for_try_cast(span, ty),
        DataType::Array(inner_ty) => Ok(DataType::Nullable(Box::new(DataType::Array(Box::new(
            wrap_nullable_for_try_cast(span, inner_ty)?,
        ))))),
        DataType::Tuple(fields_ty) => Ok(DataType::Nullable(Box::new(DataType::Tuple(
            fields_ty
                .iter()
                .map(|ty| wrap_nullable_for_try_cast(span, ty))
                .collect::<Result<Vec<_>>>()?,
        )))),
        _ => Ok(DataType::Nullable(Box::new(ty.clone()))),
    }
}

pub fn check_string<Index: ColumnIndex>(
    span: Span,
    func_ctx: &FunctionContext,
    expr: Expr<Index>,
    fn_registry: &FunctionRegistry,
) -> Result<String> {
    let expr = if expr.data_type() != &DataType::String {
        Expr::Cast(Cast {
            span,
            is_try: false,
            expr: Box::new(expr),
            dest_type: DataType::String,
        })
    } else {
        expr
    };

    match FoldRules::eval_constant(func_ctx, fn_registry, &expr) {
        Some(Scalar::String(string)) => Ok(string),
        _ => Err(
            ErrorCode::from_string_no_backtrace("expected string literal".to_string())
                .set_span(span),
        ),
    }
}

pub fn check_number<T: Number, Index: ColumnIndex>(
    span: Span,
    func_ctx: &FunctionContext,
    expr: Expr<Index>,
    fn_registry: &FunctionRegistry,
) -> Result<T> {
    let origin_ty = expr.data_type().clone();
    let expr = if origin_ty != DataType::Number(T::data_type()) {
        Expr::Cast(Cast {
            span,
            is_try: false,
            expr: Box::new(expr),
            dest_type: DataType::Number(T::data_type()),
        })
    } else {
        expr
    };

    match FoldRules::eval_constant(func_ctx, fn_registry, &expr) {
        Some(Scalar::Number(num)) => T::try_downcast_scalar(&num).ok_or_else(|| {
            ErrorCode::InvalidArgument(format!("Expect {}, but got {}", T::data_type(), origin_ty))
                .set_span(span)
        }),
        _ => Err(ErrorCode::InvalidArgument(format!(
            "Need constant number, but got {}",
            expr.sql_display()
        ))
        .set_span(span)),
    }
}

#[recursive::recursive]
pub fn check_function<Index: ColumnIndex>(
    span: Span,
    name: &str,
    params: &[Scalar],
    args: Vec<Expr<Index>>,
    fn_registry: &FunctionRegistry,
) -> Result<Expr<Index>> {
    if let Some(original_fn_name) = fn_registry.aliases.get(name) {
        return check_function(span, original_fn_name, params, args, fn_registry);
    }

    let candidates = fn_registry.search_candidates(name, params, &args);

    if candidates.is_empty() && !fn_registry.contains(name) {
        return Err(
            ErrorCode::UnknownFunction(format!("function `{name}` does not exist")).set_span(span),
        );
    }

    let auto_cast_rules = fn_registry.get_auto_cast_rules(name);
    let dynamic_cast_rules = fn_registry.get_dynamic_cast_rules(name);
    check_function_with_candidates(
        span,
        name,
        params,
        args,
        &candidates,
        auto_cast_rules,
        dynamic_cast_rules,
        fn_registry,
    )
}

/// `check_function` of the function `name` among its overloads `candidates`, in the order of
/// their IDs, with the cast rules of the function. A candidate may be borrowed or owned.
#[allow(clippy::too_many_arguments)]
pub fn check_function_with_candidates<Index: ColumnIndex>(
    span: Span,
    name: &str,
    params: &[Scalar],
    args: Vec<Expr<Index>>,
    candidates: &[impl Borrow<(FunctionID, Arc<Function>)>],
    auto_cast_rules: AutoCastRules,
    dynamic_cast_rules: &[DynamicCastRule],
    fn_registry: &FunctionRegistry,
) -> Result<Expr<Index>> {
    // Do not check grouping
    if name == "grouping" {
        debug_assert!(!candidates.is_empty());
        let (id, function) = candidates[0].borrow().clone();
        let return_type = function.signature.return_type.clone();
        return Ok(Expr::FunctionCall(FunctionCall {
            span,
            id: Box::new(id),
            function,
            generics: vec![],
            args,
            return_type,
        }));
    }

    // The reasons of the candidates that the error lists.
    let mut fail_reasons = SmallVec::<[_; MAX_CANDIDATE_FAIL_REASONS]>::new();
    // The first matching candidate is taken, unless some argument is free of columns:
    // then the candidate that leaves the fewest columns under a cast wins, the first
    // of them on a tie, so that a constant is cast rather than a column.
    let args_with_column = (candidates.len() > 1)
        .then(|| {
            args.iter()
                .map(Expr::contains_column_ref)
                .collect::<SmallVec<[_; 4]>>()
        })
        .filter(|args_with_column| args_with_column.contains(&false));
    let mut chosen: Option<(usize, usize, CheckedSignature)> = None;
    for (seq, (_, func)) in candidates.iter().map(Borrow::borrow).enumerate() {
        let checked = match try_check_function(
            &args,
            &func.signature,
            auto_cast_rules,
            dynamic_cast_rules,
            fn_registry,
        ) {
            Ok(checked) => checked,
            Err(err) => {
                if fail_reasons.len() < MAX_CANDIDATE_FAIL_REASONS {
                    fail_reasons.push(err);
                }
                continue;
            }
        };
        let Some(args_with_column) = &args_with_column else {
            chosen = Some((0, seq, checked));
            break;
        };
        let cast_columns = args
            .iter()
            .zip(&checked.arg_casts)
            .zip(args_with_column)
            .filter(|((arg, cast), contains_column)| {
                **contains_column && (cast.dest_type.is_some() || arg.is_cast())
            })
            .count();
        if chosen
            .as_ref()
            .is_none_or(|(fewest, ..)| cast_columns < *fewest)
        {
            chosen = Some((cast_columns, seq, checked));
        }
    }

    if let Some((_, seq, checked)) = chosen {
        let (id, func) = candidates[seq].borrow();
        return Ok(Expr::FunctionCall(FunctionCall {
            span,
            id: Box::new(id.clone()),
            function: func.clone(),
            generics: checked.generics,
            args: cast_args(args, checked.arg_casts).collect(),
            return_type: checked.return_type,
        }));
    }

    let mut msg =
        format_no_matching_function_signature(name, params, args.iter().map(Expr::data_type));

    if !candidates.is_empty() {
        let candidates_sig: Vec<_> = candidates
            .iter()
            .map(|candidate| candidate.borrow().1.signature.to_string())
            .collect();

        let max_len = candidates_sig.iter().map(|s| s.len()).max().unwrap_or(0);

        let candidates_len = candidates_sig.len();
        let take_len = candidates_len.min(MAX_CANDIDATE_FAIL_REASONS);
        let candidates_fail_reason = candidates_sig
            .into_iter()
            .take(MAX_CANDIDATE_FAIL_REASONS)
            .zip(fail_reasons)
            .map(|(sig, err)| format!("  {sig:<max_len$}  : {}", err.message()))
            .join("\n");

        write!(
            &mut msg,
            "\n\ncandidate functions:\n{candidates_fail_reason}",
        )
        .unwrap();
        if candidates_len > take_len {
            write!(&mut msg, "\n... and {} more", candidates_len - take_len).unwrap();
        }
    };

    Err(ErrorCode::SemanticError(msg).set_span(span))
}

/// Check `call` again for `args`, which may be nullable where its arguments
/// were not, without searching other overloads. A builtin overload takes them
/// as its signature allows, and a factory creates its function for them again,
/// as candidate search would. Otherwise the overloads that its registration
/// names for nullable arguments take them, see `NullableInput`.
pub fn check_nullable_arguments<Index: ColumnIndex>(
    call: &FunctionCall<Index>,
    args: Vec<Expr<Index>>,
    fn_registry: &FunctionRegistry,
) -> Result<Expr<Index>> {
    let name = call.id.name().into_owned();
    let params = call.id.params();
    // `check_function` does not check grouping.
    if name == "grouping" {
        return Ok(FunctionCall {
            span: call.span,
            id: call.id.clone(),
            function: call.function.clone(),
            generics: vec![],
            args,
            return_type: call.return_type.clone(),
        }
        .into());
    }

    // The types of the arguments, which only a factory takes.
    let mut args_type = None;
    let arg_types = || {
        args.iter()
            .map(|arg| arg.data_type().clone())
            .collect::<Vec<_>>()
    };
    let own = match call.id.as_ref() {
        FunctionID::Builtin { .. } => Some((call.id.as_ref().clone(), call.function.clone())),
        FunctionID::Factory { id, .. } => {
            let args_type = args_type.get_or_insert_with(arg_types);
            fn_registry.create_factory_function(&name, *id, params, args_type)
        }
    };
    // The overloads for nullable arguments: a builtin variant, or the functions that factories
    // create, see `NullableInput`.
    let (variant, factories) = match fn_registry.nullable_input(&call.id) {
        Some(
            NullableInput::PassthroughVariant { variant }
            | NullableInput::CombineVariant { variant }
            | NullableInput::NullAwareVariant { variant },
        ) => {
            let id = FunctionID::Builtin {
                name: name.clone(),
                id: *variant,
            };
            (fn_registry.get(&id).map(|function| (id, function)), &[][..])
        }
        Some(NullableInput::PassthroughFactory { factory }) => {
            (None, std::slice::from_ref(factory))
        }
        Some(NullableInput::NullAwareFactories { factories }) => (None, factories.as_slice()),
        None => (None, &[][..]),
    };
    let variants = variant.into_iter().chain(factories.iter().filter_map(|id| {
        let args_type = args_type.get_or_insert_with(arg_types);
        fn_registry.create_factory_function(&name, *id, params, args_type)
    }));

    let auto_cast_rules = fn_registry.get_auto_cast_rules(&name);
    let dynamic_cast_rules = fn_registry.get_dynamic_cast_rules(&name);
    let mut reason = None;
    for (id, function) in own.into_iter().chain(variants) {
        match try_check_function(
            &args,
            &function.signature,
            auto_cast_rules,
            dynamic_cast_rules,
            fn_registry,
        ) {
            Ok(checked) => {
                return Ok(FunctionCall {
                    span: call.span,
                    id: Box::new(id),
                    function,
                    generics: checked.generics,
                    args: cast_args(args, checked.arg_casts).collect(),
                    return_type: checked.return_type,
                }
                .into());
            }
            Err(err) => {
                reason.get_or_insert(err);
            }
        }
    }
    Err(ErrorCode::SemanticError(format!(
        "{} does not take {}{}",
        call.function.signature,
        format_function_signature(&name, params, args.iter().map(Expr::data_type)),
        reason.map_or(String::new(), |err| format!(": {}", err.message())),
    ))
    .set_span(call.span))
}

pub fn infer_function_return_type<T>(
    span: Span,
    name: &str,
    params: &[Scalar],
    argument_types: impl Iterator<Item = T>,
    fn_registry: &FunctionRegistry,
) -> Result<DataType>
where
    T: Borrow<DataType>,
{
    let arguments = argument_types
        .enumerate()
        .map(|(id, data_type)| {
            Expr::ColumnRef(ColumnRef {
                span,
                id,
                data_type: data_type.borrow().clone(),
                display_name: id.to_string(),
            })
        })
        .collect::<Vec<_>>();
    Ok(check_function(span, name, params, arguments, fn_registry)?.into_data_type())
}

fn format_function_signature(
    name: &str,
    params: &[Scalar],
    mut arg_types: impl Iterator<Item = impl Display>,
) -> String {
    let args = arg_types.join(", ");
    if params.is_empty() {
        format!("{name}({args})")
    } else {
        format!("{name}({})({args})", params.iter().join(", "))
    }
}

fn format_no_matching_function_signature(
    name: &str,
    params: &[Scalar],
    arg_types: impl Iterator<Item = impl Display>,
) -> String {
    format!(
        "no function matches signature `{}`, you might need to add explicit type casts.",
        format_function_signature(name, params, arg_types)
    )
}

pub fn format_function_argument_mismatch_hint<Index: ColumnIndex>(
    name: &str,
    params: &[Scalar],
    args: &[Expr<Index>],
    fn_registry: &FunctionRegistry,
) -> Option<String> {
    let name = fn_registry
        .aliases
        .get(name)
        .map(|name| name.as_str())
        .unwrap_or(name);

    let candidates = fn_registry.search_candidates(name, params, args);
    if candidates.is_empty() {
        return None;
    }

    let auto_cast_rules = fn_registry.get_auto_cast_rules(name);
    let dynamic_cast_rules = fn_registry.get_dynamic_cast_rules(name);
    let mut concrete_candidates_sig = Vec::new();
    for (_, func) in &candidates {
        let Ok(checked) = try_check_function(
            args,
            &func.signature,
            auto_cast_rules,
            dynamic_cast_rules,
            fn_registry,
        ) else {
            continue;
        };
        if checked
            .arg_casts
            .iter()
            .all(|cast| cast.dest_type.is_none())
        {
            return None;
        }

        let checked_arg_types = args
            .iter()
            .zip(&checked.arg_casts)
            .map(|(arg, cast)| cast.dest_type.as_ref().unwrap_or(arg.data_type()));
        concrete_candidates_sig.push(format!(
            "{} :: {}",
            format_function_signature(name, params, checked_arg_types),
            checked.return_type
        ));
    }

    let mut msg =
        format_no_matching_function_signature(name, params, args.iter().map(Expr::data_type));

    let candidates_sig = if concrete_candidates_sig.is_empty() {
        candidates
            .iter()
            .map(|(_, func)| func.signature.to_string())
            .collect()
    } else {
        concrete_candidates_sig
    };
    let (mut candidates_sig, nullable_candidates_sig): (Vec<_>, Vec<_>) = candidates_sig
        .into_iter()
        .unique()
        .partition(|sig| !sig.contains("NULL"));
    candidates_sig.extend(nullable_candidates_sig);

    let candidates_len = candidates_sig.len();
    let take_len = candidates_len.min(MAX_FUNCTION_MISMATCH_HINT_CANDIDATES);
    let candidates_sig = candidates_sig
        .into_iter()
        .take(take_len)
        .map(|sig| format!("  {sig}"))
        .join("\n");
    write!(&mut msg, "\n\ncandidate functions:\n{candidates_sig}").unwrap();
    if candidates_len > take_len {
        write!(&mut msg, "\n... and {} more", candidates_len - take_len).unwrap();
    }

    Some(msg)
}

#[derive(Debug)]
pub struct Substitution(pub HashMap<usize, DataType>);

impl Substitution {
    pub fn empty() -> Self {
        Substitution(HashMap::new())
    }

    pub fn equation(idx: usize, ty: DataType) -> Self {
        let mut subst = Self::empty();
        subst.0.insert(idx, ty);
        subst
    }

    pub fn merge(mut self, other: Self, auto_cast_rules: AutoCastRules) -> Result<Self> {
        for (idx, ty2) in other.0 {
            if let Some(ty1) = self.0.remove(&idx) {
                let common_ty = common_super_type(ty2.clone(), ty1.clone(), auto_cast_rules)
                    .ok_or_else(|| {
                        ErrorCode::from_string_no_backtrace(format!(
                            "unable to find a common super type for `{ty1}` and `{ty2}`"
                        ))
                    })?;
                self.0.insert(idx, common_ty);
            } else {
                self.0.insert(idx, ty2);
            }
        }

        Ok(self)
    }

    pub fn apply(&self, ty: &DataType) -> Result<DataType> {
        match ty {
            DataType::Generic(idx) => self.0.get(idx).cloned().ok_or_else(|| {
                ErrorCode::from_string_no_backtrace(format!("unbound generic type `T{idx}`"))
            }),
            DataType::Nullable(deref!(ty)) => {
                let inner_ty = self.apply(ty)?;
                Ok(inner_ty.wrap_nullable())
            }
            DataType::Array(deref!(ty)) => Ok(DataType::Array(Box::new(self.apply(ty)?))),
            DataType::Map(deref!(ty)) => {
                let inner_ty = self.apply(ty)?;
                Ok(DataType::Map(Box::new(inner_ty)))
            }
            DataType::Tuple(fields_ty) => {
                let fields_ty = fields_ty
                    .iter()
                    .map(|field_ty| self.apply(field_ty))
                    .collect::<Result<_>>()?;
                Ok(DataType::Tuple(fields_ty))
            }
            ty => Ok(ty.clone()),
        }
    }
}

pub struct ArgCast {
    pub is_try: bool,
    pub dest_type: Option<DataType>,
}

pub struct CheckedSignature {
    pub arg_casts: Vec<ArgCast>,
    pub return_type: DataType,
    pub generics: Vec<DataType>,
}

pub fn try_check_function<Index: ColumnIndex>(
    args: &[Expr<Index>],
    sig: &FunctionSignature,
    auto_cast_rules: AutoCastRules,
    dynamic_cast_rules: &[DynamicCastRule],
    fn_registry: &FunctionRegistry,
) -> Result<CheckedSignature> {
    let subst = try_unify_signature(
        args.iter().map(Expr::data_type),
        sig.args_type.iter(),
        auto_cast_rules,
        dynamic_cast_rules,
    )?;

    let arg_casts = args
        .iter()
        .zip(&sig.args_type)
        .map(|(arg, sig_type)| {
            let sig_type = subst.apply(sig_type)?;
            let is_try = is_auto_try_cast(arg.data_type(), &sig_type);
            let dest_type = cast_type(arg.span(), is_try, arg.data_type(), &sig_type, fn_registry)?;
            Ok(ArgCast { is_try, dest_type })
        })
        .collect::<Result<Vec<_>>>()?;
    let return_type = subst.apply(&sig.return_type)?;
    assert!(!return_type.has_nested_nullable());

    let generics = subst
        .0
        .keys()
        .cloned()
        .max()
        .map(|max_generic_idx| {
            (0..max_generic_idx + 1)
                .map(|idx| {
                    subst.0.get(&idx).cloned().ok_or_else(|| {
                        ErrorCode::from_string_no_backtrace(format!(
                            "unable to resolve generic T{idx}"
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()
        })
        .unwrap_or_else(|| Ok(vec![]))?;

    Ok(CheckedSignature {
        arg_casts,
        return_type,
        generics,
    })
}

fn cast_args<Index: ColumnIndex>(
    args: impl IntoIterator<Item = Expr<Index>>,
    arg_casts: impl IntoIterator<Item = ArgCast>,
) -> impl Iterator<Item = Expr<Index>> {
    args.into_iter()
        .zip(arg_casts)
        .map(|(arg, ArgCast { is_try, dest_type })| cast_to(arg.span(), is_try, arg, dest_type))
}

pub fn try_unify_signature(
    src_tys: impl IntoIterator<Item = &DataType> + ExactSizeIterator,
    dest_tys: impl IntoIterator<Item = &DataType> + ExactSizeIterator,
    auto_cast_rules: AutoCastRules,
    dynamic_cast_rules: &[DynamicCastRule],
) -> Result<Substitution> {
    if src_tys.len() != dest_tys.len() {
        return Err(ErrorCode::from_string_no_backtrace(format!(
            "expected {} arguments, got {}",
            dest_tys.len(),
            src_tys.len()
        )));
    }

    // The substitutions of the arguments merge in order. A failure to unify an argument is
    // reported before a conflict between the substitutions, so a conflict is kept until every
    // argument unifies.
    let mut subst = None;
    let mut conflict = None;
    for (src_ty, dest_ty) in src_tys.into_iter().zip(dest_tys) {
        let next = unify(src_ty, dest_ty, auto_cast_rules, dynamic_cast_rules)?;
        if conflict.is_some() {
            continue;
        }
        subst = match subst {
            None => Some(next),
            Some(subst) => match Substitution::merge(subst, next, auto_cast_rules) {
                Ok(merged) => Some(merged),
                Err(err) => {
                    conflict = Some(err);
                    None
                }
            },
        };
    }
    match conflict {
        Some(err) => Err(err),
        None => Ok(subst.unwrap_or_else(Substitution::empty)),
    }
}

pub fn unify(
    src_ty: &DataType,
    dest_ty: &DataType,
    auto_cast_rules: AutoCastRules,
    dynamic_cast_rules: &[DynamicCastRule],
) -> Result<Substitution> {
    match (src_ty, dest_ty) {
        (ty, _) if ty.has_generic() => Err(ErrorCode::from_string_no_backtrace(format!(
            "source type {src_ty} must not contain generic type"
        ))),
        (ty, DataType::Generic(idx)) => Ok(Substitution::equation(*idx, ty.clone())),
        (src_ty, dest_ty)
            if can_auto_cast_to(src_ty, dest_ty, auto_cast_rules, dynamic_cast_rules) =>
        {
            Ok(Substitution::empty())
        }
        (DataType::Nullable(src_ty), DataType::Nullable(dest_ty)) => {
            unify(src_ty, dest_ty, auto_cast_rules, dynamic_cast_rules)
        }
        (src_ty, DataType::Nullable(dest_ty)) => {
            unify(src_ty, dest_ty, auto_cast_rules, dynamic_cast_rules)
        }
        (DataType::Array(src_ty), DataType::Array(dest_ty)) => {
            unify(src_ty, dest_ty, auto_cast_rules, dynamic_cast_rules)
        }
        (DataType::Map(src_ty), DataType::Map(dest_ty)) => {
            unify(src_ty, dest_ty, auto_cast_rules, dynamic_cast_rules)
        }
        (DataType::Tuple(src_tys), DataType::Tuple(dest_tys))
            if src_tys.len() == dest_tys.len() =>
        {
            try_unify_signature(
                src_tys.iter(),
                dest_tys.iter(),
                auto_cast_rules,
                dynamic_cast_rules,
            )
        }
        (DataType::AggregateState(state), dest_ty) => unify(
            state.physical_type(),
            dest_ty,
            auto_cast_rules,
            dynamic_cast_rules,
        ),
        _ => Err(ErrorCode::from_string_no_backtrace(format!(
            "unable to unify `{}` with `{}`",
            src_ty, dest_ty
        ))),
    }
}

pub fn can_auto_cast_to(
    src_ty: &DataType,
    dest_ty: &DataType,
    auto_cast_rules: AutoCastRules,
    dynamic_cast_rules: &[DynamicCastRule],
) -> bool {
    match (src_ty, dest_ty) {
        (src_ty, dest_ty) if src_ty == dest_ty => true,
        (src_ty, dest_ty)
            if dynamic_cast_rules.iter().any(|r| r(src_ty, dest_ty))
                || auto_cast_rules
                    .iter()
                    .any(|(src, dest)| src == src_ty && dest == dest_ty) =>
        {
            true
        }
        (DataType::Null, DataType::Nullable(_)) => true,
        (DataType::EmptyArray, DataType::Array(_)) => true,
        (DataType::EmptyMap, DataType::Map(_)) => true,
        (DataType::Nullable(src_ty), DataType::Nullable(dest_ty)) => {
            can_auto_cast_to(src_ty, dest_ty, auto_cast_rules, dynamic_cast_rules)
        }
        (src_ty, DataType::Nullable(dest_ty)) => {
            can_auto_cast_to(src_ty, dest_ty, auto_cast_rules, dynamic_cast_rules)
        }
        (DataType::Array(src_ty), DataType::Array(dest_ty)) => {
            can_auto_cast_to(src_ty, dest_ty, auto_cast_rules, dynamic_cast_rules)
        }
        (DataType::Map(src_ty), DataType::Map(dest_ty)) => {
            can_auto_cast_to(src_ty, dest_ty, auto_cast_rules, dynamic_cast_rules)
        }
        (DataType::Tuple(src_tys), DataType::Tuple(dest_tys)) => {
            src_tys.len() == dest_tys.len()
                && src_tys.iter().zip(dest_tys).all(|(src_ty, dest_ty)| {
                    can_auto_cast_to(src_ty, dest_ty, auto_cast_rules, dynamic_cast_rules)
                })
        }
        (src_ty, dest_ty) => decimal_auto_cast(src_ty, dest_ty),
    }
}

pub fn common_super_type(
    ty1: DataType,
    ty2: DataType,
    auto_cast_rules: AutoCastRules,
) -> Option<DataType> {
    let dynamic_cast_rules = &[];
    match (ty1, ty2) {
        (ty1, ty2) if can_auto_cast_to(&ty1, &ty2, auto_cast_rules, dynamic_cast_rules) => {
            Some(ty2)
        }
        (ty1, ty2) if can_auto_cast_to(&ty2, &ty1, auto_cast_rules, dynamic_cast_rules) => {
            Some(ty1)
        }
        (DataType::Null, ty @ DataType::Nullable(_))
        | (ty @ DataType::Nullable(_), DataType::Null) => Some(ty),
        (DataType::Null, ty) | (ty, DataType::Null) => Some(DataType::Nullable(Box::new(ty))),
        (DataType::Nullable(deref!(ty1)), DataType::Nullable(deref!(ty2)))
        | (DataType::Nullable(deref!(ty1)), ty2)
        | (ty1, DataType::Nullable(deref!(ty2))) => Some(DataType::Nullable(Box::new(
            common_super_type(ty1, ty2, auto_cast_rules)?,
        ))),
        (DataType::EmptyArray, ty @ DataType::Array(_))
        | (ty @ DataType::Array(_), DataType::EmptyArray) => Some(ty),
        (DataType::Array(deref!(ty1)), DataType::Array(deref!(ty2))) => Some(DataType::Array(
            Box::new(common_super_type(ty1, ty2, auto_cast_rules)?),
        )),
        (DataType::EmptyMap, ty @ DataType::Map(_))
        | (ty @ DataType::Map(_), DataType::EmptyMap) => Some(ty),
        (DataType::Map(deref!(ty1)), DataType::Map(deref!(ty2))) => Some(DataType::Map(Box::new(
            common_super_type(ty1, ty2, auto_cast_rules)?,
        ))),
        (DataType::Tuple(tys1), DataType::Tuple(tys2)) if tys1.len() == tys2.len() => {
            let tys = tys1
                .into_iter()
                .zip(tys2)
                .map(|(ty1, ty2)| common_super_type(ty1, ty2, auto_cast_rules))
                .collect::<Option<Vec<_>>>()?;
            Some(DataType::Tuple(tys))
        }
        (DataType::String, DataType::Number(num_ty))
        | (DataType::Number(num_ty), DataType::String) => {
            if num_ty.is_float() {
                Some(DataType::Number(num_ty))
            } else {
                let precision = i128::MAX_PRECISION;
                let scale = 5;
                Some(DataType::Decimal(DecimalSize::new(precision, scale).ok()?))
            }
        }
        (DataType::String, decimal_ty @ DataType::Decimal(_))
        | (decimal_ty @ DataType::Decimal(_), DataType::String) => Some(decimal_ty),
        (DataType::Decimal(a), DataType::Decimal(b)) => {
            let scale = a.scale().max(b.scale());
            let precision = scale + a.leading_digits().max(b.leading_digits());
            let precision =
                if a.precision() <= i128::MAX_PRECISION && b.precision() <= i128::MAX_PRECISION {
                    precision.min(i128::MAX_PRECISION)
                } else {
                    precision.min(i256::MAX_PRECISION)
                };

            Some(DataType::Decimal(DecimalSize::new(precision, scale).ok()?))
        }
        (DataType::Number(num_ty), DataType::Decimal(a))
        | (DataType::Decimal(a), DataType::Number(num_ty))
            if !num_ty.is_float() =>
        {
            let b = num_ty.get_decimal_properties().unwrap();

            let scale = a.scale().max(b.scale());
            let precision = a.leading_digits().max(b.leading_digits()) + scale;

            Some(DataType::Decimal(
                DecimalSize::new(precision.min(i256::MAX_PRECISION), scale).ok()?,
            ))
        }
        (DataType::Number(num_ty), DataType::Decimal(_))
        | (DataType::Decimal(_), DataType::Number(num_ty))
            if num_ty.is_float() =>
        {
            Some(DataType::Number(num_ty))
        }
        (ty1, ty2) => auto_cast_rules
            .iter()
            .filter(|(src, _)| *src == ty1)
            .map(|(_, dest)| dest)
            .find(|dest| {
                auto_cast_rules
                    .iter()
                    .any(|(src, other)| *src == ty2 && other == *dest)
            })
            .cloned(),
    }
}

/// Return a cast only when evaluating it invokes this exact checked function.
///
/// `to_x(a)` is `CAST(a AS X)` when the plan of the cast is a single step that runs the same
/// function overload, `function_id`, with the same return type. Composite container casts and
/// casts through other steps are not rewritten.
pub fn function_call_to_cast(
    function_id: &FunctionID,
    argument_type: &DataType,
    return_type: &DataType,
    fn_registry: &FunctionRegistry,
) -> Option<DataType> {
    // Filter unrelated unary functions before resolving the plan of the cast.
    let Some(RegisteredCast::Function(function)) = fn_registry.get_cast(argument_type, return_type)
    else {
        return None;
    };
    if function.name != function_id.name() {
        return None;
    }

    let plan = resolve_cast_plan(argument_type, return_type, fn_registry)?;
    let CastStep::Function {
        call: cast_call, ..
    } = &plan.step
    else {
        return None;
    };
    let same_function = *function_id == cast_call.id
        && !plan.rejects_null()
        && return_type == &cast_call.return_type;
    same_function.then(|| return_type.clone())
}

pub fn rewrite_function_to_cast<Index: ColumnIndex>(
    expr: Expr<Index>,
    fn_registry: &FunctionRegistry,
) -> Expr<Index> {
    match visit_expr(&expr, &mut RewriteCast { fn_registry }).unwrap() {
        None => expr,
        Some(expr) => expr,
    }
}

struct RewriteCast<'a> {
    fn_registry: &'a FunctionRegistry,
}

impl RewriteCast<'_> {
    fn classify<Index: ColumnIndex>(&self, call: &FunctionCall<Index>) -> Option<DataType> {
        let [argument] = call.args.as_slice() else {
            return None;
        };
        function_call_to_cast(
            &call.id,
            argument.data_type(),
            &call.return_type,
            self.fn_registry,
        )
    }

    fn make_cast<Index: ColumnIndex>(
        span: Span,
        argument: Expr<Index>,
        dest_type: DataType,
    ) -> Expr<Index> {
        Expr::Cast(Cast {
            span,
            is_try: false,
            expr: Box::new(argument),
            dest_type,
        })
    }
}

impl<Index: ColumnIndex> ExprVisitor<Index> for RewriteCast<'_> {
    type Error = !;

    fn enter_function_call(
        &mut self,
        call: &FunctionCall<Index>,
    ) -> std::result::Result<Option<Expr<Index>>, Self::Error> {
        match Self::visit_function_call(call, self)? {
            Some(expr) => {
                let mut call = expr.into_function_call().unwrap();
                if call.args.len() != 1 {
                    return Ok(Some(Expr::FunctionCall(call)));
                }
                let Some(result) = self.classify(&call) else {
                    return Ok(Some(Expr::FunctionCall(call)));
                };
                let argument = call.args.pop().unwrap();
                Ok(Some(Self::make_cast(call.span, argument, result)))
            }
            None => {
                let [argument] = call.args.as_slice() else {
                    return Ok(None);
                };
                Ok(self
                    .classify(call)
                    .map(|result| Self::make_cast(call.span, argument.clone(), result)))
            }
        }
    }
}

pub fn convert_escape_pattern(pattern: &str, escape_char: char) -> String {
    let mut result = String::with_capacity(pattern.len() + 2);
    let mut chars = pattern.chars();

    while let Some(c) = chars.next() {
        if c == escape_char {
            match chars.next() {
                Some(next_char @ ('%' | '_' | '\\')) => {
                    result.push('\\');
                    result.push(next_char);
                }
                Some(next_char) => result.push(next_char),
                None => {
                    if escape_char == '\\' {
                        result.push_str("\\\\");
                    } else {
                        result.push(escape_char);
                    }
                }
            }
        } else if c == '\\' {
            result.push_str("\\\\");
        } else {
            result.push(c);
        }
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FunctionDomain;
    use crate::types::BooleanType;
    use crate::types::Int16Type;
    use crate::types::NumberDataType;
    use crate::types::NumberScalar;

    #[test]
    fn test_cast_integer_literal_to_operand_preserves_nullability() {
        let mut registry = FunctionRegistry::empty();
        registry.register_passthrough_nullable_2_arg::<Int16Type, Int16Type, BooleanType, _, _>(
            "eq",
            |_, _, _| FunctionDomain::Full,
            |_, _, _| crate::Value::Scalar(true),
        );

        let nullable_const = RawExpr::FunctionCall {
            span: None,
            name: "eq".to_string(),
            params: vec![],
            args: vec![
                RawExpr::ColumnRef {
                    span: None,
                    id: 0usize,
                    data_type: DataType::Number(NumberDataType::Int16),
                    display_name: "c".to_string(),
                },
                RawExpr::Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::Int16(5)),
                    data_type: Some(DataType::Number(NumberDataType::Int16).wrap_nullable()),
                },
            ],
        };
        let checked = check(nullable_const, &registry).unwrap();
        let expected_ret = infer_function_return_type(
            None,
            "eq",
            &[],
            [
                DataType::Number(NumberDataType::Int16),
                DataType::Number(NumberDataType::Int16).wrap_nullable(),
            ]
            .iter(),
            &registry,
        )
        .unwrap();
        assert_eq!(checked.data_type(), &expected_ret);
        assert_eq!(checked.data_type(), &DataType::Boolean.wrap_nullable());

        let typed_null_const = RawExpr::FunctionCall {
            span: None,
            name: "eq".to_string(),
            params: vec![],
            args: vec![
                RawExpr::ColumnRef {
                    span: None,
                    id: 0usize,
                    data_type: DataType::Number(NumberDataType::Int16),
                    display_name: "c".to_string(),
                },
                RawExpr::Constant {
                    span: None,
                    scalar: Scalar::Null,
                    data_type: Some(DataType::Number(NumberDataType::Int16).wrap_nullable()),
                },
            ],
        };
        let checked = check(typed_null_const, &registry).unwrap();
        assert_eq!(checked.data_type(), &DataType::Boolean.wrap_nullable());

        let non_null_const = RawExpr::FunctionCall {
            span: None,
            name: "eq".to_string(),
            params: vec![],
            args: vec![
                RawExpr::ColumnRef {
                    span: None,
                    id: 0usize,
                    data_type: DataType::Number(NumberDataType::Int16),
                    display_name: "c".to_string(),
                },
                RawExpr::Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::Int16(5)),
                    data_type: None,
                },
            ],
        };
        let checked = check(non_null_const, &registry).unwrap();
        assert_eq!(checked.data_type(), &DataType::Boolean);
    }
}
