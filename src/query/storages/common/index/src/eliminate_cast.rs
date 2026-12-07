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
use std::collections::HashSet;

use databend_common_ast::Span;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ConstantFolder;
use databend_common_expression::Domain;
use databend_common_expression::ExprVisitor;
use databend_common_expression::FoldRules;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::Scalar;
use databend_common_expression::conversion::classify_conversion;
use databend_common_expression::expr::*;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::visit_expr;
use databend_common_expression::with_integer_mapped_type;
use databend_common_functions::BUILTIN_FUNCTIONS;

pub(super) struct RewriteVisitor<'a> {
    pub input_domains: HashMap<String, Domain>,
    /// Optional block-local physical types for virtual column references.
    pub virtual_column_types: Option<&'a HashMap<String, DataType>>,
    pub func_ctx: &'a FunctionContext,
    pub fn_registry: &'a FunctionRegistry,
}

type RewriteResult = std::result::Result<Option<Expr<String>>, !>;

/// Return virtual column references whose every occurrence is the direct input
/// of a Cast/TryCast. Only these references can safely use a physical typed
/// domain while the expression is rewritten for range pruning.
pub(super) fn cast_input_columns(expr: &Expr<String>) -> HashSet<String> {
    fn visit(
        expr: &Expr<String>,
        direct_cast_input: bool,
        cast_inputs: &mut HashSet<String>,
        other_inputs: &mut HashSet<String>,
    ) {
        match expr {
            Expr::ColumnRef(column) => {
                if direct_cast_input {
                    cast_inputs.insert(column.id.clone());
                } else {
                    other_inputs.insert(column.id.clone());
                }
            }
            Expr::Cast(cast) => {
                visit(
                    &cast.expr,
                    matches!(cast.expr.as_ref(), Expr::ColumnRef(_)),
                    cast_inputs,
                    other_inputs,
                );
            }
            Expr::FunctionCall(call) => {
                for arg in &call.args {
                    visit(arg, false, cast_inputs, other_inputs);
                }
            }
            Expr::LambdaFunctionCall(call) => {
                for arg in &call.args {
                    visit(arg, false, cast_inputs, other_inputs);
                }
            }
            Expr::Constant(_) => {}
        }
    }

    let mut cast_inputs = HashSet::new();
    let mut other_inputs = HashSet::new();
    visit(expr, false, &mut cast_inputs, &mut other_inputs);
    cast_inputs.retain(|name| !other_inputs.contains(name));
    cast_inputs
}

impl ExprVisitor<String> for RewriteVisitor<'_> {
    fn enter_column_ref(&mut self, _column: &ColumnRef<String>) -> RewriteResult {
        // A virtual column's physical type may differ from its logical Variant type.
        // Rewriting an arbitrary column reference can make its parent function invalid;
        // if re-type-checking that parent then fails, the original expression is kept
        // while the physical domain remains in `input_domains`. Restrict the rewrite
        // to direct Cast/TryCast inputs, where the physical type is needed for pruning.
        Ok(None)
    }

    fn enter_cast(&mut self, cast: &Cast<String>) -> RewriteResult {
        let Expr::ColumnRef(column) = cast.expr.as_ref() else {
            return Self::visit_cast(cast, self);
        };
        let Some(data_type) = self
            .virtual_column_types
            .and_then(|column_types| column_types.get(&column.id))
        else {
            return Ok(None);
        };
        if data_type == &column.data_type {
            return Ok(None);
        }

        let mut column = column.clone();
        column.data_type = data_type.clone();
        Ok(Some(
            Cast {
                span: cast.span,
                is_try: cast.is_try,
                expr: Box::new(column.into()),
                dest_type: cast.dest_type.clone(),
            }
            .into(),
        ))
    }

    fn enter_function_call(&mut self, call: &FunctionCall<String>) -> RewriteResult {
        if call.id.name() == "eq" {
            let result = match call.args.as_slice() {
                [Expr::Cast(cast), Expr::Constant(constant)]
                | [Expr::Constant(constant), Expr::Cast(cast)]
                    if self.check_no_throw(cast) =>
                {
                    self.try_rewrite(call.span, cast, constant.clone())?
                }
                [Expr::ColumnRef(column), expr] | [expr, Expr::ColumnRef(column)] => {
                    self.try_rewrite_integer_column_string_constant(call.span, column, expr)?
                }
                _ => None,
            };
            if result.is_some() {
                return Ok(result);
            }
        } else if call.id.name() == "contains" {
            if let [Expr::Constant(array_const), rhs] = call.args.as_slice() {
                if let Some(rewritten) = self.try_rewrite_contains(call, array_const, rhs)? {
                    return Ok(Some(rewritten));
                }
            }
        }
        match Self::visit_function_call(call, self)? {
            Some(Expr::FunctionCall(func)) => {
                let name = func.id.name();
                match check_function(
                    func.span,
                    name.as_ref(),
                    func.id.params(),
                    func.args,
                    self.fn_registry,
                ) {
                    Ok(expr) => Ok(Some(expr)),
                    Err(_) => Ok(None),
                }
            }
            result => Ok(result),
        }
    }
}

impl RewriteVisitor<'_> {
    fn try_rewrite(&self, span: Span, cast: &Cast<String>, constant: Constant) -> RewriteResult {
        if cast.is_try {
            return Ok(None);
        }

        let Cast {
            expr, dest_type, ..
        } = cast;
        let src_type = expr.data_type();
        if !classify_conversion(src_type, dest_type).is_lossless_injective() {
            return Ok(None);
        }

        let Some(scalar) = cast_const(self.func_ctx, src_type.to_owned(), constant.clone()) else {
            return Ok(None);
        };
        let original = constant;
        let constant = Constant {
            span: None,
            scalar,
            data_type: src_type.clone(),
        };
        // The conversion may change the constant: it rounds `2.4` to `2` and reads `'02'` as
        // `2`. No value casts to such a constant, so the comparison with the converted one
        // would only be implied by this one: true on rows where this one is false.
        if !self.cast_equals(dest_type, &constant, &original) {
            return Ok(None);
        }

        match expr.as_cast() {
            Some(cast) => self.try_rewrite(span, cast, constant),
            None => {
                let Ok(func_expr) = check_function(
                    span,
                    "eq",
                    &[],
                    vec![(**expr).clone(), constant.into()],
                    self.fn_registry,
                ) else {
                    return Ok(None);
                };

                Ok(Some(
                    ConstantFolder::fold_with_domain(
                        Cow::Owned(func_expr),
                        &self.input_domains,
                        self.func_ctx,
                        self.fn_registry,
                    )
                    .0
                    .into_owned(),
                ))
            }
        }
    }

    fn try_rewrite_contains(
        &self,
        call: &FunctionCall<String>,
        array_const: &Constant,
        rhs: &Expr<String>,
    ) -> RewriteResult {
        let Scalar::Array(array_col) = &array_const.scalar else {
            return Ok(None);
        };
        let Some((cast_expr, inner_expr, dest_type)) = extract_contains_cast_like(rhs) else {
            return Ok(None);
        };
        if !self.check_no_throw(&cast_expr) {
            return Ok(None);
        }
        let src_type = inner_expr.data_type();
        let Some(scalars) = reverse_cast_contains_scalars(
            self.func_ctx,
            self.fn_registry,
            array_col,
            &array_const.data_type,
            src_type,
            dest_type,
        ) else {
            return Ok(None);
        };

        let src_elem_ty = src_type.remove_nullable();
        let mut builder = ColumnBuilder::with_capacity(&src_elem_ty, scalars.len());
        for scalar in &scalars {
            builder.push(scalar.as_ref());
        }
        let new_array = Constant {
            span: array_const.span,
            scalar: Scalar::Array(builder.build()),
            data_type: DataType::Array(Box::new(src_elem_ty)),
        };

        let Ok(func_expr) = check_function(
            call.span,
            "contains",
            &[],
            vec![new_array.into(), inner_expr.clone()],
            self.fn_registry,
        ) else {
            return Ok(None);
        };
        if func_expr.data_type() != &call.return_type {
            return Ok(None);
        }

        // If inner_expr is itself a nested cast, try eliminating it as well.
        if let Expr::FunctionCall(ref inner_call) = func_expr
            && let [Expr::Constant(inner_arr), inner_rhs] = inner_call.args.as_slice()
            && let Some(nested) = self.try_rewrite_contains(inner_call, inner_arr, inner_rhs)?
        {
            return Ok(Some(nested));
        }

        Ok(Some(
            ConstantFolder::fold_with_domain(
                Cow::Owned(func_expr),
                &self.input_domains,
                self.func_ctx,
                self.fn_registry,
            )
            .0
            .into_owned(),
        ))
    }

    /// Whether `CAST(value AS dest_type) = constant` holds.
    fn cast_equals(&self, dest_type: &DataType, value: &Constant, constant: &Constant) -> bool {
        cast_equals_with_ctx(self.func_ctx, self.fn_registry, dest_type, value, constant)
    }

    fn try_rewrite_integer_column_string_constant(
        &self,
        span: Span,
        column: &ColumnRef<String>,
        expr: &Expr<String>,
    ) -> RewriteResult {
        let Some(constant) = constant_from_expr(self.func_ctx, expr) else {
            return Ok(None);
        };
        let Some(scalar) = cast_integer_string_constant(
            self.func_ctx,
            &column.data_type,
            &constant.data_type,
            &constant.scalar,
        ) else {
            return Ok(None);
        };
        let constant = Constant {
            span: None,
            scalar,
            data_type: column.data_type.clone(),
        };

        let Ok(func_expr) = check_function(
            span,
            "eq",
            &[],
            vec![column.clone().into(), constant.into()],
            self.fn_registry,
        ) else {
            return Ok(None);
        };

        Ok(Some(
            ConstantFolder::fold_with_domain(
                Cow::Owned(func_expr),
                &self.input_domains,
                self.func_ctx,
                self.fn_registry,
            )
            .0
            .into_owned(),
        ))
    }

    fn check_no_throw(&self, cast: &Cast<String>) -> bool {
        if cast.is_try {
            return false;
        }

        // check domain for possible overflow
        ConstantFolder::<String>::fold_with_domain(
            Cow::Owned(cast.clone().into()),
            &self.input_domains,
            self.func_ctx,
            &BUILTIN_FUNCTIONS,
        )
        .1
        .is_some()
    }
}

pub(super) fn cast_const(
    func_ctx: &FunctionContext,
    dest_type: DataType,
    constant: Constant,
) -> Option<Scalar> {
    let cast: Expr<String> = Cast {
        span: None,
        is_try: false,
        expr: Box::new(constant.into()),
        dest_type: dest_type.clone(),
    }
    .into();
    // Keep only values that a domain represents as a single value, e.g. not NaN.
    FoldRules::eval_constant(func_ctx, &BUILTIN_FUNCTIONS, &cast)?
        .as_ref()
        .domain(&dest_type)
        .as_singleton()
}

fn constant_from_expr(func_ctx: &FunctionContext, expr: &Expr<String>) -> Option<Constant> {
    match expr {
        Expr::Constant(constant) => Some(constant.clone()),
        Expr::Cast(cast) if !cast.is_try => {
            let Expr::Constant(constant) = cast.expr.as_ref() else {
                return None;
            };
            let scalar = cast_const(func_ctx, cast.dest_type.clone(), constant.clone())?;
            Some(Constant {
                span: None,
                scalar,
                data_type: cast.dest_type.clone(),
            })
        }
        _ => None,
    }
}

/// Statically detect whether `expr` contains any pattern that
/// [`RewriteVisitor`] could rewrite, so that per-block pruning can skip the
/// rewrite pass when there is provably nothing to rewrite.
///
/// This mirrors the domain-independent prefix of the rewrite rules:
/// - `eq(cast(..), constant)` (either order) with a non-try cast counts as a
///   candidate; the remaining conditions (`check_no_throw`) depend on
///   per-block domains, so any such pair is conservatively kept.
/// - `eq(integer_column, string_constant)` (either order) is a candidate only
///   when the constant parses as the column's integer type; those conditions
///   are all domain-independent and are replayed here exactly.
///
/// `true` means "the visitor must run per block". False positives merely lose
/// the optimization, while a false negative would change pruning results, so
/// every domain-dependent condition is treated as potentially satisfied.
pub(super) fn has_rewrite_candidates(func_ctx: &FunctionContext, expr: &Expr<String>) -> bool {
    let mut stack = vec![expr];
    while let Some(expr) = stack.pop() {
        match expr {
            Expr::FunctionCall(call) => {
                if (call.id.name() == "eq" && is_rewrite_candidate_eq(func_ctx, call))
                    || (call.id.name() == "contains" && is_rewrite_candidate_contains(call))
                {
                    return true;
                }
                stack.extend(call.args.iter());
            }
            Expr::Cast(cast) => stack.push(&cast.expr),
            // The rewrite visitor only walks lambda arguments, not the lambda body.
            Expr::LambdaFunctionCall(lambda) => stack.extend(lambda.args.iter()),
            Expr::Constant(_) | Expr::ColumnRef(_) => {}
        }
    }
    false
}

fn is_rewrite_candidate_eq(func_ctx: &FunctionContext, call: &FunctionCall<String>) -> bool {
    match call.args.as_slice() {
        [Expr::Cast(cast), Expr::Constant(_)] | [Expr::Constant(_), Expr::Cast(cast)] => {
            // Both `check_no_throw` and `try_rewrite` bail out on try-casts
            // before consulting domains.
            !cast.is_try
        }
        [Expr::ColumnRef(column), expr] | [expr, Expr::ColumnRef(column)] => {
            match constant_from_expr(func_ctx, expr) {
                Some(constant) => cast_integer_string_constant(
                    func_ctx,
                    &column.data_type,
                    &constant.data_type,
                    &constant.scalar,
                )
                .is_some(),
                None => false,
            }
        }
        _ => false,
    }
}

fn cast_integer_string_constant(
    func_ctx: &FunctionContext,
    column_type: &DataType,
    scalar_type: &DataType,
    scalar: &Scalar,
) -> Option<Scalar> {
    if scalar.is_null() || scalar_type.remove_nullable() != DataType::String {
        return None;
    }

    let DataType::Number(num_ty) = column_type.remove_nullable() else {
        return None;
    };
    if !num_ty.is_integer() || !string_scalar_parses_as_integer_type(scalar, &num_ty) {
        return None;
    }

    let scalar = cast_const(func_ctx, column_type.clone(), Constant {
        span: None,
        scalar: scalar.clone(),
        data_type: scalar_type.clone(),
    })?;
    (!scalar.is_null()).then_some(scalar)
}

fn string_scalar_parses_as_integer_type(scalar: &Scalar, num_ty: &NumberDataType) -> bool {
    let Some(value) = scalar.as_string() else {
        return false;
    };

    with_integer_mapped_type!(|NUM_TYPE| match num_ty {
        NumberDataType::NUM_TYPE => value.parse::<NUM_TYPE>().is_ok(),
        _ => false,
    })
}

pub fn eliminate_cast(
    expr: &Expr<String>,
    input_domains: HashMap<String, Domain>,
    func_ctx: &FunctionContext,
) -> Option<Expr<String>> {
    let mut visitor = RewriteVisitor {
        input_domains,
        virtual_column_types: None,
        func_ctx,
        fn_registry: &BUILTIN_FUNCTIONS,
    };

    visit_expr(expr, &mut visitor).unwrap()
}

pub(super) const MAX_CONTAINS_CAST_REWRITE_LEN: usize = 4096;

pub(super) fn cast_equals_with_ctx(
    func_ctx: &FunctionContext,
    fn_registry: &FunctionRegistry,
    dest_type: &DataType,
    value: &Constant,
    constant: &Constant,
) -> bool {
    let cast = Cast {
        span: None,
        is_try: false,
        expr: Box::new(value.clone().into()),
        dest_type: dest_type.clone(),
    };
    let Ok(eq) = check_function::<String>(
        None,
        "eq",
        &[],
        vec![cast.into(), constant.clone().into()],
        fn_registry,
    ) else {
        return false;
    };
    matches!(
        FoldRules::eval_constant(func_ctx, fn_registry, &eq),
        Some(Scalar::Boolean(true))
    )
}

pub(super) fn extract_contains_cast_like(
    expr: &Expr<String>,
) -> Option<(Cast<String>, &Expr<String>, &DataType)> {
    match expr {
        Expr::Cast(cast) if !cast.is_try => Some((cast.clone(), &cast.expr, &cast.dest_type)),
        Expr::FunctionCall(func)
            if func.id.name().starts_with("to_")
                && func.args.len() == 1
                && expr.contains_column_ref() =>
        {
            let cast = Cast {
                span: func.span,
                is_try: false,
                expr: Box::new(func.args[0].clone()),
                dest_type: func.return_type.clone(),
            };
            Some((cast, &func.args[0], &func.return_type))
        }
        _ => None,
    }
}

fn is_rewrite_candidate_contains(call: &FunctionCall<String>) -> bool {
    let [
        Expr::Constant(Constant {
            scalar: Scalar::Array(array_col),
            data_type: array_type,
            ..
        }),
        rhs,
    ] = call.args.as_slice()
    else {
        return false;
    };
    if array_col.len() > MAX_CONTAINS_CAST_REWRITE_LEN {
        return false;
    }
    if !matches!(array_type.remove_nullable(), DataType::Array(_)) {
        return false;
    }
    let Some((_, inner_expr, dest_type)) = extract_contains_cast_like(rhs) else {
        return false;
    };
    let src_type = inner_expr.data_type();
    src_type.remove_nullable() != dest_type.remove_nullable()
        && !matches!(src_type.remove_nullable(), DataType::Number(n) if n.is_float())
        && classify_conversion(src_type, dest_type).is_lossless_injective()
}

/// Reverse-cast every element of a constant array in `contains(const_array, CAST(expr AS dest_type))`
/// back to `src_type.remove_nullable()`, keeping only elements that round-trip cleanly.
///
/// Returns `None` if the rewrite is not applicable or not provably sound (e.g. array contains NULL,
/// array exceeds size cap, conversion is not lossless-injective, or source is float where `-0.0`/NaN
/// string representations diverge from numeric equality).
pub(super) fn reverse_cast_contains_scalars(
    func_ctx: &FunctionContext,
    fn_registry: &FunctionRegistry,
    array_col: &Column,
    array_type: &DataType,
    src_type: &DataType,
    dest_type: &DataType,
) -> Option<Vec<Scalar>> {
    if array_col.len() > MAX_CONTAINS_CAST_REWRITE_LEN {
        return None;
    }
    let src_inner = src_type.remove_nullable();
    let dest_inner = dest_type.remove_nullable();
    if src_inner == dest_inner {
        return None;
    }
    // Exclude floats: `-0.0::String == "-0"` while `-0.0 == 0.0`, and `NaN` string equality
    // differs from float equality.
    if matches!(src_inner, DataType::Number(n) if n.is_float()) {
        return None;
    }
    if !classify_conversion(src_type, dest_type).is_lossless_injective() {
        return None;
    }
    let DataType::Array(elem_ty) = array_type.remove_nullable() else {
        return None;
    };
    if elem_ty.remove_nullable() != dest_inner {
        return None;
    }
    if let Column::Nullable(nullable) = array_col
        && nullable.validity().null_count() > 0
    {
        return None;
    }

    let mut seen = HashSet::with_capacity(array_col.len());
    let mut scalars = Vec::with_capacity(array_col.len());
    for scalar_ref in array_col.iter() {
        if scalar_ref.is_null() {
            return None;
        }
        let elem_const = Constant {
            span: None,
            scalar: scalar_ref.to_owned(),
            data_type: dest_inner.clone(),
        };
        let Some(converted) = cast_const(func_ctx, src_inner.clone(), elem_const.clone()) else {
            continue;
        };
        if converted.is_null() {
            continue;
        }
        let converted_const = Constant {
            span: None,
            scalar: converted.clone(),
            data_type: src_inner.clone(),
        };
        if cast_equals_with_ctx(
            func_ctx,
            fn_registry,
            &dest_inner,
            &converted_const,
            &elem_const,
        ) && seen.insert(converted.clone())
        {
            scalars.push(converted);
        }
    }
    Some(scalars)
}
