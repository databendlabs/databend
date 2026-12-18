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

use std::cmp::Ordering;
use std::ops::Deref;

use databend_common_expression::ColumnId;
use databend_common_expression::ColumnIndex;
use databend_common_expression::Expr;
use databend_common_expression::FoldRules;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use jsonb::jsonpath::Path as JsonPathSegment;
use jsonb::jsonpath::parse_json_path;
use jsonb::keypath::OwnedKeyPath;
use jsonb::keypath::OwnedKeyPaths;
use jsonb::keypath::parse_key_paths;

/// Strongly typed `ColumnIndex` wrapper around physical `ColumnId`, avoiding raw
/// `usize <-> ColumnId` casts when type-checking persisted `STORED` column expressions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize)]
pub(super) struct StoredColId(pub(super) ColumnId);

impl ColumnIndex for StoredColId {
    fn unique_name<W: std::fmt::Write>(&self, f: &mut W) -> std::fmt::Result {
        write!(f, "col_{}", self.0)
    }
}

/// `Ord`-capable wrapper around `DataType` so `CanonicalExpr` derives total ordering
/// directly for deterministic commutative-operand sorting.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct CanonicalType(pub(super) DataType);

impl Deref for CanonicalType {
    type Target = DataType;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl PartialOrd for CanonicalType {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CanonicalType {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.0 == other.0 {
            Ordering::Equal
        } else {
            format!("{:?}", self.0).cmp(&format!("{:?}", other.0))
        }
    }
}

/// How a column reference inside a typed `Expr<I>` resolves for canonicalization.
pub(super) enum ResolvedColumn {
    /// Physical base column of the target table.
    Base(ColumnId),
    /// Positional parameter inside a compiled `LambdaFunctionCall::lambda_expr`.
    LambdaParam(usize),
    /// Virtual column pushed down from a base `VARIANT` column.
    Virtual {
        source_column_id: ColumnId,
        key_paths: OwnedKeyPaths,
        data_type: DataType,
        is_try: bool,
    },
}

/// Canonical, hashable representation of a single-table deterministic scalar expression.
///
/// Built from type-checked `databend_common_expression::Expr`, so all built-in function
/// aliases (`array_contains`/`contains`, `array_length`/`length`, `substring`/`substr`, ...)
/// are already resolved to their canonical `FunctionSignature::name`, and lambda bodies
/// are already normalized to positional parameters.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum CanonicalExpr {
    Column(ColumnId),
    LambdaParam(usize),
    Constant {
        data_type: CanonicalType,
        scalar: Scalar,
    },
    VariantPath {
        base: Box<CanonicalExpr>,
        path: Vec<OwnedKeyPath>,
    },
    /// Unified `Variant -> Nullable(String)` conversion across `CAST`, `TRY_CAST`,
    /// `to_string`, `try_to_string`, `get_string`, `get_by_keypath_string`, and
    /// String-typed `VirtualColumn`.
    VariantToString(Box<CanonicalExpr>),
    Cast {
        is_try: bool,
        dest_type: CanonicalType,
        expr: Box<CanonicalExpr>,
    },
    FunctionCall {
        name: String,
        params: Vec<Scalar>,
        args: Vec<CanonicalExpr>,
        return_type: CanonicalType,
    },
    LambdaFunctionCall {
        name: String,
        args: Vec<CanonicalExpr>,
        lambda_expr: Box<CanonicalExpr>,
        return_type: CanonicalType,
    },
}

impl CanonicalExpr {
    pub(super) fn from_expr<I: ColumnIndex>(
        expr: &Expr<I>,
        func_ctx: &FunctionContext,
        registry: &FunctionRegistry,
        resolve_col: &dyn Fn(&I) -> Option<ResolvedColumn>,
    ) -> Option<Self> {
        let untracked_ctx = func_ctx.untracked();
        canonicalize_expr(expr, &untracked_ctx, registry, resolve_col)
    }

    pub(super) fn variant_path(base: CanonicalExpr, mut segments: Vec<OwnedKeyPath>) -> Self {
        if segments.is_empty() {
            return base;
        }
        match base {
            CanonicalExpr::VariantPath {
                base: inner_base,
                mut path,
            } => {
                path.append(&mut segments);
                CanonicalExpr::VariantPath {
                    base: inner_base,
                    path,
                }
            }
            other => CanonicalExpr::VariantPath {
                base: Box::new(other),
                path: segments,
            },
        }
    }

    /// If this expression is a pure static path off a single base column (`v['a']['b']`),
    /// return `(source_column_id, path)`.
    pub(super) fn as_column_variant_path(&self) -> Option<(ColumnId, &[OwnedKeyPath])> {
        match self {
            CanonicalExpr::VariantPath { base, path } => match base.as_ref() {
                CanonicalExpr::Column(col_id) => Some((*col_id, path.as_slice())),
                _ => None,
            },
            _ => None,
        }
    }
}

#[recursive::recursive]
fn canonicalize_expr<I: ColumnIndex>(
    expr: &Expr<I>,
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
    resolve_col: &dyn Fn(&I) -> Option<ResolvedColumn>,
) -> Option<CanonicalExpr> {
    // Fold column-free subexpressions to canonical constants.
    if !matches!(expr, Expr::Constant(_))
        && expr.column_refs().is_empty()
        && let Some(scalar) = FoldRules::eval_constant(func_ctx, registry, expr)
    {
        return Some(CanonicalExpr::Constant {
            data_type: CanonicalType(expr.data_type().clone()),
            scalar,
        });
    }

    match expr {
        Expr::Constant(c) => Some(CanonicalExpr::Constant {
            data_type: CanonicalType(c.data_type.clone()),
            scalar: c.scalar.clone(),
        }),
        Expr::ColumnRef(col_ref) => match resolve_col(&col_ref.id)? {
            ResolvedColumn::Base(col_id) => Some(CanonicalExpr::Column(col_id)),
            ResolvedColumn::LambdaParam(idx) => Some(CanonicalExpr::LambdaParam(idx)),
            ResolvedColumn::Virtual {
                source_column_id,
                key_paths,
                data_type,
                is_try,
            } => {
                let path_node = CanonicalExpr::variant_path(
                    CanonicalExpr::Column(source_column_id),
                    key_paths.paths,
                );
                match data_type.remove_nullable() {
                    DataType::Variant => Some(path_node),
                    DataType::String => Some(CanonicalExpr::VariantToString(Box::new(path_node))),
                    _ => Some(CanonicalExpr::Cast {
                        is_try,
                        dest_type: CanonicalType(data_type.wrap_nullable()),
                        expr: Box::new(path_node),
                    }),
                }
            }
        },
        Expr::Cast(cast) => canonicalize_cast(
            cast.is_try,
            &cast.dest_type,
            &cast.expr,
            func_ctx,
            registry,
            resolve_col,
        ),
        Expr::FunctionCall(call) => {
            canonicalize_function_call(call, func_ctx, registry, resolve_col)
        }
        Expr::LambdaFunctionCall(call) => {
            let args = call
                .args
                .iter()
                .map(|arg| canonicalize_expr(arg, func_ctx, registry, resolve_col))
                .collect::<Option<Vec<_>>>()?;
            let lambda_expr =
                canonicalize_expr(&call.lambda_expr, func_ctx, registry, &|param_idx| {
                    Some(ResolvedColumn::LambdaParam(*param_idx))
                })?;
            Some(CanonicalExpr::LambdaFunctionCall {
                name: call.name.clone(),
                args,
                lambda_expr: Box::new(lambda_expr),
                return_type: CanonicalType(call.return_type.clone()),
            })
        }
    }
}

fn canonicalize_cast<I: ColumnIndex>(
    is_try: bool,
    dest_type: &DataType,
    inner_expr: &Expr<I>,
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
    resolve_col: &dyn Fn(&I) -> Option<ResolvedColumn>,
) -> Option<CanonicalExpr> {
    let src_type = inner_expr.data_type();

    // Normalize `CAST(COALESCE(v, []::VARIANT) AS ARRAY(T))` and
    // `COALESCE(CAST(v AS ARRAY(T)), [])` to the exact same canonical node.
    if let DataType::Array(elem_ty) = dest_type.remove_nullable()
        && let Some((base_variant, default_expr)) = extract_coalesce_if_parts(
            unwrap_variant_nullability(inner_expr),
            func_ctx,
            registry,
            resolve_col,
        )
        && base_variant.data_type().remove_nullable() == DataType::Variant
        && is_empty_json_array_constant(default_expr, func_ctx, registry)
    {
        let base = canonicalize_expr(base_variant, func_ctx, registry, resolve_col)?;
        return Some(coalesce_variant_array_node(base, elem_ty.clone(), is_try));
    }

    let inner = canonicalize_expr(inner_expr, func_ctx, registry, resolve_col)?;

    // Idempotent cast to identical type (e.g. `TRY_CAST(v['k']::STRING AS STRING)`).
    if src_type == dest_type {
        return Some(inner);
    }

    // `Variant -> Nullable(String)` is identical across `CAST` and `TRY_CAST`
    // (neither ever throws; JSON null becomes SQL NULL).
    if src_type.remove_nullable() == DataType::Variant
        && dest_type.remove_nullable() == DataType::String
        && (dest_type.is_nullable() || is_try)
    {
        return Some(CanonicalExpr::VariantToString(Box::new(inner)));
    }

    // Widening `Variant` to `Nullable(Variant)` preserves JSON semantics and path flattening.
    if src_type.remove_nullable() == DataType::Variant
        && dest_type.remove_nullable() == DataType::Variant
        && dest_type.is_nullable()
    {
        return Some(inner);
    }

    // Widening `__coalesce_variant_array` (always non-null) to `Nullable(Array(T))` aligns
    // `COALESCE(v::ARRAY(T), [])` with `COALESCE(v, []::VARIANT)::ARRAY(T)`.
    if !is_try
        && src_type.remove_nullable() == dest_type.remove_nullable()
        && dest_type.is_nullable()
        && matches!(&inner, CanonicalExpr::FunctionCall { name, .. } if name == "__coalesce_variant_array")
    {
        return Some(inner);
    }

    Some(CanonicalExpr::Cast {
        is_try,
        dest_type: CanonicalType(dest_type.clone()),
        expr: Box::new(inner),
    })
}

fn canonicalize_function_call<I: ColumnIndex>(
    call: &databend_common_expression::expr::FunctionCall<I>,
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
    resolve_col: &dyn Fn(&I) -> Option<ResolvedColumn>,
) -> Option<CanonicalExpr> {
    let name = call.function.signature.name.as_str();

    match name {
        "get_by_keypath" | "get_by_keypath_string" if call.args.len() == 2 => {
            if call.args[0].data_type().remove_nullable() == DataType::Variant
                && let Some(Scalar::String(path_str)) =
                    eval_const_scalar(&call.args[1], func_ctx, registry)
                && let Ok(key_paths) = parse_key_paths(path_str.as_bytes())
                && !key_paths.paths.is_empty()
            {
                let base = canonicalize_expr(&call.args[0], func_ctx, registry, resolve_col)?;
                let path_node = CanonicalExpr::variant_path(base, key_paths.to_owned().paths);
                return Some(if name == "get_by_keypath_string" {
                    CanonicalExpr::VariantToString(Box::new(path_node))
                } else {
                    path_node
                });
            }
        }
        "get" | "get_string" if call.args.len() == 2 => {
            // Only fold string field keys; integer `get(v, i)` uses array-only `get_by_index`
            // (NULL on JSON objects like `{"0":"x"}`), whereas keypath `v[0]` also resolves
            // object key `"0"`.
            if call.args[0].data_type().remove_nullable() == DataType::Variant
                && let Some(Scalar::String(key)) =
                    eval_const_scalar(&call.args[1], func_ctx, registry)
            {
                let base = canonicalize_expr(&call.args[0], func_ctx, registry, resolve_col)?;
                let path_node = CanonicalExpr::variant_path(base, vec![OwnedKeyPath::Name(key)]);
                return Some(if name == "get_string" {
                    CanonicalExpr::VariantToString(Box::new(path_node))
                } else {
                    path_node
                });
            }
        }
        "get_path" if call.args.len() == 2 => {
            if call.args[0].data_type().remove_nullable() == DataType::Variant
                && let Some(Scalar::String(path_str)) =
                    eval_const_scalar(&call.args[1], func_ctx, registry)
                && let Some(segments) = parse_simple_json_path(&path_str)
            {
                let base = canonicalize_expr(&call.args[0], func_ctx, registry, resolve_col)?;
                return Some(CanonicalExpr::variant_path(base, segments));
            }
        }
        "to_string" | "try_to_string" if call.args.len() == 1 => {
            if call.args[0].data_type().remove_nullable() == DataType::Variant {
                let inner = canonicalize_expr(&call.args[0], func_ctx, registry, resolve_col)?;
                return Some(CanonicalExpr::VariantToString(Box::new(inner)));
            }
        }
        // `COALESCE(CAST(v AS ARRAY(T)), [])` lowered by `TypeChecker::resolve_coalesce`
        // into `if(is_not_null(cast_v), assume_not_null(cast_v), [true,] [] [, NULL])`.
        "if" if matches!(call.args.len(), 3 | 5)
            && matches!(call.return_type.remove_nullable(), DataType::Array(_)) =>
        {
            if let Some((first_expr, default_expr)) =
                extract_coalesce_if_args(&call.args, func_ctx, registry, resolve_col)
                && is_empty_array_constant(default_expr, func_ctx, registry)
                && let Expr::Cast(cast) = first_expr
                && cast.expr.data_type().remove_nullable() == DataType::Variant
                && let DataType::Array(elem_ty) = cast.dest_type.remove_nullable()
            {
                let base = canonicalize_expr(&cast.expr, func_ctx, registry, resolve_col)?;
                return Some(coalesce_variant_array_node(
                    base,
                    elem_ty.clone(),
                    cast.is_try,
                ));
            }
        }
        _ => {}
    }

    let mut args = call
        .args
        .iter()
        .map(|arg| canonicalize_expr(arg, func_ctx, registry, resolve_col))
        .collect::<Option<Vec<_>>>()?;

    let is_commutative = matches!(name, "and" | "or" | "plus" | "multiply")
        || (matches!(name, "eq" | "noteq")
            && call.args.len() == 2
            && call.args[0].data_type() == call.args[1].data_type());
    if is_commutative {
        args.sort();
    }

    let params = match &call.id {
        databend_common_expression::FunctionID::Factory { params, .. } => params.clone(),
        databend_common_expression::FunctionID::Builtin { .. } => vec![],
    };

    Some(CanonicalExpr::FunctionCall {
        name: name.to_string(),
        params,
        args,
        return_type: CanonicalType(call.return_type.clone()),
    })
}

fn coalesce_variant_array_node(
    base: CanonicalExpr,
    elem_ty: Box<DataType>,
    is_try: bool,
) -> CanonicalExpr {
    // `VariantToArray` with `Variant` element never fails (both CAST and TRY_CAST map
    // non-array JSON to `[]`), while typed elements preserve strict vs try distinction.
    let effective_try = is_try && elem_ty.remove_nullable() != DataType::Variant;
    CanonicalExpr::FunctionCall {
        name: "__coalesce_variant_array".to_string(),
        params: vec![Scalar::Boolean(effective_try)],
        args: vec![base],
        return_type: CanonicalType(DataType::Array(elem_ty)),
    }
}

fn eval_const_scalar<I: ColumnIndex>(
    expr: &Expr<I>,
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
) -> Option<Scalar> {
    match expr {
        Expr::Constant(c) => Some(c.scalar.clone()),
        _ if expr.column_refs().is_empty() => FoldRules::eval_constant(func_ctx, registry, expr),
        _ => None,
    }
}

fn is_empty_json_array_constant<I: ColumnIndex>(
    expr: &Expr<I>,
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
) -> bool {
    let Some(Scalar::Variant(bytes)) = eval_const_scalar(expr, func_ctx, registry) else {
        return false;
    };
    matches!(jsonb::RawJsonb::new(&bytes).array_length(), Ok(Some(0)))
}

fn is_empty_array_constant<I: ColumnIndex>(
    expr: &Expr<I>,
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
) -> bool {
    match eval_const_scalar(expr, func_ctx, registry) {
        Some(Scalar::EmptyArray) => true,
        Some(Scalar::Array(col)) => col.len() == 0,
        _ => false,
    }
}

fn extract_coalesce_if_parts<'a, I: ColumnIndex>(
    expr: &'a Expr<I>,
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
    resolve_col: &dyn Fn(&I) -> Option<ResolvedColumn>,
) -> Option<(&'a Expr<I>, &'a Expr<I>)> {
    let Expr::FunctionCall(call) = expr else {
        return None;
    };
    if call.function.signature.name != "if" {
        return None;
    }
    extract_coalesce_if_args(&call.args, func_ctx, registry, resolve_col)
}

/// Match the `if` arguments emitted by `TypeChecker::resolve_coalesce(a, default_val)`:
/// - `if(is_not_null(a), assume_not_null(a), default_val)` (3 args)
/// - `if(is_not_null(a), assume_not_null(a), true, default_val, NULL)` (5 args)
fn extract_coalesce_if_args<'a, I: ColumnIndex>(
    args: &'a [Expr<I>],
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
    resolve_col: &dyn Fn(&I) -> Option<ResolvedColumn>,
) -> Option<(&'a Expr<I>, &'a Expr<I>)> {
    let default_expr = match args {
        [_, _, default_expr] => default_expr,
        [_, _, cond2, default_expr, fallback] => {
            if eval_const_scalar(cond2, func_ctx, registry) != Some(Scalar::Boolean(true))
                || eval_const_scalar(fallback, func_ctx, registry) != Some(Scalar::Null)
            {
                return None;
            }
            default_expr
        }
        _ => return None,
    };

    let Expr::FunctionCall(cond_call) = unwrap_to_nullable_bool(&args[0]) else {
        return None;
    };
    if cond_call.function.signature.name != "is_not_null" || cond_call.args.len() != 1 {
        return None;
    }
    let Expr::FunctionCall(then_call) = &args[1] else {
        return None;
    };
    if then_call.function.signature.name != "assume_not_null" || then_call.args.len() != 1 {
        return None;
    }

    let a1 = &cond_call.args[0];
    let a2 = &then_call.args[0];
    if canonicalize_expr(a1, func_ctx, registry, resolve_col)?
        != canonicalize_expr(a2, func_ctx, registry, resolve_col)?
    {
        return None;
    }
    Some((a1, default_expr))
}

fn unwrap_variant_nullability<I: ColumnIndex>(mut expr: &Expr<I>) -> &Expr<I> {
    while let Expr::Cast(cast) = expr
        && cast.expr.data_type().remove_nullable() == DataType::Variant
        && cast.dest_type.remove_nullable() == DataType::Variant
        && (cast.dest_type.is_nullable() || cast.expr.data_type() == &cast.dest_type)
    {
        expr = &cast.expr;
    }
    expr
}

fn unwrap_to_nullable_bool<I: ColumnIndex>(expr: &Expr<I>) -> &Expr<I> {
    if let Expr::Cast(cast) = expr
        && !cast.is_try
        && cast.expr.data_type() == &DataType::Boolean
        && cast.dest_type == DataType::Nullable(Box::new(DataType::Boolean))
    {
        &cast.expr
    } else {
        expr
    }
}

fn parse_simple_json_path(path: &str) -> Option<Vec<OwnedKeyPath>> {
    let json_path = parse_json_path(path.as_bytes()).ok()?;
    let steps = match json_path.paths.as_slice() {
        [JsonPathSegment::Root, rest @ ..] => rest,
        rest => rest,
    };
    if steps.is_empty() {
        return None;
    }
    steps
        .iter()
        .map(|step| match step {
            JsonPathSegment::DotField(name)
            | JsonPathSegment::ColonField(name)
            | JsonPathSegment::ObjectField(name) => Some(OwnedKeyPath::Name(name.to_string())),
            _ => None,
        })
        .collect()
}
