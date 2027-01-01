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
use std::collections::HashMap;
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

/// `Ord`-capable wrapper around `DataType` so [`ExprKey`] derives total ordering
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

/// How a column reference inside a typed `Expr<I>` resolves when computing [`ExprKey`].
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

/// Normalized structural lookup key for a single-table deterministic scalar expression.
///
/// Built from type-checked [`databend_common_expression::Expr`], where built-in function
/// aliases (`array_contains`/`contains`, `array_length`/`length`, `substring`/`substr`,
/// `lower`/`lcase`) are already resolved to `FunctionSignature::name` and lambda bodies
/// are already normalized to positional parameter indices.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum ExprKey {
    Column(ColumnId),
    LambdaParam(usize),
    Constant {
        data_type: CanonicalType,
        scalar: Scalar,
    },
    VariantPath {
        base: Box<ExprKey>,
        path: Vec<OwnedKeyPath>,
    },
    /// Unified `Variant -> Nullable(String)` conversion across `CAST`, `TRY_CAST`,
    /// `to_string`, `try_to_string`, `get_string`, `get_by_keypath_string`, and
    /// String-typed `VirtualColumn`.
    VariantToString(Box<ExprKey>),
    Cast {
        is_try: bool,
        dest_type: CanonicalType,
        expr: Box<ExprKey>,
    },
    FunctionCall {
        name: String,
        params: Vec<Scalar>,
        args: Vec<ExprKey>,
        return_type: CanonicalType,
    },
    LambdaFunctionCall {
        name: String,
        args: Vec<ExprKey>,
        lambda_expr: Box<ExprKey>,
        return_type: CanonicalType,
    },
}

impl ExprKey {
    pub(super) fn from_expr<I: ColumnIndex>(
        expr: &Expr<I>,
        func_ctx: &FunctionContext,
        registry: &FunctionRegistry,
        stored_keys: Option<&HashMap<ColumnId, ExprKey>>,
        resolve_col: &dyn Fn(&I) -> Option<ResolvedColumn>,
    ) -> Option<Self> {
        let untracked_ctx = func_ctx.untracked();
        build_expr_key(expr, &untracked_ctx, registry, stored_keys, resolve_col)
    }

    pub(super) fn variant_path(base: ExprKey, mut segments: Vec<OwnedKeyPath>) -> Self {
        if segments.is_empty() {
            return base;
        }
        match base {
            ExprKey::VariantPath {
                base: inner_base,
                mut path,
            } => {
                path.append(&mut segments);
                ExprKey::VariantPath {
                    base: inner_base,
                    path,
                }
            }
            other => ExprKey::VariantPath {
                base: Box::new(other),
                path: segments,
            },
        }
    }

    /// If this key is a pure static path off a single base column (`v['a']['b']`),
    /// return `(source_column_id, path)`.
    pub(super) fn as_column_variant_path(&self) -> Option<(ColumnId, &[OwnedKeyPath])> {
        match self {
            ExprKey::VariantPath { base, path } => match base.as_ref() {
                ExprKey::Column(col_id) => Some((*col_id, path.as_slice())),
                _ => None,
            },
            _ => None,
        }
    }
}

#[recursive::recursive]
fn build_expr_key<I: ColumnIndex>(
    expr: &Expr<I>,
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
    stored_keys: Option<&HashMap<ColumnId, ExprKey>>,
    resolve_col: &dyn Fn(&I) -> Option<ResolvedColumn>,
) -> Option<ExprKey> {
    if !matches!(expr, Expr::Constant(_))
        && expr.column_refs().is_empty()
        && let Some(scalar) = FoldRules::eval_constant(func_ctx, registry, expr)
    {
        return Some(ExprKey::Constant {
            data_type: CanonicalType(expr.data_type().clone()),
            scalar,
        });
    }

    match expr {
        Expr::Constant(c) => Some(ExprKey::Constant {
            data_type: CanonicalType(c.data_type.clone()),
            scalar: c.scalar.clone(),
        }),
        Expr::ColumnRef(col_ref) => match resolve_col(&col_ref.id)? {
            ResolvedColumn::Base(col_id) => {
                if let Some(expanded) = stored_keys.and_then(|m| m.get(&col_id)) {
                    Some(expanded.clone())
                } else {
                    Some(ExprKey::Column(col_id))
                }
            }
            ResolvedColumn::LambdaParam(idx) => Some(ExprKey::LambdaParam(idx)),
            ResolvedColumn::Virtual {
                source_column_id,
                key_paths,
                data_type,
                is_try,
            } => {
                let base =
                    if let Some(expanded) = stored_keys.and_then(|m| m.get(&source_column_id)) {
                        expanded.clone()
                    } else {
                        ExprKey::Column(source_column_id)
                    };
                let path_node = ExprKey::variant_path(base, key_paths.paths);
                match data_type.remove_nullable() {
                    DataType::Variant => Some(path_node),
                    DataType::String => Some(ExprKey::VariantToString(Box::new(path_node))),
                    _ => Some(ExprKey::Cast {
                        is_try,
                        dest_type: CanonicalType(data_type.wrap_nullable()),
                        expr: Box::new(path_node),
                    }),
                }
            }
        },
        Expr::Cast(cast) => build_cast_key(
            cast.is_try,
            &cast.dest_type,
            &cast.expr,
            func_ctx,
            registry,
            stored_keys,
            resolve_col,
        ),
        Expr::FunctionCall(call) => {
            build_function_call_key(call, func_ctx, registry, stored_keys, resolve_col)
        }
        Expr::LambdaFunctionCall(call) => {
            let args = call
                .args
                .iter()
                .map(|arg| build_expr_key(arg, func_ctx, registry, stored_keys, resolve_col))
                .collect::<Option<Vec<_>>>()?;
            let lambda_expr =
                build_expr_key(&call.lambda_expr, func_ctx, registry, None, &|param_idx| {
                    Some(ResolvedColumn::LambdaParam(*param_idx))
                })?;
            Some(ExprKey::LambdaFunctionCall {
                name: call.name.clone(),
                args,
                lambda_expr: Box::new(lambda_expr),
                return_type: CanonicalType(call.return_type.clone()),
            })
        }
    }
}

fn build_cast_key<I: ColumnIndex>(
    is_try: bool,
    dest_type: &DataType,
    inner_expr: &Expr<I>,
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
    stored_keys: Option<&HashMap<ColumnId, ExprKey>>,
    resolve_col: &dyn Fn(&I) -> Option<ResolvedColumn>,
) -> Option<ExprKey> {
    let src_type = inner_expr.data_type();
    let inner = build_expr_key(inner_expr, func_ctx, registry, stored_keys, resolve_col)?;

    // Idempotent cast to identical type (e.g. `TRY_CAST(v['k']::STRING AS STRING)`).
    if src_type == dest_type {
        return Some(inner);
    }

    // `Variant -> Nullable(String)` is identical across `CAST` and `TRY_CAST`
    // (neither throws; JSON null becomes SQL NULL).
    if src_type.remove_nullable() == DataType::Variant
        && dest_type.remove_nullable() == DataType::String
        && (dest_type.is_nullable() || is_try)
    {
        return Some(ExprKey::VariantToString(Box::new(inner)));
    }

    // Widening `Variant` to `Nullable(Variant)` preserves JSON semantics and path flattening.
    if src_type.remove_nullable() == DataType::Variant
        && dest_type.remove_nullable() == DataType::Variant
        && dest_type.is_nullable()
    {
        return Some(inner);
    }

    Some(ExprKey::Cast {
        is_try,
        dest_type: CanonicalType(dest_type.clone()),
        expr: Box::new(inner),
    })
}

fn build_function_call_key<I: ColumnIndex>(
    call: &databend_common_expression::expr::FunctionCall<I>,
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
    stored_keys: Option<&HashMap<ColumnId, ExprKey>>,
    resolve_col: &dyn Fn(&I) -> Option<ResolvedColumn>,
) -> Option<ExprKey> {
    let name = call.function.signature.name.as_str();

    match name {
        "get_by_keypath" | "get_by_keypath_string" if call.args.len() == 2 => {
            if call.args[0].data_type().remove_nullable() == DataType::Variant
                && let Some(Scalar::String(path_str)) =
                    eval_const_scalar(&call.args[1], func_ctx, registry)
                && let Ok(key_paths) = parse_key_paths(path_str.as_bytes())
                && !key_paths.paths.is_empty()
            {
                let base =
                    build_expr_key(&call.args[0], func_ctx, registry, stored_keys, resolve_col)?;
                let path_node = ExprKey::variant_path(base, key_paths.to_owned().paths);
                return Some(if name == "get_by_keypath_string" {
                    ExprKey::VariantToString(Box::new(path_node))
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
                let base =
                    build_expr_key(&call.args[0], func_ctx, registry, stored_keys, resolve_col)?;
                let path_node = ExprKey::variant_path(base, vec![OwnedKeyPath::Name(key)]);
                return Some(if name == "get_string" {
                    ExprKey::VariantToString(Box::new(path_node))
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
                let base =
                    build_expr_key(&call.args[0], func_ctx, registry, stored_keys, resolve_col)?;
                return Some(ExprKey::variant_path(base, segments));
            }
        }
        "to_string" | "try_to_string"
            if call.args.len() == 1
                && call.args[0].data_type().remove_nullable() == DataType::Variant =>
        {
            let inner =
                build_expr_key(&call.args[0], func_ctx, registry, stored_keys, resolve_col)?;
            return Some(ExprKey::VariantToString(Box::new(inner)));
        }
        _ => {}
    }

    let mut args = call
        .args
        .iter()
        .map(|arg| build_expr_key(arg, func_ctx, registry, stored_keys, resolve_col))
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

    Some(ExprKey::FunctionCall {
        name: name.to_string(),
        params,
        args,
        return_type: CanonicalType(call.return_type.clone()),
    })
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
