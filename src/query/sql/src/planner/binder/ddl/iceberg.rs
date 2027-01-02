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

//! Iceberg-specific DDL binding helpers (v2 partition transform normalization).

use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::Expr as AstExpr;
use databend_common_ast::ast::IntervalKind;
use databend_common_ast::ast::Literal;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use crate::planner::semantic::NameResolutionContext;
use crate::planner::semantic::normalize_identifier;

fn normalize_iceberg_column_ref(
    expr: &AstExpr,
    name_resolution_ctx: &NameResolutionContext,
) -> Result<String> {
    if let AstExpr::ColumnRef { column, .. } = expr
        && column.database.is_none()
        && column.table.is_none()
        && let ColumnID::Name(ident) = &column.column
    {
        return Ok(normalize_identifier(ident, name_resolution_ctx).name);
    }
    Err(ErrorCode::BadArguments(format!(
        "Expected unqualified column name in Iceberg PARTITION BY expression, got `{expr}`"
    )))
}

fn normalize_iceberg_interval_transform(
    unit: &IntervalKind,
    col_expr: &AstExpr,
    full_expr: &AstExpr,
    name_resolution_ctx: &NameResolutionContext,
) -> Result<String> {
    let col = normalize_iceberg_column_ref(col_expr, name_resolution_ctx)?;
    let fn_name = match unit {
        IntervalKind::Year => "year",
        IntervalKind::Month => "month",
        IntervalKind::Day => "day",
        IntervalKind::Hour => "hour",
        _ => {
            return Err(ErrorCode::BadArguments(format!(
                "Unsupported Iceberg temporal partition unit `{unit}` in `{full_expr}`: expected YEAR, MONTH, DAY, or HOUR"
            )));
        }
    };
    Ok(format!("{fn_name}({col})"))
}

/// Normalizes an Iceberg `PARTITION BY` AST expression into its canonical v2 transform spec
/// (`col`, `identity(col)`, `year(col)`, `month(col)`, `day(col)`, `hour(col)`, `bucket(N, col)`,
/// or `truncate(W, col)`).
pub(super) fn normalize_iceberg_partition_expr(
    expr: &AstExpr,
    name_resolution_ctx: &NameResolutionContext,
) -> Result<String> {
    match expr {
        AstExpr::ColumnRef { .. } => normalize_iceberg_column_ref(expr, name_resolution_ctx),
        AstExpr::DateTrunc { unit, date, .. } => {
            normalize_iceberg_interval_transform(unit, date, expr, name_resolution_ctx)
        }
        AstExpr::Extract {
            kind, expr: inner, ..
        }
        | AstExpr::DatePart {
            kind, expr: inner, ..
        } => normalize_iceberg_interval_transform(kind, inner, expr, name_resolution_ctx),
        AstExpr::FunctionCall { func, .. }
            if !func.distinct
                && func.params.is_empty()
                && func.order_by.is_empty()
                && func.filter.is_none()
                && func.window.is_none()
                && func.lambda.is_none() =>
        {
            let fn_name = func.name.name.to_ascii_lowercase();
            match (fn_name.as_str(), func.args.as_slice()) {
                ("identity", [col_expr]) => {
                    let col = normalize_iceberg_column_ref(col_expr, name_resolution_ctx)?;
                    Ok(format!("identity({col})"))
                }
                ("year" | "years" | "to_year", [col_expr]) => {
                    let col = normalize_iceberg_column_ref(col_expr, name_resolution_ctx)?;
                    Ok(format!("year({col})"))
                }
                ("month" | "months", [col_expr]) => {
                    let col = normalize_iceberg_column_ref(col_expr, name_resolution_ctx)?;
                    Ok(format!("month({col})"))
                }
                ("day" | "days" | "to_date", [col_expr]) => {
                    let col = normalize_iceberg_column_ref(col_expr, name_resolution_ctx)?;
                    Ok(format!("day({col})"))
                }
                ("hour" | "hours", [col_expr]) => {
                    let col = normalize_iceberg_column_ref(col_expr, name_resolution_ctx)?;
                    Ok(format!("hour({col})"))
                }
                (
                    "date_trunc",
                    [
                        AstExpr::Literal {
                            value: Literal::String(unit),
                            ..
                        },
                        col_expr,
                    ],
                ) => {
                    let col = normalize_iceberg_column_ref(col_expr, name_resolution_ctx)?;
                    let kind = match unit.trim().to_ascii_lowercase().as_str() {
                        "year" | "years" => "year",
                        "month" | "months" => "month",
                        "day" | "days" => "day",
                        "hour" | "hours" => "hour",
                        _ => {
                            return Err(ErrorCode::BadArguments(format!(
                                "Unsupported Iceberg date_trunc unit `{unit}` in `{expr}`"
                            )));
                        }
                    };
                    Ok(format!("{kind}({col})"))
                }
                (
                    "bucket",
                    [
                        AstExpr::Literal {
                            value: Literal::UInt64(n),
                            ..
                        },
                        col_expr,
                    ],
                ) => {
                    let n = u32::try_from(*n).ok().filter(|&v| v >= 1).ok_or_else(|| {
                        ErrorCode::BadArguments(format!(
                            "Iceberg bucket count in `{expr}` must be a positive 32-bit integer"
                        ))
                    })?;
                    let col = normalize_iceberg_column_ref(col_expr, name_resolution_ctx)?;
                    Ok(format!("bucket({n}, {col})"))
                }
                (
                    "truncate",
                    [
                        AstExpr::Literal {
                            value: Literal::UInt64(w),
                            ..
                        },
                        col_expr,
                    ],
                ) => {
                    let w = u32::try_from(*w).ok().filter(|&v| v >= 1).ok_or_else(|| {
                        ErrorCode::BadArguments(format!(
                            "Iceberg truncate width in `{expr}` must be a positive 32-bit integer"
                        ))
                    })?;
                    let col = normalize_iceberg_column_ref(col_expr, name_resolution_ctx)?;
                    Ok(format!("truncate({w}, {col})"))
                }
                _ => Err(ErrorCode::BadArguments(format!(
                    "Unsupported Iceberg PARTITION BY expression `{expr}`: expected column, year(col), month(col), day(col), hour(col), bucket(N, col), or truncate(W, col)"
                ))),
            }
        }
        _ => Err(ErrorCode::BadArguments(format!(
            "Unsupported Iceberg PARTITION BY expression `{expr}`: expected column, year(col), month(col), day(col), hour(col), bucket(N, col), or truncate(W, col)"
        ))),
    }
}
