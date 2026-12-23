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

//! Session-independence validation for transparent routing of expressions to persisted `STORED` columns,
//! including canonical PostgreSQL/Oracle-to-strftime format translation shared with datetime functions.

use std::sync::LazyLock;

use chrono::format::Fixed;
use chrono::format::Item;
use chrono::format::Numeric;
use chrono::format::StrftimeItems;

use crate::ColumnIndex;
use crate::Constant;
use crate::Expr;
use crate::FunctionCall;
use crate::FunctionContext;
use crate::FunctionKind;
use crate::FunctionRegistry;
use crate::Scalar;
use crate::cast_plan::resolve_cast_plan;
use crate::types::DataType;

static PG_STRFTIME_MAPPINGS: LazyLock<Vec<(&'static str, &'static str)>> = LazyLock::new(|| {
    let mut mappings = vec![
        // Case-insensitive PostgreSQL/Oracle format specifiers
        ("YYYY", "%Y"),
        ("YY", "%y"),
        ("MMMM", "%B"),
        ("MON", "%b"),
        ("MM", "%m"),
        ("DD", "%d"),
        ("DY", "%a"),
        ("HH24", "%H"),
        ("HH12", "%I"),
        ("AM", "%p"),
        ("PM", "%p"),
        ("MI", "%M"),
        ("SS", "%S"),
        ("FF", "%f"),
        ("UUUU", "%G"),
        ("TZHTZM", "%z"),
        ("TZH:TZM", "%z"),
        ("TZH", "%:::z"),
        // Case-sensitive strftime specifiers (prevent shorter case-insensitive patterns
        // such as `YY` or `MM` from matching inside `%Y` or `%m`)
        ("%Y", "%Y"),
        ("%y", "%y"),
        ("%B", "%B"),
        ("%b", "%b"),
        ("%m", "%m"),
        ("%d", "%d"),
        ("%a", "%a"),
        ("%H", "%H"),
        ("%I", "%I"),
        ("%p", "%p"),
        ("%M", "%M"),
        ("%S", "%S"),
        ("%f", "%f"),
        ("%G", "%G"),
        ("%z", "%z"),
        ("%:::z", "%:::z"),
    ];
    mappings.sort_by_key(|a| std::cmp::Reverse(a.0.len()));
    mappings
});

static PG_KEY_LENGTHS: LazyLock<Vec<usize>> =
    LazyLock::new(|| PG_STRFTIME_MAPPINGS.iter().map(|(k, _)| k.len()).collect());

fn starts_with_ignore_case(text: &str, prefix: &str) -> bool {
    text.len() >= prefix.len()
        && text
            .chars()
            .zip(prefix.chars())
            .all(|(c1, c2)| c1.to_lowercase().eq(c2.to_lowercase()))
}

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// Converts PostgreSQL / Oracle date-format specifiers to `chrono` strftime specifiers.
pub fn pg_format_to_strftime(pg_format_string: &str) -> String {
    let mut result = String::with_capacity(pg_format_string.len() + 16);
    let mut current_byte_idx = 0;
    let format_len = pg_format_string.len();

    while current_byte_idx < format_len {
        let remaining_slice = &pg_format_string[current_byte_idx..];
        let mut matched = false;
        let first_char = remaining_slice.chars().next().unwrap_or('\0');

        for ((key, value), &key_len) in PG_STRFTIME_MAPPINGS.iter().zip(PG_KEY_LENGTHS.iter()) {
            if !key.is_empty() && !first_char.eq_ignore_ascii_case(&key.chars().next().unwrap()) {
                continue;
            }

            let is_case_sensitive_key = key.starts_with('%');
            let is_current_match = if is_case_sensitive_key {
                remaining_slice.starts_with(key)
            } else {
                starts_with_ignore_case(remaining_slice, key)
            };

            if is_current_match {
                let mut is_valid_match = true;
                if !is_case_sensitive_key && key.eq_ignore_ascii_case("MON") {
                    let next_byte_idx = current_byte_idx + key_len;
                    if current_byte_idx > 0
                        && let Some(prev_char) =
                            pg_format_string[..current_byte_idx].chars().next_back()
                        && is_word_char(prev_char)
                    {
                        is_valid_match = false;
                    }
                    if is_valid_match
                        && next_byte_idx < format_len
                        && let Some(next_char) = pg_format_string[next_byte_idx..].chars().next()
                        && is_word_char(next_char)
                    {
                        is_valid_match = false;
                    }
                }

                if is_valid_match {
                    result.push_str(value);
                    current_byte_idx += key_len;
                    matched = true;
                    break;
                }
            }
        }

        if !matched {
            result.push(first_char);
            current_byte_idx += first_char.len_utf8();
        }
    }

    result
}

impl<Index: ColumnIndex> Expr<Index> {
    /// Whether this expression is deterministic and session-safe for transparent routing
    /// to a persisted `STORED` column in `func_ctx`.
    ///
    /// Compared with [`Self::is_context_independent`], this predicate:
    /// 1. Recurses into composite `CastStep`s (`VariantToArray`, `VariantToMap`, `Elements`, `Tuple`)
    ///    and `LambdaFunctionCall` bodies (`array_filter`, `array_transform`, ...);
    /// 2. Allows rounding-only numeric/decimal casts registered via
    ///    [`FunctionRegistry::register_rounding_dependent`] when `func_ctx.rounding_mode` matches
    ///    Databend's default `STORED` materialization mode;
    /// 3. Allows constant-format `to_date` / `try_to_date` and explicit-offset / Unix-epoch
    ///    `to_timestamp` / `try_to_timestamp` calls whose parsed values never consult `func_ctx.tz`;
    /// 4. Strictly rejects non-deterministic functions and session-sensitive conversions
    ///    (timezone, binary/geometry formats, `now()`, `today()`, `current_user()`, etc.).
    #[recursive::recursive]
    pub fn is_stored_eval_safe(
        &self,
        func_ctx: &FunctionContext,
        registry: &FunctionRegistry,
    ) -> bool {
        match self {
            Expr::ColumnRef(_) | Expr::Constant(_) => true,
            Expr::Cast(cast) => {
                resolve_cast_plan(cast.expr.data_type(), &cast.dest_type, registry)
                    .is_some_and(|plan| plan.is_stored_eval_safe(func_ctx, registry))
                    && cast.expr.is_stored_eval_safe(func_ctx, registry)
            }
            Expr::FunctionCall(call) => {
                (registry.is_stored_eval_safe_function(
                    &call.id,
                    &call.function.signature.name,
                    &call.function.signature.args_type,
                    func_ctx,
                ) || is_stored_eval_safe_datetime_format_call(call, func_ctx))
                    && call
                        .args
                        .iter()
                        .all(|arg| arg.is_stored_eval_safe(func_ctx, registry))
            }
            Expr::LambdaFunctionCall(call) => {
                // `Evaluator::run_array_reduce` casts each lambda iteration result back to the
                // array element type outside `lambda_expr`; validate that implicit cast plan too.
                let reduce_cast_safe = !call.name.eq_ignore_ascii_case("array_reduce")
                    || match call
                        .args
                        .last()
                        .map(|arg| arg.data_type().remove_nullable())
                    {
                        Some(DataType::Array(elem_ty))
                            if call.lambda_expr.data_type() != elem_ty.as_ref() =>
                        {
                            resolve_cast_plan(call.lambda_expr.data_type(), &elem_ty, registry)
                                .is_some_and(|plan| plan.is_stored_eval_safe(func_ctx, registry))
                        }
                        _ => true,
                    };
                reduce_cast_safe
                    && registry
                        .get_property(&call.name)
                        .is_none_or(|p| p.kind == FunctionKind::Scalar && !p.non_deterministic)
                    && call
                        .args
                        .iter()
                        .all(|arg| arg.is_stored_eval_safe(func_ctx, registry))
                    && call.lambda_expr.is_stored_eval_safe(func_ctx, registry)
            }
        }
    }
}

fn is_stored_eval_safe_datetime_format_call<I: ColumnIndex>(
    call: &FunctionCall<I>,
    func_ctx: &FunctionContext,
) -> bool {
    let name = call.function.signature.name.as_str();
    let is_ts = matches!(name, "to_timestamp" | "try_to_timestamp");
    let is_date = matches!(name, "to_date" | "try_to_date");
    if !is_ts && !is_date {
        return false;
    }
    let [val_arg, fmt_arg] = call.args.as_slice() else {
        return false;
    };
    let Some(raw_fmt) = extract_const_string_arg(fmt_arg) else {
        return false;
    };
    if val_arg.data_type().remove_nullable() != DataType::String || raw_fmt.is_empty() {
        return false;
    }

    let oracle_translated = pg_format_to_strftime(raw_fmt);
    let is_oracle_style = func_ctx.date_format_style.eq_ignore_ascii_case("oracle");
    if !is_oracle_style && oracle_translated != raw_fmt {
        return false;
    }
    let effective_fmt = if is_oracle_style {
        oracle_translated.as_str()
    } else {
        raw_fmt
    };

    if is_date {
        return StrftimeItems::new(effective_fmt).all(|item| !matches!(item, Item::Error));
    }

    func_ctx.parse_datetime_ignore_remainder && strftime_carries_explicit_instant(effective_fmt)
}

fn extract_const_string_arg<I: ColumnIndex>(expr: &Expr<I>) -> Option<&str> {
    match expr {
        Expr::Constant(Constant {
            scalar: Scalar::String(s),
            ..
        }) => Some(s.as_str()),
        Expr::Cast(cast)
            if !cast.is_try && cast.dest_type.remove_nullable() == DataType::String =>
        {
            extract_const_string_arg(&cast.expr)
        }
        _ => None,
    }
}

fn strftime_carries_explicit_instant(format: &str) -> bool {
    let mut has_unix_timestamp = false;
    let mut has_tz_offset = false;
    let mut has_civil_or_time = false;

    for item in StrftimeItems::new(format) {
        match item {
            Item::Error => return false,
            Item::Literal(_) | Item::OwnedLiteral(_) | Item::Space(_) | Item::OwnedSpace(_) => {}
            Item::Numeric(Numeric::Timestamp, _) => {
                has_unix_timestamp = true;
            }
            Item::Fixed(
                Fixed::TimezoneOffset
                | Fixed::TimezoneOffsetColon
                | Fixed::TimezoneOffsetDoubleColon
                | Fixed::TimezoneOffsetTripleColon
                | Fixed::TimezoneOffsetZ
                | Fixed::RFC2822
                | Fixed::RFC3339,
            ) => {
                has_tz_offset = true;
            }
            Item::Numeric(_, _) | Item::Fixed(_) => {
                has_civil_or_time = true;
            }
        }
    }

    (has_unix_timestamp && !has_civil_or_time && !has_tz_offset)
        || (!has_unix_timestamp && has_tz_offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pg_format_to_strftime_and_explicit_instant() {
        assert_eq!(
            pg_format_to_strftime("%Y-%m-%dT%H:%M:%S%.f%z"),
            "%Y-%m-%dT%H:%M:%S%.f%z"
        );
        assert_eq!(
            pg_format_to_strftime("YYYY-MM-DD\"T\"HH24:MI:SS.FFTZH:TZM"),
            "%Y-%m-%d\"T\"%H:%M:%S.%f%z"
        );
        assert!(strftime_carries_explicit_instant("%Y-%m-%dT%H:%M:%S%.f%z"));
        assert!(strftime_carries_explicit_instant("%Y-%m-%dT%H:%M:%S%:z"));
        assert!(strftime_carries_explicit_instant("%s"));
        assert!(!strftime_carries_explicit_instant(
            "%Y-%m-%dT%H:%M:%S%.f-04:00"
        ));
        assert!(!strftime_carries_explicit_instant("%Y-%m-%d %H:%M:%S"));
        assert!(!strftime_carries_explicit_instant("%s %Y"));
    }
}
