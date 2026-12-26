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

use crate::ast::Expr;
use crate::ast::FunctionCall;
use crate::ast::Identifier;
use crate::ast::Literal;
use crate::ast::Statement;
use crate::parser::expr::parse_float;
use crate::parser::expr::parse_uint;
use crate::parser::expr::try_negate_literal;
use crate::visitor::StatementReplacer;

fn json_to_expr(value: &serde_json::Value) -> Result<Expr, String> {
    Ok(match value {
        serde_json::Value::Null => Expr::Literal {
            span: None,
            value: Literal::Null,
        },
        serde_json::Value::Bool(b) => Expr::Literal {
            span: None,
            value: Literal::Boolean(*b),
        },
        serde_json::Value::Number(n) => {
            // Parse the original digits before any conversion to f64 can round them.
            let text = n.as_str();
            let unsigned = text.strip_prefix('-').unwrap_or(text);
            let mut value = if unsigned.contains(['.', 'e', 'E']) {
                parse_float(unsigned)
            } else {
                parse_uint(unsigned, 10)
            }
            .map_err(|err| format!("invalid numeric parameter: {err:?}"))?;
            if text.starts_with('-') {
                value = try_negate_literal(&value).ok_or("invalid negative numeric parameter")?;
            }
            Expr::Literal { span: None, value }
        }
        serde_json::Value::String(s) => Expr::Literal {
            span: None,
            value: Literal::String(s.clone()),
        },
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => Expr::FunctionCall {
            span: None,
            func: FunctionCall {
                name: Identifier::from_name(None, "parse_json"),
                args: vec![Expr::Literal {
                    span: None,
                    value: Literal::String(serde_json::to_string(value).unwrap_or_default()),
                }],
                ..Default::default()
            },
        },
    })
}

pub fn substitute_params(stmt: &mut Statement, params: &serde_json::Value) -> Result<(), String> {
    let mut positions = Vec::new();
    if params.is_array() {
        // AST traversal is not always in SQL order (e.g. CASE visits all WHEN
        // conditions before the THEN results). Use the original token positions.
        StatementReplacer::new(
            |expr| {
                if let Expr::Placeholder { span: Some(span) } = expr {
                    positions.push(span.start);
                }
            },
            |_| {},
        )
        .visit(stmt);
        positions.sort_unstable();
        positions.dedup();
    }

    let mut error = None;
    let replace_expr = |expr: &mut Expr| {
        if error.is_some() {
            return;
        }
        let value = match expr {
            Expr::Placeholder { span } => {
                let arr = match params.as_array() {
                    Some(arr) => arr,
                    None => {
                        error = Some(
                            "params must be a JSON array for positional placeholders (?)".into(),
                        );
                        return;
                    }
                };
                let Some(idx) = span.and_then(|span| positions.binary_search(&span.start).ok())
                else {
                    error = Some("positional placeholder has no source position".into());
                    return;
                };
                let Some(value) = arr.get(idx) else {
                    error = Some(format!(
                        "not enough parameters: placeholder index {} but only {} params provided",
                        idx + 1,
                        arr.len()
                    ));
                    return;
                };
                value
            }
            Expr::Hole { name, .. } => {
                let Some(obj) = params.as_object() else {
                    error =
                        Some("params must be a JSON object for named placeholders (:name)".into());
                    return;
                };
                let Some(value) = obj.get(name.as_str()) else {
                    error = Some(format!("missing named parameter: :{name}"));
                    return;
                };
                value
            }
            _ => return,
        };
        match json_to_expr(value) {
            Ok(replacement) => *expr = replacement,
            Err(err) => error = Some(err),
        }
    };

    StatementReplacer::new(replace_expr, |_| {}).visit(stmt);
    error.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::Query;
    use crate::ast::SelectTarget;
    use crate::ast::SetExpr;
    use crate::parser::parse_sql;
    use crate::parser::tokenize_sql;

    fn parse_stmt(sql: &str) -> Statement {
        let tokens = tokenize_sql(sql).unwrap();
        let (stmt, _) = parse_sql(&tokens, crate::parser::Dialect::PostgreSQL).unwrap();
        stmt
    }

    fn extract_select_exprs(stmt: &Statement) -> Vec<&Expr> {
        let Statement::Query(query) = stmt else {
            panic!("expected Statement::Query");
        };
        let Query { body, .. } = query.as_ref();
        let SetExpr::Select(select) = body else {
            panic!("expected SetExpr::Select");
        };
        select
            .select_list
            .iter()
            .map(|t| match t {
                SelectTarget::AliasedExpr { expr, .. } => expr.as_ref(),
                other => panic!("expected AliasedExpr, got: {other:?}"),
            })
            .collect()
    }

    fn assert_string_literal(expr: &Expr) -> &str {
        match expr {
            Expr::Literal {
                value: Literal::String(s),
                ..
            } => s.as_str(),
            other => panic!("expected Literal::String, got: {other:?}"),
        }
    }

    #[test]
    fn test_positional_placeholder() {
        let mut stmt = parse_stmt("SELECT ?, ?");
        let params = serde_json::json!([42, "hello"]);
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(result.contains("42"), "expected 42 in: {result}");
        assert!(result.contains("'hello'"), "expected 'hello' in: {result}");
    }

    #[test]
    fn test_positional_placeholders_follow_sql_order() {
        let mut stmt =
            parse_stmt("SELECT CASE WHEN ? = 1 THEN ? WHEN ? = 2 THEN ? ELSE 0 END, '?', ?");
        let params = serde_json::json!([1, 10, 2, 20, 30]);
        substitute_params(&mut stmt, &params).unwrap();
        assert_eq!(
            stmt.to_string(),
            "SELECT CASE WHEN 1 = 1 THEN 10 WHEN 2 = 2 THEN 20 ELSE 0 END, '?', 30"
        );
    }

    #[test]
    fn test_named_placeholder() {
        let mut stmt = parse_stmt("SELECT :age, :name");
        let params = serde_json::json!({"age": 30, "name": "Alice"});
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(result.contains("30"), "expected 30 in: {result}");
        assert!(result.contains("'Alice'"), "expected 'Alice' in: {result}");
    }

    #[test]
    fn test_null_and_bool_params() {
        let mut stmt = parse_stmt("SELECT ?, ?, ?");
        let params = serde_json::json!([null, true, false]);
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(result.contains("NULL"), "expected NULL in: {result}");
        assert!(result.contains("TRUE"), "expected TRUE in: {result}");
        assert!(result.contains("FALSE"), "expected FALSE in: {result}");
    }

    #[test]
    fn test_negative_number() {
        let mut stmt = parse_stmt("SELECT ?");
        let params = serde_json::json!([-42]);
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(
            result.contains("- 42") || result.contains("-42"),
            "expected negative 42 in: {result}"
        );
    }

    #[test]
    fn test_not_enough_params() {
        let mut stmt = parse_stmt("SELECT ?, ?");
        let params = serde_json::json!([42]);
        let result = substitute_params(&mut stmt, &params);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("not enough parameters"));
    }

    #[test]
    fn test_missing_named_param() {
        let mut stmt = parse_stmt("SELECT :name");
        let params = serde_json::json!({"age": 30});
        let result = substitute_params(&mut stmt, &params);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("missing named parameter"));
    }

    #[test]
    fn test_wrong_param_type_for_positional() {
        let mut stmt = parse_stmt("SELECT ?");
        let params = serde_json::json!({"name": "Alice"});
        let result = substitute_params(&mut stmt, &params);
        assert!(result.is_err());
    }

    #[test]
    fn test_no_placeholders() {
        let mut stmt = parse_stmt("SELECT 1, 'hello'");
        let params = serde_json::json!([]);
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(result.contains('1'), "expected 1 in: {result}");
        assert!(result.contains("'hello'"), "expected 'hello' in: {result}");
    }

    #[test]
    fn test_numeric_params_match_sql_literals() {
        fn literal(stmt: &Statement) -> &Literal {
            match extract_select_exprs(stmt)[0] {
                Expr::Literal { value, .. } => value,
                other => panic!("expected numeric literal, got: {other:?}"),
            }
        }

        // Deserialize the actual JSON digits, not a rounded Rust float.
        for number in [
            "1.50",
            "12345678901234567.89",
            "-12345678901234567.89",
            "-42",
            "18446744073709551615",
            "18446744073709551617",
            "-9223372036854775809",
            "1E+3",
            "-1e-76",
            "1e-77",
            "1e2147483647",
            "0e-2147483648",
            &"9".repeat(76),
            &"9".repeat(77),
        ] {
            let sql = parse_stmt(&format!("SELECT {number}"));
            for (placeholder, json) in [
                ("?", format!("[{number}]")),
                (":n", format!(r#"{{"n":{number}}}"#)),
            ] {
                let mut stmt = parse_stmt(&format!("SELECT {placeholder}"));
                let params = serde_json::from_str(&json).unwrap();
                substitute_params(&mut stmt, &params).unwrap();
                assert_eq!(literal(&stmt), literal(&sql), "{json}");
            }
        }
    }

    #[test]
    fn test_zero_param() {
        let mut stmt = parse_stmt("SELECT ?");
        let params = serde_json::json!([0]);
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(result.contains('0'), "expected 0 in: {result}");
    }

    #[test]
    fn test_large_uint_param() {
        let mut stmt = parse_stmt("SELECT ?");
        let params = serde_json::json!([u64::MAX]);
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(
            result.contains(&u64::MAX.to_string()),
            "expected u64::MAX in: {result}"
        );
    }

    #[test]
    fn test_empty_string_param() {
        let mut stmt = parse_stmt("SELECT ?");
        let params = serde_json::json!([""]);
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(
            result.contains("''"),
            "expected empty string '' in: {result}"
        );
    }

    #[test]
    fn test_json_array_param() {
        let mut stmt = parse_stmt("SELECT ?");
        let params = serde_json::json!([["a", "b", "c"]]);
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(
            result.contains("parse_json"),
            "expected parse_json wrapper in: {result}"
        );
        assert!(
            result.contains(r#"["a","b","c"]"#),
            "expected JSON array string in: {result}"
        );
    }

    #[test]
    fn test_json_object_param() {
        let mut stmt = parse_stmt("SELECT ?");
        let params = serde_json::json!([{"key": "value"}]);
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(
            result.contains("parse_json"),
            "expected parse_json wrapper in: {result}"
        );
        assert!(
            result.contains("key") && result.contains("value"),
            "expected JSON object string in: {result}"
        );
    }

    #[test]
    fn test_sql_injection_single_quote() {
        let mut stmt = parse_stmt("SELECT ?");
        let payload = "Robert'); DROP TABLE students;--";
        let params = serde_json::json!([payload]);
        substitute_params(&mut stmt, &params).unwrap();
        let exprs = extract_select_exprs(&stmt);
        assert_eq!(exprs.len(), 1);
        let val = assert_string_literal(exprs[0]);
        assert_eq!(val, payload);
    }

    #[test]
    fn test_sql_injection_double_dash_comment() {
        let mut stmt = parse_stmt("SELECT ?");
        let payload = "1 -- comment";
        let params = serde_json::json!([payload]);
        substitute_params(&mut stmt, &params).unwrap();
        let exprs = extract_select_exprs(&stmt);
        let val = assert_string_literal(exprs[0]);
        assert_eq!(val, payload);
    }

    #[test]
    fn test_sql_injection_semicolon() {
        let mut stmt = parse_stmt("SELECT ?");
        let payload = "1; DROP TABLE users";
        let params = serde_json::json!([payload]);
        substitute_params(&mut stmt, &params).unwrap();
        let exprs = extract_select_exprs(&stmt);
        let val = assert_string_literal(exprs[0]);
        assert_eq!(val, payload);
    }

    #[test]
    fn test_sql_injection_union_select() {
        let mut stmt = parse_stmt("SELECT ?");
        let payload = "' UNION SELECT * FROM passwords --";
        let params = serde_json::json!([payload]);
        substitute_params(&mut stmt, &params).unwrap();
        let exprs = extract_select_exprs(&stmt);
        let val = assert_string_literal(exprs[0]);
        assert_eq!(val, payload);
    }

    #[test]
    fn test_sql_injection_named_params() {
        let mut stmt = parse_stmt("SELECT :name");
        let payload = "'; DROP TABLE users; --";
        let params = serde_json::json!({"name": payload});
        substitute_params(&mut stmt, &params).unwrap();
        let exprs = extract_select_exprs(&stmt);
        let val = assert_string_literal(exprs[0]);
        assert_eq!(val, payload);
    }

    #[test]
    fn test_sql_injection_backslash_escape() {
        let mut stmt = parse_stmt("SELECT ?");
        let payload = "value\\' OR '1'='1";
        let params = serde_json::json!([payload]);
        substitute_params(&mut stmt, &params).unwrap();
        let exprs = extract_select_exprs(&stmt);
        let val = assert_string_literal(exprs[0]);
        assert_eq!(val, payload);
    }

    #[test]
    fn test_sql_injection_numeric_string_not_promoted() {
        let mut stmt = parse_stmt("SELECT ?");
        let params = serde_json::json!(["42"]);
        substitute_params(&mut stmt, &params).unwrap();
        let exprs = extract_select_exprs(&stmt);
        let val = assert_string_literal(exprs[0]);
        assert_eq!(val, "42");
    }

    #[test]
    fn test_sql_injection_null_byte() {
        let mut stmt = parse_stmt("SELECT ?");
        let payload = "hello\x00world";
        let params = serde_json::json!([payload]);
        substitute_params(&mut stmt, &params).unwrap();
        let exprs = extract_select_exprs(&stmt);
        let val = assert_string_literal(exprs[0]);
        assert_eq!(val, payload);
    }

    #[test]
    fn test_sql_injection_multiline() {
        let mut stmt = parse_stmt("SELECT ?");
        let payload = "x'\nDROP TABLE users;\n--";
        let params = serde_json::json!([payload]);
        substitute_params(&mut stmt, &params).unwrap();
        let exprs = extract_select_exprs(&stmt);
        let val = assert_string_literal(exprs[0]);
        assert_eq!(val, payload);
    }

    #[test]
    fn test_sql_injection_statement_is_still_select() {
        let mut stmt = parse_stmt("SELECT ?, ?");
        let params = serde_json::json!(["'; DROP TABLE users; --", "' OR '1'='1"]);
        substitute_params(&mut stmt, &params).unwrap();
        assert!(
            matches!(&stmt, Statement::Query(_)),
            "statement should still be a SELECT query, got: {stmt}"
        );
        let exprs = extract_select_exprs(&stmt);
        assert_eq!(exprs.len(), 2);
        assert_string_literal(exprs[0]);
        assert_string_literal(exprs[1]);
    }

    #[test]
    fn test_where_clause_positional() {
        let mut stmt = parse_stmt("SELECT * FROM t WHERE id = ? AND name = ?");
        let params = serde_json::json!([42, "Alice"]);
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(result.contains("42"), "expected 42 in: {result}");
        assert!(result.contains("'Alice'"), "expected 'Alice' in: {result}");
        assert!(
            !result.contains('?'),
            "no placeholders should remain in: {result}"
        );
    }

    #[test]
    fn test_where_clause_named() {
        let mut stmt = parse_stmt("SELECT * FROM t WHERE id = :id AND name = :name");
        let params = serde_json::json!({"id": 1, "name": "Bob"});
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(!result.contains(":id"), "no :id should remain in: {result}");
        assert!(
            !result.contains(":name"),
            "no :name should remain in: {result}"
        );
    }

    #[test]
    fn test_insert_values_positional() {
        let mut stmt = parse_stmt("INSERT INTO t (a, b, c) VALUES (?, ?, ?)");
        let params = serde_json::json!([1, "hello", true]);
        substitute_params(&mut stmt, &params).unwrap();
        let result = stmt.to_string();
        assert!(result.contains('1'), "expected 1 in: {result}");
        assert!(result.contains("'hello'"), "expected 'hello' in: {result}");
        assert!(result.contains("TRUE"), "expected TRUE in: {result}");
    }
}
