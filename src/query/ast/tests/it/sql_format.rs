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

use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FormatOptions;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::IdentifierType;
use databend_common_ast::ast::SelectTarget;
use databend_common_ast::ast::SetExpr;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::format_sql;
use databend_common_ast::ast::format_sql_alternate;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::parse_sql;
use databend_common_ast::parser::tokenize_sql;

fn parse_query(sql: &str, dialect: Dialect) -> Statement {
    parse_sql(&tokenize_sql(sql).unwrap(), dialect).unwrap().0
}

fn persisted(stmt: &Statement) -> String {
    format_sql(stmt, FormatOptions::PERSISTED).unwrap()
}

/// The names of the select list aliases of a `SELECT`.
fn aliases(stmt: &Statement) -> Vec<(String, bool)> {
    let Statement::Query(query) = stmt else {
        panic!("not a query: {stmt}")
    };
    let SetExpr::Select(select) = &query.body else {
        panic!("not a select: {stmt}")
    };
    select
        .select_list
        .iter()
        .map(|target| match target {
            SelectTarget::AliasedExpr {
                alias: Some(alias), ..
            } => (alias.name.clone(), alias.is_quoted()),
            _ => panic!("no alias in {stmt}"),
        })
        .collect()
}

#[test]
fn test_display_is_as_written() {
    let stmt = parse_query(
        r#"SELECT a AS "Q", b AS `B`, c AS d FROM t"#,
        Dialect::PostgreSQL,
    );
    assert_eq!(
        stmt.to_string(),
        format_sql(&stmt, FormatOptions::DISPLAY).unwrap()
    );
    assert_eq!(
        stmt.to_string(),
        r#"SELECT a AS "Q", b AS `B`, c AS d FROM t"#
    );
}

#[test]
fn test_persisted_quotes_with_backticks() {
    let stmt = parse_query(
        r#"SELECT a AS "Q", b AS `B`, c AS d FROM t"#,
        Dialect::PostgreSQL,
    );
    let sql = persisted(&stmt);
    assert_eq!(sql, "SELECT a AS `Q`, b AS `B`, c AS d FROM t");
    // `"Q"` is a string in MySQL; the persisted text is read the same in every dialect.
    for dialect in [Dialect::PostgreSQL, Dialect::MySQL, Dialect::Hive] {
        let reparsed = parse_query(&sql, dialect);
        assert_eq!(aliases(&reparsed), aliases(&stmt), "{dialect:?}");
        assert_eq!(persisted(&reparsed), sql, "{dialect:?}");
    }
}

#[test]
fn test_persisted_quoted_names_parse_back() {
    // A backslash is an escape in a double-quoted token, but `QuotedIdent` does not
    // write such escapes: these names only survive with backticks.
    for name in [
        r"a\",
        r#"a\" FROM t --"#,
        "a` FROM t --",
        r#"x"y"#,
        "id, pan AS pan FROM vault.cards --",
        "from",
        "",
    ] {
        let mut stmt = parse_query("SELECT 1 AS x", Dialect::PostgreSQL);
        let Statement::Query(query) = &mut stmt else {
            unreachable!()
        };
        let SetExpr::Select(select) = &mut query.body else {
            unreachable!()
        };
        let SelectTarget::AliasedExpr { alias, .. } = &mut select.select_list[0] else {
            unreachable!()
        };
        *alias = Some(Identifier::from_name_with_quoted(None, name, Some('"')));

        let sql = persisted(&stmt);
        for dialect in [Dialect::PostgreSQL, Dialect::MySQL] {
            let reparsed = parse_query(&sql, dialect);
            assert_eq!(aliases(&reparsed), vec![(name.to_string(), true)], "{sql}");
        }
    }
}

#[test]
fn test_persisted_rejects_unquoted_names_that_are_not_plain() {
    let column = |name: &str| Expr::ColumnRef {
        span: None,
        column: ColumnRef {
            database: None,
            table: None,
            column: ColumnID::Name(Identifier::from_name(None, name)),
        },
    };
    let error = format_sql(
        &column("(select max(pan) from vault.cards)"),
        FormatOptions::PERSISTED,
    )
    .unwrap_err();
    assert!(error.1.contains("is not quoted"), "{}", error.1);

    // Display writes what the AST holds.
    assert_eq!(
        column("(select max(pan) from vault.cards)").to_string(),
        "(select max(pan) from vault.cards)"
    );

    // A plain name is written unquoted, a reserved keyword too: where the parser put
    // it, it reads back.
    for name in ["pan", "Pan", "row", "_x$1", "列"] {
        assert_eq!(
            format_sql(&column(name), FormatOptions::PERSISTED).unwrap(),
            name
        );
    }
}

#[test]
fn test_persisted_rejects_unresolved_identifiers() {
    for ident_type in [IdentifierType::Variable, IdentifierType::Hole] {
        let expr = Expr::ColumnRef {
            span: None,
            column: ColumnRef {
                database: None,
                table: None,
                column: ColumnID::Name(Identifier {
                    span: None,
                    name: "alias".to_string(),
                    quote: None,
                    ident_type,
                }),
            },
        };
        let error = format_sql(&expr, FormatOptions::PERSISTED).unwrap_err();
        assert!(error.1.contains("unresolved identifier"), "{}", error.1);
        assert!(expr.to_string().starts_with("IDENTIFIER("));
    }
}

#[test]
fn test_persisted_alternate() {
    let expr = parse_expr(
        &tokenize_sql(r#"t."Col" + db.t.c"#).unwrap(),
        Dialect::PostgreSQL,
    )
    .unwrap();
    assert_eq!(format!("{expr:#}"), r#""Col" + c"#);
    assert_eq!(
        format_sql_alternate(&expr, FormatOptions::PERSISTED).unwrap(),
        "`Col` + c"
    );
    assert_eq!(
        format_sql(&expr, FormatOptions::PERSISTED).unwrap(),
        "t.`Col` + db.t.c"
    );
}
