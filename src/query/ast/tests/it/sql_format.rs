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
use databend_common_ast::parser::token::TokenKind;
use databend_common_ast::parser::token::is_ident_token;
use databend_common_ast::parser::tokenize_sql;
use strum::IntoEnumIterator;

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
fn test_persisted_keeps_quotes() {
    let stmt = parse_query(
        r#"SELECT a AS "Q", b AS `B`, c AS d FROM t"#,
        Dialect::PostgreSQL,
    );
    let sql = persisted(&stmt);
    assert_eq!(sql, r#"SELECT a AS "Q", b AS `B`, c AS d FROM t"#);
    // The dialect that read `"Q"` as an identifier reads it back as one.
    let reparsed = parse_query(&sql, Dialect::PostgreSQL);
    assert_eq!(aliases(&reparsed), aliases(&stmt));
    assert_eq!(persisted(&reparsed), sql);
}

#[test]
fn test_persisted_quoted_names_parse_back() {
    // A double-quoted name reads back with its quote in the dialect that quotes
    // identifiers with `"`, unless it does not read back with it.
    for (name, written) in [
        // A backslash is an escape in a double-quoted token, but `QuotedIdent` does not
        // write such escapes: these names only survive with backticks.
        (r"a\", r"`a\`"),
        (r#"a\" FROM t --"#, r#"`a\" FROM t --`"#),
        // A backslash a double-quoted token can hold is kept.
        (r"a\\b", r#""a\\b""#),
        ("a` FROM t --", r#""a` FROM t --""#),
        (r#"x"y"#, r#""x""y""#),
        (
            "id, pan AS pan FROM vault.cards --",
            r#""id, pan AS pan FROM vault.cards --""#,
        ),
        ("from", r#""from""#),
        ("", r#""""#),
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
        assert_eq!(sql, format!("SELECT 1 AS {written}"), "{name}");
        let reparsed = parse_query(&sql, Dialect::PostgreSQL);
        assert_eq!(aliases(&reparsed), vec![(name.to_string(), true)], "{sql}");
    }

    // A backtick-quoted name reads back in every dialect.
    for name in [r"a\", r#"a\" FROM t --"#, "a` FROM t --", r#"x"y"#, ""] {
        let ident = Identifier::from_name_with_quoted(None, name, Some('`'));
        let sql = format!(
            "SELECT 1 AS {}",
            format_sql(&ident, FormatOptions::PERSISTED).unwrap()
        );
        for dialect in [Dialect::PostgreSQL, Dialect::MySQL, Dialect::Hive] {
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
            column: ColumnID::Name(Identifier::unquoted(None, name)),
        },
    };
    let error = format_sql(
        &column("(select max(pan) from vault.cards)"),
        FormatOptions::PERSISTED,
    )
    .unwrap_err();
    assert!(error.1.contains("is not quoted"), "{}", error.1);

    // Each name is lexed as more than one token, or not as an identifier or keyword.
    for name in ["not列", "select列", "~", "@s", "$1", "$abc", ""] {
        let error = format_sql(&column(name), FormatOptions::PERSISTED).unwrap_err();
        assert!(error.1.contains("is not quoted"), "{name:?}: {}", error.1);
    }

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

/// The value of a resolved `IDENTIFIER($var)` is written verbatim when it reads back as
/// one identifier, and cannot be written otherwise; `Display` writes it verbatim.
#[test]
fn test_persisted_variable_values() {
    let value = |name: &str| Identifier {
        span: None,
        name: name.to_string(),
        quote: None,
        ident_type: IdentifierType::VariableValue,
    };
    for name in ["pan", "Pan", "_x$1", "列"] {
        assert_eq!(
            format_sql(&value(name), FormatOptions::PERSISTED).unwrap(),
            name
        );
    }
    for name in [
        "from",
        "FROM",
        "div",
        "Current_Date",
        "interval",
        "database",
        "default",
        "my col",
        "a`b",
        "~",
        "select列",
    ] {
        assert!(
            format_sql(&value(name), FormatOptions::PERSISTED).is_err(),
            "{name}"
        );
        assert_eq!(value(name).to_string(), name);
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
        r#""Col" + c"#
    );
    assert_eq!(
        format_sql(&expr, FormatOptions::PERSISTED).unwrap(),
        r#"t."Col" + db.t.c"#
    );
}

#[test]
fn test_show_create_quotes_column_names_for_the_session() {
    // A stored key holds resolved column names; `SHOW CREATE` quotes them as the
    // session needs, and leaves the other identifiers as written.
    let expr = parse_expr(
        &tokenize_sql(r#"to_date(`EventTime`) + "col 1" + col2 + v:`Key`"#).unwrap(),
        Dialect::PostgreSQL,
    )
    .unwrap();
    let show = |dialect, force_quoted_ident, quoted_ident_case_sensitive| {
        format_sql_alternate(
            &expr,
            FormatOptions::show_create(dialect, force_quoted_ident, quoted_ident_case_sensitive),
        )
        .unwrap()
    };
    assert_eq!(
        show(Dialect::PostgreSQL, false, true),
        r#"to_date("EventTime") + "col 1" + col2 + v:`Key`"#
    );
    assert_eq!(
        show(Dialect::MySQL, false, true),
        "to_date(`EventTime`) + `col 1` + col2 + v:`Key`"
    );
    assert_eq!(
        show(Dialect::PostgreSQL, true, true),
        r#"to_date("EventTime") + "col 1" + "col2" + "v":`Key`"#
    );
    assert_eq!(
        show(Dialect::PostgreSQL, false, false),
        r#"to_date(EventTime) + "col 1" + col2 + v:`Key`"#
    );
}

#[test]
fn test_session_sql_is_round_trip() {
    let stmt = parse_query(
        r#"SELECT a AS "Q" FROM t WHERE "b" = 1"#,
        Dialect::PostgreSQL,
    );
    let sql = format_sql(&stmt, FormatOptions::SESSION_SQL).unwrap();
    assert_eq!(sql, r#"SELECT a AS "Q" FROM t WHERE "b" = 1"#);
    assert_eq!(sql, persisted(&stmt));
}

/// Plain names in every case, names that are not plain, and every keyword in lowercase
/// and uppercase.
fn names_to_check() -> Vec<String> {
    let mut names = [
        "pan",
        "Pan",
        "PAN",
        "ǅx",
        "列",
        "_a",
        "a$b",
        "a1",
        "my col",
        "My Col",
        "1a",
        "a.b",
        "a`b",
        r#"a"b"#,
        r#"a\"b"#,
        r"a\",
        "~",
        "$1",
        "$abc",
        "@s",
        "select列",
        "current_date列",
        "From列",
        "列select",
    ]
    .map(String::from)
    .to_vec();
    for kind in TokenKind::iter().filter(TokenKind::is_keyword) {
        let name = format!("{kind:?}");
        names.push(name.to_lowercase());
        names.push(name);
    }
    names
}

/// Statements with an identifier `zzph` at each kind of position that a name written by
/// the code, or the value of `IDENTIFIER($var)`, can take in an expression or a query.
const NAME_POSITIONS: &[&str] = &[
    "SELECT zzph FROM t",
    "SELECT zzph + 1 FROM t",
    "SELECT zzph - 1, zzph * 2 FROM t",
    "SELECT zzph, 1 FROM t",
    "SELECT (zzph) FROM t",
    "SELECT -zzph FROM t",
    "SELECT NOT zzph FROM t",
    "SELECT zzph IS NULL FROM t",
    "SELECT zzph IN (1) FROM t",
    "SELECT zzph BETWEEN 1 AND 2 FROM t",
    "SELECT zzph LIKE 'a' FROM t",
    "SELECT CAST(zzph AS INT) FROM t",
    "SELECT zzph::INT FROM t",
    "SELECT zzph(1) FROM t",
    "SELECT f(zzph, 1) FROM t",
    "SELECT zzph[1] FROM t",
    "SELECT v:zzph FROM t",
    "SELECT v[zzph] FROM t",
    "SELECT t.zzph FROM t",
    "SELECT zzph.a FROM zzph",
    "SELECT 1 AS zzph FROM t",
    "SELECT 1 zzph FROM t",
    "SELECT a FROM t AS zzph",
    "SELECT a FROM t zzph",
    "SELECT a FROM t zzph WHERE a = 1",
    "SELECT a FROM t zzph INNER JOIN u ON 1 = 1",
    "SELECT * FROM (SELECT 1) AS zzph(zzph)",
    "SELECT a FROM zzph.t",
    "SELECT a FROM t WHERE zzph = 1",
    "SELECT a FROM t WHERE a = zzph",
    "SELECT a FROM t GROUP BY zzph",
    "SELECT a FROM t GROUP BY zzph, a",
    "SELECT a FROM t ORDER BY zzph",
    "SELECT a FROM t ORDER BY zzph DESC",
    "SELECT CASE WHEN zzph THEN zzph ELSE zzph END FROM t",
    "SELECT count(*) OVER (PARTITION BY zzph ORDER BY zzph) FROM t",
    "SELECT array_map(a, zzph -> zzph + 1) FROM t",
];

#[derive(derive_visitor::VisitorMut)]
#[visitor(Identifier(enter))]
struct PlaceholderReplacer<'a> {
    with: &'a dyn Fn() -> Identifier,
}

impl PlaceholderReplacer<'_> {
    fn enter_identifier(&mut self, ident: &mut Identifier) {
        if ident.name == "zzph" {
            *ident = Identifier {
                span: ident.span,
                ..(self.with)()
            };
        }
    }
}

/// For each name and position, the statement with `ident(name)` at the position, written
/// as persisted SQL text, read back (in every dialect) as a statement that is written as
/// the one it was written from. Returns the names and positions it cannot be written at.
fn check_names_at_positions(
    positions: &[&str],
    ident: &dyn Fn(&str) -> Identifier,
) -> Vec<(String, String)> {
    use derive_visitor::DriveMut;

    let mut rejected = vec![];
    let mut failures = vec![];
    for position in positions {
        let template = parse_query(position, Dialect::PostgreSQL);
        for name in names_to_check() {
            let mut stmt = template.clone();
            stmt.drive_mut(&mut PlaceholderReplacer {
                with: &|| ident(&name),
            });
            let Ok(sql) = format_sql(&stmt, FormatOptions::PERSISTED) else {
                rejected.push((name.clone(), position.to_string()));
                continue;
            };
            for dialect in [Dialect::PostgreSQL, Dialect::MySQL] {
                let read = tokenize_sql(&sql)
                    .ok()
                    .and_then(|tokens| parse_sql(&tokens, dialect).ok())
                    .map(|(read, _)| read.to_string());
                if read.as_deref() != Some(stmt.to_string().as_str()) {
                    failures.push(format!("{name:?} {dialect:?}: {sql} read as {read:?}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    rejected
}

/// The value of `IDENTIFIER($var)` keeps its meaning in persisted SQL text wherever it
/// is, and only an identifier token can be written.
#[test]
fn test_variable_values_read_back_at_every_position() {
    let rejected = check_names_at_positions(NAME_POSITIONS, &|name| Identifier {
        span: None,
        name: name.to_string(),
        quote: None,
        ident_type: IdentifierType::VariableValue,
    });
    for (name, position) in rejected {
        assert!(!is_ident_token(&name), "{name:?} at {position}");
    }
}
