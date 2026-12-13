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

use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::IdentifierType;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TableAlias;
use databend_common_ast::ast::UnsetWorkloadGroupQuotasStmt;
use databend_common_ast::ast::quote::stored_ident_list_quote;
use databend_common_ast::ast::quote::stored_key_column_quote;
use databend_common_ast::ast::to_sql;
use databend_common_ast::ast::to_sql_alternate;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::parse_sql;
use databend_common_ast::parser::token::TokenKind;
use databend_common_ast::parser::tokenize_sql;
use derive_visitor::DriveMut;
use derive_visitor::VisitorMut;
use strum::IntoEnumIterator;

fn variable(name: &str, folds: bool) -> Identifier {
    Identifier {
        ident_type: IdentifierType::VariableValue { folds },
        ..Identifier::from_name(None, name)
    }
}

#[test]
fn test_sql_identifier_spelling() {
    for (name, folded, preserved) in [
        ("Pan", "Pan", "Pan"),
        ("Type", "`type`", "`Type`"),
        ("CURRENT_DATE", "`current_date`", "`CURRENT_DATE`"),
        ("a`B", "`a``b`", "`a``B`"),
        ("From列", "`from列`", "`From列`"),
        ("x, Pan", "`x, pan`", "`x, Pan`"),
    ] {
        let ident = variable(name, true);
        assert_eq!(to_sql(&ident).unwrap(), folded);
        assert_eq!(to_sql(&variable(name, false)).unwrap(), preserved);
        assert_eq!(ident.to_string(), name);
    }
    for (name, expected) in [
        (r"a\", r"`a\`"),
        (r"a\\b", r#""a\\b""#),
        (r#"x"y"#, r#""x""y""#),
    ] {
        let ident = Identifier::from_name_with_quoted(None, name, Some('"'));
        assert_eq!(to_sql(&ident).unwrap(), expected);
    }
    assert!(to_sql(&variable("", false)).is_err());
    for name in ["", "not列", "~", "@s", "$1", "a, b"] {
        assert!(to_sql(&Identifier::from_name(None, name)).is_err());
    }
    for ident_type in [IdentifierType::Hole, IdentifierType::Variable] {
        let stmt = UnsetWorkloadGroupQuotasStmt {
            name: Identifier::from_name(None, "wg"),
            quotas: vec![Identifier {
                ident_type,
                ..Identifier::from_name(None, "q")
            }],
        };
        assert!(to_sql(&stmt).is_err());
    }
}

#[test]
fn test_stored_names() {
    for name in ["from", "not列", "MyCol", "~"] {
        assert_eq!(stored_key_column_quote(name), Some('"'));
        assert_eq!(stored_ident_list_quote(name), Some('"'));
    }
    // Unlike an expression, a list of names can't interpret this as a function.
    assert_eq!(stored_key_column_quote("current_date"), Some('"'));
    assert_eq!(stored_ident_list_quote("current_date"), None);
    for name in ["type", "event_time", "列"] {
        assert_eq!(stored_key_column_quote(name), None);
        assert_eq!(stored_ident_list_quote(name), None);
    }
}

#[test]
fn test_distinct_sql_for_different_alias_lists() {
    let alias = |columns| TableAlias {
        name: Identifier::from_name(None, "v"),
        columns,
        keep_database_name: false,
    };
    let one = alias(vec![variable("x, y", true)]);
    let two = alias(vec![variable("x", true), variable("y", true)]);
    assert_eq!(one.to_string(), two.to_string());
    assert_eq!(to_sql(&one).unwrap(), "v(`x, y`)");
    assert_eq!(to_sql(&two).unwrap(), "v(x, y)");
}

#[derive(VisitorMut)]
#[visitor(Identifier(enter))]
struct Substitute<'a>(&'a str);

impl Substitute<'_> {
    fn enter_identifier(&mut self, ident: &mut Identifier) {
        if ident.name == "zzph" {
            *ident = variable(self.0, false);
        }
    }
}

#[test]
fn test_nested_identifiers() {
    let tokens = tokenize_sql("t.zzph + db.t.c").unwrap();
    let mut expr = parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
    expr.drive_mut(&mut Substitute("My Col"));
    assert_eq!(to_sql_alternate(&expr).unwrap(), "`My Col` + c");
    assert_eq!(to_sql(&expr).unwrap(), "t.`My Col` + db.t.c");
    assert_eq!(expr.to_string(), "t.My Col + db.t.c");

    // A keyword can be interpreted differently depending on its neighbours.
    let sql = "SELECT zzph + 1 AS zzph, v:zzph, count(*) OVER (ORDER BY zzph) FROM (SELECT * FROM zzph) AS zzph(zzph)";
    let parse = |sql: &str, dialect| -> Statement {
        parse_sql(&tokenize_sql(sql).unwrap(), dialect).unwrap().0
    };
    let template = parse(sql, Dialect::PostgreSQL);
    for kind in TokenKind::iter().filter(TokenKind::is_keyword) {
        let name = format!("{kind:?}");
        let mut stmt = template.clone();
        stmt.drive_mut(&mut Substitute(&name));
        let written = to_sql(&stmt).unwrap();
        // Some non-keyword kinds also pass is_keyword(); only compare keyword spellings.
        if tokenize_sql(&name).is_ok_and(|tokens| tokens[0].kind == kind) {
            let expected = template.to_string().replace("zzph", &format!("`{name}`"));
            assert_eq!(written, expected);
            for dialect in [Dialect::PostgreSQL, Dialect::MySQL] {
                assert_eq!(parse(&written, dialect).to_string(), expected);
            }
        }
    }
}
