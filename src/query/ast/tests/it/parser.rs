// Copyright 2022 Datafuse Labs.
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

use std::fmt::Debug;
use std::fmt::Display;
use std::io::Write;

use databend_common_ast::ast::AlterTaskOptions;
use databend_common_ast::ast::Connection;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::LambdaArgument;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TaskSql;
use databend_common_ast::ast::quote::QuotedIdent;
use databend_common_ast::ast::quote::ident_needs_quote;
use databend_common_ast::parser::expr::*;
use databend_common_ast::parser::query::*;
use databend_common_ast::parser::script::script_block;
use databend_common_ast::parser::script::script_stmt;
use databend_common_ast::parser::statement::insert_stmt;
use databend_common_ast::parser::statement::statement_body;
use databend_common_ast::parser::token::*;
use databend_common_ast::parser::*;
use goldenfile::Mint;
use nom::Parser;
use nom_rule::rule;

#[test]
fn test_deep_expression_parsing() {
    // Do not let a larger test-thread stack hide missing recursion guards.
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            for sql in [
                format!("{}1{}", "(".repeat(100), ")".repeat(100)),
                format!("{}1{}", "abs(".repeat(100), ")".repeat(100)),
                format!("{}1{}", "{'a':".repeat(100), "}".repeat(100)),
                format!("{}true", "NOT ".repeat(300)),
                format!("{}1", "1 ^ ".repeat(300)),
            ] {
                let tokens = tokenize_sql(&sql).unwrap();
                // The exact accepted depth depends on build mode and stack size.
                if let Err(err) = parse_expr(&tokens, Dialect::PostgreSQL) {
                    assert!(
                        err.1
                            .contains("expression nesting exceeds the available stack space")
                    );
                }
            }
            for (prefix, value) in [("NOT ", "true"), ("1 ^ ", "1")] {
                let sql = format!("{}{value}", prefix.repeat(10_000));
                let tokens = tokenize_sql(&sql).unwrap();
                let err = parse_expr(&tokens, Dialect::PostgreSQL).unwrap_err();
                assert!(
                    err.1
                        .contains("expression nesting exceeds the available stack space")
                );
                // The stack error must survive parenthesis/subquery backtracking.
                let sql = format!("SELECT ((({sql})))");
                let tokens = tokenize_sql(&sql).unwrap();
                let err = parse_sql(&tokens, Dialect::PostgreSQL).unwrap_err();
                assert!(
                    err.1
                        .contains("expression nesting exceeds the available stack space")
                );
            }
            let tokens = tokenize_sql("1 + 2").unwrap();
            assert!(parse_expr(&tokens, Dialect::PostgreSQL).is_ok());
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn test_structural_expression_depth_limit() {
    // A large stack isolates the structural budget from Pratt's stack-space check.
    std::thread::Builder::new()
        .stack_size(64 * 1024 * 1024)
        .spawn(|| {
            for (prefix, suffix) in [
                ("(", ")"),
                ("abs(", ")"),
                ("{'a':", "}"),
                ("[", "]"),
                ("(SELECT ", ")"),
            ] {
                for depth in [8, 256, 1_024] {
                    let sql = format!("{}1{}", prefix.repeat(depth), suffix.repeat(depth));
                    let tokens = tokenize_sql(&sql).unwrap();
                    if depth == 8 {
                        parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
                        continue;
                    }
                    let input = Input {
                        tokens: &tokens,
                        dialect: Dialect::PostgreSQL,
                        mode: ParseMode::Default,
                        expr_depth: 0,
                    };
                    let err = expr(input).unwrap_err();
                    assert!(matches!(err, nom::Err::Failure(error) if error.errors.contains(
                        &ErrorKind::other("expression nesting exceeds the maximum parsing depth")
                    )));
                }
            }

            // The root expression also consumes one of the 256 levels.
            let sql = format!("{}1{}", "(".repeat(255), ")".repeat(255));
            let tokens = tokenize_sql(&sql).unwrap();
            parse_expr(&tokens, Dialect::PostgreSQL).unwrap();

            // The fatal depth error must survive SELECT/parenthesis backtracking.
            let sql = format!("SELECT {}1{}", "(".repeat(1_024), ")".repeat(1_024));
            let tokens = tokenize_sql(&sql).unwrap();
            let err = parse_sql(&tokens, Dialect::PostgreSQL).unwrap_err();
            assert!(err.1.contains("expression nesting exceeds the maximum parsing depth"));

            // Siblings, including precedence-limited BETWEEN operands, share the parent budget.
            let args = vec!["abs(1) BETWEEN 0 AND 2"; 1_000].join(", ");
            let sql = format!("concat({args})");
            let tokens = tokenize_sql(&sql).unwrap();
            parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
            let sql = format!("SELECT {args}");
            let tokens = tokenize_sql(&sql).unwrap();
            parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
            let tokens = tokenize_sql("1 + 2").unwrap();
            parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn test_external_access_sql() {
    for sql in [
        "CREATE NETWORK RULE video_rule TYPE = HOST_PORT MODE = EGRESS VALUE_LIST = ('video.example.com:443', 'other.example.com')",
        "CREATE NETWORK RULE IF NOT EXISTS video_rule TYPE = HOST_PORT MODE = EGRESS VALUE_LIST = ('video.example.com:443')",
        "ALTER NETWORK RULE video_rule SET VALUE_LIST = ('other.example.com:8443')",
        "DROP NETWORK RULE IF EXISTS video_rule",
        "CREATE EXTERNAL ACCESS INTEGRATION video_access ALLOWED_NETWORK_RULES = (video_rule, other_rule) ENABLED = TRUE",
        "CREATE EXTERNAL ACCESS INTEGRATION IF NOT EXISTS video_access ALLOWED_NETWORK_RULES = (video_rule) ENABLED = FALSE",
        "ALTER EXTERNAL ACCESS INTEGRATION video_access SET ENABLED = FALSE",
        "ALTER EXTERNAL ACCESS INTEGRATION video_access SET ALLOWED_NETWORK_RULES = (other_rule) ENABLED = TRUE",
        "DROP EXTERNAL ACCESS INTEGRATION IF EXISTS video_access",
        "CREATE OR REPLACE NETWORK RULE video_rule TYPE = HOST_PORT VALUE_LIST = ('video.example.com:443') MODE = EGRESS",
        "CREATE NETWORK RULE video_rule MODE = EGRESS TYPE = HOST_PORT VALUE_LIST = ('video.example.com:443')",
        "CREATE NETWORK RULE video_rule VALUE_LIST = ('video.example.com:443') MODE = EGRESS TYPE = HOST_PORT",
        "CREATE OR REPLACE EXTERNAL ACCESS INTEGRATION video_access ALLOWED_NETWORK_RULES = (video_rule) ENABLED = TRUE",
        "CREATE EXTERNAL ACCESS INTEGRATION video_access ENABLED = FALSE ALLOWED_NETWORK_RULES = (video_rule)",
        "ALTER NETWORK RULE IF EXISTS video_rule SET VALUE_LIST = ('other.example.com')",
        "ALTER EXTERNAL ACCESS INTEGRATION IF EXISTS video_access SET ENABLED = TRUE ALLOWED_NETWORK_RULES = (video_rule)",
        "DROP INTEGRATION video_access",
        "DROP INTEGRATION IF EXISTS video_access",
        "GRANT USAGE ON INTEGRATION video_access TO ROLE developer",
        "REVOKE USAGE ON INTEGRATION video_access FROM ROLE developer",
        "GRANT ALL PRIVILEGES ON INTEGRATION video_access TO ROLE developer",
        "GRANT USAGE ON INTEGRATION \"QuotedAccess\" TO ROLE developer",
        "CREATE NETWORK RULE \"QuotedRule\" TYPE = HOST_PORT MODE = EGRESS VALUE_LIST = ('video.example.com')",
        "CREATE EXTERNAL ACCESS INTEGRATION \"QuotedAccess\" ALLOWED_NETWORK_RULES = (\"QuotedRule\") ENABLED = TRUE",
        "CREATE FUNCTION parse_video(STRING) RETURNS VARIANT LANGUAGE python HANDLER = 'parse_video' ADDRESS = 'https://video.example.com' EXTERNAL_ACCESS_INTEGRATIONS = (video_access, other_access)",
        "ALTER FUNCTION parse_video(STRING) RETURNS VARIANT LANGUAGE python HANDLER = 'parse_video' ADDRESS = 'https://video.example.com' EXTERNAL_ACCESS_INTEGRATIONS = (video_access)",
        "CREATE FUNCTION f(INT) RETURNS INT LANGUAGE python HANDLER = 'f' AS $$return 1$$ EXTERNAL_ACCESS_INTEGRATIONS = (i, \"MixedCase\")",
        "ALTER FUNCTION f(INT) RETURNS INT LANGUAGE python HANDLER = 'f' AS $$return 1$$ EXTERNAL_ACCESS_INTEGRATIONS = (i)",
        "CREATE FUNCTION a(INT) STATE {s INT} RETURNS INT LANGUAGE python AS $$class A: pass$$ EXTERNAL_ACCESS_INTEGRATIONS = (i)",
    ] {
        let tokens = tokenize_sql(sql).unwrap();
        let (stmt, _) =
            parse_sql(&tokens, Dialect::PostgreSQL).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let displayed = stmt.to_string();
        let tokens = tokenize_sql(&displayed).unwrap();
        let (reparsed, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
        assert_eq!(displayed, reparsed.to_string());
    }
    for sql in [
        "CREATE NETWORK RULE r TYPE = HOST_PORT MODE = EGRESS VALUE_LIST = ()",
        "CREATE EXTERNAL ACCESS INTEGRATION i ALLOWED_NETWORK_RULES = () ENABLED = TRUE",
        "ALTER EXTERNAL ACCESS INTEGRATION i SET",
        "CREATE OR REPLACE NETWORK RULE IF NOT EXISTS r TYPE = HOST_PORT MODE = EGRESS VALUE_LIST = ('example.com')",
        "CREATE OR REPLACE EXTERNAL ACCESS INTEGRATION IF NOT EXISTS i ALLOWED_NETWORK_RULES = (r) ENABLED = TRUE",
        "CREATE NETWORK RULE r TYPE = HOST_PORT VALUE_LIST = ('example.com')",
        "CREATE NETWORK RULE r TYPE = HOST_PORT MODE = EGRESS TYPE = HOST_PORT VALUE_LIST = ('example.com')",
        "CREATE EXTERNAL ACCESS INTEGRATION i ALLOWED_NETWORK_RULES = (r)",
        "CREATE EXTERNAL ACCESS INTEGRATION i ENABLED = TRUE",
        "CREATE EXTERNAL ACCESS INTEGRATION i ENABLED = TRUE ENABLED = FALSE ALLOWED_NETWORK_RULES = (r)",
        "ALTER EXTERNAL ACCESS INTEGRATION i SET ALLOWED_NETWORK_RULES = (r) ALLOWED_NETWORK_RULES = (r2)",
        "CREATE FUNCTION f(INT) RETURNS INT LANGUAGE python HANDLER = 'f' ADDRESS = 'https://example.com' EXTERNAL_ACCESS_INTEGRATIONS = ()",
        "CREATE FUNCTION f(INT) RETURNS INT LANGUAGE python HANDLER = 'f' AS $$return 1$$ EXTERNAL_ACCESS_INTEGRATIONS = ()",
        "CREATE FUNCTION a(INT) STATE {s INT} RETURNS INT LANGUAGE python ADDRESS = 'https://example.com' EXTERNAL_ACCESS_INTEGRATIONS = (i)",
    ] {
        let tokens = tokenize_sql(sql).unwrap();
        assert!(parse_sql(&tokens, Dialect::PostgreSQL).is_err(), "{sql}");
    }
}

#[test]
fn test_parameterize_for_hash() {
    fn template(sql: &str) -> String {
        let tokens = tokenize_sql(sql).unwrap();
        let (mut stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
        stmt.parameterize_for_hash();
        stmt.to_string()
    }

    assert_eq!(template("SELECT 42"), "SELECT NULL");
    for prefix in ["hf://org", "ipfs://ipfs", "ipns://ipfs"] {
        let copy = |path: &str| template(&format!("COPY INTO t FROM '{prefix}/{path}'"));
        assert_eq!(copy("a/day1/"), copy("a/day2/"));
        assert_ne!(copy("a/day1/"), copy("b/day1/"));
    }
    for prefix in ["COPY INTO t FROM", "PRESIGN DOWNLOAD"] {
        let stage = |s: &str| template(&format!("{prefix} @{s}"));
        assert_eq!(stage("s"), stage("s/"));
        assert_eq!(stage("s"), stage("/s"));
        assert_ne!(stage("/s"), stage("/other"));
    }
    let export = |source: &str| template(&format!("COPY INTO @out FROM (SELECT * FROM {source})"));
    assert_eq!(export("@src/day1/"), export("@src/day2/"));
    assert_ne!(export("@src/day1/"), export("@other/day1/"));
    assert_eq!(
        export("@src (FILES => ('a'))"),
        export("@src (FILES => ('b','c'))")
    );
    assert_eq!(
        export("@src (PATTERN => 'a.*')"),
        export("@src (PATTERN => 'b.*')")
    );
    assert_ne!(
        template("SELECT * FROM @src/day1/"),
        template("SELECT * FROM @src/day2/")
    );
    assert_eq!(
        template("COPY INTO t FROM @s/a FILES = ('a.csv')"),
        template("COPY INTO t FROM @s/b FILES = ('b.csv', 'c.csv')"),
    );
    assert_eq!(
        template("COPY INTO t FROM (SELECT $1 FROM @s/a) PATTERN = 'a.*'"),
        template("COPY INTO t FROM (SELECT $1 FROM @s/b) PATTERN = 'b.*'"),
    );
    assert_eq!(
        template("COPY INTO @s/day/1 FROM t"),
        template("COPY INTO @s/day/2 FROM t")
    );
    assert_eq!(
        template("COPY INTO t FROM 's3://bucket/a'"),
        template("COPY INTO t FROM 's3://bucket/b'")
    );
    assert_eq!(
        template("PRESIGN UPLOAD @s/a"),
        template("PRESIGN UPLOAD @s/b")
    );
    assert_eq!(
        template("PRESIGN DOWNLOAD @s/a"),
        template("PRESIGN DOWNLOAD @s/b")
    );
    assert_ne!(
        template("PRESIGN UPLOAD @s/a"),
        template("PRESIGN DOWNLOAD @s/a")
    );
    assert_ne!(
        template("COPY INTO t FROM @s/a"),
        template("COPY INTO t FROM @other/a")
    );
    assert_ne!(
        template("COPY INTO t FROM @s/a"),
        template("COPY INTO u FROM @s/a")
    );
}

#[test]
fn test_set_ttl_and_modify_column_are_distinct() {
    use databend_common_ast::ast::AlterTableAction;
    use databend_common_ast::ast::Statement;

    for expr in ["timestamp", "date", "timestamp + INTERVAL 1 DAY"] {
        let sql = format!("ALTER TABLE t SET TTL {expr}");
        let tokens = tokenize_sql(&sql).unwrap();
        let (stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
        let Statement::AlterTable(stmt) = stmt else {
            panic!("expected ALTER TABLE: {sql}");
        };
        assert!(matches!(stmt.action, AlterTableAction::SetTableTtl { .. }));
    }

    for sql in [
        "ALTER TABLE t MODIFY ttl TIMESTAMP",
        "ALTER TABLE t MODIFY COLUMN ttl TIMESTAMP",
        "ALTER TABLE t MODIFY \"ttl\" TIMESTAMP",
        "ALTER TABLE t MODIFY ttl DATE",
    ] {
        let tokens = tokenize_sql(sql).unwrap();
        let (stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
        let Statement::AlterTable(stmt) = stmt else {
            panic!("expected ALTER TABLE: {sql}");
        };
        assert!(matches!(stmt.action, AlterTableAction::ModifyColumn { .. }));
    }

    let tokens = tokenize_sql("ALTER TABLE t MATERIALIZE TTL").unwrap();
    let (stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
    let Statement::AlterTable(stmt) = stmt else {
        panic!("expected ALTER TABLE");
    };
    assert!(matches!(stmt.action, AlterTableAction::MaterializeTableTtl));
    assert_eq!(stmt.to_string(), "ALTER TABLE t MATERIALIZE TTL");

    // MATERIALIZE is not reserved and remains usable as an identifier.
    let tokens = tokenize_sql("SELECT materialize FROM t").unwrap();
    assert!(parse_sql(&tokens, Dialect::PostgreSQL).is_ok());
    let tokens = tokenize_sql("CREATE TABLE materialize (materialize INT)").unwrap();
    assert!(parse_sql(&tokens, Dialect::PostgreSQL).is_ok());

    // MODIFY is exclusively column syntax, not an alias for SET TTL.
    let tokens = tokenize_sql("ALTER TABLE t MODIFY TTL event_time + INTERVAL 7 DAY").unwrap();
    assert!(parse_sql(&tokens, Dialect::PostgreSQL).is_err());
}

#[test]
fn test_task_block_nested_modify_as() {
    let expected = TaskSql::ScriptBlock(vec![
        "SELECT 1".to_string(),
        "ALTER TASK target_a MODIFY AS SELECT 2".to_string(),
        "ALTER TASK target_b MODIFY AS SELECT 3".to_string(),
        "SELECT 4".to_string(),
    ]);

    for prefix in [
        "CREATE TASK driver SCHEDULE = 60 MINUTE AS",
        "ALTER TASK driver MODIFY AS",
    ] {
        for terminator in ["", ";"] {
            let sql = format!(
                "{prefix} BEGIN
                    SELECT 1;
                    ALTER TASK target_a MODIFY AS SELECT 2;
                    ALTER TASK target_b MODIFY AS SELECT 3;
                    SELECT 4;
                END{terminator}"
            );
            let tokens = tokenize_sql(&sql).unwrap();
            let (stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
            let body = match &stmt {
                Statement::CreateTask(task) => &task.sql,
                Statement::AlterTask(task) => match &task.options {
                    AlterTaskOptions::ModifyAs(body) => body,
                    _ => panic!("expected MODIFY AS"),
                },
                _ => panic!("expected CREATE TASK or ALTER TASK"),
            };
            assert_eq!(body, &expected);

            let displayed = stmt.to_string();
            let tokens = tokenize_sql(&displayed).unwrap();
            let (reparsed, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
            assert_eq!(reparsed, stmt);

            let TaskSql::ScriptBlock(stmts) = body else {
                panic!("expected script block");
            };
            for (index, stored_sql) in stmts.iter().enumerate() {
                let tokens = tokenize_sql(stored_sql).unwrap();
                let (stored_stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
                assert_eq!(stored_stmt.to_string(), *stored_sql);
                if let Statement::AlterTask(task) = stored_stmt {
                    assert_eq!(
                        task.options,
                        AlterTaskOptions::ModifyAs(TaskSql::SingleStatement(format!(
                            "SELECT {}",
                            index + 1
                        )))
                    );
                } else {
                    assert!(matches!(stored_stmt, Statement::Query(_)));
                }
            }
        }
    }
}

#[test]
fn test_task_sql_statement_boundaries() {
    for prefix in [
        "CREATE TASK driver SCHEDULE = 60 MINUTE AS",
        "ALTER TASK driver MODIFY AS",
    ] {
        // The top-level parser owns the optional final semicolon. A standalone
        // BEGIN is still a transaction statement, not a task script block.
        for body in ["SELECT 1", "SELECT 1;", "BEGIN", "BEGIN;"] {
            let sql = format!("{prefix} {body}");
            let tokens = tokenize_sql(&sql).unwrap();
            assert!(parse_sql(&tokens, Dialect::PostgreSQL).is_ok());
        }

        for body in [
            "BEGIN SELECT 1 ALTER TASK target MODIFY AS SELECT 2; END;",
            "BEGIN SELECT 1; ALTER TASK target MODIFY AS SELECT 2 SELECT 3; END;",
            "BEGIN SELECT 1; ALTER TASK target MODIFY AS SELECT 2 END;",
            "BEGIN SELECT 1; ALTER TASK target MODIFY AS SELECT 2;; SELECT 3; END;",
            "BEGIN SELECT 1; ALTER TASK target MODIFY AS SELECT 2; SELECT 3 END;",
            "BEGIN SELECT 1; ALTER TASK target MODIFY AS SELECT 2; END; SELECT 3;",
            "SELECT 1; SELECT 2;",
            "SELECT 1;;",
        ] {
            let sql = format!("{prefix} {body}");
            let tokens = tokenize_sql(&sql).unwrap();
            assert!(
                parse_sql(&tokens, Dialect::PostgreSQL).is_err(),
                "unexpectedly accepted: {sql}"
            );
        }
    }
}

fn run_parser<P, O>(file: &mut dyn Write, parser: P, src: &str)
where
    P: FnMut(Input) -> IResult<O>,
    O: Debug + Display,
{
    run_parser_with_dialect(file, parser, Dialect::PostgreSQL, ParseMode::Default, src)
}

fn run_parser_with_dialect<P, O>(
    file: &mut dyn Write,
    parser: P,
    dialect: Dialect,
    mode: ParseMode,
    src: &str,
) where
    P: FnMut(Input) -> IResult<O>,
    O: Debug + Display,
{
    let src = unindent::unindent(src);
    let src = src.trim();
    let tokens = tokenize_sql(src).unwrap();
    let input = Input {
        tokens: &tokens,
        dialect,
        mode,
        expr_depth: 0,
    };
    let parser = parser;
    let mut parser = rule! { #parser ~ &EOI };
    match parser.parse(input) {
        Ok((i, (output, _))) => {
            assert_eq!(i[0].kind, TokenKind::EOI);
            writeln!(file, "---------- Input ----------").unwrap();
            writeln!(file, "{}", src).unwrap();
            writeln!(file, "---------- Output ---------").unwrap();
            writeln!(file, "{}", output).unwrap();
            writeln!(file, "---------- AST ------------").unwrap();
            writeln!(file, "{:#?}", output).unwrap();
            writeln!(file, "\n").unwrap();
        }
        Err(nom::Err::Error(err) | nom::Err::Failure(err)) => {
            let report = display_parser_error(err, src).trim_end().to_string();
            writeln!(file, "---------- Input ----------").unwrap();
            writeln!(file, "{}", src).unwrap();
            writeln!(file, "---------- Output ---------").unwrap();
            writeln!(file, "{}", report).unwrap();
            writeln!(file, "\n").unwrap();
        }
        Err(nom::Err::Incomplete(_)) => unreachable!(),
    }
}

// UPDATE_GOLDENFILES=1 cargo test --package databend-common-ast --test it -- parser::test_statement
#[test]
fn test_masking_where_unmasked_value_option() {
    for sql in [
        "ALTER TABLE t MODIFY COLUMN v SET MASKING POLICY mask OPTIONS (where_use_unmasked_value = true)",
        "ALTER TABLE t MODIFY COLUMN v SET MASKING POLICY mask OPTIONS (WHERE_USE_UNMASKED_VALUE = false)",
        "ALTER TABLE t MODIFY COLUMN v SET MASKING POLICY mask USING (v, role) OPTIONS (where_use_unmasked_value = true)",
    ] {
        let tokens = tokenize_sql(sql).unwrap();
        let (stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
        let formatted = stmt.to_string();
        assert!(formatted.contains("OPTIONS (where_use_unmasked_value = "));
        let tokens = tokenize_sql(&formatted).unwrap();
        let (roundtrip, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
        assert_eq!(stmt, roundtrip, "{sql}");
    }
    for sql in [
        "ALTER TABLE t MODIFY COLUMN v SET MASKING POLICY mask OPTIONS (unknown = true)",
        "ALTER TABLE t MODIFY COLUMN v SET MASKING POLICY mask OPTIONS (where_use_unmasked_value = 'true')",
        "ALTER TABLE t MODIFY COLUMN v SET MASKING POLICY mask OPTIONS (where_use_unmasked_value = 1)",
        "ALTER TABLE t MODIFY COLUMN v SET MASKING POLICY mask OPTIONS (where_use_unmasked_value = true, where_use_unmasked_value = false)",
        "ALTER TABLE t MODIFY COLUMN v SET MASKING POLICY mask OPTIONS (where_use_original = true)",
        "ALTER TABLE t MODIFY COLUMN v['a'] SET MASKING POLICY mask",
    ] {
        let tokens = tokenize_sql(sql).unwrap();
        assert!(parse_sql(&tokens, Dialect::PostgreSQL).is_err(), "{sql}");
    }
}

#[test]
fn test_connection_mask_secrets() {
    let conns = [
        ("access_key_id", "AKIAEXAMPLE"),
        ("secret_access_key", "wJalrXUtnFEMI"),
        ("session_token", "token-value"),
        ("account_key", "azure-account-key"),
        ("unknown_option", "some-value"),
        ("endpoint_url", "https://user:pass@s3.example.com/"),
        ("region", "us-east-1"),
        ("role_arn", "arn:aws:iam::123456789012:role/r"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    let masked = Connection::new(conns).mask_secrets().conns;
    assert_eq!(masked["access_key_id"], "AK***LE");
    assert_eq!(masked["secret_access_key"], "wJ***MI");
    assert_eq!(masked["session_token"], "to***ue");
    assert_eq!(masked["account_key"], "az***ey");
    assert_eq!(masked["unknown_option"], "so***ue");
    assert_eq!(masked["endpoint_url"], "https://***:***@s3.example.com/");
    assert_eq!(masked["region"], "us-east-1");
    assert_eq!(masked["role_arn"], "arn:aws:iam::123456789012:role/r");

    // Binders accept endpoints without a scheme by prepending `https://`.
    for (endpoint, expected) in [
        (
            "s3.amazonaws.com?token=secret",
            "s3.amazonaws.com/?token=***",
        ),
        ("user:pass@s3.example.com", "***:***@s3.example.com/"),
        ("s3.amazonaws.com", "s3.amazonaws.com"),
        ("http://127.0.0.1:9900/", "http://127.0.0.1:9900/"),
        ("http://[bad?token=secret", "ht***et"),
    ] {
        let conns = [("endpoint_url".to_string(), endpoint.to_string())].into();
        let masked = Connection::new(conns).mask_secrets().conns;
        assert_eq!(masked["endpoint_url"], expected, "{endpoint}");
    }
}

#[test]
fn test_statement() {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("stmt.txt").unwrap();
    let cases = &[
        r#"show databases"#,
        r#"show drop databases"#,
        r#"SET SECONDARY ROLES ALL"#,
        r#"SET SECONDARY ROLES NONE"#,
        r#"SET SECONDARY ROLES role1, role2"#,
        r#"show drop databases like 'db%'"#,
        r#"show databases format TabSeparatedWithNamesAndTypes;"#,
        r#"show tables"#,
        r#"show stages like '%a'"#,
        r#"show users where name='root'"#,
        r#"show roles where name='public'"#,
        r#"show drop tables"#,
        r#"show drop tables like 't%'"#,
        r#"show drop tables where name='t'"#,
        r#"show tables format TabSeparatedWithNamesAndTypes;"#,
        r#"describe "name""with""quote";"#,
        r#"describe "name""""with""""quote";"#,
        r#"show full tables"#,
        r#"show full tables from db"#,
        r#"show full tables from ctl.db"#,
        r#"show full columns in t in db"#,
        r#"show columns in t from ctl.db"#,
        r#"show columns from ctl.db.t"#,
        r#"show full columns from t from db like 'id%'"#,
        r#"show full columns from db.t like 'id%'"#,
        r#"show processlist like 't%' limit 2;"#,
        r#"show processlist where database='default' limit 2;"#,
        r#"show create table a.b;"#,
        r#"show create table a.b with quoted_identifiers;"#,
        r#"show create table a.b format TabSeparatedWithNamesAndTypes;"#,
        r#"replace into test on(c) select sum(c) as c from source group by v;"#,
        r#"explain pipeline select a from b;"#,
        r#"explain replace into test on(c) select sum(c) as c from source group by v;"#,
        r#"explain pipeline select a from t1 ignore_result;"#,
        r#"explain(verbose, logical, optimized) select * from t where a = 1"#,
        r#"explain perf select a from b;"#,
        r#"explain perf (events='cycles,instructions') select a from b;"#,
        r#"explain perf (events='cycles+instructions,branch-misses') select a from b;"#,
        r#"explain analyze select * from t;"#,
        r#"describe a;"#,
        r#"describe a format TabSeparatedWithNamesAndTypes;"#,
        r#"CREATE OR REPLACE INVERTED INDEX idx2 ON t1 (a, b);"#,
        r#"CREATE OR REPLACE NGRAM INDEX idx2 ON t1 (a, b);"#,
        r#"create table a (c decimal(38, 0))"#,
        r#"create table a (c decimal(38))"#,
        r#"create table a (c1 decimal(38), c2 int) partition by (c1, c2) PROPERTIES ("read.split.target-size"='134217728', "read.split.metadata-target-size"='33554432');"#,
        r#"create or replace table a (c decimal(38))"#,
        r#"create or replace table a (c int(10) unsigned)"#,
        // https://github.com/databendlabs/databend/issues/11031
        r#"create table issue_11031 (range int, samples int)"#,
        r#"create table cluster_tbl (a int, b int) cluster by (a, b)"#,
        r#"create table if not exists a.b (c integer not null default 1, b varchar);"#,
        r#"create table if not exists a.b (c integer default 1 not null, b varchar) as select * from t;"#,
        r#"create table if not exists t_constraints (a int check (a > 0), b int, constraint b_nonzero check (b <> 0));"#,
        r#"create table if not exists a.b (c tuple(m integer, n string), d tuple(integer, string));"#,
        r#"create table a (b tuple("c-1" int, "c-2" uint64));"#,
        r#"create table if not exists a.b (a string, b string, c string as (concat(a, ' ', b)) stored );"#,
        r#"create table if not exists a.b (a int, b int, c int generated always as (a + b) virtual );"#,
        r#"create table if not exists a.b (a string, b string, inverted index idx1 (a,b) tokenizer='chinese');"#,
        r#"create table if not exists a.b (a string, b string, ngram index idx1 (a,b) gram_size=5);"#,
        r#"create table a.b like c.d;"#,
        r#"create table t like t2 engine = memory;"#,
        r#"create table a.b_clone clone c.d;"#,
        r#"create table a.b_clone clone c.d at (snapshot => '0123456789abcdef');"#,
        r#"create table if not exists a.b (a int) 's3://testbucket/data/' connection=(aws_key_id='minioadmin' aws_secret_key='minioadmin' endpoint_url='http://127.0.0.1:9900');"#,
        r#"CREATE WORKER read_env"#,
        r#"CREATE WORKER IF NOT EXISTS read_env"#,
        r#"CREATE WORKER read_env WITH size='small', auto_suspend='300', auto_resume='true', max_cluster_count='3', min_cluster_count='1'"#,
        r#"ALTER WORKER read_env SET size='medium', auto_suspend='600'"#,
        r#"ALTER WORKER read_env UNSET size, auto_suspend"#,
        r#"ALTER WORKER read_env SET TAG purpose='sandbox', owner='ci'"#,
        r#"ALTER WORKER read_env UNSET TAG purpose, owner"#,
        r#"SHOW WORKERS"#,
        r#"ALTER WORKER read_env SUSPEND"#,
        r#"ALTER WORKER read_env RESUME"#,
        r#"DROP WORKER read_env"#,
        r#"DROP WORKER IF EXISTS read_env"#,
        r#"SHOW WAREHOUSES"#,
        r#"USE WAREHOUSE wh1"#,
        r#"CREATE WAREHOUSE wh1 (ASSIGN 2 NODES FROM 'group1', ASSIGN 1 NODES) WITH size='small', auto_suspend='300'"#,
        r#"DROP WAREHOUSE wh1"#,
        r#"RENAME WAREHOUSE wh1 TO wh2"#,
        r#"SUSPEND WAREHOUSE wh2"#,
        r#"RESUME WAREHOUSE wh2"#,
        r#"INSPECT WAREHOUSE wh2"#,
        r#"ALTER WAREHOUSE wh2 ADD CLUSTER c1 (ASSIGN 2 NODES FROM 'group1') WITH size='medium', max_cluster_count='3'"#,
        r#"ALTER WAREHOUSE wh2 DROP CLUSTER c1"#,
        r#"ALTER WAREHOUSE wh2 RENAME CLUSTER c1 TO c2"#,
        r#"ALTER WAREHOUSE wh2 ASSIGN NODES (ASSIGN 2 NODES FROM 'group1' FOR c1, ASSIGN 1 NODES FOR c2)"#,
        r#"ALTER WAREHOUSE wh2 UNASSIGN NODES (UNASSIGN 1 NODES FROM 'group1' FOR c1, UNASSIGN 1 NODES FOR c2)"#,
        r#"SHOW WORKLOAD GROUPS"#,
        r#"CREATE WORKLOAD GROUP IF NOT EXISTS wg1 WITH cpu_quota='50%', memory_quota='1GB', query_timeout='30s'"#,
        r#"DROP WORKLOAD GROUP IF EXISTS wg1"#,
        r#"RENAME WORKLOAD GROUP wg1 TO wg2"#,
        r#"ALTER WORKLOAD GROUP wg2 SET cpu_quota='60%', max_concurrency='8'"#,
        r#"ALTER WORKLOAD GROUP wg2 UNSET (cpu_quota, max_concurrency)"#,
        r#"truncate table a;"#,
        r#"truncate table "a".b;"#,
        r#"drop table a;"#,
        r#"drop table if exists a."b";"#,
        r#"use "a";"#,
        r#"create catalog ctl type=hive connection=(url='<hive-meta-store>' thrift_protocol='binary' warehouse='default');"#,
        r#"show catalogs like 'ct%';"#,
        r#"show create catalog ctl;"#,
        r#"select current_catalog();"#,
        r#"use catalog ctl;"#,
        r#"catalog ctl;"#,
        r#"set catalog ctl;"#,
        r#"create database if not exists a;"#,
        r#"create database ctl.t engine = Default;"#,
        r#"create database t engine = Default;"#,
        r#"create database test_db OPTIONS (DEFAULT_STORAGE_CONNECTION = 'my_conn', DEFAULT_STORAGE_PATH = 's3://bucket/path');"#,
        r#"create database mydb ENGINE = DEFAULT OPTIONS (DEFAULT_STORAGE_CONNECTION = 'test_conn', DEFAULT_STORAGE_PATH = 's3://test/path');"#,
        r#"CREATE TABLE `t3`(a int not null, b int not null, c int not null) bloom_index_columns='a,b,c' COMPRESSION='zstd' STORAGE_FORMAT='native';"#,
        r#"create or replace database a;"#,
        r#"drop database ctl.t;"#,
        r#"drop database if exists t;"#,
        r#"show create database ctl.t;"#,
        r#"undrop database ctl.t;"#,
        r#"show table status from test_db like 'test%';"#,
        r#"create table c(a DateTime null, b DateTime(3));"#,
        r#"create view v as select number % 3 as a from numbers(1000);"#,
        r#"alter view v as select number % 3 as a from numbers(1000);"#,
        r#"drop view v;"#,
        r#"describe view v;"#,
        r#"create view v1(c1) as select number % 3 as a from numbers(1000);"#,
        r#"create or replace view v1(c1) as select number % 3 as a from numbers(1000);"#,
        r#"alter view v1(c2) as select number % 3 as a from numbers(1000);"#,
        r#"alter database test_db SET OPTIONS (DEFAULT_STORAGE_CONNECTION = 'updated_conn');"#,
        r#"show views"#,
        r#"show views format TabSeparatedWithNamesAndTypes;"#,
        r#"show full views"#,
        r#"show full views from db"#,
        r#"show full views from ctl.db"#,
        r#"create stream test2.s1 on table test.t append_only = false;"#,
        r#"create stream if not exists test2.s2 on table test.t at (stream => test1.s1) comment = 'this is a stream';"#,
        r#"create stream if not exists test2.s3 on table test.t at (TIMESTAMP => '2023-06-26 09:49:02.038483'::TIMESTAMP) append_only = false;"#,
        r#"create stream if not exists test2.s3 on table test.t at (SNAPSHOT => '9828b23f74664ff3806f44bbc1925ea5') append_only = true;"#,
        r#"create or replace stream test2.s1 on table test.t append_only = false;"#,
        r#"show full streams from default.test2 like 's%';"#,
        r#"describe stream test2.s2;"#,
        r#"drop stream if exists test2.s2;"#,
        r#"rename table d.t to e.s;"#,
        r#"truncate table test;"#,
        r#"truncate table test_db.test;"#,
        r#"DROP table table1;"#,
        r#"DROP table IF EXISTS table1;"#,
        r#"undrop table test_db.test;"#,
        r#"analyze table test_db.test noscan;"#,
        r#"analyze table test_db.test with histogram;"#,
        r#"analyze table test_db.test with histogram algorithm = 'kll_full', error_rate = 0.01;"#,
        r#"exists table test_db.test;"#,
        r#"create role role1 comment='test';"#,
        r#"alter role role1 set comment='test';"#,
        r#"alter role role1 unset comment;"#,
        r#"CREATE TABLE t(c1 int null, c2 bigint null, c3 varchar null);"#,
        r#"CREATE TABLE t(c1 int not null, c2 bigint not null, c3 varchar not null);"#,
        r#"CREATE TABLE t(c1 varbinary, c2 binary(10));"#,
        r#"CREATE TABLE t(c1 int default 1);"#,
        r#"create table abc as (select * from xyz limit 10)"#,
        r#"create table a.b (c integer autoincrement (10, 20) ORDER)"#,
        r#"create table a.b (c integer identity START 10 INCREMENT 20)"#,
        r#"ALTER USER u1 IDENTIFIED BY '123456';"#,
        r#"ALTER USER u1 WITH disabled = false;"#,
        r#"ALTER USER u1 WITH default_role = role1;"#,
        r#"ALTER USER u1 WITH DEFAULT_ROLE = role1, DISABLED=true, TENANTSETTING;"#,
        r#"ALTER USER u1 WITH SET NETWORK POLICY = 'policy1';"#,
        r#"ALTER USER u1 WITH UNSET NETWORK POLICY;"#,
        r#"CREATE USER u1 IDENTIFIED BY '123456' WITH SET WORKLOAD GROUP='W1'"#,
        r#"ALTER USER u1 WITH SET WORKLOAD GROUP = 'W1';"#,
        r#"ALTER USER u1 WITH UNSET WORKLOAD GROUP;"#,
        r#"CREATE USER u1 IDENTIFIED WITH key_pair BY '-----BEGIN PUBLIC KEY-----\ntest\n-----END PUBLIC KEY-----'"#,
        r#"ALTER USER u1 WITH ADD PUBLIC_KEY = '-----BEGIN PUBLIC KEY-----\ntest\n-----END PUBLIC KEY-----';"#,
        r#"ALTER USER u1 WITH ADD PUBLIC_KEY = 'MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A' LABEL = 'ci-pipeline';"#,
        r#"ALTER USER u1 WITH REMOVE PUBLIC_KEY LABEL = 'ci-pipeline';"#,
        r#"ALTER USER u1 WITH REMOVE PUBLIC_KEY FINGERPRINT = 'SHA256:abc123';"#,
        r#"CREATE USER u1 IDENTIFIED BY '123456' WITH DEFAULT_ROLE='role123', TENANTSETTING"#,
        r#"CREATE USER u1 IDENTIFIED BY '123456' WITH SET NETWORK POLICY='policy1'"#,
        r#"CREATE USER u1 IDENTIFIED BY '123456' WITH disabled=true"#,
        r#"DROP database if exists db1;"#,
        r#"with c as (select 1 as a) delete /*+ set_var(max_threads=1) */ from test_db.test tt where tt.a = 1;"#,
        // https://github.com/databendlabs/databend/issues/11031
        r#"insert into issue_11031 (radio, range, samples) values ('lte', 10, 1)"#,
        // https://github.com/databendlabs/databend/issues/11031
        r#"select range from issue_11031;"#,
        r#"select distinct a, count(*) from t where a = 1 and b - 1 < a group by a having a = 1;"#,
        r#"select * from t4;"#,
        r#"select top 2 * from t4;"#,
        r#"select * from aa.bb;"#,
        r#"from aa.bb select *;"#,
        r#"from aa.bb"#,
        r#"select * from a, b, c;"#,
        r#"select * from a, b, c order by "db"."a"."c1";"#,
        r#"select * from a join b on a.a = b.a;"#,
        r#"select * from a left outer join b on a.a = b.a;"#,
        r#"select * from a right outer join b on a.a = b.a;"#,
        r#"select * from a left semi join b on a.a = b.a;"#,
        r#"select * from a semi join b on a.a = b.a;"#,
        r#"select * from a left anti join b on a.a = b.a;"#,
        r#"select * from a anti join b on a.a = b.a;"#,
        r#"SETTINGS (max_thread=1, timezone='Asia/Shanghai') select 1;"#,
        r#"SETTINGS (max_thread=1) select * from a anti join b on a.a = b.a;"#,
        r#"select * from a right semi join b on a.a = b.a;"#,
        r#"select * from a right anti join b on a.a = b.a;"#,
        r#"select * from a full outer join b on a.a = b.a;"#,
        r#"select * FROM fuse_compat_table ignore_result;"#,
        r#"select * from a inner join b on a.a = b.a;"#,
        r#"select * from a left outer join b using(a);"#,
        r#"select * from a right outer join b using(a);"#,
        r#"select * from a full outer join b using(a);"#,
        r#"select * from a inner join b using(a);"#,
        r#"select * from a where a.a = any (select b.a from b);"#,
        r#"select * from a where a.a = all (select b.a from b);"#,
        r#"select * from a where a.a = some (select b.a from b);"#,
        r#"select * from a where a.a > (select b.a from b);"#,
        r#"select 1 from numbers(1) where ((1 = 1) or 1)"#,
        r#"select * from read_parquet('p1', 'p2', 'p3', prune_page => true, refresh_meta_cache => true);"#,
        r#"select * from @foo (pattern=>'[.]*parquet' file_format=>'tsv');"#,
        r#"select 'stringwith''quote'''"#,
        r#"select 'stringwith"doublequote'"#,
        r#"select '🦈'"#,
        r#"select * FROM t where ((a));"#,
        r#"select * FROM t where ((select 1) > 1);"#,
        r#"select ((t1.a)>=(((((t2.b)<=(t3.c))) IS NOT NULL)::INTEGER));"#,
        r#"select 33 as row, abc(33, row), def(row)"#,
        r#"SELECT func(ROW) FROM (SELECT 1 as ROW) t"#,
        r#"select * from t sample row (99);"#,
        r#"select * from t sample block (99);"#,
        r#"select * from t sample row (10 rows);"#,
        r#"select * from numbers(1000) sample row (99);"#,
        r#"select * from numbers(1000) sample block (99);"#,
        r#"select * from numbers(1000) sample row (10 rows);"#,
        r#"select * from numbers(1000) sample block (99) row (10 rows);"#,
        r#"select * from numbers(1000) sample block (99) row (10);"#,
        r#"insert into t (c1, c2) values (1, 2), (3, 4);"#,
        r#"insert into t (c1, c2) values (1, 2);"#,
        r#"insert into table t select * from t2;"#,
        r#"insert overwrite into table t select * from t2;"#,
        r#"insert overwrite table t select * from t2;"#,
        r#"with src as (select 1 as c1) insert /*+ set_var(max_threads=1) */ into t (c1) select c1 from src;"#,
        r#"INSERT ALL
    WHEN c3 = 1 THEN
      INTO t1
    WHEN c3 = 3 THEN
      INTO t2
SELECT * from s;"#,
        r#"INSERT overwrite ALL
    WHEN c3 = 1 THEN
      INTO t1
    WHEN c3 = 3 THEN
      INTO t2
SELECT * from s;"#,
        r#"select parse_json('{"k1": [0, 1, 2]}').k1[0];"#,
        r#"SELECT avg((number > 314)::UInt32);"#,
        r#"SELECT 1 - (2 + 3);"#,
        r#"CREATE STAGE ~"#,
        r#"CREATE STAGE IF NOT EXISTS test_stage 's3://load/files/' connection=(aws_key_id='1a2b3c', aws_secret_key='4x5y6z') file_format=(type = CSV, compression = GZIP record_delimiter=',')"#,
        r#"CREATE STAGE IF NOT EXISTS test_stage url='s3://load/files/' connection=(aws_key_id='1a2b3c', aws_secret_key='4x5y6z') file_format=(type = CSV, compression = GZIP record_delimiter=',')"#,
        r#"CREATE STAGE IF NOT EXISTS test_stage url='azblob://load/files/' connection=(account_name='1a2b3c' account_key='4x5y6z') file_format=(type = CSV compression = GZIP record_delimiter=',')"#,
        r#"CREATE OR REPLACE STAGE test_stage url='azblob://load/files/' connection=(account_name='1a2b3c' account_key='4x5y6z') file_format=(type = CSV compression = GZIP record_delimiter=',')"#,
        r#"ALTER STAGE my_stage SET FILE_FORMAT = (TYPE = CSV)"#,
        r#"ALTER STAGE IF EXISTS my_stage SET COMMENT = 'updated', URL = 's3://bucket/tmp/'"#,
        r#"ALTER STAGE my_stage UNSET COMMENT, FILE_FORMAT"#,
        r#"DROP STAGE abc"#,
        r#"DROP STAGE ~"#,
        r#"list @stage_a;"#,
        r#"list @~;"#,
        r#"create user 'test-e' identified by 'password';"#,
        r#"drop user if exists 'test-j';"#,
        r#"alter user 'test-e' identified by 'new-password';"#,
        r#"create role test"#,
        r#"create role 'test'"#,
        r#"create user `a'a` identified by '123'"#,
        r#"drop role if exists test"#,
        r#"drop role if exists 'test'"#,
        r#"OPTIMIZE TABLE catalog.db.t COMPACT SEGMENT LIMIT 10;"#,
        r#"OPTIMIZE TABLE t COMPACT LIMIT 10;"#,
        r#"OPTIMIZE TABLE t;"#,
        r#"OPTIMIZE TABLE db.t REFRESH WHERE c1 > 0 LIMIT 10, COMPACT SEGMENT LIMIT 2, RECLUSTER FINAL WHERE c1 IN (1, 2) LIMIT 3;"#,
        r#"OPTIMIZE TABLE t REFRESH INDEX;"#,
        r#"OPTIMIZE TABLE t REFRESH INDEX (idx1, idx2);"#,
        r#"OPTIMIZE TABLE t REFRESH STORED COLUMN (s1) WHERE c1 > 0;"#,
        r#"OPTIMIZE TABLE t REFRESH VIRTUAL COLUMN OVERWRITE LIMIT 1;"#,
        r#"OPTIMIZE TABLES REFRESH;"#,
        r#"OPTIMIZE TABLES FROM catalog.db REFRESH LIMIT 10;"#,
        r#"OPTIMIZE TABLE t PURGE;"#,
        r#"OPTIMIZE TABLE db.t PURGE;"#,
        r#"ALTER TABLE t CLUSTER BY(c1);"#,
        r#"ALTER TABLE t PARTITION BY (date_trunc(day, c1), c2);"#,
        r#"ALTER TABLE t1 swap with t2;"#,
        r#"ALTER TABLE t refresh cache;"#,
        r#"ALTER TABLE t COMMENT='t1-commnet';"#, // typos:disable-line
        r#"ALTER TABLE t DROP PARTITION KEY;"#,
        r#"ALTER TABLE IF EXISTS db.t DROP PARTITION KEY;"#,
        r#"ALTER TABLE t DROP CLUSTER KEY;"#,
        r#"ALTER TABLE t SET TTL event_time + INTERVAL 30 DAY;"#,
        r#"ALTER TABLE t SET TTL event_time + INTERVAL 7 DAY;"#,
        r#"ALTER TABLE t SET TTL expire_at;"#,
        r#"ALTER TABLE t REMOVE TTL;"#,
        r#"CREATE TABLE t (a int, event_time timestamp) TTL event_time + INTERVAL 30 DAY;"#,
        r#"CREATE TABLE t (a int, expire_at timestamp) TTL expire_at;"#,
        r#"CREATE TABLE t (a int, event_time timestamp) CLUSTER BY (a) TTL event_time + INTERVAL 1 DAY;"#,
        r#"CREATE TABLE t (a TIMESTAMP_NTZ, b TIMESTAMP_NTZ(0), c TIMESTAMP_NTZ(6) NOT NULL);"#,
        r#"CREATE TABLE t (ttl int);"#,
        r#"ALTER TABLE t RECLUSTER FINAL WHERE c1 > 0 LIMIT 10;"#,
        r#"ALTER TABLE t ADD c int null;"#,
        r#"ALTER TABLE t ADD COLUMN c int null;"#,
        r#"ALTER TABLE t ADD COLUMN IF NOT EXISTS c int null;"#,
        r#"ALTER TABLE t ADD COLUMN a float default 1.1 COMMENT 'hello' FIRST;"#,
        r#"ALTER TABLE t ADD COLUMN b string default 'b' AFTER a;"#,
        r#"ALTER TABLE t RENAME COLUMN a TO b;"#,
        r#"ALTER TABLE t DROP COLUMN b;"#,
        r#"ALTER TABLE t DROP b;"#,
        r#"ALTER TABLE t MODIFY COLUMN b SET MASKING POLICY mask;"#,
        r#"ALTER TABLE t MODIFY COLUMN b SET MASKING POLICY mask USING (b, c1);"#,
        r#"ALTER TABLE t MODIFY COLUMN b UNSET MASKING POLICY;"#,
        r#"ALTER TABLE t ADD ROW ACCESS POLICY p1 ON (col1);"#,
        r#"ALTER TABLE t ADD ROW ACCESS POLICY p1 ON (col1, col2, col3);"#,
        r#"ALTER TABLE t drop row access policy p1;"#,
        r#"ALTER TABLE t drop all row access policies;"#,
        r#"ALTER TABLE t MODIFY COLUMN a int DEFAULT 1, COLUMN b float;"#,
        r#"ALTER TABLE t MODIFY COLUMN a int NULL DEFAULT 1, b float NOT NULL;"#,
        r#"ALTER TABLE t MODIFY COLUMN a int NULL DEFAULT 1, COLUMN b float NOT NULL COMMENT 'column b';"#,
        r#"ALTER TABLE t MODIFY COLUMN a int NULL DEFAULT 1 comment 'column a', COLUMN b float NOT NULL COMMENT 'column b';"#,
        r#"ALTER TABLE t MODIFY COLUMN a comment 'column a', COLUMN b COMMENT 'column b';"#,
        r#"ALTER TABLE t MODIFY COLUMN a int;"#,
        r#"ALTER TABLE t MODIFY a int;"#,
        r#"ALTER TABLE t MODIFY COLUMN a DROP STORED;"#,
        r#"ALTER TABLE t SET OPTIONS(SNAPSHOT_LOCATION='1/7/_ss/101fd790dbbe4238a31a8f2e2f856179_v4.mpk',block_per_segment = 500);"#,
        r#"ALTER TABLE t UNSET OPTIONS (SNAPSHOT_LOCATION, block_per_segment);"#,
        r#"ALTER TABLE t ADD CONSTRAINT a_not_1 CHECK (a != 1);"#,
        r#"ALTER TABLE t ADD CHECK (a != 1);"#,
        r#"ALTER TABLE t DROP CONSTRAINT a_not_1;"#,
        r#"ALTER TABLE t FLASHBACK TO (SNAPSHOT => '9828b23f74664ff3806f44bbc1925ea5');"#,
        r#"ALTER TABLE t CREATE TAG tag1 AT (TIMESTAMP => '2023-06-26 09:49:02.038483'::TIMESTAMP) RETAIN 30 SECONDS;"#,
        r#"ALTER TABLE t DROP TAG tag1;"#,
        r#"ALTER DATABASE IF EXISTS ctl.c RENAME TO a;"#,
        r#"ALTER DATABASE c RENAME TO a;"#,
        r#"ALTER DATABASE c set tag tag1='a';"#,
        r#"ALTER VIEW v SET TAG tag1 = 'val1';"#,
        r#"ALTER VIEW IF EXISTS db.v UNSET TAG tag1;"#,
        r#"ALTER USER 'u1' SET TAG tag1 = 'val1';"#,
        r#"ALTER USER IF EXISTS 'u1' UNSET TAG tag1;"#,
        r#"ALTER ROLE r1 SET TAG tag1 = 'val1';"#,
        r#"ALTER ROLE IF EXISTS r1 UNSET TAG tag1;"#,
        r#"ALTER STREAM s1 SET TAG tag1 = 'val1';"#,
        r#"ALTER STREAM IF EXISTS db.s1 UNSET TAG tag1;"#,
        r#"ALTER FUNCTION my_udf SET TAG tag1 = 'val1';"#,
        r#"ALTER FUNCTION IF EXISTS my_udf UNSET TAG tag1;"#,
        r#"ALTER PROCEDURE my_proc(INT, STRING) SET TAG tag1 = 'val1';"#,
        r#"ALTER PROCEDURE IF EXISTS my_proc() UNSET TAG tag1;"#,
        r#"ALTER DATABASE ctl.c RENAME TO a;"#,
        r#"ALTER DATABASE ctl.c refresh cache;"#,
        r#"VACUUM TABLE t;"#,
        r#"VACUUM TABLE db.t;"#,
        r#"VACUUM TABLES;"#,
        r#"VACUUM TABLES FROM db;"#,
        r#"VACUUM ALL;"#,
        r#"VACUUM DROP TABLE;"#,
        r#"VACUUM DROP TABLE FROM db;"#,
        r#"VACUUM DROPPED OBJECTS;"#,
        r#"VACUUM DROPPED OBJECTS FROM db;"#,
        r#"VACUUM TEMPORARY FILES RETAIN 7 DAYS LIMIT 10;"#,
        r#"ATTACH TABLE db.attached (c1, c2) 's3://testbucket/data/' CONNECTION=(aws_key_id='minioadmin' aws_secret_key='minioadmin' endpoint_url='http://127.0.0.1:9900');"#,
        r#"REFRESH INVERTED INDEX idx2 ON db.t LIMIT 5;"#,
        r#"REFRESH VIRTUAL COLUMN FOR db.t WHERE c1 > 0 LIMIT 5 OVERWRITE;"#,
        r#"REFRESH LINEAGE FOR ALL VIEWS;"#,
        r#"refresh lineage for all views dry run;"#,
        r#"SELECT lineage FROM lineage;"#,
        r#"CREATE TABLE t (a INT COMMENT 'col comment') COMMENT='Comment types type speedily \' \\\\ \'\' Fun!';"#,
        r#"COMMENT IF EXISTS ON TABLE t IS 'test'"#,
        r#"COMMENT ON COLUMN t.C1 IS 'test'"#,
        r#"COMMENT ON network policy n1 IS 'test'"#,
        r#"COMMENT ON password policy p1 IS 'test'"#,
        r#"CREATE TEMPORARY TABLE t (a INT COMMENT 'col comment')"#,
        r#"GRANT CREATE, CREATE USER ON * TO 'test-grant';"#,
        r#"GRANT access connection, create connection ON *.*  TO 'test-grant';"#,
        r#"GRANT access connection on connection c1  TO 'test-grant';"#,
        r#"GRANT all on connection c1  TO 'test-grant';"#,
        r#"GRANT OWNERSHIP on connection c1  TO role r1;"#,
        r#"GRANT OWNERSHIP on masking policy m1  TO role r1;"#,
        r#"GRANT access sequence, create sequence ON *.*  TO 'test-grant';"#,
        r#"GRANT access sequence on sequence s1  TO 'test-grant';"#,
        r#"GRANT all on sequence s1  TO 'test-grant';"#,
        r#"GRANT OWNERSHIP on sequence s1  TO role r1;"#,
        r#"GRANT SELECT, CREATE ON * TO 'test-grant';"#,
        r#"GRANT SELECT, CREATE ON *.* TO 'test-grant';"#,
        r#"GRANT SELECT, CREATE ON * TO USER 'test-grant';"#,
        r#"GRANT SELECT, CREATE ON * TO ROLE role1;"#,
        r#"GRANT ALL ON *.* TO 'test-grant';"#,
        r#"GRANT ALL ON *.* TO ROLE role2;"#,
        r#"GRANT ALL PRIVILEGES ON * TO 'test-grant';"#,
        r#"GRANT ALL PRIVILEGES ON * TO ROLE role3;"#,
        r#"GRANT ROLE test TO 'test-user';"#,
        r#"GRANT ROLE test TO USER 'test-user';"#,
        r#"GRANT ROLE test TO ROLE `test-user`;"#,
        r#"GRANT SELECT ON db01.* TO 'test-grant';"#,
        r#"GRANT SELECT ON db01.* TO USER 'test-grant';"#,
        r#"GRANT SELECT ON db01.* TO ROLE role1"#,
        r#"GRANT SELECT ON db01.tb1 TO 'test-grant';"#,
        r#"GRANT SELECT ON db01.tb1 TO USER 'test-grant';"#,
        r#"GRANT SELECT ON db01.tb1 TO ROLE role1;"#,
        r#"GRANT SELECT ON tb1 TO ROLE role1;"#,
        r#"GRANT ALL ON tb1 TO 'u1';"#,
        r#"CREATE SHARE share1 CONNECTION = share_conn COMMENT = 'shared data';"#,
        r#"DROP SHARE IF EXISTS share1;"#,
        r#"ALTER SHARE share1 SET CONNECTION = replacement_conn COMMENT = 'rotated';"#,
        r#"GRANT USAGE ON DATABASE db1 TO SHARE share1;"#,
        r#"GRANT SELECT ON TABLE db1.t1 TO SHARE share1;"#,
        r#"GRANT CREATE MASKING POLICY ON *.* TO USER a;"#,
        r#"GRANT APPLY MASKING POLICY ON *.* TO USER a;"#,
        r#"GRANT APPLY ON MASKING POLICY ssn_mask TO ROLE human_resources;"#,
        r#"GRANT OWNERSHIP ON MASKING POLICY mask_phone TO ROLE role_mask_apply;"#,
        r#"SHOW GRANTS ON MASKING POLICY ssn_mask;"#,
        r#"SHOW GRANTS;"#,
        r#"SHOW GRANTS LIKE 'test%';"#,
        r#"SHOW GRANTS FOR 'test-grant';"#,
        r#"SHOW GRANTS FOR USER 'test-grant';"#,
        r#"SHOW GRANTS FOR ROLE role1;"#,
        r#"SHOW GRANTS FOR ROLE role1 LIMIT 1;"#,
        r#"SHOW GRANTS FOR ROLE 'role1';"#,
        r#"SHOW GRANTS OF ROLE 'role1' like 'r';"#,
        r#"SHOW GRANTS ON TABLE t;"#,
        r#"REVOKE SELECT, CREATE ON * FROM 'test-grant';"#,
        r#"REVOKE SELECT ON tb1 FROM ROLE role1;"#,
        r#"REVOKE SELECT ON tb1 FROM ROLE 'role1';"#,
        r#"REVOKE USAGE ON DATABASE db1 FROM SHARE share1;"#,
        r#"REVOKE SELECT ON TABLE db1.t1 FROM SHARE share1;"#,
        r#"drop role 'role1';"#,
        r#"GRANT ROLE test TO ROLE 'test-user';"#,
        r#"GRANT ROLE test TO ROLE `test-user`;"#,
        r#"SET ROLE `test-user`;"#,
        r#"SET ROLE 'test-user';"#,
        r#"SET ROLE ROLE1;"#,
        r#"REVOKE ALL ON tb1 FROM 'u1';"#,
        r#"
            COPY INTO mytable
                FROM '@~/mybucket/my data.csv'
                size_limit=10;
        "#,
        r#"
            WITH staged AS (SELECT 1 AS dummy)
            COPY /*+ SET_VAR(max_threads=1) */ INTO mytable (c1, c2, c3)
                FROM (
                    SELECT src_col AS renamed_col, src.* EXCLUDE (skip_col), COLUMNS(a -> length(a) = 3)
                    FROM @my_stage/data.csv src
                )
                FILE_FORMAT = (TYPE = CSV);
        "#,
        r#"
            COPY INTO mytable
                FROM (
                    SELECT *
                    FROM @my_stage/data.csv
                )
                FILE_FORMAT = (TYPE = CSV);
        "#,
        r#"
            COPY INTO mytable
                FROM @~/mybucket/data.csv
                FILE_FORMAT = (
                    type = CSV
                    field_delimiter = ','
                    record_delimiter = '\n'
                    skip_header = 1
                )
                size_limit=10;
        "#,
        r#"
            COPY INTO mytable
                FROM 's3://mybucket/data.csv'
                FILE_FORMAT = (
                    type = CSV
                    field_delimiter = ','
                    record_delimiter = '\n'
                    skip_header = 1
                )
                size_limit=10
                max_files=10;
        "#,
        r#"
            COPY INTO mytable
                FROM 's3://mybucket/data.csv'
                FILE_FORMAT = (
                    type = CSV
                    field_delimiter = ','
                    record_delimiter = '\n'
                    skip_header = 1
                )
                size_limit=10
                max_files=3000;
        "#,
        r#"
            COPY INTO mytable
                FROM 's3://mybucket/data.csv'
                CONNECTION = (
                    ENDPOINT_URL = 'http://127.0.0.1:9900'
                )
                FILE_FORMAT = (
                    type = CSV
                    field_delimiter = ','
                    record_delimiter = '\n'
                    skip_header = 1
                )
                size_limit=10;
        "#,
        r#"
            COPY INTO mytable
                FROM 's3://mybucket/data.csv'
                CONNECTION = (
                    ENDPOINT_URL = 'http://127.0.0.1:9900'
                )
                size_limit=10
                FILE_FORMAT = (
                    type = CSV
                    field_delimiter = ','
                    record_delimiter = '\n'
                    skip_header = 1
                );
        "#,
        r#"
            COPY INTO @my_stage/partitioned
                FROM mytable
                PARTITION BY (concat('p=', to_varchar(id)))
                FILE_FORMAT = (type = PARQUET);
        "#,
        r#"
            WITH src AS (SELECT id FROM mytable)
            COPY /*+ SET_VAR(max_threads=1) */ INTO @my_stage/with_hint
                FROM (SELECT id FROM src)
                PARTITION BY (id)
                FILE_FORMAT = (TYPE = PARQUET);
        "#,
        r#"
            COPY INTO mytable
                FROM 'https://127.0.0.1:9900';
        "#,
        r#"
            COPY INTO mytable
                FROM 'https://127.0.0.1:';
        "#,
        r#"
            COPY INTO mytable
                FROM @my_stage
                FILE_FORMAT = (type = NDJSON)
                SCHEMA_EVOLUTION = (
                    sample_files = 64,
                    sample_records_per_file = AUTO,
                    sample_total_records = 10000
                );
        "#,
        r#"
            COPY INTO mytable
                FROM @my_stage
                FILE_FORMAT = (type = CSV)
                SORTED_BY_CLUSTER_KEY = TRUE;
        "#,
        r#"
            COPY INTO mytable
                FROM @my_stage
                FILE_FORMAT = (
                    type = CSV,
                    field_delimiter = ',',
                    record_delimiter = '\n',
                    skip_header = 1,
                    error_on_column_count_mismatch = FALSE
                )
                size_limit=10;
        "#,
        r#"
            COPY INTO 's3://mybucket/data.csv'
                FROM mytable
                FILE_FORMAT = (
                    type = CSV
                    field_delimiter = ','
                    record_delimiter = '\n'
                    skip_header = 1
                )
        "#,
        r#"
            COPY INTO '@my_stage/my data'
                FROM mytable;
        "#,
        r#"
            COPY INTO @my_stage
                FROM mytable
                FILE_FORMAT = (
                    type = CSV
                    field_delimiter = ','
                    record_delimiter = '\n'
                    skip_header = 1
                );
        "#,
        r#"
            COPY INTO @tmp/test1/
                FROM (SELECT * FROM numbers(10))
                FILE_FORMAT = (
                    type = LANCE
                )
        "#,
        r#"
            COPY INTO mytable
                FROM @external_stage/path/to/file.arrow
                FILE_FORMAT = (
                    type = ARROW
                    missing_field_as = FIELD_DEFAULT
                )
        "#,
        r#"
            COPY INTO mytable
                FROM @external_stage/path/to/file.arrow_stream
                FILE_FORMAT = (
                    type = ARROW_STREAM
                    missing_field_as = FIELD_DEFAULT
                )
        "#,
        r#"
            COPY INTO mytable
                FROM 's3://mybucket/data.csv'
                CONNECTION = (
                    AWS_KEY_ID = 'access_key'
                    AWS_SECRET_KEY = 'secret_key'
                )
                FILE_FORMAT = (
                    type = CSV
                    field_delimiter = ','
                    record_delimiter = '\n'
                    skip_header = 1
                )
                size_limit=10;
        "#,
        r#"
            COPY INTO mytable
                FROM @external_stage/path/to/file.csv
                FILE_FORMAT = (
                    type = CSV
                    field_delimiter = ','
                    record_delimiter = '\n'
                    skip_header = 1
                )
                size_limit=10;
        "#,
        r#"
            COPY INTO mytable
                FROM @external_stage/path/to/dir/
                FILE_FORMAT = (
                    type = CSV
                    field_delimiter = ','
                    record_delimiter = '\n'
                    skip_header = 1
                )
                size_limit=10;
        "#,
        r#"
            COPY INTO mytable
                FROM @external_stage/path/to/file.csv
                FILE_FORMAT = (
                    type = CSV
                    field_delimiter = ','
                    record_delimiter = '\n'
                    skip_header = 1
                )
                force=true;
        "#,
        r#"
            COPY INTO mytable
                FROM 's3://bucket/path/to/data.csv'
                FILE_FORMAT = (
                    type = CSV
                    field_delimiter = ','
                    record_delimiter = '\n'
                    skip_header = 1
                )
                size_limit=10
                disable_variant_check=true;
        "#,
        r#"
            COPY INTO books FROM 's3://databend/books.csv'
                CONNECTION = (
                    ENDPOINT_URL = 'http://localhost:9000/',
                    ACCESS_KEY_ID = 'ROOTUSER',
                    SECRET_ACCESS_KEY = 'CHANGEME123',
                    region = 'us-west-2'
                )
                FILE_FORMAT = (type = CSV);
        "#,
        // We used to support COPY FROM a quoted at string
        // r#"
        //     COPY INTO mytable
        //         FROM '@external_stage/path/to/file.csv'
        //         FILE_FORMAT = (
        //             type = 'CSV'
        //             field_delimiter = ','
        //             record_delimiter = '\n'
        //             skip_header = 1
        //         )
        //         size_limit=10;
        // "#,
        r#"CALL system$test(a)"#,
        r#"CALL system$test('a')"#,
        r#"show settings like 'enable%' limit 1"#,
        r#"show settings where name='max_memory_usage' limit 1"#,
        r#"show functions like 'today%' limit 1"#,
        r#"show functions where name='to_day_of_year' limit 1"#,
        r#"show user functions like 'isnot%'"#,
        r#"show engines like 'FU%' limit 1"#,
        r#"show engines where engine='MEMORY' limit 1"#,
        r#"show metrics like '%parse%' limit 1"#,
        r#"show metrics where metric='session_connect_numbers' limit 1"#,
        r#"show table_functions like 'fuse%' limit 1"#,
        r#"show table_functions where name='fuse_snapshot' limit 1"#,
        r#"show indexes like 'test%' limit 1"#,
        r#"show indexes where name='test_idx' limit 1"#,
        r#"PRESIGN @my_stage"#,
        r#"PRESIGN @my_stage/path/to/dir/"#,
        r#"PRESIGN @my_stage/path/to/file"#,
        r#"PRESIGN @my_stage/my\ file.csv"#,
        r#"PRESIGN @my_stage/\"file\".csv"#,
        r#"PRESIGN @my_stage/\'file\'.csv"#,
        r#"PRESIGN @my_stage/\\file\\.csv"#,
        r#"PRESIGN DOWNLOAD @my_stage/path/to/file"#,
        r#"PRESIGN UPLOAD @my_stage/path/to/file EXPIRE=7200"#,
        r#"PRESIGN UPLOAD @my_stage/path/to/file EXPIRE=7200 CONTENT_TYPE='application/octet-stream'"#,
        r#"PRESIGN UPLOAD @my_stage/path/to/file CONTENT_TYPE='application/octet-stream' EXPIRE=7200"#,
        r#"drop catalog if exists ctl;"#,
        r#"GRANT all ON stage s1 TO a;"#,
        r#"GRANT read ON stage s1 TO a;"#,
        r#"GRANT write ON stage s1 TO a;"#,
        r#"REVOKE write ON stage s1 FROM a;"#,
        r#"GRANT all ON UDF a TO 'test-grant';"#,
        r#"GRANT usage ON UDF a TO 'test-grant';"#,
        r#"REVOKE usage ON UDF a FROM 'test-grant';"#,
        r#"REVOKE all ON UDF a FROM 'test-grant';"#,
        r#"GRANT all ON warehouse a TO role 'test-grant';"#,
        r#"GRANT usage ON warehouse a TO role 'test-grant';"#,
        r#"REVOKE usage ON warehouse a FROM role 'test-grant';"#,
        r#"REVOKE all ON warehouse a FROM role 'test-grant';"#,
        r#"SHOW GRANTS ON TABLE db1.tb1;"#,
        r#"SHOW GRANTS ON DATABASE db;"#,
        r#"SHOW GRANTS ON CONNECTION c1;"#,
        r#"UPDATE db1.tb1 set a = a + 1, b = 2 WHERE c > 3;"#,
        r#"select $abc + 3"#,
        r#"select IDENTIFIER($abc)"#,
        r#"SET max_threads = 10;"#,
        r#"SET max_threads = 10*2;"#,
        r#"SET global (max_threads, max_memory_usage) = (10*2, 10*4);"#,
        r#"UNSET max_threads;"#,
        r#"UNSET session max_threads;"#,
        r#"UNSET (max_threads, sql_dialect);"#,
        r#"UNSET session (max_threads, sql_dialect);"#,
        r#"SET variable a = 3"#,
        r#"show variables"#,
        r#"show variables like 'v%'"#,
        r#"SET variable a = select 3"#,
        r#"SET variable a = (select max(number) from numbers(10))"#,
        r#"select $1 FROM '@my_stage/my data/'"#,
        r#"
            SELECT t.c1 FROM @stage1/dir/file
                ( file_format => 'PARQUET', FILES => ('file1', 'file2')) t;
        "#,
        r#"
            select table0.c1, table1.c2 from
                @stage1/dir/file ( FILE_FORMAT => 'parquet', FILES => ('file1', 'file2')) table0
                left join table1;
        "#,
        r#"SELECT c1 FROM 's3://test/bucket' (PATTERN => '*.parquet', connection => (ENDPOINT_URL = 'xxx')) t;"#,
        r#"
            CREATE FILE FORMAT my_csv
                type = CSV field_delimiter = ',' record_delimiter = '\n' skip_header = 1;
        "#,
        r#"
            CREATE OR REPLACE FILE FORMAT my_csv
                type = CSV field_delimiter = ',' record_delimiter = '\n' skip_header = 1;
        "#,
        r#"
            CREATE FILE FORMAT my_csv_encoding
                type = CSV encoding = 'utf8' encoding_error_mode = 'replace';
        "#,
        r#"SHOW FILE FORMATS"#,
        r#"DROP FILE FORMAT my_csv"#,
        r#"SELECT * FROM t GROUP BY all"#,
        r#"SELECT * FROM t GROUP BY a, b, c, d"#,
        r#"SELECT * FROM t GROUP BY GROUPING SETS (a, b, c, d)"#,
        r#"SELECT * FROM t GROUP BY GROUPING SETS (a, b, (c, d))"#,
        r#"SELECT * FROM t GROUP BY GROUPING SETS ((a, b), (c), (d, e))"#,
        r#"SELECT * FROM t GROUP BY GROUPING SETS ((a, b), (), (d, e))"#,
        r#"SELECT * FROM t GROUP BY CUBE (a, b, c)"#,
        r#"SELECT * FROM t GROUP BY ROLLUP (a, b, c)"#,
        r#"SELECT * FROM t GROUP BY a, ROLLUP (b, c)"#,
        r#"SELECT * FROM t GROUP BY GROUPING SETS ((a, b)), a, ROLLUP (b, c)"#,
        r#"CREATE MASKING POLICY email_mask AS (val STRING) RETURNS STRING -> CASE WHEN current_role() IN ('ANALYST') THEN VAL ELSE '*********'END comment = 'this is a masking policy'"#,
        r#"DESC MASKING POLICY email_mask"#,
        r#"DROP MASKING POLICY IF EXISTS email_mask"#,
        r#"REFRESH VIRTUAL COLUMN FOR t"#,
        r#"VACUUM VIRTUAL COLUMN FROM t"#,
        r#"CREATE NETWORK POLICY mypolicy ALLOWED_IP_LIST=('192.168.10.0/24') BLOCKED_IP_LIST=('192.168.10.99') COMMENT='test'"#,
        r#"CREATE OR REPLACE NETWORK POLICY mypolicy ALLOWED_IP_LIST=('192.168.10.0/24') BLOCKED_IP_LIST=('192.168.10.99') COMMENT='test'"#,
        r#"ALTER NETWORK POLICY mypolicy SET ALLOWED_IP_LIST=('192.168.10.0/24','192.168.255.1') BLOCKED_IP_LIST=('192.168.1.99') COMMENT='test'"#,
        r#"SHOW PASSWORD POLICIES LIKE 'p%'"#,
        // dynamic tables
        r#"CREATE DYNAMIC TABLE `db``name`.`table``name` (`col``name` BIGINT) AS SELECT id FROM src"#,
        r#"REFRESH DYNAMIC TABLE db.dt"#,
        r#"CREATE DYNAMIC TABLE dt AS SELECT a.id FROM a JOIN b ON a.id = b.id"#,
        r#"CREATE DYNAMIC TABLE dt AS SELECT id FROM a"#,
        r#"CREATE DYNAMIC TABLE dt TARGET_LAG = 10 MINUTE AS SELECT id FROM a"#,
        r#"CREATE DYNAMIC TABLE dt TARGET_LAG = DOWNSTREAM AS SELECT id FROM a"#,
        // INITIALIZE is a generic table option, not a dynamic table option; the binder rejects it.
        r#"CREATE DYNAMIC TABLE dt INITIALIZE = ON_CREATE AS SELECT id FROM a"#,
        r#"
            CREATE OR REPLACE DYNAMIC TABLE db.MyDynamic LIKE t
                TARGET_LAG = 10 SECOND
                WAREHOUSE = 'MyWarehouse'
                COMMENT = 'This is test dynamic table'
            AS
                SELECT * FROM t
        "#,
        r#"
            CREATE DYNAMIC TABLE IF NOT EXISTS db.MyDynamic (a int, b string)
                TARGET_LAG = 10 MINUTE
                WAREHOUSE = 'MyWarehouse'
                COMMENT = 'This is test dynamic table'
            AS
                SELECT * FROM t
        "#,
        r#"
            CREATE DYNAMIC TABLE db.MyDynamic (a int, b string)
                CLUSTER BY (a)
                TARGET_LAG = 10 HOUR
                COMMENT = 'This is test dynamic table'
                STORAGE_FORMAT = 'native'
            AS
                SELECT c, d FROM t
        "#,
        r#"
            CREATE TRANSIENT DYNAMIC TABLE IF NOT EXISTS MyDynamic (a int, b string)
                CLUSTER BY (a)
                TARGET_LAG = 10 DAY
            AS
                SELECT avg(a), d FROM t GROUP BY d
        "#,
        r#"
            CREATE TRANSIENT DYNAMIC TABLE IF NOT EXISTS MyDynamic (a int, b string)
                CLUSTER BY (a)
                TARGET_LAG = DOWNSTREAM
            AS
                SELECT avg(a), d FROM db.t GROUP BY d
        "#,
        // tasks
        r#"CREATE TASK IF NOT EXISTS MyTask1 WAREHOUSE = 'MyWarehouse' SCHEDULE = 15 MINUTE SUSPEND_TASK_AFTER_NUM_FAILURES = 3 ERROR_INTEGRATION = 'notification_name' COMMENT = 'This is test task 1' DATABASE = 'target', TIMEZONE = 'America/Los Angeles' AS SELECT * FROM MyTable1"#,
        r#"CREATE TASK IF NOT EXISTS MyTask1 WAREHOUSE = 'MyWarehouse' SCHEDULE = 15 SECOND SUSPEND_TASK_AFTER_NUM_FAILURES = 3 COMMENT = 'This is test task 1' AS SELECT * FROM MyTable1"#,
        r#"CREATE TASK IF NOT EXISTS MyTask1 WAREHOUSE = 'MyWarehouse' SCHEDULE = 1215 SECOND SUSPEND_TASK_AFTER_NUM_FAILURES = 3 COMMENT = 'This is test task 1' AS SELECT * FROM MyTable1"#,
        r#"CREATE TASK IF NOT EXISTS MyTask1 COMMENT = '123' SCHEDULE = 1215 SECOND WAREHOUSE = 'MyWarehouse' SUSPEND_TASK_AFTER_NUM_FAILURES = 3 AS SELECT * FROM MyTable1"#,
        r#"CREATE TASK IF NOT EXISTS MyTask1 SCHEDULE = USING CRON '0 6 * * *' 'America/Los_Angeles' COMMENT = 'serverless + cron' AS insert into t (c1, c2) values (1, 2), (3, 4)"#,
        r#"CREATE TASK IF NOT EXISTS MyTask1 SCHEDULE = USING CRON '0 12 * * *' AS copy into streams_test.paper_table from @stream_stage FILE_FORMAT = (TYPE = PARQUET) PURGE=true"#,
        r#"CREATE TASK IF NOT EXISTS MyTask1 SCHEDULE = USING CRON '0 13 * * *' AS COPY INTO @my_internal_stage FROM canadian_city_population FILE_FORMAT = (TYPE = PARQUET)"#,
        r#"COPY INTO @my_internal_stage/minimal.csv FROM canadian_city_population FILE_FORMAT = (TYPE = CSV QUOTE_STYLE = quote_minimal OUTPUT_HEADER = true)"#,
        r#"CREATE TASK IF NOT EXISTS MyTask1 AFTER 'task2', 'task3' WHEN SYSTEM$GET_PREDECESSOR_RETURN_VALUE('task_name') != 'VALIDATION' AS VACUUM TABLE t"#,
        r#"CREATE TASK IF NOT EXISTS MyTask1 DATABASE = 'target', TIMEZONE = 'America/Los Angeles'  AS VACUUM TABLE t"#,
        r#"
            CREATE TASK IF NOT EXISTS MyTask1 DATABASE = 'target', TIMEZONE = 'America/Los Angeles' as
                BEGIN
                begin;
                insert into t values('a;');
                delete from t where c = ';';
                vacuum table t;
                merge into t using s on t.id = s.id when matched then update *;
                commit;
                END
        "#,
        r#"
            CREATE TASK IF NOT EXISTS merge_task WAREHOUSE = 'test-parser' SCHEDULE = 1 SECOND
            AS BEGIN
            MERGE INTO t USING s ON t.c = s.c
                WHEN MATCHED THEN
                UPDATE
                    *
                    WHEN NOT MATCHED THEN
                INSERT
                    *;
            END"#,
        r#"CREATE TASK IF NOT EXISTS merge_task WAREHOUSE = 'test-parser' SCHEDULE = 1 SECOND
            AS BEGIN
            MERGE INTO t USING s ON t.c = s.c
                WHEN MATCHED THEN
                UPDATE
                    *
                    WHEN NOT MATCHED THEN
                INSERT values('a;', 1, "str");
            END
        "#,
        r#"
            MERGE /*+ SET_VAR(max_threads=1) */ INTO tgt t USING src s ON t.id = s.id
                WHEN MATCHED AND s.v > 10 THEN
                    UPDATE SET v = s.v, updated_at = s.v
                WHEN NOT MATCHED AND s.v > 0 THEN
                    INSERT (id, v) VALUES (s.id, s.v);
        "#,
        r#"ALTER TASK MyTask1 RESUME"#,
        r#"ALTER TASK MyTask1 SUSPEND"#,
        r#"ALTER TASK MyTask1 ADD AFTER 'task2', 'task3'"#,
        r#"ALTER TASK MyTask1 REMOVE AFTER 'task2'"#,
        r#"ALTER TASK MyTask1 SET WAREHOUSE= 'MyWarehouse' SCHEDULE = USING CRON '0 6 * * *' 'America/Los_Angeles' COMMENT = 'serverless + cron'"#,
        r#"ALTER TASK MyTask1 SET WAREHOUSE= 'MyWarehouse' SCHEDULE = 13 MINUTE SUSPEND_TASK_AFTER_NUM_FAILURES = 10 COMMENT = 'serverless + cron'"#,
        r#"ALTER TASK MyTask1 SET SCHEDULE = 5 SECOND WAREHOUSE='MyWarehouse' SUSPEND_TASK_AFTER_NUM_FAILURES = 10 COMMENT = 'serverless + cron'"#,
        r#"ALTER TASK MyTask1 SET DATABASE='newDB', TIMEZONE='America/Los_Angeles'"#,
        r#"ALTER TASK MyTask1 SET ERROR_INTEGRATION = 'candidate_notifictaion'"#,
        r#"ALTER TASK MyTask2 MODIFY AS SELECT CURRENT_VERSION()"#,
        r#"
            ALTER TASK MyTask2 MODIFY AS
            BEGIN
              begin;
              insert into t values('a;');
              delete from t where c = ';';
              vacuum table t;
              merge into t using s on t.id = s.id when matched then update *;
              commit;
            END
        "#,
        r#"ALTER TASK MyTask1 MODIFY WHEN SYSTEM$GET_PREDECESSOR_RETURN_VALUE('task_name') != 'VALIDATION'"#,
        r#"DROP TASK MyTask1"#,
        r#"SHOW TASKS"#,
        r#"EXECUTE TASK MyTask"#,
        r#"DESC TASK MyTask"#,
        r#"CREATE CONNECTION IF NOT EXISTS my_conn STORAGE_TYPE='s3'"#,
        r#"CREATE CONNECTION IF NOT EXISTS my_conn STORAGE_TYPE='s3' any_arg='any_value'"#,
        r#"CREATE OR REPLACE CONNECTION my_conn STORAGE_TYPE='s3' any_arg='any_value'"#,
        r#"DROP CONNECTION IF EXISTS my_conn;"#,
        r#"DESC CONNECTION my_conn;"#,
        r#"SHOW CREATE CONNECTION my_conn;"#,
        r#"SHOW CONNECTIONS;"#,
        r#"SHOW LOCKS IN ACCOUNT"#,
        r#"SHOW STATISTICS FROM TABLE test_db.test"#,
        r#"DROP INVERTED INDEX IF EXISTS idx2 ON test_db.test"#,
        r#"SHOW VIRTUAL COLUMNS FROM test FROM test_db LIKE 'v%'"#,
        // pipes
        r#"CREATE PIPE IF NOT EXISTS MyPipe1 AUTO_INGEST = TRUE COMMENT = 'This is test pipe 1' AS COPY INTO MyTable1 FROM '@~/MyStage1' FILE_FORMAT = (TYPE = 'CSV')"#,
        r#"CREATE PIPE pipe1 AS COPY INTO db1.MyTable1 FROM @~/mybucket/data.csv"#,
        r#"ALTER PIPE mypipe REFRESH"#,
        r#"ALTER PIPE mypipe REFRESH PREFIX='d1/'"#,
        r#"ALTER PIPE mypipe REFRESH PREFIX='d1/' MODIFIED_AFTER='2018-07-30T13:56:46-07:00'"#,
        r#"ALTER PIPE mypipe SET PIPE_EXECUTION_PAUSED = true"#,
        r#"DROP PIPE mypipe"#,
        r#"DESC PIPE mypipe"#,
        // notification
        r#"CREATE NOTIFICATION INTEGRATION IF NOT EXISTS SampleNotification type = webhook enabled = true webhook = (url = 'https://example.com', method = 'GET', authorization_header = 'bearer auth')"#,
        r#"CREATE NOTIFICATION INTEGRATION SampleNotification type = webhook enabled = true webhook = (url = 'https://example.com') COMMENT = 'notify'"#,
        r#"ALTER NOTIFICATION INTEGRATION SampleNotification SET enabled = true"#,
        r#"ALTER NOTIFICATION INTEGRATION SampleNotification SET webhook = (url = 'https://example.com')"#,
        r#"ALTER NOTIFICATION INTEGRATION SampleNotification SET comment = '1'"#,
        r#"CREATE NOTIFICATION INTEGRATION SampleNotification type = webhook enabled = true webhook = (url = 'https://example.com', method = 'POST') webhook_body_template = '{"msg_type":"text","content":{"text":"DATABEND_WEBHOOK_MESSAGE"}}' COMMENT = 'notify'"#,
        r#"ALTER NOTIFICATION INTEGRATION SampleNotification SET WEBHOOK_BODY_TEMPLATE = '{"text":"DATABEND_WEBHOOK_MESSAGE"}'"#,
        r#"ALTER NOTIFICATION INTEGRATION SampleNotification SET WEBHOOK_BODY_TEMPLATE = '{"text":"it\'s DATABEND_WEBHOOK_MESSAGE","path":"C:\\tmp"}'"#,
        r#"ALTER NOTIFICATION INTEGRATION SampleNotification UNSET WEBHOOK_BODY_TEMPLATE"#,
        r#"DROP NOTIFICATION INTEGRATION SampleNotification"#,
        r#"DESC NOTIFICATION INTEGRATION SampleNotification"#,
        "--各环节转各环节转各环节转各环节转各\n  select 34343",
        "-- 96477300355	31379974136	3.074486292973661\nselect 34343",
        "-- xxxxx\n  select 34343;",
        r#"/**/ select 1;"#,
        r#"/***不正常，注释后面多了个星号**/ select 1;"#,
        r#"/* outer /* inner */ select 1;"#,
        r#"/* outer /* inner **/ select 1;"#,
        r#"REMOVE @t;"#,
        r#"SELECT sum(d) OVER (w) FROM e;"#,
        r#"SELECT first_value(d) OVER (w) FROM e;"#,
        r#"SELECT first_value(d) ignore nulls OVER (w) FROM e;"#,
        r#"SELECT first_value(d) respect nulls OVER (w) FROM e;"#,
        r#"SELECT sum(d) IGNORE NULLS OVER (w) FROM e;"#,
        r#"SELECT sum(d) OVER w FROM e WINDOW w AS (PARTITION BY f ORDER BY g);"#,
        r#"SELECT number, rank() OVER (PARTITION BY number % 3 ORDER BY number)
  FROM numbers(10) where number > 10 and number > 9 and number > 8;"#,
        r#"GRANT OWNERSHIP ON d20_0014.* TO ROLE 'd20_0015_owner';"#,
        r#"GRANT OWNERSHIP ON d20_0014.t TO ROLE 'd20_0015_owner';"#,
        r#"GRANT OWNERSHIP ON STAGE s1 TO ROLE 'd20_0015_owner';"#,
        r#"GRANT OWNERSHIP ON WAREHOUSE w1 TO ROLE 'd20_0015_owner';"#,
        r#"GRANT OWNERSHIP ON UDF f1 TO ROLE 'd20_0015_owner';"#,
        r#"attach table t 's3://a' connection=(access_key_id ='x' secret_access_key ='y' endpoint_url='http://127.0.0.1:9900')"#,
        r#"CREATE FUNCTION IF NOT EXISTS isnotempty AS(p) -> not(is_null(p));"#,
        r#"CREATE FUNCTION IF NOT EXISTS isnotempty AS(p INT) -> not(is_null(p));"#,
        r#"CREATE OR REPLACE FUNCTION isnotempty_test_replace AS(p) -> not(is_null(p))  DESC = 'This is a description';"#,
        r#"CREATE OR REPLACE FUNCTION isnotempty_test_replace (p STRING) RETURNS BOOL AS $$ not(is_null(p)) $$;"#,
        r#"CREATE FUNCTION binary_reverse (BINARY) RETURNS BINARY LANGUAGE python HANDLER = 'binary_reverse' ADDRESS = 'http://0.0.0.0:8815';"#,
        r#"CREATE FUNCTION binary_reverse (arg0 BINARY) RETURNS BINARY LANGUAGE python HANDLER = 'binary_reverse' ADDRESS = 'http://0.0.0.0:8815';"#,
        r#"CREATE FUNCTION binary_reverse (BINARY) RETURNS BINARY LANGUAGE python HANDLER = 'binary_reverse' HEADERS = ('X-Authorization' = '123') ADDRESS = 'http://0.0.0.0:8815';"#,
        r#"CREATE FUNCTION binary_reverse_table () RETURNS TABLE (c1 int) AS $$ select * from binary_reverse $$;"#,
        r#"ALTER FUNCTION binary_reverse (BINARY) RETURNS BINARY LANGUAGE python HANDLER = 'binary_reverse' ADDRESS = 'http://0.0.0.0:8815';"#,
        r#"CREATE OR REPLACE FUNCTION binary_reverse (BINARY) RETURNS BINARY LANGUAGE python HANDLER = 'binary_reverse' ADDRESS = 'http://0.0.0.0:8815';"#,
        r#"CREATE file format my_orc type = orc"#,
        r#"CREATE file format my_orc type = orc missing_field_as=field_default"#,
        r#"CREATE file format my_orc type = orc missing_field_as='field_default'"#,
        r#"CREATE STAGE s file_format=(record_delimiter='\n' escape='\\');"#,
        r#"
            create or replace function addone(int)
            returns int
            language python
            handler = 'addone_py'
            as
            $$
            def addone_py(i):
            return i+1
            $$;
        "#,
        r#"
            create or replace function addone(int)
            returns int
            language python
            imports = ('@ss/abc')
            packages = ('numpy', 'pandas')
            handler = 'addone_py'
            as '@data/abc/a.py';
        "#,
        r#"DROP FUNCTION binary_reverse;"#,
        r#"DROP FUNCTION isnotempty;"#,
        r#"CREATE FUNCTION IF NOT EXISTS my_agg (INT) STATE { s STRING } RETURNS BOOLEAN LANGUAGE javascript ADDRESS = 'http://0.0.0.0:8815';"#,
        r#"CREATE FUNCTION IF NOT EXISTS my_agg (INT) STATE { s STRING, i INT NOT NULL } RETURNS BOOLEAN LANGUAGE javascript AS 'some code';"#,
        r#"CREATE FUNCTION IF NOT EXISTS my_agg (a INT) STATE { s STRING } RETURNS BOOLEAN LANGUAGE javascript ADDRESS = 'http://0.0.0.0:8815';"#,
        r#"CREATE FUNCTION IF NOT EXISTS my_agg (a INT) STATE { s STRING, i INT NOT NULL } RETURNS BOOLEAN LANGUAGE javascript AS 'some code';"#,
        r#"ALTER FUNCTION my_agg (INT) STATE { s STRING } RETURNS BOOLEAN LANGUAGE javascript AS 'some code';"#,
        r#"
            EXECUTE IMMEDIATE
            $$
            BEGIN
                LOOP
                    RETURN 1;
                END LOOP;
            END;
            $$
        "#,
        r#"
            with
            abc as (
                select
                    id, uid, eid, match_id, created_at, updated_at
                from (
                    select * from ddd.ccc where score > 0 limit 10
                )
                qualify row_number() over(partition by uid,eid order by updated_at desc) = 1
            )
            select * from abc;
        "#,
        // Stored Procedure
        r#"describe PROCEDURE p1()"#,
        r#"describe PROCEDURE p1(string, timestamp)"#,
        r#"drop PROCEDURE p1()"#,
        r#"drop PROCEDURE if exists p1()"#,
        r#"drop PROCEDURE p1(int, string)"#,
        r#"call PROCEDURE p1()"#,
        r#"call PROCEDURE p1(1, 'x', '2022-02-02'::Date)"#,
        r#"show PROCEDURES like 'p1%'"#,
        r#"create or replace PROCEDURE p1() returns string not null language sql comment = 'test' as $$
            BEGIN
                LET sum := 0;
                FOR x IN SELECT * FROM numbers(100) DO
                    sum := sum + x.number;
                END FOR;
                RETURN sum;
            END;
            $$;"#,
        r#"create PROCEDURE if not exists p1() returns string not null language sql comment = 'test' as $$
            BEGIN
                LET sum := 0;
                FOR x IN SELECT * FROM numbers(100) DO
                    sum := sum + x.number;
                END FOR;
                RETURN sum;
            END;
            $$;"#,
        r#"create PROCEDURE p1() returns string not null language sql comment = 'test' as $$
            BEGIN
                LET sum := 0;
                FOR x IN SELECT * FROM numbers(100) DO
                    sum := sum + x.number;
                END FOR;
                RETURN sum;
            END;
            $$;"#,
        r#"create PROCEDURE p1(a int, b string) returns string not null language sql comment = 'test' as $$
            BEGIN
                LET sum := 0;
                FOR x IN SELECT * FROM numbers(100) DO
                    sum := sum + x.number;
                END FOR;
                RETURN sum;
            END;
            $$;"#,
        r#"create PROCEDURE p1() returns table(a string not null, b int null) language sql comment = 'test' as $$
            BEGIN
                LET sum := 0;
                FOR x IN SELECT * FROM numbers(100) DO
                    sum := sum + x.number;
                END FOR;
                RETURN sum;
            END;
            $$;"#,
        r#"DROP SEQUENCE IF EXISTS seq"#,
        r#"CREATE SEQUENCE seq comment='test'"#,
        r#"CREATE SEQUENCE seq start = 20 INCREMENT = 100 comment='test'"#,
        r#"CREATE SEQUENCE seq start WITH 20 INCREMENT BY 100 comment='test'"#,
        r#"DESCRIBE SEQUENCE seq"#,
        r#"SHOW SEQUENCES LIKE '%seq%'"#,
        r#"ALTER TABLE p1 CONNECTION=(CONNECTION_NAME='test')"#,
        r#"ALTER table t connection=(access_key_id ='x' secret_access_key ='y' endpoint_url='http://127.0.0.1:9900')"#,
        // row policy
        r#"create row access policy rap_it as (empl_id varchar) returns boolean ->
          case
              when 'it_admin' = current_role() then true
              else false
          end"#,
        r#"create row access policy if not exists rap_sales_manager_regions_1 as (sales_region varchar) returns boolean ->
            'sales_executive_role' = current_role()
              or exists (
                    select 1 from salesmanagerregions
                      where sales_manager = current_role()
                        and region = sales_region
        )"#,
        r#"DROP row access policy IF EXISTS r1"#,
        r#"desc row access policy r1"#,
        r#"GRANT CREATE ROW ACCESS POLICY ON *.* TO USER a;"#,
        r#"GRANT APPLY ROW ACCESS POLICY ON *.* TO USER a;"#,
        r#"GRANT APPLY ON ROW ACCESS POLICY ssn_mask TO ROLE 'human_resources'"#,
        r#"GRANT OWNERSHIP ON  ROW ACCESS POLICY mask_phone TO ROLE 'role_mask_apply'"#,
        r#"SHOW GRANTS ON ROW ACCESS POLICY ssn_mask"#,
        // tag
        r#"create tag if not exists tag_a ALLOWED_VALUES = ('dev', 'prod') COMMENT = 'environment tag'"#,
        r#"drop tag if exists tag_a"#,
        r#"show tags like 'tag%' limit 5"#,
    ];

    for case in cases {
        let src = unindent::unindent(case);
        let src = src.trim();
        let tokens = tokenize_sql(src).unwrap();
        let (stmt, fmt) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
        if matches!(
            stmt,
            Statement::CreateDynamicTable(_) | Statement::RefreshDynamicTable(_)
        ) {
            let formatted = stmt.to_string();
            let tokens = tokenize_sql(&formatted).unwrap();
            let (reparsed, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
            assert_eq!(reparsed.to_string(), formatted);
        }
        writeln!(file, "---------- Input ----------").unwrap();
        writeln!(file, "{}", src).unwrap();
        writeln!(file, "---------- Output ---------").unwrap();
        writeln!(file, "{}", stmt).unwrap();
        writeln!(file, "---------- AST ------------").unwrap();
        writeln!(file, "{:#?}", stmt).unwrap();
        writeln!(file, "\n").unwrap();
        if fmt.is_some() {
            writeln!(file, "---------- FORMAT ------------").unwrap();
            writeln!(file, "{:#?}", fmt).unwrap();
        }
    }
}

#[test]
fn test_statement_error() {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("stmt-error.txt").unwrap();

    let cases = &[
        r#"create table a.b (c integer not null 1, b float(10))"#,
        r#"SET SECONDARY ROLES"#,
        // REFRESH_MODE is no longer a dynamic table option.
        r#"CREATE DYNAMIC TABLE dt REFRESH_MODE = FULL AS SELECT id FROM a"#,
        r#"create table a (c float(10))"#,
        r#"create table a (c varch)"#,
        r#"create table a (c timestamp_ntz(7))"#,
        r#"create table a (c tuple())"#,
        r#"create table a (b tuple(c int, uint64));"#,
        r#"CREATE TABLE t(c1 NULLABLE(int) NOT NULL);"#,
        r#"create table a (c1 decimal(38), c2 int) partition by ();"#,
        r#"CREATE TABLE t(c1 int, c2 int) partition by (c1, c2) PROPERTIES ("read.split.target-size"='134217728', "read.split.metadata-target-size"=33554432);"#,
        r#"drop table if a.b"#,
        r#"show table"#,
        r#"show column"#,
        r#"show function"#,
        r#"show database"#,
        r#"create table if test"#,
        r#"truncate table a.b.c.d"#,
        r#"insert table t select * from t2;"#,
        r#"truncate a"#,
        r#"drop a"#,
        r#"insert into t format"#,
        r#"show tables format"#,
        r#"alter database system x rename to db"#,
        r#"create user 'test-e' identified bi 'password';"#,
        r#"create user 'test-e'@'localhost' identified by 'password';"#,
        r#"drop usar if exists 'test-j';"#,
        r#"alter user 'test-e' identifies by 'new-password';"#,
        r#"create role 'test'@'%';"#,
        r#"drop role 'test'@'%';"#,
        r#"create role `a"a`"#,
        r#"create role `a'a`"#,
        r#"create role `a\ba`"#,
        r#"create role `a\fa`"#,
        r#"drop role `a\fa`"#,
        r#"SHOW GRANT FOR ROLE 'role1';"#,
        r#"GRANT ROLE 'test' TO ROLE test-user;"#,
        r#"GRANT SELECT, ALL PRIVILEGES, CREATE ON * TO 'test-grant';"#,
        r#"GRANT SELECT, CREATE ON *.c TO 'test-grant';"#,
        r#"GRANT select ON UDF a TO 'test-grant';"#,
        r#"REVOKE SELECT, CREATE, ALL PRIVILEGES ON * FROM 'test-grant';"#,
        r#"REVOKE SELECT, CREATE ON * TO 'test-grant';"#,
        r#"COPY INTO mytable FROM 's3://bucket' CONECTION= ();"#, // typos:disable-line
        r#"COPY INTO mytable FROM @mystage CONNECTION = ();"#,
        r#"COPY INTO mytable FROM @mystage SORTED_BY_CLUSTER_KEY = (k);"#,
        r#"COPY INTO @stage/path FROM mytable PARTITION BY concat('p=', id);"#,
        r#"CALL system$test"#,
        r#"CALL system$test(a"#,
        r#"show settings ilike 'enable%'"#,
        r#"PRESIGN INVALID @my_stage/path/to/file"#,
        r#"show columns from db1.t from ctl.db"#,
        r#"SELECT c a as FROM t"#,
        r#"SELECT c a as b FROM t"#,
        r#"SELECT top -1 c a as b FROM t"#,
        r#"SELECT top c a as b FROM t"#,
        r#"SELECT * FROM t GROUP BY GROUPING SETS a, b"#,
        r#"SELECT * FROM t GROUP BY GROUPING SETS ()"#,
        r#"select * from aa.bb limit 10 order by bb;"#,
        r#"select * from aa.bb offset 10 order by bb;"#,
        r#"select * from aa.bb offset 10 limit 1;"#,
        r#"select * from aa.bb order by a order by b;"#,
        r#"select * from aa.bb offset 10 offset 20;"#,
        r#"select * from aa.bb limit 10 limit 20;"#,
        r#"select * from aa.bb limit 10,2 offset 2;"#,
        r#"select * from aa.bb limit 10,2,3;"#,
        r#"create sequence s start x'10'"#,
        r#"with a as (select 1) with b as (select 2) select * from aa.bb;"#,
        r#"with as t2(tt) as (select a from t) select t2.tt from t2"#,
        r#"copy into t1 from "" FILE"#,
        r#"select $1 from @data/csv/books.csv (file_format => 'aa' bad_arg => 'x', pattern => 'bb')"#,
        r#"copy into t1 from "" FILE_FORMAT"#,
        r#"copy into t1 from "" FILE_FORMAT = "#,
        r#"copy into t1 from "" FILE_FORMAT = ("#,
        r#"copy into t1 from "" FILE_FORMAT = (TYPE"#,
        r#"copy into t1 from "" FILE_FORMAT = (TYPE ="#,
        r#"copy into t1 from "" FILE_FORMAT = (TYPE ="#,
        r#"COPY INTO t1 FROM "" PATTERN = '.*[.]csv' FILE_FORMAT = (type = TEXT field_delimiter = '\t' skip_headerx = 0);"#,
        r#"COPY INTO mytable
                FROM @my_stage
                FILE_FORMAT = (
                    type = CSV,
                    error_on_column_count_mismatch = 1
                )"#,
        r#"CREATE CONNECTION IF NOT EXISTS my_conn"#,
        r#"select $0 from t1"#,
        r#"GRANT OWNERSHIP, SELECT ON d20_0014.* TO ROLE 'd20_0015_owner';"#,
        r#"GRANT OWNERSHIP ON d20_0014.* TO USER A;"#,
        r#"REVOKE OWNERSHIP, SELECT ON d20_0014.* FROM ROLE 'd20_0015_owner';"#,
        r#"REVOKE OWNERSHIP ON d20_0014.* FROM USER A;"#,
        r#"REVOKE OWNERSHIP ON d20_0014.* FROM ROLE A;"#,
        r#"GRANT OWNERSHIP ON *.* TO ROLE 'd20_0015_owner';"#,
        r#"CREATE FUNCTION IF NOT EXISTS isnotempty AS(p) -> not(is_null(p)"#,
        r#"CREATE FUNCTION my_agg (INT) STATE { s STRING } RETURNS BOOLEAN LANGUAGE javascript HANDLER = 'my_agg' ADDRESS = 'http://0.0.0.0:8815';"#,
        // typos:ignore-next-line
        r#"CREATE FUNCTION my_agg (INT) STATE { s STRIN } RETURNS BOOLEAN LANGUAGE javascript ADDRESS = 'http://0.0.0.0:8815';"#,
        r#"drop table :a"#,
        r#"drop table IDENTIFIER(a)"#,
        r#"drop table IDENTIFIER(:a)"#,
        r#"SHOW GRANTS ON task t1;"#,
        // Stored Procedure
        r#"desc procedure p1"#,
        r#"desc procedure p1(array, c int)"#,
        r#"drop procedure p1"#,
        r#"drop procedure p1(a int)"#,
        r#"call procedure p1"#,
        r#"create PROCEDURE p1() returns table(string not null, int null) language sql comment = 'test' as $$
            BEGIN
                LET sum := 0;
                FOR x IN SELECT * FROM numbers(100) DO
                    sum := sum + x.number;
                END FOR;
                RETURN sum;
            END;
            $$;"#,
        r#"create PROCEDURE p1(int, string) returns table(string not null, int null) language sql comment = 'test' as $$
            BEGIN
                LET sum := 0;
                FOR x IN SELECT * FROM numbers(100) DO
                    sum := sum + x.number;
                END FOR;
                RETURN sum;
            END;
            $$;"#,
        r#"copy into t1 from (select a from @data/not_exists where a = 1)"#,
        "/*SELECT * FROM t; /* old query */more code here*/ select 1;",
    ];

    for case in cases {
        let tokens = tokenize_sql(case).unwrap();
        let err = parse_sql(&tokens, Dialect::PostgreSQL).unwrap_err();
        writeln!(file, "---------- Input ----------").unwrap();
        writeln!(file, "{}", case).unwrap();
        writeln!(file, "---------- Output ---------").unwrap();
        writeln!(file, "{}", err.1).unwrap();
    }
}

#[test]
fn test_removed_syntax() {
    let cases = [
        "ALTER TABLE t CREATE BRANCH b1 AT (SNAPSHOT => '9828b23f74664ff3806f44bbc1925ea5') RETAIN 7 DAYS",
        "ALTER TABLE t DROP BRANCH b1",
        "SELECT * FROM db.t/b1",
        "INSERT INTO db.t/b1 VALUES (1)",
        "ALTER TABLE db.t/b1 ADD COLUMN a INT",
        "VACUUM TABLE t DRY RUN",
        "VACUUM TABLE t DRY RUN SUMMARY",
        "VACUUM TABLE catalog.db.t",
        "VACUUM TABLES FROM catalog.db",
        "VACUUM TABLES FROM db LIMIT 10",
        "VACUUM ALL FROM db",
        "VACUUM ALL LIMIT 10",
        "VACUUM DROP TABLE DRY RUN",
        "VACUUM DROP TABLE DRY RUN SUMMARY",
        "VACUUM DROP TABLE FROM catalog.db",
        "VACUUM DROPPED OBJECTS FROM db LIMIT 10",
        "VACUUM DROPPED OBJECTS FROM catalog.db",
        "VACUUM TEMPORARY TABLES",
        "OPTIMIZE TABLE t ALL",
        "OPTIMIZE TABLE t PURGE LIMIT 10",
        "OPTIMIZE TABLE catalog.db.t PURGE",
        "OPTIMIZE TABLE t PURGE BEFORE (SNAPSHOT => '9828b23f74664ff3806f44bbc1925ea5')",
    ];

    for case in cases {
        let tokens = tokenize_sql(case).unwrap();
        assert!(
            parse_sql(&tokens, Dialect::PostgreSQL).is_err(),
            "removed syntax should fail to parse: {case}"
        );
    }
}

#[test]
fn test_invalid_optimize_syntax() {
    let cases = [
        "OPTIMIZE TABLE t PURGE, REFRESH",
        "OPTIMIZE TABLE t LIMIT 10",
        "OPTIMIZE TABLE t COMPACT,",
        "OPTIMIZE TABLE t REFRESH INDEX ()",
        "OPTIMIZE TABLES",
        "OPTIMIZE TABLES COMPACT",
        "OPTIMIZE TABLES FROM db RECLUSTER",
    ];

    for case in cases {
        let tokens = tokenize_sql(case).unwrap();
        assert!(
            parse_sql(&tokens, Dialect::PostgreSQL).is_err(),
            "should fail to parse: {case}"
        );
    }
}

#[test]
fn test_vacuum_drop_table_legacy_limit_ignored() {
    let cases = [
        ("VACUUM DROP TABLE LIMIT 1000", "VACUUM DROP TABLE"),
        (
            "VACUUM DROP TABLE FROM db LIMIT 10",
            "VACUUM DROP TABLE FROM db",
        ),
    ];

    for (sql, expected) in cases {
        let tokens = tokenize_sql(sql).unwrap();
        let (stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
        assert!(matches!(stmt, Statement::VacuumDropTable(_)), "{sql}");
        assert_eq!(stmt.to_string(), expected, "{sql}");
    }
}

#[test]
fn test_file_format_trim_space_option() {
    let sql = r#"
        COPY INTO mytable
            FROM 's3://mybucket/data.csv'
            FILE_FORMAT = (
                type = CSV
                trim_space = true
            )
    "#;

    let tokens = tokenize_sql(sql).unwrap();
    let (stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
    let displayed = stmt.to_string().to_uppercase();
    assert!(displayed.contains("TRIM_SPACE = true".to_uppercase().as_str()));
}

#[test]
fn test_create_table_options_before_partition_by() {
    let cases = [
        "CREATE TABLE t(c INT) ENGINE=ICEBERG LOCATION='s3://bucket/path' CONNECTION_NAME='conn' PARTITION BY (c)",
        "CREATE TABLE iceberg.db.t(c INT) LOCATION='s3://bucket/path' PARTITION BY (c)",
        "CREATE TABLE t(a INT) ENGINE=FUSE ROW_PER_BLOCK=1 PARTITION BY (a)",
        "CREATE TABLE t(a INT) ROW_PER_BLOCK=1 PARTITION BY (a)",
    ];
    for sql in cases {
        let tokens = tokenize_sql(sql).unwrap();
        let (stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();

        let displayed = stmt.to_string();
        let displayed_uppercase = displayed.to_uppercase();
        let partition_pos = displayed_uppercase.find("PARTITION BY").unwrap();
        for option in ["LOCATION", "CONNECTION_NAME", "ROW_PER_BLOCK"] {
            if let Some(option_pos) = displayed_uppercase.find(option) {
                assert!(partition_pos < option_pos);
            }
        }

        let tokens = tokenize_sql(&displayed).unwrap();
        parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
    }
}

#[test]
fn test_ngram_index_accepts_float_options() {
    let cases = [
        "CREATE NGRAM INDEX idx ON t(a) false_positive_rate=0.02",
        "CREATE TABLE t(a STRING, NGRAM INDEX idx(a) false_positive_rate=0.02)",
    ];

    for sql in cases {
        let tokens = tokenize_sql(sql).unwrap();
        let (stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
        let displayed = stmt.to_string();
        assert!(displayed.contains("false_positive_rate = '0.02'"));

        let tokens = tokenize_sql(&displayed).unwrap();
        parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
    }
}

#[test]
fn test_stage_local_filesystem_uri_errors() {
    let cases = [
        (
            "create stage mystage url='/test/load/'",
            "local filesystem locations are not supported",
        ),
        (
            "create stage mystage url='file:///tmp/00_0002/'",
            "local filesystem locations are not supported",
        ),
        (
            "create stage mystage url='fs:///tmp/00_0002/'",
            "local filesystem locations are not supported",
        ),
        (
            "create stage mystage url='s3://bucket:abc/path/'",
            "invalid uri invalid port number",
        ),
    ];

    for (sql, expected) in cases {
        let tokens = tokenize_sql(sql).unwrap();
        let err = parse_sql(&tokens, Dialect::PostgreSQL).unwrap_err();
        assert!(
            err.1.contains(expected),
            "expected error to contain `{expected}`, got:\n{}",
            err.1
        );
    }
}

#[test]
fn test_raw_insert_stmt() {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("raw-insert.txt").unwrap();
    let cases = &[
        r#"insert into t (c1, c2) values (1, 2), (3, 4);"#,
        r#"insert into t (c1, c2) values (1, 2);"#,
        r#"insert into table t select * from t2;"#,
    ];

    for case in cases {
        run_parser(file, insert_stmt(true, false), case);
    }
}

#[test]
fn test_query() {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("query.txt").unwrap();
    let cases = &[
        r#"select ?"#,
        r#"select * exclude c1, b.* exclude (c2, c3, c4) from customer inner join orders on a = b limit 1"#,
        r#"select columns('abc'), columns(a -> length(a) = 3) from t"#,
        r#"select count(t.*) from t"#,
        r#"select * from customer at(offset => -10 * 30)"#,
        r#"select * from customer changes(information => default) at (stream => s) order by a, b"#,
        r#"select * from customer with consume as s"#,
        r#"select * from t12_0004 at (TIMESTAMP => 'xxxx') as t"#,
        r#"select count(t.c) from t12_0004 at (snapshot => 'xxxx') as t"#,
        r#"select * from t at (snapshot => (select snapshot_id from fuse_snapshot('db', 't') limit 1))"#,
        r#"select * from t at (snapshot => 'abc123', NO_CHECK => true)"#,
        r#"select * from t at (timestamp => '2024-01-01'::TIMESTAMP, NO_CHECK => true)"#,
        r#"select * from t at (snapshot => 'abc123', NO_CHECK => false)"#,
        r#"select * from customer inner join orders"#,
        r#"select * from customer cross join orders"#,
        r#"select * from customer inner join orders on (a = b)"#,
        r#"select * from customer inner join orders on a = b limit 1"#,
        r#"select * from customer inner join orders on a = b limit 2 offset 3"#,
        r#"select * from customer natural full join orders"#,
        r#"select * from customer natural join orders left outer join detail using (id)"#,
        r#"with t2(tt) as (select a from t) select t2.tt from t2  where t2.tt > 1"#,
        r#"with t2(tt) as materialized (select a from t) select t2.tt from t2  where t2.tt > 1"#,
        r#"with t2 as (select a from t) select t2.a from t2  where t2.a > 1"#,
        r#"with t2(tt) as materialized (select a from t), t3 as materialized (select * from t), t4 as (select a from t where a > 1) select t2.tt, t3.a, t4.a from t2, t3, t4 where t2.tt > 1"#,
        r#"with recursive t2(tt) as (select a from t1 union select tt from t2) select t2.tt from t2"#,
        r#"with t(a,b) as (values(1,1),(2,null),(null,5)) select t.a, t.b from t"#,
        r#"select c_count cc, count(*) as custdist, sum(c_acctbal) as totacctbal
            from customer, orders ODS,
                (
                    select
                        c_custkey,
                        count(o_orderkey)
                    from
                        customer left outer join orders on
                            c_custkey = o_custkey
                            and o_comment not like '%:1%:2%'
                    group by
                        c_custkey
                ) as c_orders
            group by c_count
            order by custdist desc nulls first, c_count asc, totacctbal nulls last
            limit 10, totacctbal"#,
        r#"select * from t1 union select * from t2"#,
        r#"select * from t1 except select * from t2"#,
        r#"select * from t1 union select * from t2 union select * from t3"#,
        r#"select * from t1 union select * from t2 union all select * from t3"#,
        r#"select * from (
                (SELECT f, g FROM union_fuzz_result1
                EXCEPT
                SELECT f, g FROM union_fuzz_result2)
                UNION ALL
                (SELECT f, g FROM union_fuzz_result2
                EXCEPT
                SELECT f, g FROM union_fuzz_result1)
        )"#,
        r#"select * from t1 union select * from t2 intersect select * from t3"#,
        r#"(select * from t1 union select * from t2) intersect select * from t3"#,
        r#"(select * from t1 union select * from t2) union select * from t3"#,
        r#"select * from t1 union (select * from t2 union select * from t3)"#,
        // Issue #19578: preserve parentheses in UNION queries
        r#"SELECT 1 UNION (SELECT 1 UNION SELECT 1 UNION SELECT 1)"#,
        r#"SELECT 1 UNION (SELECT 2)"#,
        r#"(SELECT 1) UNION SELECT 2"#,
        r#"(SELECT 1) UNION (SELECT 2)"#,
        r#"SELECT 1 UNION SELECT 2 UNION (SELECT 3 UNION SELECT 4)"#,
        r#"(SELECT 1 UNION SELECT 2) UNION SELECT 3"#,
        // With INTERSECT and EXCEPT
        r#"SELECT 1 INTERSECT (SELECT 1 INTERSECT SELECT 1)"#,
        r#"(SELECT 1) EXCEPT SELECT 2"#,
        // CI regressions from set_operator.test and fuzz aggregate queries
        r#"SELECT * FROM a EXCEPT SELECT * FROM b UNION ALL SELECT * FROM b EXCEPT SELECT * FROM a"#,
        r#"SELECT count() + 1 FROM (SELECT * FROM agg_fuzz_result1 EXCEPT SELECT * FROM agg_fuzz_result2 UNION ALL SELECT * FROM agg_fuzz_result2 EXCEPT SELECT * FROM agg_fuzz_result1)"#,
        // Complex cases
        r#"SELECT a FROM t1 UNION (SELECT b FROM t2 INTERSECT SELECT c FROM t3)"#,
        r#"(SELECT * FROM t1 WHERE x > 0) UNION SELECT * FROM t2"#,
        r#"SELECT * FROM ((SELECT *) EXCEPT (SELECT *)) foo"#,
        r#"SELECT * FROM (((SELECT *) EXCEPT (SELECT *))) foo"#,
        r#"SELECT * FROM (SELECT * FROM xyu ORDER BY x, y) AS xyu"#,
        r#"SELECT 'Lowest value sale' AS aggregate, * FROM quarterly_sales PIVOT(MIN(amount) FOR quarter IN (ANY ORDER BY quarter))"#,
        r#"select * from monthly_sales pivot(sum(amount) for month in ('JAN', 'FEB', 'MAR', 'APR')) order by empid"#,
        r#"select * from (select * from monthly_sales) pivot(sum(amount) for month in ('JAN', 'FEB', 'MAR', 'APR')) order by empid"#,
        r#"select * from monthly_sales pivot(sum(amount) for month in (select distinct month from monthly_sales)) order by empid"#,
        r#"select * from (select * from monthly_sales) pivot(sum(amount) for month in ((select distinct month from monthly_sales))) order by empid"#,
        r#"select * from monthly_sales_1 unpivot(sales for month in (jan as '1月', feb 'February', mar As 'MARCH', april)) order by empid"#,
        r#"select * from (select * from monthly_sales_1) unpivot(sales for month in (jan, feb, mar, april)) order by empid"#,
        r#"select * from range(1, 2)"#,
        r#"select sum(a) over w from customer window w as (partition by a order by b)"#,
        r#"select a, sum(a) over w, sum(a) over w1, sum(a) over w2 from t1 window w as (partition by a), w2 as (w1 rows current row), w1 as (w order by a) order by a"#,
        r#"SELECT * FROM ((SELECT * FROM xyu ORDER BY x, y)) AS xyu"#,
        r#"SELECT * FROM (VALUES(1,1),(2,null),(null,5)) AS t(a,b)"#,
        r#"VALUES(1,'a'),(2,'b'),(null,'c') order by col0 limit 2"#,
        // Issue #20093: PostgreSQL aggregate syntax should parse in full queries.
        r#"SELECT array_agg(a ORDER BY b) FROM (VALUES (1,4),(2,3),(3,1),(4,2)) v(a,b)"#,
        r#"SELECT array_agg(DISTINCT a ORDER BY a DESC NULLS LAST) FROM (VALUES (1),(2),(1),(3),(NULL),(2)) v(a)"#,
        r#"SELECT string_agg(DISTINCT f1::text, ',' ORDER BY f1) FROM varchar_tbl"#,
        r#"SELECT min(unique1) FILTER (WHERE unique1 > 100) FROM tenk1"#,
        r#"SELECT sum(DISTINCT four) FILTER (WHERE four::text ~ '123') FROM onek a GROUP BY ten"#,
        r#"SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY income) FROM households"#,
        r#"SELECT rank(42) WITHIN GROUP (ORDER BY score) FROM scores"#,
        r#"select * from t left join lateral(select 1) on true, lateral(select 2)"#,
        r#"select * from t, lateral flatten(input => u.col) f"#,
        r#"select * from flatten(input => parse_json('{"a":1, "b":[77,88]}'), outer => true)"#,
    ];

    for case in cases {
        run_parser(file, query, case);
    }
}

#[test]
fn test_query_error() {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("query-error.txt").unwrap();
    let cases = &[
        r#"select * from customer join where a = b"#,
        r#"from t1 select * from t2"#,
        r#"from t1 select * from t2 where a = b"#,
        r#"select * from join customer"#,
        r#"select * from customer natural inner join orders on a = b"#,
        r#"select * order a"#,
        r#"select * order"#,
        r#"select number + 5 as a, cast(number as float(255))"#,
        r#"select 1 1"#,
    ];

    for case in cases {
        run_parser(file, query, case);
    }
}

#[test]
fn test_reserved_error() {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("reserved-error.txt").unwrap();
    let cases = &[r#"CREATE OR
            REPLACE FUNCTION list_files (file_url VARCHAR, l INT) RETURNS TABLE (
            stage VARCHAR,
            relative_path VARCHAR,
            path VARCHAR,
            is_dir BOOLEAN,
            size BIGINT,
            mode VARCHAR,
            content_type VARCHAR,
            etag VARCHAR,
            truncated BOOLEAN
           ) LANGUAGE python HANDLER='list_files' address='https://example.com'"#];

    for case in cases {
        run_parser(file, statement_body, case);
    }
}

#[test]
fn test_expr() {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("expr.txt").unwrap();

    let cases = &[
        r#"a"#,
        r#"?"#,
        r#"'I''m who I\'m.'"#,
        r#"'\776 \n \t \u0053 \xaa'"#,
        r#"char(0xD0, 0xBF, 0xD1)"#,
        r#"[42, 3.5, 4., .001, 5e2, 1.925e-3, .38e+7, 1.e-01, 0xfff, x'deedbeef']"#,
        r#"123456789012345678901234567890"#,
        r#"$$ab123c$$"#,
        r#"x'123456789012345678901234567890'"#,
        r#"1e100000000000000"#,
        r#"100_100_000"#,
        r#"1_12200_00"#,
        r#".1"#,
        r#"-1"#,
        r#"(1)"#,
        r#"(1,)"#,
        r#"(1,2)"#,
        r#"(1,2,)"#,
        r#"[1]"#,
        r#"[1,]"#,
        r#"[-1]"#,
        r#"[1, 2]"#,
        r#"[1.5, -2.25, 3e2, -4E-3, 0, 007, 1_000, 5.]"#,
        r#"[-1, - 2,]"#,
        r#"[18446744073709551616, -18446744073709551616, -18446744073709551615]"#,
        r#"[0.1, -0.2][1]"#,
        r#"[1, 2] = [1, -2]"#,
        r#"[1, .5]"#,
        r#"[1, -.5]"#,
        r#"[1, 2 + 3]"#,
        r#"[1, -a]"#,
        r#"[1, --2]"#,
        r#"[1, +2]"#,
        r#"[[1]]"#,
        r#"[[1],[2]]"#,
        r#"[[[1,2,3],[4,5,6]],[[7,8,9]]][0][1][2]"#,
        r#"((1 = 1) or 1)"#,
        r#"typeof(1 + 2)"#,
        r#"- - + + - 1 + + - 2"#,
        r#"0XFF + 0xff + 0xa + x'ffff'"#,
        r#"1 - -(- - -1)"#,
        r#"1 + a * c.d"#,
        r#"number % 2"#,
        r#""t":k1.k2"#,
        r#""t":k1.k2.0"#,
        r#"t.0"#,
        r#"(NULL,).0"#,
        r#"col1 not between 1 and 2"#,
        r#"sum(col1)"#,
        r#""random"()"#,
        r#"random(distinct)"#,
        r#"covar_samp(number, number)"#,
        r#"CAST(col1 AS BIGINT UNSIGNED)"#,
        r#"TRY_CAST(col1 AS BIGINT UNSIGNED)"#,
        r#"TRY_CAST(col1 AS TUPLE(BIGINT UNSIGNED NULL, BOOLEAN))"#,
        r#"CAST(col1 AS TIMESTAMP_NTZ(3))"#,
        r#"TIMESTAMP_NTZ '2024-03-10 02:30:00'"#,
        r#"trim(leading 'abc' from 'def')"#,
        r#"trim('aa','bb')"#,
        r#"timestamp()"#, // issue #16628
        r#"extract(year from d)"#,
        r#"date_part(year, d)"#,
        r#"datepart(year, d)"#,
        r#"date_trunc(week, to_timestamp(1630812366))"#,
        r#"TIME_SLICE(to_timestamp(1630812366), 4, 'MONTH', 'START')"#,
        r#"TIME_SLICE(to_timestamp(1630812366), 4, 'MONTH', 'end')"#,
        r#"TIME_SLICE(to_timestamp(1630812366), 4, 'WEEK')"#,
        r#"trunc(to_timestamp(1630812366), week)"#,
        r#"trunc(1630812366, 999)"#,
        r#"trunc(1630812366.23)"#,
        r#"trunc(to_timestamp(1630812366), 'y')"#,
        r#"trunc(to_timestamp(1630812366), 'mm')"#,
        r#"trunc(to_timestamp(1630812366), 'Q')"#,
        r#"DATEDIFF(SECOND, to_timestamp('2024-01-01 21:01:35.423179'), to_timestamp('2023-12-31 09:38:18.165575'))"#,
        r#"last_day(to_date('2024-10-22'), week)"#,
        r#"last_day(to_date('2024-10-22'))"#,
        r#"date_sub(QUARTER, 1, to_date('2018-01-02'))"#,
        r#"datebetween(QUARTER, to_date('2018-01-02'), to_date('2018-04-02'))"#,
        r#"position('a' in str)"#,
        r#"substring(a from b for c)"#,
        r#"substring(a, b, c)"#,
        r#"col1::UInt8"#,
        r#"(arr[0]:a).b"#,
        r#"arr[4]["k"]"#,
        r#"a rlike '^11'"#,
        r#"a ~ '^11'"#,
        r#"a !~ '^11'"#,
        r#"a like '%1$%1%' escape '$'"#,
        r#"a not like '%1$%1%' escape '$'"#,
        r#"a ilike '%1$%1%' escape '$'"#,
        r#"a not ilike '%1$%1%' escape '$'"#,
        r#"'中文'::text not in ('a', 'b')"#,
        r#"G.E.B IS NOT NULL AND col1 not between col2 and (1 + col3) DIV sum(col4)"#,
        r#"sum(CASE WHEN n2.n_name = 'GERMANY' THEN ol_amount ELSE 0 END) / CASE WHEN sum(ol_amount) = 0 THEN 1 ELSE sum(ol_amount) END"#,
        r#"p_partkey = l_partkey
            AND p_brand = 'Brand#12'
            AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
            AND l_quantity >= CAST (1 AS smallint) AND l_quantity <= CAST (1 + 10 AS smallint)
            AND p_size BETWEEN CAST (1 AS smallint) AND CAST (5 AS smallint)
            AND l_shipmode IN ('AIR', 'AIR REG')
            AND l_shipinstruct = 'DELIVER IN PERSON'"#,
        r#"'中文'::text LIKE ANY ('a', 'b')"#,
        r#"'中文'::text LIKE ANY ('a', 'b') ESCAPE '$'"#,
        r#"'中文'::text ILIKE ANY ('a', 'b')"#,
        r#"'中文'::text ILIKE ANY ('a', 'b') ESCAPE '$'"#,
        r#"'中文'::text LIKE ANY (SELECT 'a', 'b')"#,
        r#"'中文'::text LIKE ALL (SELECT 'a', 'b')"#,
        r#"'中文'::text LIKE SOME (SELECT 'a', 'b')"#,
        r#"'中文'::text LIKE ANY (SELECT 'a', 'b') ESCAPE '$'"#,
        r#"nullif(1, 1)"#,
        r#"nullif(a, b)"#,
        r#"coalesce(1, 2, 3)"#,
        r#"coalesce(a, b, c)"#,
        r#"ifnull(1, 1)"#,
        r#"ifnull(a, b)"#,
        r#"1 is distinct from 2"#,
        r#"a is distinct from b"#,
        r#"1 is not distinct from null"#,
        r#"{'k1':1,'k2':2}"#,
        // PostgreSQL aggregate syntax
        r#"ARRAY_AGG(a ORDER BY b)"#,
        r#"ARRAY_AGG(DISTINCT a ORDER BY a DESC NULLS LAST)"#,
        r#"STRING_AGG(name, ',' ORDER BY name)"#,
        r#"SUM(amount) FILTER (WHERE status = 'paid')"#,
        r#"COUNT(*) FILTER (WHERE amount > 0)"#,
        // within group
        r#"LISTAGG(salary, '|') WITHIN GROUP (ORDER BY salary DESC NULLS LAST)"#,
        r#"PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY income)"#,
        r#"RANK(42) WITHIN GROUP (ORDER BY score)"#,
        // window expr
        r#"ROW_NUMBER() OVER (ORDER BY salary DESC)"#,
        r#"SUM(salary) OVER ()"#,
        r#"AVG(salary) OVER (PARTITION BY department)"#,
        r#"SUM(salary) OVER (PARTITION BY department ORDER BY salary DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"#,
        r#"AVG(salary) OVER (PARTITION BY department ORDER BY hire_date ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)"#,
        r#"COUNT() OVER (ORDER BY hire_date RANGE BETWEEN INTERVAL '7' DAY PRECEDING AND CURRENT ROW)"#,
        // https://github.com/databendlabs/databend/issues/11031
        r#"COUNT() OVER (RANGE UNBOUNDED PRECEDING)"#,
        r#"COUNT() OVER (ORDER BY hire_date ROWS UNBOUNDED PRECEDING)"#,
        r#"COUNT() OVER (ORDER BY hire_date ROWS CURRENT ROW)"#,
        r#"COUNT() OVER (ORDER BY hire_date ROWS 3 PRECEDING)"#,
        r#"QUANTILE_CONT(0.5)(salary) OVER (PARTITION BY department ORDER BY hire_date)"#,
        r#"ARRAY_APPLY([1,2,3], x -> x + 1)"#,
        r#"ARRAY_FILTER(col, y -> y % 2 = 0)"#,
        r#"(current_timestamp, current_timestamp(), now())"#,
        r#"ARRAY_REDUCE([1,2,3], (acc,t) -> acc + t)"#,
        r#"MAP_FILTER({1:1,2:2,3:4}, (k, v) -> k > v)"#,
        r#"MAP_TRANSFORM_KEYS({1:10,2:20,3:30}, (k, v) -> k + 1)"#,
        r#"MAP_TRANSFORM_VALUES({1:10,2:20,3:30}, (k, v) -> v + 1)"#,
        r#"JSON_PATH_TRANSFORM(col, '$[*].name', v -> upper(v))"#,
        r#"ARRAY_MAP(v -> v + 1)"#,
        r#"ARRAY_FILTER(a, v -> v + 1)"#,
        r#"JSON_PATH_TRANSFORM(a, b, v -> v + 1)"#,
        r#"JSON_PATH_TRANSFORM(a, b, v -> v -> 'name')"#,
        r#"ARRAY_TRANSFORM(a, (v -> v) + 1)"#,
        r#"MAP_FILTER(a, b, c, (k, v) -> k + v)"#,
        r#"JSON_ARRAY_MAP(doc -> 'items', v -> upper(v))"#,
        r#"TO_STRING(col -> 'name')"#,
        r#"CONCAT(a, b, doc -> 'key')"#,
        r#"CONCAT(a -> 'k', b)"#,
        r#"INTERVAL '1 YEAR'"#,
        r#"(?, ?)"#,
        r#"@test_stage/input/34"#,
    ];

    for case in cases {
        run_parser(file, expr, case);
    }
}

#[test]
fn test_nested_trailing_vector_argument() {
    let values = ["0.1973208636045456", "-0.2610067129135132"];
    let vector = values.repeat(384).join(", ");
    let cast = format!("CAST([{vector}] AS VECTOR(768))");
    let mut sql = cast;
    for depth in 0..=4 {
        let tokens = tokenize_sql(&sql).unwrap();
        let mut parsed = parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
        for _ in 0..depth {
            let Expr::FunctionCall { mut func, .. } = parsed else {
                panic!("expected a nested function call");
            };
            assert_eq!(func.args.len(), 2);
            assert_eq!(func.args[0].to_string(), "embedding");
            assert!(func.lambda.is_none());
            parsed = func.args.pop().unwrap();
        }
        let Expr::Cast {
            expr, target_type, ..
        } = parsed
        else {
            panic!("expected a vector cast");
        };
        assert_eq!(target_type.to_string(), "VECTOR(768)");
        let Expr::Array { exprs, .. } = *expr else {
            panic!("expected an array");
        };
        assert_eq!(exprs.len(), 768);
        for (index, value) in exprs.iter().enumerate() {
            assert_eq!(value.to_string(), values[index % values.len()]);
        }
        sql = format!("cosine_distance(embedding, {sql})");
    }
}

#[test]
fn test_trailing_arrow_argument_with_function_suffixes() {
    for (sql, ambiguous) in [
        ("f(a, b, doc -> 'key')", true),
        ("f(a, doc -> 'first', b, doc -> 'key')", true),
        ("f(a, b, (x, y) -> x + y)", true),
        ("f(DISTINCT a, b, doc -> 'key')", false),
        ("f(a, b, doc -> 'key' ORDER BY a)", false),
        ("f(a, b, doc -> 'key') WITHIN GROUP (ORDER BY a)", false),
        ("f(a, b, doc -> 'key') FILTER (WHERE ok)", false),
        ("f(a, b, doc -> 'key') OVER ()", false),
        ("f(a, b, doc -> 'key')(c)", false),
    ] {
        let tokens = tokenize_sql(sql).unwrap();
        let parsed = parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
        let Expr::FunctionCall { func, .. } = parsed else {
            panic!("expected a function call: {sql}");
        };
        assert_eq!(
            matches!(func.lambda, Some(LambdaArgument::Ambiguous(_))),
            ambiguous,
            "{sql}"
        );
        assert_eq!(func.distinct, sql.contains("DISTINCT"), "{sql}");
        assert_eq!(func.filter.is_some(), sql.contains("FILTER"), "{sql}");
        assert_eq!(func.window.is_some(), sql.contains("OVER"), "{sql}");
        assert_eq!(!func.order_by.is_empty(), sql.contains("ORDER BY"), "{sql}");
        let args = if func.params.is_empty() {
            &func.args
        } else {
            assert_eq!(func.args.len(), 1, "{sql}");
            &func.params
        };
        assert_eq!(
            args.len(),
            if sql.contains("'first'") { 4 } else { 3 },
            "{sql}"
        );
        assert_eq!(args[0].to_string(), "a", "{sql}");
        let ordinary_arg = if sql.contains("(x, y)") {
            "(x, y) -> x + y"
        } else {
            "doc -> 'key'"
        };
        let tokens = tokenize_sql(ordinary_arg).unwrap();
        let ordinary_arg = parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
        assert_eq!(
            args.last().unwrap().to_string(),
            ordinary_arg.to_string(),
            "{sql}"
        );
    }
}

#[test]
fn test_ambiguous_trailing_lambda_argument() {
    let tokens = tokenize_sql("concat(a, b, doc -> 'key')").unwrap();
    let input = Input {
        tokens: &tokens,
        dialect: Dialect::PostgreSQL,
        mode: ParseMode::Default,
        expr_depth: 0,
    };
    let (_, expr) = expr(input).unwrap();
    let Expr::FunctionCall { func, .. } = expr else {
        panic!("expected a function call");
    };

    assert_eq!(func.args.len(), 3);
    assert!(matches!(func.args[2], Expr::JsonOp { .. }));
    let Some(LambdaArgument::Ambiguous(lambda)) = func.lambda else {
        panic!("expected an ambiguous trailing lambda argument");
    };
    assert_eq!(lambda.params[0].name, "doc");
    assert!(matches!(*lambda.expr, Expr::Literal { .. }));
}

#[test]
fn test_json_arrow_argument_before_aggregate_filter() {
    let tokens = tokenize_sql("json_object_agg('k', doc -> 'v') FILTER (WHERE ok)").unwrap();
    let input = Input {
        tokens: &tokens,
        dialect: Dialect::PostgreSQL,
        mode: ParseMode::Default,
        expr_depth: 0,
    };
    let (_, expr) = expr(input).unwrap();
    let Expr::FunctionCall { func, .. } = expr else {
        panic!("expected a function call");
    };

    assert_eq!(func.args.len(), 2);
    assert!(matches!(func.args[1], Expr::JsonOp { .. }));
    assert!(func.lambda.is_none());
    assert!(func.filter.is_some());
}

// FIXME: this test cause stack overflow
// https://github.com/databendlabs/databend/issues/18625
#[test]
#[ignore]
fn test_expr_stack() {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("expr-stack.txt").unwrap();

    let cases = &[
        r#"json_object_insert(json_object_insert(json_object_insert(json_object_insert(json_object_insert(json_object_insert(json_object_insert(json_object_insert(json_object_insert(json_object_insert(json_object_insert(json_object_insert(json_object_insert(json_object_insert(json_object_insert(json_object_insert('{}'::variant, 'email_address', 'gokul', true), 'home_phone', 12345, true), 'mobile_phone', 345678, true), 'race_code', 'M', true), 'race_desc', 'm', true), 'marital_status_code', 'y', true), 'marital_status_desc', 'yu', true), 'prefix', 'hj', true), 'first_name', 'g', true), 'last_name', 'p', true), 'deceased_date', '2085-05-07', true), 'birth_date', '6789', true), 'middle_name', '89', true), 'middle_initial', '0789', true), 'gender_code', '56789', true), 'gender_desc', 'm', true)"#,
    ];
    for case in cases {
        run_parser(file, expr, case);
    }
}

#[test]
fn test_expr_error() {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("expr-error.txt").unwrap();

    let cases = &[
        r#"5 * (a and ) 1"#,
        r#"a + +"#,
        r#"CAST(col1 AS foo)"#,
        r#"CAST(col1 AS TIMESTAMP_NTZ(9))"#,
        r#"1 a"#,
        r#"CAST(col1)"#,
        r#"SUBSTRING(col, 1"#,
        r#"EXTRACT(YEAR)"#,
        r#"TRIM(foo,"#,
        r#"a.add(b)"#,
        r#"$ abc + 3"#,
        r#"[ x * 100 FOR x in [1,2,3] if x % 2 = 0 ]"#,
        r#"
            G.E.B IS NOT NULL
            AND col1 NOT BETWEEN col2 AND
            AND 1 + col3 DIV sum(col4)
        "#,
        r#"CAST(1 AS STRING) ESCAPE '$'"#,
        r#"1 + 1 ESCAPE '$'"#,
    ];

    for case in cases {
        run_parser(file, expr, case);
    }
}

#[test]
fn test_dialect() {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("dialect.txt").unwrap();

    let cases = &[
        r#"'a'"#,
        r#""a""#,
        r#"`a`"#,
        r#"'a''b'"#,
        r#"'a""b'"#,
        r#"'a\'b'"#,
        r#"'a"b'"#,
        r#"'a`b'"#,
        r#""a''b""#,
        r#""a""b""#,
        r#""a'b""#,
        r#""a\"b""#,
        r#""a`b""#,
    ];

    for case in cases {
        run_parser_with_dialect(file, expr, Dialect::PostgreSQL, ParseMode::Default, case);
    }

    for case in cases {
        run_parser_with_dialect(file, expr, Dialect::MySQL, ParseMode::Default, case);
    }

    let cases = &[
        r#"a"#,
        r#"a.add(b)"#,
        r#"a.sub(b).add(e)"#,
        r#"a.sub(b).add(e)"#,
        r#"1 + {'k1': 4}.k1"#,
        r#"'3'.plus(4)"#,
        r#"(3).add({'k1': 4 }.k1)"#,
        r#"[ x * 100 FOR x in [1,2,3] if x % 2 = 0 ]"#,
    ];

    for case in cases {
        run_parser_with_dialect(file, expr, Dialect::Experimental, ParseMode::Default, case);
    }
}

#[test]
fn test_script() {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("script.txt").unwrap();

    let cases = &[
        r#"LET cost FLOAT"#,
        r#"LET cost FLOAT default 3.0"#,
        r#"LET cost FLOAT := 100.0"#,
        r#"LET cost := 100.0"#,
        r#"LET t1 RESULTSET := SELECT * FROM numbers(100)"#,
        r#"LET t1 cursor FOR SELECT * FROM numbers(100)"#,
        r#"profit := revenue - cost"#,
        r#"RETURN"#,
        r#"RETURN profit"#,
        r#"RETURN TABLE(t1)"#,
        r#"RETURN TABLE(select count(*) from t1)"#,
        r#"THROW 'Email already exists.'"#,
        r#"
            FOR i IN REVERSE 1 TO maximum_count DO
                counter := counter + 1;
            END FOR label1
        "#,
        r#"
            FOR rec IN resultset DO
                CONTINUE;
            END FOR label1
        "#,
        r#"
            FOR rec IN SELECT * FROM numbers(100) DO
                CONTINUE;
            END FOR label1
        "#,
        r#"
            WHILE counter < maximum_count DO
                CONTINUE label1;
            END WHILE label1
        "#,
        r#"
            REPEAT
                BREAK;
            UNTIL counter = maximum_count
            END REPEAT label1
        "#,
        r#"
            LOOP
                BREAK label1;
            END LOOP label1
        "#,
        r#"
            CASE
                WHEN counter = 1 THEN
                    counter := counter + 1;
                WHEN counter = 2 THEN
                    counter := counter + 2;
                ELSE
                    counter := counter + 3;
            END
        "#,
        r#"
            CASE counter
                WHEN 1 THEN
                    counter := counter + 1;
                WHEN 2 THEN
                    counter := counter + 2;
                ELSE
                    counter := counter + 3;
            END CASE
        "#,
        r#"
            IF counter = 1 THEN
                counter := counter + 1;
            ELSEIF counter = 2 THEN
                counter := counter + 2;
            ELSE
                counter := counter + 3;
            END IF
        "#,
        r#"
            LOOP
                SELECT c1, c2 FROM t WHERE c1 = 1;
            END LOOP
        "#,
        r#"select :a + 1"#,
        r#"select IDENTIFIER(:b)"#,
        r#"select a.IDENTIFIER(:b).c + minus(:d)"#,
        r#"EXECUTE TASK IDENTIFIER(:my_task)"#,
        r#"DESC TASK IDENTIFIER(:my_task)"#,
        r#"CALL IDENTIFIER(:test)(a)"#,
        r#"call PROCEDURE IDENTIFIER(:proc_name)()"#,
    ];

    for case in cases {
        run_parser_with_dialect(
            file,
            script_stmt,
            Dialect::PostgreSQL,
            ParseMode::Template,
            case,
        );
    }

    let cases = vec![
        r#"
            BEGIN
                LOOP
                    CONTINUE;
                END LOOP;
            END;
        "#,
        r#"
            DECLARE
                x := 1;
            BEGIN
                FOR y in x TO 10 DO
                    CONTINUE;
                END FOR;
            END;
        "#,
    ];

    for case in cases {
        run_parser_with_dialect(
            file,
            script_block,
            Dialect::PostgreSQL,
            ParseMode::Template,
            case,
        );
    }
}

#[test]
fn test_quote() {
    let cases = &[
        ("a", "a"),
        ("_", "_"),
        ("_abc", "_abc"),
        ("_abc12", "_abc12"),
        ("_12a", "_12a"),
        ("12a", "\"12a\""),
        ("a\\\"b", "\"a\\\"\"b\""),
        ("12", "\"12\""),
        ("🍣", "\"🍣\""),
        ("価格", "価格"),
        ("\t", "\"\t\""),
        ("complex \"string\"", "\"complex \"\"string\"\"\""),
        ("\"\"\"", "\"\"\"\"\"\"\"\""),
        ("'''", "\"'''\""),
        ("name\"with\"quote", "\"name\"\"with\"\"quote\""),
    ];

    for (input, expected) in cases {
        if ident_needs_quote(input) {
            let quoted = QuotedIdent(input, '"').to_string();
            assert_eq!(quoted, *expected);

            let QuotedIdent(ident, quote) = quoted.parse().unwrap();
            assert_eq!(ident, *input);
            assert_eq!(quote, '"');
        } else {
            assert_eq!(input, expected);
        };
    }
}

#[test]
fn test_unicode_ident_tokenize() {
    let cases = &[
        ("中文", vec![(TokenKind::Ident, "中文")]),
        ("価格", vec![(TokenKind::Ident, "価格")]),
        ("SELECT 'a' AS 中文", vec![
            (TokenKind::SELECT, "SELECT"),
            (TokenKind::LiteralString, "'a'"),
            (TokenKind::AS, "AS"),
            (TokenKind::Ident, "中文"),
        ]),
        // Mixed ASCII and Unicode
        ("abc中文", vec![(TokenKind::Ident, "abc中文")]),
        ("abc中文123", vec![(TokenKind::Ident, "abc中文123")]),
        ("_中文", vec![(TokenKind::Ident, "_中文")]),
        ("_列名_1", vec![(TokenKind::Ident, "_列名_1")]),
        // Non-BMP but Alphabetic (CJK Extension B U+20000) — still valid
        ("𠀀", vec![(TokenKind::Ident, "𠀀")]),
        ("abc𠀀123", vec![(TokenKind::Ident, "abc𠀀123")]),
        ("_𠀀$1", vec![(TokenKind::Ident, "_𠀀$1")]),
    ];

    for (input, expected) in cases {
        let tokens: Vec<_> = Tokenizer::new(input)
            .map(|t| t.unwrap())
            .filter(|t| t.kind != TokenKind::EOI)
            .map(|t| (t.kind, t.text().to_string()))
            .collect();
        let tokens: Vec<_> = tokens.iter().map(|(k, s)| (*k, s.as_str())).collect();
        assert_eq!(tokens, *expected, "input: {input}");
    }

    // Emoji is not Alphabetic, tokenizer must return an error
    let err_cases = &["🍣"];
    for input in err_cases {
        let result: std::result::Result<Vec<_>, _> = Tokenizer::new(input).collect();
        assert!(result.is_err(), "expected error for input: {input}");
    }
}

#[test]
fn test_snowflake_type_names() {
    let cases = [
        ("DECIMAL", "Decimal(38, 0)"),
        ("NUMERIC", "Decimal(38, 0)"),
        ("NUMBER", "Decimal(38, 0)"),
        ("DEC", "Decimal(38, 0)"),
        ("NUMBER(10, 2)", "Decimal(10, 2)"),
        ("NUMERIC(10, 2)", "Decimal(10, 2)"),
        ("DEC(10)", "Decimal(10, 0)"),
        ("BYTEINT", "Int8"),
        ("FLOAT4", "Float32"),
        ("FLOAT8", "Float64"),
        ("DOUBLE PRECISION", "Float64"),
        ("NCHAR(10)", "STRING"),
        ("NVARCHAR(10)", "STRING"),
        ("NVARCHAR2(10)", "STRING"),
        ("CHAR VARYING(10)", "STRING"),
        ("CHARACTER VARYING", "STRING"),
        ("TIMESTAMP_LTZ", "TIMESTAMP"),
        ("TIMESTAMP_LTZ(3)", "TIMESTAMP"),
        ("ARRAY", "VARIANT"),
        ("OBJECT", "VARIANT"),
        ("ARRAY(INT)", "ARRAY(Int32)"),
        ("OBJECT(a INT, b VARCHAR)", "TUPLE(a Int32, b STRING)"),
        ("VECTOR(FLOAT, 3)", "VECTOR(3)"),
        ("NUMBER NOT NULL", "Decimal(38, 0) NOT NULL"),
    ];
    for (sql, expected) in cases {
        let sql = format!("CAST(c AS {sql})");
        let tokens = tokenize_sql(&sql).unwrap();
        let Expr::Cast { target_type, .. } = parse_expr(&tokens, Dialect::PostgreSQL).unwrap()
        else {
            panic!("expected a cast: {sql}");
        };
        assert_eq!(target_type.to_string(), expected, "{sql}");
    }

    // Keywords added for the type names stay usable as identifiers.
    let tokens = tokenize_sql("number + dec + object + byteint").unwrap();
    parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
}

#[test]
fn test_snowflake_copy_options() {
    let cases = [
        (
            r#"COPY INTO t FROM @s FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' EMPTY_FIELD_AS_NULL = FALSE NULL_IF = ('NULL')) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE"#,
            &[
                r#"FILE_FORMAT = (empty_field_as = STRING, null_if = ('NULL'), quote = '"', type = CSV)"#,
                "COLUMN_MATCH_MODE = CASE_INSENSITIVE",
            ][..],
        ),
        (
            r#"COPY INTO t FROM @s FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = NONE EMPTY_FIELD_AS_NULL = TRUE) MATCH_BY_COLUMN_NAME = NONE"#,
            &[
                "FILE_FORMAT = (empty_field_as = NULL, quote = NONE, type = CSV)",
                "COLUMN_MATCH_MODE = POSITION",
            ][..],
        ),
        (
            r#"COPY INTO @s FROM t HEADER = TRUE FILE_FORMAT = (TYPE = CSV)"#,
            &["FILE_FORMAT = (output_header = true, type = CSV)"][..],
        ),
        (
            r#"COPY INTO @s FROM t FILE_FORMAT = (TYPE = CSV OUTPUT_HEADER = FALSE) HEADER = TRUE"#,
            &["FILE_FORMAT = (output_header = false, type = CSV)"][..],
        ),
    ];
    for (sql, expected) in cases {
        let tokens = tokenize_sql(sql).unwrap();
        let (stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap();
        let stmt = stmt.to_string();
        for fragment in expected {
            assert!(stmt.contains(fragment), "{sql}\n=> {stmt}");
        }
    }
}
