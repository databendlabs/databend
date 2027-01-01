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

use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::tenant::Tenant;
use databend_common_settings::Settings;
use jsonb::keypath::OwnedKeyPath;
use jsonb::keypath::OwnedKeyPaths;
use parking_lot::RwLock;

use super::key::ExprKey;
use super::key::ResolvedColumn;
use super::key::StoredColId;
use crate::BindContext;
use crate::Metadata;
use crate::Symbol;
use crate::Visibility;
use crate::binder::ColumnBindingBuilder;
use crate::planner::semantic::NameResolutionContext;
use crate::planner::semantic::PersistedTypeCheckAdapter;
use crate::planner::semantic::TypeChecker;

const TEST_COL_IDS: [ColumnId; 3] = [0, 1, 2];

fn test_context() -> BindContext {
    let mut ctx = BindContext::new();
    let cols: [(&str, usize, DataType); 3] = [
        ("v", 0, DataType::Nullable(Box::new(DataType::Variant))),
        ("b1", 1, DataType::Boolean),
        ("b2", 2, DataType::Boolean),
    ];
    for (name, idx, ty) in cols {
        ctx.add_column_binding(
            ColumnBindingBuilder::new(
                name.into(),
                Symbol::new(idx),
                Box::new(ty),
                Visibility::Visible,
            )
            .build(),
        );
    }
    ctx
}

fn bind_sql_expr_with_validator(
    sql: &str,
    func_ctx: &FunctionContext,
    validate_pre_fold: bool,
) -> Result<Expr<StoredColId>> {
    let mut ctx = test_context();
    let settings = Settings::create(Tenant::new_literal("default"));
    let adapter = PersistedTypeCheckAdapter::new(&settings, func_ctx.clone())?;
    let names = NameResolutionContext::default();
    let mut checker = TypeChecker::try_create_with_adapter(
        &mut ctx,
        adapter,
        &names,
        RwLock::new(Metadata::default()).into(),
        &[],
    )?;
    if validate_pre_fold {
        checker.set_pre_fold_expr_validator(Some(|expr, ctx| {
            expr.is_stored_eval_safe(ctx, &BUILTIN_FUNCTIONS)
        }));
    }
    let tokens = tokenize_sql(sql)?;
    let ast = parse_expr(&tokens, Dialect::PostgreSQL)?;
    let (scalar, _) = *checker.resolve(&ast)?;
    scalar.as_expr_with(&|binding| StoredColId(TEST_COL_IDS[binding.index.as_usize()]))
}

fn bind_sql_expr(sql: &str, func_ctx: &FunctionContext) -> Result<Expr<StoredColId>> {
    bind_sql_expr_with_validator(sql, func_ctx, false)
}

fn key_of_sql(sql: &str) -> Result<ExprKey> {
    let func_ctx = FunctionContext::default();
    let expr = bind_sql_expr(sql, &func_ctx)?;
    Ok(
        ExprKey::from_expr(&expr, &func_ctx, &BUILTIN_FUNCTIONS, None, &|col_id| {
            Some(ResolvedColumn::Base(col_id.0))
        })
        .expect("ExprKey normalization should succeed"),
    )
}

#[test]
fn test_stored_eval_safe_allows_rounding_and_lambda_and_rejects_unsafe() -> Result<()> {
    let sql_default_ctx = FunctionContext {
        rounding_mode: true,
        ..Default::default()
    };
    for safe_sql in [
        "v['store_id']::STRING",
        "TRY_CAST(v['seller_id']::STRING AS BIGINT)",
        "TRY_CAST(v['unit_price']::STRING AS DECIMAL(38, 9))",
        "TRY_CAST(v['channels'] AS ARRAY(STRING))",
        "TRY_CAST(v['obj'] AS MAP(STRING, STRING))",
        "(v['a']::STRING, TRY_CAST(v['b'] AS INT))",
        "array_length(array_filter(COALESCE(v::ARRAY(VARIANT), []), x -> x['USER_PROD_ID']::STRING IS NOT NULL)) > 0",
    ] {
        let expr = bind_sql_expr(safe_sql, &sql_default_ctx)?;
        assert!(
            expr.is_stored_eval_safe(&sql_default_ctx, &BUILTIN_FUNCTIONS),
            "expected safe: {safe_sql}"
        );
    }

    // Non-default `numeric_cast_option = 'truncating'` (`rounding_mode = false`) must
    // conservatively reject decimal/numeric string casts.
    let truncating_ctx = FunctionContext {
        rounding_mode: false,
        ..Default::default()
    };
    let dec_expr = bind_sql_expr(
        "TRY_CAST(v['unit_price']::STRING AS DECIMAL(38, 9))",
        &truncating_ctx,
    )?;
    assert!(!dec_expr.is_stored_eval_safe(&truncating_ctx, &BUILTIN_FUNCTIONS));

    // Timezone-dependent & non-deterministic expressions (including inside lambdas)
    // must be rejected.
    for unsafe_sql in [
        "TRY_CAST(v['ts'] AS TIMESTAMP)",
        "to_date(TRY_CAST(v['ts'] AS TIMESTAMP))",
        "rand()",
        "now()",
        "array_filter(v::ARRAY(VARIANT), x -> TRY_CAST(x['ts'] AS TIMESTAMP) IS NOT NULL)",
    ] {
        let expr = bind_sql_expr(unsafe_sql, &sql_default_ctx)?;
        assert!(
            !expr.is_stored_eval_safe(&sql_default_ctx, &BUILTIN_FUNCTIONS),
            "expected unsafe: {unsafe_sql}"
        );
    }

    // Context-dependent constant subexpressions must be rejected BEFORE bind-time
    // constant folding can erase them into plain literals.
    for pre_fold_unsafe_sql in [
        "TRY_CAST(v['x'] AS BIGINT) + to_unix_timestamp(to_timestamp('2024-01-01 00:00:00'))",
        "concat(v['x']::STRING, timezone())",
        "to_string(date_trunc('week', '2024-01-03'::DATE)) || v['x']::STRING",
    ] {
        assert!(
            bind_sql_expr_with_validator(pre_fold_unsafe_sql, &sql_default_ctx, true).is_err(),
            "expected pre-fold rejection: {pre_fold_unsafe_sql}"
        );
    }

    for pre_fold_safe_sql in [
        "TRY_CAST(v['unit_price']::STRING AS DECIMAL(38, 9))",
        "array_length(array_filter(COALESCE(v::ARRAY(VARIANT), []), x -> x['ID']::STRING = 'K')) > 0",
    ] {
        assert!(
            bind_sql_expr_with_validator(pre_fold_safe_sql, &sql_default_ctx, true).is_ok(),
            "expected pre-fold acceptance: {pre_fold_safe_sql}"
        );
    }
    Ok(())
}

#[test]
fn test_expr_key_equivalences_and_strict_distinctions() -> Result<()> {
    // 1. Variant -> String path equivalences (including VirtualColumn and array indexes).
    let c1 = key_of_sql("v['a']['b']::STRING")?;
    for eq_sql in [
        "TRY_CAST(v['a']['b']::STRING AS STRING)",
        "TRY_CAST(v['a']['b'] AS STRING)",
        "to_string(v['a']['b'])",
        "try_to_string(v['a']['b'])",
        "TRY_CAST(get(get(v, 'a'), 'b') AS STRING)",
        "get_string(get(v, 'a'), 'b')",
        "get_path(v, 'a.b')::STRING",
        "get_path(v, '$.a.b')::STRING",
        "get_by_keypath_string(v, '{\"a\",\"b\"}')",
    ] {
        assert_eq!(c1, key_of_sql(eq_sql)?, "expected match: {eq_sql}");
    }
    assert_eq!(
        key_of_sql("v['arr'][0]::STRING")?,
        key_of_sql("get_by_keypath_string(v, '{\"arr\",0}')")?
    );
    // Integer `get`/`get_string` is array-only (NULL on `{"0":"x"}`), whereas keypath
    // `v[0]` also resolves object key `"0"`, so they must remain distinct.
    assert_ne!(
        key_of_sql("v['arr'][0]::STRING")?,
        key_of_sql("get_string(v['arr'], 0)")?
    );

    let func_ctx = FunctionContext::default();
    let vc_dummy = Expr::ColumnRef(databend_common_expression::expr::ColumnRef {
        span: None,
        id: 99usize,
        data_type: DataType::Nullable(Box::new(DataType::String)),
        display_name: "v['a']['b']".into(),
    });
    let c_vc = ExprKey::from_expr(&vc_dummy, &func_ctx, &BUILTIN_FUNCTIONS, None, &|_| {
        Some(ResolvedColumn::Virtual {
            source_column_id: 0,
            key_paths: OwnedKeyPaths {
                paths: vec![
                    OwnedKeyPath::Name("a".into()),
                    OwnedKeyPath::Name("b".into()),
                ],
            },
            data_type: DataType::Nullable(Box::new(DataType::String)),
            is_try: false,
        })
    })
    .unwrap();
    assert_eq!(c1, c_vc);

    // 2. Function aliases (`array_contains`/`contains`, `SUBSTRING`/`SUBSTR`, `lower`/`lcase`).
    assert_eq!(
        key_of_sql("array_contains(TRY_CAST(v['ch'] AS ARRAY(STRING)), 'x')")?,
        key_of_sql("contains(TRY_CAST(v['ch'] AS ARRAY(STRING)), 'x')")?
    );
    assert_eq!(
        key_of_sql("SUBSTRING(v['c']::STRING FROM 4)")?,
        key_of_sql("SUBSTR(v['c']::STRING, 4)")?
    );
    assert_eq!(
        key_of_sql("lower(v['c']::STRING)")?,
        key_of_sql("lcase(v['c']::STRING)")?
    );

    // 3. Commutative operators and constant folding.
    assert_eq!(key_of_sql("b1 AND b2")?, key_of_sql("b2 AND b1")?);
    assert_eq!(key_of_sql("b1 OR b2")?, key_of_sql("b2 OR b1")?);
    assert_eq!(
        key_of_sql("v['a']::STRING = 'k'")?,
        key_of_sql("'k' = v['a']::STRING")?
    );
    assert_eq!(
        key_of_sql("v['a']::STRING != 'k'")?,
        key_of_sql("'k' != v['a']::STRING")?
    );
    assert_eq!(
        key_of_sql("TRY_CAST(v['n'] AS BIGINT) + (1 + 2)")?,
        key_of_sql("3 + TRY_CAST(v['n'] AS BIGINT)")?
    );
    assert_eq!(
        key_of_sql("TRY_CAST(v['n'] AS BIGINT) * 2")?,
        key_of_sql("2 * TRY_CAST(v['n'] AS BIGINT)")?
    );

    // 4. Lambda param alpha-equivalence + `length` alias.
    assert_eq!(
        key_of_sql(
            "array_length(array_filter(COALESCE(v::ARRAY(VARIANT), []), v1 -> v1['ID']::STRING IS NOT NULL)) > 0"
        )?,
        key_of_sql(
            "length(array_filter(COALESCE(v::ARRAY(VARIANT), []), x -> x['ID']::STRING IS NOT NULL)) > 0"
        )?
    );

    // 5. Strict semantic distinctions: JSON key case, CAST vs TRY_CAST, 1-step vs 2-step,
    //    and distinct integer widths / decimal scales.
    assert_ne!(
        key_of_sql("v['id']::STRING")?,
        key_of_sql("v['ID']::STRING")?
    );
    assert_ne!(
        key_of_sql("v['n']::BIGINT")?,
        key_of_sql("TRY_CAST(v['n'] AS BIGINT)")?
    );
    assert_ne!(
        key_of_sql("TRY_CAST(v['n'] AS BIGINT)")?,
        key_of_sql("TRY_CAST(v['n']::STRING AS BIGINT)")?
    );
    assert_ne!(
        key_of_sql("TRY_CAST(v['n']::STRING AS INT)")?,
        key_of_sql("TRY_CAST(v['n']::STRING AS BIGINT)")?
    );
    assert_ne!(
        key_of_sql("TRY_CAST(v['n']::STRING AS DECIMAL(18, 2))")?,
        key_of_sql("TRY_CAST(v['n']::STRING AS DECIMAL(38, 9))")?
    );
    Ok(())
}

#[test]
fn test_stored_eval_safe_datetime_format_rules() -> Result<()> {
    let sql_default_ctx = FunctionContext {
        rounding_mode: true,
        parse_datetime_ignore_remainder: true,
        date_format_style: "oracle".to_string(),
        ..Default::default()
    };

    for safe_sql in [
        "to_date(v['d']::STRING, '%Y-%m-%d')",
        "try_to_date(v['d']::STRING, 'YYYY-MM-DD')",
        "to_timestamp(v['ts']::STRING, '%Y-%m-%dT%H:%M:%S%.f%z')",
        "try_to_timestamp(v['ts']::STRING, '%Y-%m-%dT%H:%M:%S%.f%:z')",
        "try_to_timestamp(v['ts']::STRING, 'YYYY-MM-DD\"T\"HH24:MI:SS.FFTZH:TZM')",
        "try_to_timestamp(v['ts']::STRING, '%s')",
    ] {
        let expr = bind_sql_expr(safe_sql, &sql_default_ctx)?;
        assert!(
            expr.is_stored_eval_safe(&sql_default_ctx, &BUILTIN_FUNCTIONS),
            "expected safe datetime format call: {safe_sql}"
        );
        assert!(
            bind_sql_expr_with_validator(safe_sql, &sql_default_ctx, true).is_ok(),
            "expected pre-fold acceptance: {safe_sql}"
        );
    }

    // Literal `-04:00` (without `%z`) leaves `parsed.offset() == None` and reads session `tz`;
    // formats without offset, mixed `%s` + civil fields, and dynamic format expressions must all fail.
    for unsafe_sql in [
        "try_to_timestamp(v['ts']::STRING, '%Y-%m-%dT%H:%M:%S%.f-04:00')",
        "try_to_timestamp(v['ts']::STRING, '%Y-%m-%d %H:%M:%S')",
        "try_to_timestamp(v['ts']::STRING, '%s %Y')",
        "try_to_timestamp(v['ts']::STRING, '')",
        "try_to_timestamp(v['ts']::STRING, v['fmt']::STRING)",
    ] {
        let expr = bind_sql_expr(unsafe_sql, &sql_default_ctx)?;
        assert!(
            !expr.is_stored_eval_safe(&sql_default_ctx, &BUILTIN_FUNCTIONS),
            "expected unsafe datetime format call: {unsafe_sql}"
        );
    }

    // Non-default `parse_datetime_ignore_remainder = false` must conservatively skip stored timestamps.
    let strict_rem_ctx = FunctionContext {
        parse_datetime_ignore_remainder: false,
        ..sql_default_ctx.clone()
    };
    let ts_expr = bind_sql_expr(
        "try_to_timestamp(v['ts']::STRING, '%Y-%m-%dT%H:%M:%S%.f%z')",
        &strict_rem_ctx,
    )?;
    assert!(!ts_expr.is_stored_eval_safe(&strict_rem_ctx, &BUILTIN_FUNCTIONS));

    // Under `date_format_style = 'mysql'`, pure `%`-strftime remains safe while Oracle tokens reject.
    let mysql_style_ctx = FunctionContext {
        date_format_style: "mysql".to_string(),
        ..sql_default_ctx
    };
    let strftime_date = bind_sql_expr("try_to_date(v['d']::STRING, '%Y-%m-%d')", &mysql_style_ctx)?;
    let oracle_date = bind_sql_expr(
        "try_to_date(v['d']::STRING, 'YYYY-MM-DD')",
        &mysql_style_ctx,
    )?;
    assert!(strftime_date.is_stored_eval_safe(&mysql_style_ctx, &BUILTIN_FUNCTIONS));
    assert!(!oracle_date.is_stored_eval_safe(&mysql_style_ctx, &BUILTIN_FUNCTIONS));

    Ok(())
}
