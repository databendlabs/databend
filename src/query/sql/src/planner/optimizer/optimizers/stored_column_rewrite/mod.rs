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

mod canonical;
mod catalog;
mod metrics;
mod rewriter;
mod safety;

use std::sync::Arc;

use databend_common_exception::Result;

use self::catalog::StoredColumnCatalog;
pub use self::metrics::inc_stored_column_rewrite_scans;
use self::rewriter::PlanRewriter;
use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::SExpr;

/// Transparently rewrites query scalar expressions (especially `VARIANT` path extractions
/// and array/lambda computations) to matching persisted `STORED` computed columns on the
/// scanned base tables, allowing `STORED` columns to act as explicit accelerating indexes.
pub struct StoredColumnRewriteOptimizer {
    opt_ctx: Arc<OptimizerContext>,
}

impl StoredColumnRewriteOptimizer {
    pub fn new(opt_ctx: Arc<OptimizerContext>) -> Self {
        Self { opt_ctx }
    }
}

#[async_trait::async_trait]
impl Optimizer for StoredColumnRewriteOptimizer {
    fn name(&self) -> String {
        "StoredColumnRewriteOptimizer".to_string()
    }

    async fn optimize(&mut self, expr: SExpr) -> Result<SExpr> {
        let metadata_ref = self.opt_ctx.get_metadata();
        let metadata = metadata_ref.read();

        if !StoredColumnCatalog::has_any_stored_columns(&metadata) {
            return Ok(expr);
        }

        let ctx = self.opt_ctx.get_table_ctx();
        let func_ctx = ctx.get_function_context()?;
        let catalog = StoredColumnCatalog::build(&ctx, &metadata, &expr, &func_ctx)?;
        if catalog.is_empty() {
            return Ok(expr);
        }

        let outcome = PlanRewriter::new(&metadata, &catalog, &func_ctx).rewrite(expr)?;
        drop(metadata);

        metrics::inc_stored_column_rewrite_exact(outcome.exact_rewrites);
        metrics::inc_stored_column_rewrite_prefix(outcome.prefix_rewrites);
        if !outcome.rewritten_by_table.is_empty() {
            let mut md_write = metadata_ref.write();
            for (table_index, cols) in &outcome.rewritten_by_table {
                md_write.add_rewritten_stored_columns(*table_index, cols);
            }
        }
        Ok(outcome.expr)
    }
}

#[cfg(test)]
mod tests {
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

    use super::canonical::CanonicalExpr;
    use super::canonical::ResolvedColumn;
    use super::canonical::StoredColId;
    use super::safety::is_expr_safe;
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
                is_expr_safe(expr, ctx, &BUILTIN_FUNCTIONS)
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

    fn canonicalize_sql(sql: &str) -> Result<CanonicalExpr> {
        let func_ctx = FunctionContext::default();
        let expr = bind_sql_expr(sql, &func_ctx)?;
        Ok(
            CanonicalExpr::from_expr(&expr, &func_ctx, &BUILTIN_FUNCTIONS, &|col_id| {
                Some(ResolvedColumn::Base(col_id.0))
            })
            .expect("canonicalization should succeed"),
        )
    }

    #[test]
    fn test_safety_allows_variant_decimal_array_lambda_and_rejects_unsafe() -> Result<()> {
        // Real SQL sessions default to `numeric_cast_option = 'rounding'` (`rounding_mode = true`).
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
                is_expr_safe(&expr, &sql_default_ctx, &BUILTIN_FUNCTIONS),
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
        assert!(!is_expr_safe(
            &dec_expr,
            &truncating_ctx,
            &BUILTIN_FUNCTIONS
        ));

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
                !is_expr_safe(&expr, &sql_default_ctx, &BUILTIN_FUNCTIONS),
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

        // Safe stored expressions (including numeric casts and lambdas) still pass pre-fold validation.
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
    fn test_canonical_equivalences_and_strict_distinctions() -> Result<()> {
        // 1. Variant -> String path equivalences (including VirtualColumn and array indexes).
        let c1 = canonicalize_sql("v['a']['b']::STRING")?;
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
            assert_eq!(c1, canonicalize_sql(eq_sql)?, "expected match: {eq_sql}");
        }
        assert_eq!(
            canonicalize_sql("v['arr'][0]::STRING")?,
            canonicalize_sql("get_by_keypath_string(v, '{\"arr\",0}')")?
        );
        // Integer `get`/`get_string` is array-only (NULL on `{"0":"x"}`), whereas keypath
        // `v[0]` also resolves object key `"0"`, so they must remain distinct.
        assert_ne!(
            canonicalize_sql("v['arr'][0]::STRING")?,
            canonicalize_sql("get_string(v['arr'], 0)")?
        );

        let func_ctx = FunctionContext::default();
        let vc_dummy = Expr::ColumnRef(databend_common_expression::expr::ColumnRef {
            span: None,
            id: 99usize,
            data_type: DataType::Nullable(Box::new(DataType::String)),
            display_name: "v['a']['b']".into(),
        });
        let c_vc = CanonicalExpr::from_expr(&vc_dummy, &func_ctx, &BUILTIN_FUNCTIONS, &|_| {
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
            canonicalize_sql("array_contains(TRY_CAST(v['ch'] AS ARRAY(STRING)), 'x')")?,
            canonicalize_sql("contains(TRY_CAST(v['ch'] AS ARRAY(STRING)), 'x')")?
        );
        assert_eq!(
            canonicalize_sql("SUBSTRING(v['c']::STRING FROM 4)")?,
            canonicalize_sql("SUBSTR(v['c']::STRING, 4)")?
        );
        assert_eq!(
            canonicalize_sql("lower(v['c']::STRING)")?,
            canonicalize_sql("lcase(v['c']::STRING)")?
        );

        // 3. Commutative operators and constant folding.
        assert_eq!(
            canonicalize_sql("b1 AND b2")?,
            canonicalize_sql("b2 AND b1")?
        );
        assert_eq!(canonicalize_sql("b1 OR b2")?, canonicalize_sql("b2 OR b1")?);
        assert_eq!(
            canonicalize_sql("v['a']::STRING = 'k'")?,
            canonicalize_sql("'k' = v['a']::STRING")?
        );
        assert_eq!(
            canonicalize_sql("v['a']::STRING != 'k'")?,
            canonicalize_sql("'k' != v['a']::STRING")?
        );
        assert_eq!(
            canonicalize_sql("TRY_CAST(v['n'] AS BIGINT) + (1 + 2)")?,
            canonicalize_sql("3 + TRY_CAST(v['n'] AS BIGINT)")?
        );
        assert_eq!(
            canonicalize_sql("TRY_CAST(v['n'] AS BIGINT) * 2")?,
            canonicalize_sql("2 * TRY_CAST(v['n'] AS BIGINT)")?
        );

        // 4. Lambda param alpha-equivalence + COALESCE array cast forms (untyped & typed).
        assert_eq!(
            canonicalize_sql(
                "array_length(array_filter(COALESCE(v::ARRAY(VARIANT), []), v1 -> v1['ID']::STRING IS NOT NULL)) > 0"
            )?,
            canonicalize_sql(
                "length(array_filter(COALESCE(v, []::VARIANT)::ARRAY(VARIANT), x -> x['ID']::STRING IS NOT NULL)) > 0"
            )?
        );
        assert_eq!(
            canonicalize_sql("COALESCE(v::ARRAY(VARIANT), [])")?,
            canonicalize_sql("COALESCE(TRY_CAST(v AS ARRAY(VARIANT)), [])")?
        );
        assert_eq!(
            canonicalize_sql("COALESCE(TRY_CAST(v AS ARRAY(STRING)), [])")?,
            canonicalize_sql("TRY_CAST(COALESCE(v, []::VARIANT) AS ARRAY(STRING))")?
        );
        assert_ne!(
            canonicalize_sql("COALESCE(v::ARRAY(INT), [])")?,
            canonicalize_sql("COALESCE(TRY_CAST(v AS ARRAY(INT)), [])")?
        );

        // 5. Strict semantic distinctions: JSON key case, CAST vs TRY_CAST, 1-step vs 2-step,
        //    and distinct integer widths / decimal scales.
        assert_ne!(
            canonicalize_sql("v['id']::STRING")?,
            canonicalize_sql("v['ID']::STRING")?
        );
        assert_ne!(
            canonicalize_sql("v['n']::BIGINT")?,
            canonicalize_sql("TRY_CAST(v['n'] AS BIGINT)")?
        );
        assert_ne!(
            canonicalize_sql("TRY_CAST(v['n'] AS BIGINT)")?,
            canonicalize_sql("TRY_CAST(v['n']::STRING AS BIGINT)")?
        );
        assert_ne!(
            canonicalize_sql("TRY_CAST(v['n']::STRING AS INT)")?,
            canonicalize_sql("TRY_CAST(v['n']::STRING AS BIGINT)")?
        );
        assert_ne!(
            canonicalize_sql("TRY_CAST(v['n']::STRING AS DECIMAL(18, 2))")?,
            canonicalize_sql("TRY_CAST(v['n']::STRING AS DECIMAL(38, 9))")?
        );
        Ok(())
    }
}
