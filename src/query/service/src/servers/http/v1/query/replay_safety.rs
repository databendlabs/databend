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

//! Whether a retried submission may run again when its original is not
//! retained on this node. The original may still have run elsewhere, so only
//! statements without side effects qualify. When in doubt, the answer is no.
//!
//! The decision is made from the syntax, before binding: the binder itself can
//! run SQL (table function arguments, PIVOT values, materialized CTEs), so a
//! check of the bound plan comes too late. Names whose meaning the syntax does
//! not show are resolved through the query context, whose table cache makes
//! the binder see the same objects: base tables qualify, views qualify if their
//! definitions do.

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_ast::ast::FunctionCall;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::SelectStmt;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TableRef;
use databend_common_ast::ast::TableReference;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_sql;
use databend_common_ast::parser::tokenize_sql;
use databend_common_ast::visit::VisitControl;
use databend_common_ast::visit::Visitor;
use databend_common_ast::visit::Walk;
use databend_common_catalog::catalog::CATALOG_DEFAULT;
use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_functions::ASYNC_FUNCTIONS;
use databend_common_functions::is_builtin_function;
use databend_common_meta_app::schema::MATERIALIZED_VIEW_ENGINE;
use databend_common_sql::Binder;
use databend_common_sql::CteResolution;
use databend_common_sql::DefinitionScope;
use databend_common_sql::Metadata;
use databend_common_sql::NameResolutionContext;
use databend_common_sql::Planner;
use databend_common_sql::TypeChecker;
use databend_common_sql::binder::TableIdentifier;
use databend_common_sql::normalize_identifier;
use databend_common_storages_basic::view_table::QUERY;
use databend_common_storages_basic::view_table::VIEW_ENGINE;
use databend_storages_common_table_meta::table::is_fuse_engine;
use log::info;

use crate::sessions::QueryContext;
use crate::sessions::TableContextSession;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sql::MetadataRef;
use crate::sql::optimizer::ir::Expr;
use crate::sql::optimizer::ir::ExprKind;
use crate::sql::optimizer::ir::QueryPlan;
use crate::sql::plans::AsyncFunctionCall;
use crate::sql::plans::Operator;
use crate::sql::plans::Plan;
use crate::sql::plans::RelOp;
use crate::sql::plans::ScalarExpr;
use crate::sql::plans::SubqueryExpr;
use crate::sql::plans::UDAFCall;
use crate::sql::plans::UDFCall;
use crate::sql::plans::UDFLambdaCall;
use crate::sql::plans::Visitor as ScalarVisitor;

/// Table references a statement may resolve, views included, before it is
/// refused as too costly to check.
const MAX_TABLE_REFERENCES: usize = 256;

/// Why a missed retry may not run again.
pub(crate) enum ReplayRefusal {
    /// Found in the statement the client sent, so the client may be told.
    Statement(String),
    /// Found in catalog objects or stored definitions, which the client may
    /// not be allowed to see, or a failure to check, whose message may quote
    /// SQL. For the server log only; it never contains SQL text.
    Hidden(String),
}

impl ReplayRefusal {
    fn error(err: &ErrorCode) -> Self {
        Self::Hidden(format!("{} ({})", err.name(), err.code()))
    }
}

/// `Ok` if `sql` may run again although an earlier submission of it may have
/// run. Every failure, including one to resolve a name, means it may not.
pub(crate) async fn check_replay_safe(
    ctx: &Arc<QueryContext>,
    sql: &str,
    params: Option<&serde_json::Value>,
) -> std::result::Result<(), ReplayRefusal> {
    if ctx.txn_mgr().lock().is_active() {
        return Err(ReplayRefusal::Statement(
            "it runs in an active transaction".to_string(),
        ));
    }
    // Parse as the planner will, so the check sees the statement that runs.
    let planner = Planner::new(ctx.clone());
    let extras = match params {
        Some(params) => planner.parse_sql_with_params(sql, params),
        None => planner.parse_sql(sql),
    }
    .map_err(|err| ReplayRefusal::error(&err))?;
    let Statement::Query(query) = extras.statement else {
        return Err(ReplayRefusal::Statement("it is not a query".to_string()));
    };

    let settings = ctx.get_settings();
    let mut check = ReplayCheck {
        ctx: ctx.clone(),
        // The statement has no hints, which the planner would apply first.
        name_resolution_ctx: NameResolutionContext::try_from(settings.as_ref())
            .map_err(|err| ReplayRefusal::error(&err))?,
        dialect: settings
            .get_sql_dialect()
            .map_err(|err| ReplayRefusal::error(&err))?,
        checked_views: HashSet::new(),
        table_references: 0,
    };
    check.check(query).await
}

struct ReplayCheck {
    ctx: Arc<QueryContext>,
    name_resolution_ctx: NameResolutionContext,
    dialect: Dialect,
    checked_views: HashSet<(String, String, String)>,
    table_references: usize,
}

/// A query to check, and the view whose definition it is, if any.
struct Pending {
    query: Box<Query>,
    scope: DefinitionScope,
    view: Option<String>,
}

impl ReplayCheck {
    /// Checks a query and, through the views it reads, their definitions. A
    /// view definition binds in its own namespace, without the caller's CTEs.
    async fn check(&mut self, query: Box<Query>) -> std::result::Result<(), ReplayRefusal> {
        let mut pending = vec![Pending {
            query,
            scope: DefinitionScope::session(),
            view: None,
        }];
        while let Some(Pending { query, scope, view }) = pending.pop() {
            let mut syntax = SyntaxCheck {
                name_resolution_ctx: &self.name_resolution_ctx,
                cte_resolution: scope.cte_resolution(),
                ctes: vec![],
                tables: vec![],
            };
            if let Err(reason) = query.walk(&mut syntax) {
                return Err(match view {
                    None => ReplayRefusal::Statement(reason),
                    Some(view) => ReplayRefusal::Hidden(format!("view {view}: {reason}")),
                });
            }

            // The same names the binder resolves, in the same namespace.
            let names = {
                let binder = Binder::new(
                    self.ctx.clone(),
                    CatalogManager::instance(),
                    self.name_resolution_ctx.clone(),
                    Metadata::default_ref(),
                )
                .with_definition_scope(scope);
                syntax
                    .tables
                    .iter()
                    .map(|(table_ref, may_name_cte)| {
                        let identifier = TableIdentifier::new_with_ref(&binder, table_ref, &None);
                        (
                            identifier.catalog_name(),
                            identifier.database_name(),
                            identifier.table_name(),
                            *may_name_cte,
                        )
                    })
                    .collect::<Vec<_>>()
            };
            for (catalog, database, name, may_name_cte) in names {
                self.table_references += 1;
                if self.table_references > MAX_TABLE_REFERENCES {
                    return Err(ReplayRefusal::Hidden(
                        "it reads too many tables to check".to_string(),
                    ));
                }
                let object = format!("{catalog}.{database}.{name}");
                if catalog != CATALOG_DEFAULT {
                    return Err(ReplayRefusal::Hidden(format!(
                        "{object} is not in the default catalog"
                    )));
                }
                // Through the query's table cache, so the binder sees this object
                // even if the name is redefined meanwhile.
                let table = match self
                    .ctx
                    .resolve_data_source(&catalog, &database, &name, None)
                    .await
                {
                    Ok(table) => table,
                    Err(err)
                        if may_name_cte
                            && matches!(
                                err.code(),
                                ErrorCode::UNKNOWN_TABLE | ErrorCode::UNKNOWN_DATABASE
                            ) =>
                    {
                        continue;
                    }
                    Err(err) => return Err(ReplayRefusal::error(&err)),
                };
                if may_name_cte {
                    return Err(ReplayRefusal::Hidden(format!(
                        "{object} names both a CTE and a table"
                    )));
                }
                match readable_kind(table.as_ref(), &database) {
                    Err(reason) => {
                        return Err(ReplayRefusal::Hidden(format!("{object} {reason}")));
                    }
                    Ok(Readable::Table) => {}
                    Ok(Readable::View) => {
                        if !self
                            .checked_views
                            .insert((catalog, database.clone(), name.clone()))
                        {
                            continue;
                        }
                        let Some(definition) = table.options().get(QUERY) else {
                            return Err(ReplayRefusal::Hidden(format!(
                                "view {object} has no definition"
                            )));
                        };
                        let stmt = tokenize_sql(definition)
                            .and_then(|tokens| parse_sql(&tokens, self.dialect))
                            .map_err(|err| ReplayRefusal::error(&ErrorCode::from(err)))?
                            .0;
                        let Statement::Query(query) = stmt else {
                            return Err(ReplayRefusal::Hidden(format!(
                                "view {object} is not defined by a query"
                            )));
                        };
                        pending.push(Pending {
                            query,
                            scope: DefinitionScope::from_stored_options(table.options()),
                            view: Some(object),
                        });
                    }
                }
            }
        }
        Ok(())
    }
}

/// Rejects syntax that may have side effects or run SQL while binding, and
/// collects the table names to resolve. Its error is the reason.
struct SyntaxCheck<'a> {
    name_resolution_ctx: &'a NameResolutionContext,
    cte_resolution: CteResolution,
    /// The CTE names of the enclosing queries.
    ctes: Vec<Vec<String>>,
    /// Each table name, and whether it may name a CTE instead.
    tables: Vec<(TableRef, bool)>,
}

type SyntaxResult<T> = std::result::Result<T, String>;

impl Visitor for SyntaxCheck<'_> {
    type Error = String;
    type Break = ();

    fn visit_query(&mut self, query: &Query) -> SyntaxResult<VisitControl> {
        let mut names = vec![];
        if let Some(with) = &query.with {
            for cte in &with.ctes {
                // Binding a materialized CTE creates a temporary table.
                if cte.user_specified_materialized || cte.materialized {
                    return Err("it has a materialized CTE".to_string());
                }
                names.push(normalize_identifier(&cte.alias.name, self.name_resolution_ctx).name);
            }
        }
        self.ctes.push(names);
        Ok(VisitControl::Continue)
    }

    fn leave_query(&mut self, _query: &Query) -> SyntaxResult<()> {
        self.ctes.pop();
        Ok(())
    }

    fn visit_select_stmt(&mut self, select: &SelectStmt) -> SyntaxResult<VisitControl> {
        // The planner applies SET_VAR hints before binding. They can change how
        // names resolve, so the names checked here might not be the names bound.
        if select.hints.is_some() {
            return Err("it has hints".to_string());
        }
        Ok(VisitControl::Continue)
    }

    fn visit_table_reference(&mut self, table: &TableReference) -> SyntaxResult<VisitControl> {
        // Exhaustive, so that new syntax needs a decision here.
        match table {
            TableReference::Table {
                table,
                temporal,
                with_options,
                pivot,
                unpivot,
                span: _,
                alias: _,
                sample: _,
            } => {
                // A time travel point may be a subquery that the binder runs, and
                // WITH options may consume a stream.
                if temporal.is_some() {
                    return Err("it reads a table at a time travel point".to_string());
                }
                if with_options.is_some() {
                    return Err("it reads a table with options".to_string());
                }
                if pivot.is_some() || unpivot.is_some() {
                    return Err("it uses PIVOT or UNPIVOT".to_string());
                }
                // A name the binder may resolve to a CTE: it then still resolves
                // a table of the same name if no CTE of an enclosing query has it,
                // so such a name is refused if a table exists.
                let name = normalize_identifier(&table.table, self.name_resolution_ctx).name;
                let may_name_cte = self
                    .cte_resolution
                    .may_reference_cte(table.database.is_some())
                    && self.ctes.iter().flatten().any(|cte| *cte == name);
                self.tables.push((table.clone(), may_name_cte));
            }
            TableReference::TableFunction { name, .. } => {
                // Even row generators: a UDTF may take the name of one.
                return Err(format!("it calls the table function `{name}`"));
            }
            TableReference::Subquery { pivot, unpivot, .. } => {
                if pivot.is_some() || unpivot.is_some() {
                    return Err("it uses PIVOT or UNPIVOT".to_string());
                }
            }
            TableReference::Join { .. } => {}
            TableReference::Location { .. } => {
                return Err("it reads a stage or a URI".to_string());
            }
        }
        Ok(VisitControl::Continue)
    }

    fn visit_function_call(&mut self, call: &FunctionCall) -> SyntaxResult<VisitControl> {
        // The type checker looks up a UDF only for a name that is none of
        // these, and a UDF may not take a built-in name.
        let name = call.name.name.to_ascii_lowercase();
        let is_builtin = is_builtin_function(&name)
            || TypeChecker::<()>::all_special_functions()
                .iter()
                .chain(TypeChecker::<()>::all_rewrite_functions())
                .any(|function| AsRef::<str>::as_ref(function).eq_ignore_ascii_case(&name));
        if !is_builtin {
            return Err(format!("`{}` is not a built-in function", call.name));
        }
        // Such as `nextval`, which advances a sequence.
        if ASYNC_FUNCTIONS
            .iter()
            .any(|function| AsRef::<str>::as_ref(function).eq_ignore_ascii_case(&name))
        {
            return Err(format!("it calls `{name}`"));
        }
        Ok(VisitControl::Continue)
    }
}

enum Readable {
    Table,
    View,
}

/// Whether reading `table` has no side effect, given that a view's
/// definition is checked separately. The error completes "<table> ...".
fn readable_kind(table: &dyn Table, database: &str) -> std::result::Result<Readable, String> {
    if table.is_stream() || table.has_changes_source() {
        return Err("reads change data".to_string());
    }
    // A policy's expression is part of every query of the table.
    if table.get_table_info().meta.has_security_policy() {
        return Err("has a masking or row access policy".to_string());
    }
    if table.table_args().is_some() {
        return Err("is a table function".to_string());
    }
    let engine = table.engine();
    if engine == VIEW_ENGINE {
        Ok(Readable::View)
    } else if is_fuse_engine(engine) || database == "system" {
        Ok(Readable::Table)
    } else if engine == MATERIALIZED_VIEW_ENGINE {
        Err("is a materialized view".to_string())
    } else {
        Err(format!("has engine {engine}"))
    }
}

/// Checks the bound plan of a statement that `check_replay_safe` accepted.
/// It is a second line of defense against an object that the syntax check
/// resolved differently than the binder, and refuses what that check refuses.
/// It runs before privileges are checked, so the reason is only logged.
pub(crate) fn check_replay_safe_plan(ctx: &QueryContext, plan: &Plan) -> Result<()> {
    plan_refusal(ctx, plan).map_err(|reason| {
        info!("Replayed statement refused after binding: {reason}");
        ErrorCode::QuerySubmissionOutcomeUnknown(
            "Query submission outcome unknown: the statement cannot be shown to be replay safe",
        )
    })
}

fn plan_refusal(ctx: &QueryContext, plan: &Plan) -> std::result::Result<(), String> {
    let Plan::Query {
        s_expr, metadata, ..
    } = plan
    else {
        return Err("it is not a query".to_string());
    };
    if ctx.txn_mgr().lock().is_active() {
        return Err("it runs in an active transaction".to_string());
    }
    check_tables(ctx, metadata)?;
    let safe = match s_expr.as_ref() {
        QueryPlan::Logical(expr) => expr_is_replay_safe(expr),
        QueryPlan::Planned(planned) => expr_is_replay_safe(planned.expr()),
    };
    if !safe {
        return Err("its plan calls a UDF or an async function, or writes".to_string());
    }
    Ok(())
}

fn check_tables(ctx: &QueryContext, metadata: &MetadataRef) -> std::result::Result<(), String> {
    let catalog = ctx
        .get_default_catalog()
        .map_err(|err| format!("{} ({})", err.name(), err.code()))?;
    let metadata = metadata.read();
    for entry in metadata.tables() {
        let table = entry.table();
        let object = format!("{}.{}.{}", entry.catalog(), entry.database(), table.name());
        // The binder registers table functions under the `system` database.
        if entry.database() == "system" && catalog.exists_table_function(table.name()) {
            return Err(format!("{object} is a table function"));
        }
        if entry.catalog() != CATALOG_DEFAULT {
            return Err(format!("{object} is not in the default catalog"));
        }
        readable_kind(table.as_ref(), entry.database())
            .map_err(|reason| format!("{object} {reason}"))?;
    }
    Ok(())
}

#[recursive::recursive]
fn expr_is_replay_safe<K: ExprKind>(expr: &Expr<K>) -> bool {
    let op = expr.plan();
    // Exhaustive, so that a new operator needs a decision here.
    let op_is_safe = match op.rel_op() {
        RelOp::Scan
        | RelOp::Join
        | RelOp::EvalScalar
        | RelOp::Filter
        | RelOp::Aggregate
        | RelOp::Sort
        | RelOp::Limit
        | RelOp::TopN
        | RelOp::Exchange
        | RelOp::UnionAll
        | RelOp::DummyTableScan
        | RelOp::Window
        | RelOp::WindowGroup
        | RelOp::ProjectSet
        | RelOp::ConstantTableScan
        | RelOp::ExpressionScan
        | RelOp::CacheScan
        | RelOp::RecursiveCteScan
        | RelOp::MaterializedCTE
        | RelOp::MaterializeCTERef
        | RelOp::Sequence => true,
        RelOp::Udf
        | RelOp::Udaf
        | RelOp::AsyncFunction
        | RelOp::MergeInto
        | RelOp::CompactBlock
        | RelOp::MutationSource => false,
    };
    op_is_safe
        && op.scalar_expr_iter().all(scalar_is_replay_safe)
        && expr.children().all(expr_is_replay_safe)
}

fn scalar_is_replay_safe(scalar: &ScalarExpr) -> bool {
    let mut visitor = ReplaySafeScalar { safe: true };
    visitor.visit(scalar).is_ok() && visitor.safe
}

struct ReplaySafeScalar {
    safe: bool,
}

impl<'a> ScalarVisitor<'a> for ReplaySafeScalar {
    fn visit_subquery(&mut self, subquery: &'a SubqueryExpr) -> Result<()> {
        self.safe &= expr_is_replay_safe(&subquery.subquery);
        if let Some(child_expr) = subquery.child_expr.as_ref() {
            self.visit(child_expr)?;
        }
        Ok(())
    }

    fn visit_udf_call(&mut self, _: &'a UDFCall) -> Result<()> {
        self.safe = false;
        Ok(())
    }

    fn visit_udf_lambda_call(&mut self, _: &'a UDFLambdaCall) -> Result<()> {
        self.safe = false;
        Ok(())
    }

    fn visit_udaf_call(&mut self, _: &'a UDAFCall) -> Result<()> {
        self.safe = false;
        Ok(())
    }

    fn visit_async_function_call(&mut self, _: &'a AsyncFunctionCall) -> Result<()> {
        self.safe = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_sql::planner::QueryExecutor;

    use super::*;
    use crate::schedulers::ServiceQueryExecutor;
    use crate::test_kits::TestFixture;

    /// The checks after binding do not rely on the syntax check: each statement
    /// here is refused, or allowed, by the bound plan alone.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_plan_check_without_syntax_check() -> anyhow::Result<()> {
        let fixture = TestFixture::setup().await?;
        for sql in [
            "CREATE TABLE replay_plan_t (a INT)",
            "CREATE VIEW replay_plan_v AS SELECT number FROM numbers(1)",
            "CREATE SEQUENCE replay_plan_seq",
        ] {
            fixture.execute_command(sql).await?;
        }
        for (sql, allowed) in [
            ("SELECT COUNT(*) FROM replay_plan_t", true),
            ("SELECT * FROM system.one", true),
            ("SELECT * FROM numbers(1)", false),
            ("SELECT * FROM replay_plan_v", false),
            ("SELECT nextval(replay_plan_seq)", false),
            ("INSERT INTO replay_plan_t VALUES (1)", false),
        ] {
            let ctx = fixture.new_query_ctx().await?;
            let (plan, _) = Planner::new(ctx.clone()).plan_sql(sql).await?;
            let result = check_replay_safe_plan(&ctx, &plan);
            assert_eq!(result.is_ok(), allowed, "{sql}: {result:?}");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_replay_runs_no_nested_sql() -> anyhow::Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        ctx.forbid_nested_execution();
        // As the planner's executor is made, sharing the query's state.
        let executor = ServiceQueryExecutor::new(QueryContext::create_from(ctx.as_ref()));
        let err = executor
            .execute_query_with_sql_string("SELECT 1")
            .await
            .err()
            .unwrap();
        assert_eq!(err.code(), ErrorCode::QUERY_SUBMISSION_OUTCOME_UNKNOWN);
        Ok(())
    }
}
