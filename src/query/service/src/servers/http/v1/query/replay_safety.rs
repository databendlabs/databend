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

/// `Ok` if `sql` may run again although an earlier submission of it may have
/// run. Every error, including a failure to resolve a name, means it may not.
pub(crate) async fn check_replay_safe(
    ctx: &Arc<QueryContext>,
    sql: &str,
    params: Option<&serde_json::Value>,
) -> Result<()> {
    if ctx.txn_mgr().lock().is_active() {
        return Err(not_replay_safe("it runs in an active transaction"));
    }
    // Parse as the planner will, so the check sees the statement that runs.
    let planner = Planner::new(ctx.clone());
    let extras = match params {
        Some(params) => planner.parse_sql_with_params(sql, params)?,
        None => planner.parse_sql(sql)?,
    };
    let Statement::Query(query) = extras.statement else {
        return Err(not_replay_safe("it is not a query"));
    };

    let settings = ctx.get_settings();
    let mut check = ReplayCheck {
        ctx: ctx.clone(),
        name_resolution_ctx: NameResolutionContext::try_from(settings.as_ref())?,
        dialect: settings.get_sql_dialect()?,
        checked_views: HashSet::new(),
        table_references: 0,
    };
    check.check(query, DefinitionScope::session()).await
}

fn not_replay_safe(reason: impl std::fmt::Display) -> ErrorCode {
    ErrorCode::QuerySubmissionOutcomeUnknown(format!("the statement is not replay safe: {reason}"))
}

struct ReplayCheck {
    ctx: Arc<QueryContext>,
    name_resolution_ctx: NameResolutionContext,
    dialect: Dialect,
    checked_views: HashSet<(String, String, String)>,
    table_references: usize,
}

impl ReplayCheck {
    /// Checks a query and, through the views it reads, their definitions. A
    /// view definition binds in its own namespace, without the caller's CTEs.
    async fn check(&mut self, query: Box<Query>, scope: DefinitionScope) -> Result<()> {
        let mut pending = vec![(query, scope)];
        while let Some((query, scope)) = pending.pop() {
            let mut syntax = SyntaxCheck {
                name_resolution_ctx: &self.name_resolution_ctx,
                ctes: vec![],
                tables: vec![],
            };
            query.walk(&mut syntax)?;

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
                    return Err(not_replay_safe("it reads too many tables to check"));
                }
                if catalog != CATALOG_DEFAULT {
                    return Err(not_replay_safe(format!(
                        "`{catalog}.{database}.{name}` is not in the default catalog"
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
                    Err(err) => return Err(err),
                };
                if may_name_cte {
                    return Err(not_replay_safe(format!(
                        "`{name}` names both a CTE and a table"
                    )));
                }
                match readable_kind(table.as_ref(), &database)? {
                    Readable::Table => {}
                    Readable::View => {
                        if !self
                            .checked_views
                            .insert((catalog, database.clone(), name.clone()))
                        {
                            continue;
                        }
                        let definition = table.options().get(QUERY).ok_or_else(|| {
                            not_replay_safe(format!("view `{database}.{name}` has no definition"))
                        })?;
                        let tokens = tokenize_sql(definition)?;
                        let (stmt, _) = parse_sql(&tokens, self.dialect)?;
                        let Statement::Query(query) = stmt else {
                            return Err(not_replay_safe(format!(
                                "view `{database}.{name}` is not defined by a query"
                            )));
                        };
                        pending
                            .push((query, DefinitionScope::from_stored_options(table.options())));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Rejects syntax that may have side effects or run SQL while binding, and
/// collects the table names to resolve.
struct SyntaxCheck<'a> {
    name_resolution_ctx: &'a NameResolutionContext,
    /// The CTE names of the enclosing queries.
    ctes: Vec<Vec<String>>,
    /// Each table name, and whether it may name a CTE instead.
    tables: Vec<(TableRef, bool)>,
}

impl Visitor for SyntaxCheck<'_> {
    type Error = ErrorCode;
    type Break = ();

    fn visit_query(&mut self, query: &Query) -> Result<VisitControl> {
        let mut names = vec![];
        if let Some(with) = &query.with {
            for cte in &with.ctes {
                // Binding a materialized CTE creates a temporary table.
                if cte.user_specified_materialized || cte.materialized {
                    return Err(not_replay_safe("it has a materialized CTE"));
                }
                names.push(normalize_identifier(&cte.alias.name, self.name_resolution_ctx).name);
            }
        }
        self.ctes.push(names);
        Ok(VisitControl::Continue)
    }

    fn leave_query(&mut self, _query: &Query) -> Result<()> {
        self.ctes.pop();
        Ok(())
    }

    fn visit_table_reference(&mut self, table: &TableReference) -> Result<VisitControl> {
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
                    return Err(not_replay_safe("it reads a table at a time travel point"));
                }
                if with_options.is_some() {
                    return Err(not_replay_safe("it reads a table with options"));
                }
                if pivot.is_some() || unpivot.is_some() {
                    return Err(not_replay_safe("it uses PIVOT or UNPIVOT"));
                }
                // Any CTE of this name: the binder may still resolve a table of
                // the same name, so such a name is refused if a table exists.
                let name = normalize_identifier(&table.table, self.name_resolution_ctx).name;
                let may_name_cte = self.ctes.iter().flatten().any(|cte| *cte == name);
                self.tables.push((table.clone(), may_name_cte));
            }
            TableReference::TableFunction { name, .. } => {
                // Even row generators: a UDTF may take the name of one.
                return Err(not_replay_safe(format!(
                    "it calls the table function `{name}`"
                )));
            }
            TableReference::Subquery { pivot, unpivot, .. } => {
                if pivot.is_some() || unpivot.is_some() {
                    return Err(not_replay_safe("it uses PIVOT or UNPIVOT"));
                }
            }
            TableReference::Join { .. } => {}
            TableReference::Location { .. } => {
                return Err(not_replay_safe("it reads a stage or a URI"));
            }
        }
        Ok(VisitControl::Continue)
    }

    fn visit_function_call(&mut self, call: &FunctionCall) -> Result<VisitControl> {
        // The type checker looks up a UDF only for a name that is none of
        // these, and a UDF may not take a built-in name.
        let name = call.name.name.to_ascii_lowercase();
        let is_builtin = is_builtin_function(&name)
            || TypeChecker::<()>::all_special_functions()
                .iter()
                .chain(TypeChecker::<()>::all_rewrite_functions())
                .any(|function| AsRef::<str>::as_ref(function).eq_ignore_ascii_case(&name));
        if !is_builtin {
            return Err(not_replay_safe(format!(
                "`{}` is not a built-in function",
                call.name
            )));
        }
        // Such as `nextval`, which advances a sequence.
        if ASYNC_FUNCTIONS
            .iter()
            .any(|function| AsRef::<str>::as_ref(function).eq_ignore_ascii_case(&name))
        {
            return Err(not_replay_safe(format!("it calls `{name}`")));
        }
        Ok(VisitControl::Continue)
    }
}

enum Readable {
    Table,
    View,
}

/// Whether reading `table` has no side effect, given that a view's
/// definition is checked separately.
fn readable_kind(table: &dyn Table, database: &str) -> Result<Readable> {
    let name = table.name();
    if table.is_stream() || table.has_changes_source() {
        return Err(not_replay_safe(format!("`{name}` reads change data")));
    }
    // A policy's expression is part of every query of the table.
    if table.get_table_info().meta.has_security_policy() {
        return Err(not_replay_safe(format!(
            "`{name}` has a masking or row access policy"
        )));
    }
    if table.table_args().is_some() {
        return Err(not_replay_safe(format!("`{name}` is a table function")));
    }
    let engine = table.engine();
    if engine == VIEW_ENGINE {
        Ok(Readable::View)
    } else if is_fuse_engine(engine) || database.eq_ignore_ascii_case("system") {
        Ok(Readable::Table)
    } else if engine == MATERIALIZED_VIEW_ENGINE {
        Err(not_replay_safe(format!("`{name}` is a materialized view")))
    } else {
        Err(not_replay_safe(format!(
            "`{name}` is a table of engine {engine}"
        )))
    }
}

/// Checks the bound plan of a statement that `check_replay_safe` accepted.
/// It is a second line of defense against an object that the syntax check
/// resolved differently than the binder, and refuses what that check refuses.
pub(crate) fn check_replay_safe_plan(ctx: &QueryContext, plan: &Plan) -> Result<()> {
    let Plan::Query {
        s_expr, metadata, ..
    } = plan
    else {
        return Err(not_replay_safe("it is not a query"));
    };
    if ctx.txn_mgr().lock().is_active() {
        return Err(not_replay_safe("it runs in an active transaction"));
    }
    check_tables(ctx, metadata)?;
    let safe = match s_expr.as_ref() {
        QueryPlan::Logical(expr) => expr_is_replay_safe(expr),
        QueryPlan::Planned(planned) => expr_is_replay_safe(planned.expr()),
    };
    if !safe {
        return Err(not_replay_safe(
            "its plan calls a UDF or an async function, or writes",
        ));
    }
    Ok(())
}

fn check_tables(ctx: &QueryContext, metadata: &MetadataRef) -> Result<()> {
    let catalog = ctx.get_default_catalog()?;
    let metadata = metadata.read();
    for entry in metadata.tables() {
        let table = entry.table();
        // The binder registers table functions under the `system` database.
        if entry.database() == "system" && catalog.exists_table_function(table.name()) {
            return Err(not_replay_safe(format!(
                "`{}` is a table function",
                table.name()
            )));
        }
        if entry.catalog() != CATALOG_DEFAULT {
            return Err(not_replay_safe(format!(
                "`{}` is not in the default catalog",
                table.name()
            )));
        }
        readable_kind(table.as_ref(), entry.database())?;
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
