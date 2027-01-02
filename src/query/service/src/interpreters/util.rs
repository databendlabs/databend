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

use std::sync::Arc;

use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TableAlias;
use databend_common_ast::ast::quote::NamePosition;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_catalog::catalog::Catalog;
use databend_common_exception::ErrorCode;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::display::scalar_ref_to_string;
use databend_common_meta_app::principal::SENSITIVE_SYSTEM_RESOURCE;
use databend_common_meta_app::principal::UserInfo;
use databend_common_script::Client;
use databend_common_script::ScriptVarValue;
use databend_common_script::ir::ColumnAccess;
use databend_common_sql::DefinitionScope;
use databend_common_sql::Metadata;
use databend_common_sql::NameResolutionContext;
use databend_common_sql::Planner;
use databend_common_sql::ScriptVarRef;
use futures_util::TryStreamExt;
use itertools::Itertools;

use crate::interpreters::InterpreterFactory;
use crate::interpreters::common::LineageOrigin;
use crate::interpreters::common::QueryFinishHooks;
use crate::interpreters::common::lineage_enabled;
use crate::interpreters::interpreter::attach_query_hash;
use crate::interpreters::interpreter::auto_commit_if_not_allowed_in_transaction;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextQueryIdentity;
use crate::sessions::TableContextQueryInfo;
use crate::sessions::TableContextSettings;

pub fn check_system_history(
    catalog: &Arc<dyn Catalog>,
    db_name: &str,
) -> databend_common_exception::Result<()> {
    if !catalog.is_external() && db_name.eq_ignore_ascii_case(SENSITIVE_SYSTEM_RESOURCE) {
        return Err(ErrorCode::IllegalGrant(
            "Can not modify system_history ownership",
        ));
    }
    Ok(())
}

pub fn check_system_history_stage(
    stage_name: &str,
    sensitive_system_stage: &str,
) -> databend_common_exception::Result<()> {
    if stage_name.eq_ignore_ascii_case(sensitive_system_stage) {
        return Err(ErrorCode::IllegalGrant(
            "Can not modify system history stage {sensitive_system_stage} ownership",
        ));
    }
    Ok(())
}

#[allow(clippy::type_complexity)]
pub fn generate_desc_schema(
    schema: TableSchemaRef,
) -> (
    Vec<String>,
    Vec<String>,
    Vec<String>,
    Vec<String>,
    Vec<String>,
) {
    let mut names: Vec<String> = vec![];
    let mut types: Vec<String> = vec![];
    let mut nulls: Vec<String> = vec![];
    let mut default_exprs: Vec<String> = vec![];
    let mut extras: Vec<String> = vec![];

    for field in schema.fields().iter() {
        names.push(field.name().to_string());

        let non_null_type = field.data_type().remove_recursive_nullable();
        types.push(non_null_type.sql_name());
        nulls.push(if field.is_nullable() {
            "YES".to_string()
        } else {
            "NO".to_string()
        });
        match field.default_expr() {
            Some(expr) => {
                default_exprs.push(expr.clone());
            }

            None => {
                default_exprs.push("NULL".to_string());
            }
        }
        let extra = match field.computed_expr() {
            Some(ComputedExpr::Virtual(expr)) => format!("VIRTUAL COMPUTED COLUMN `{}`", expr),
            Some(ComputedExpr::Stored(expr)) => format!("STORED COMPUTED COLUMN `{}`", expr),
            _ => "".to_string(),
        };
        extras.push(extra);
    }
    (names, types, nulls, default_exprs, extras)
}

#[derive(Debug, Clone)]
pub struct QueryResult {
    pub(crate) schema: DataSchemaRef,
    pub(crate) block: DataBlock,
}

pub struct ScriptClient {
    pub(crate) ctx: Arc<QueryContext>,
    // A task has no outer query in the query history, so each statement is logged as one.
    pub(crate) log_statements: bool,
    /// The dialect the script was parsed in.
    pub(crate) dialect: Dialect,
}

impl ScriptClient {
    /// The origin of a statement run by this script. A nested script, e.g. a procedure called
    /// from a script or a task, keeps the origin of the outermost one, which is the query or task
    /// run that history records.
    fn nested_lineage_origin(parent: &Arc<QueryContext>) -> LineageOrigin {
        let origin = parent.get_lineage_origin();
        if !origin.is_empty() {
            return origin;
        }
        LineageOrigin {
            parent_query_id: Some(parent.get_id()),
            ..Default::default()
        }
    }

    fn inherit_query_ctx(parent: &Arc<QueryContext>, child: &Arc<QueryContext>) {
        child.set_ua(parent.get_ua());

        let parent_settings = parent.get_shared_settings();
        if !parent_settings.is_changed() {
            return;
        }

        let child_settings = child.get_shared_settings();
        let parent_changes = parent_settings.changes().clone();
        unsafe {
            child_settings.unchecked_apply_changes(parent_changes.as_ref());
        }
        child_settings.set_query_level_change(parent_settings.query_level_change());
    }
}

impl Client for ScriptClient {
    type Var = Scalar;
    type Set = QueryResult;

    async fn query(
        &self,
        stmt: &Statement,
        names: Vec<ScriptVarValue>,
    ) -> databend_common_exception::Result<Self::Set> {
        // Note: we can't use `QueryContext::create_from`, which does not create a new query.
        // It clones the outer QueryContext and, crucially, shares the same QueryContextShared that the HTTP query engine is already using for the top‑level EXECUTE IMMEDIATE. That shared state contains the running executor and the HTTP PageManager (see HttpQuery::try_create and ExecuteState::pull_and_send). When the RETURN TABLE sub‑query is executed with that shared context, its batches are published straight into the HTTP response queue as if they were the final query result. The HTTP handler drains those pages immediately, so by the time the script engine tries to build the ReturnValue::Set, blocks is empty and the returned table has zero rows. Running the same SELECT outside of the script still works because that query isn’t executed inside an already running HTTP context.
        // Each script statement is a new query, but must plan against the parent's cluster.
        let ctx = self
            .ctx
            .get_current_session()
            .create_query_context_with_cluster(
                self.ctx.get_cluster(),
                self.ctx.get_version(),
                None,
            )?;
        Self::inherit_query_ctx(&self.ctx, &ctx);
        // A suppression covers every statement nested under it, e.g. in a procedure it calls.
        ctx.suppress_lineage(self.ctx.is_lineage_suppressed());
        if lineage_enabled() {
            ctx.attach_lineage_origin(Self::nested_lineage_origin(&self.ctx));
        }

        let mut planner = Planner::new(ctx.clone());
        let query = stmt.to_string();
        // Only bare-name references need the AST; other statements are reparsed in the current
        // dialect, which a statement before them may have changed.
        let extras = if names.is_empty() {
            planner.parse_sql(&query)?
        } else if ctx.get_settings().get_sql_dialect()? == self.dialect {
            let names = names
                .into_iter()
                .map(|name| ScriptVarRef {
                    table: name.table,
                    column: name.column,
                    value: name.value,
                })
                .collect();
            planner = planner.with_definition_scope(DefinitionScope::script(names));
            planner.prepare_stmt(stmt.clone())?
        } else {
            let name = &names[0];
            let name = match &name.table {
                Some(table) => format!("{table}.{}", name.column),
                None => name.column.clone(),
            };
            return Err(ErrorCode::ScriptSemanticError(format!(
                "`{name}` cannot be read by its bare name after `sql_dialect` changes; use a `:var` reference"
            )));
        };
        auto_commit_if_not_allowed_in_transaction(ctx.clone(), &extras.statement).await?;
        let plan = planner.plan_stmt(&extras.statement, false).await?;
        if lineage_enabled() {
            // The statement's lineage reports its own hash, as a top-level query does.
            attach_query_hash(&ctx, &mut Some(extras.statement), &query)?;
        }

        let interpreter = InterpreterFactory::get(ctx.clone(), &plan).await?;
        // Each script statement is a query of its own, so it emits its own lineage.
        let hooks = if self.log_statements {
            QueryFinishHooks::top_level()
        } else {
            QueryFinishHooks::nested_with_hooks().with_lineage()
        };
        let stream = interpreter.execute_with_hooks(ctx.clone(), hooks).await?;
        let blocks = stream.try_collect::<Vec<_>>().await?;
        let mut schema = plan.schema();
        if let Some(real_schema) = interpreter.get_dynamic_schema().await {
            schema = real_schema;
        }

        let block = match blocks.as_slice() {
            [] => DataBlock::empty_with_schema(&schema),
            [block] => block.clone(),
            blocks => DataBlock::concat(blocks)?,
        };

        Ok(QueryResult { schema, block })
    }

    fn unquoted_ident_case_sensitive(&self) -> databend_common_exception::Result<bool> {
        self.ctx.get_settings().get_unquoted_ident_case_sensitive()
    }

    fn var_to_ast(&self, scalar: &Self::Var) -> databend_common_exception::Result<Expr> {
        let scalar = scalar.to_string();
        let ast = parse_expr(&tokenize_sql(&scalar)?, Dialect::PostgreSQL)?;

        Ok(ast)
    }

    fn read_from_set(
        &self,
        set: &Self::Set,
        row: usize,
        col: &ColumnAccess,
    ) -> databend_common_exception::Result<Self::Var> {
        let offset = match col {
            ColumnAccess::Position(offset) => *offset,
            // TODO(andylokandy): name resolution
            ColumnAccess::Name(name) => set
                .schema
                .fields()
                .iter()
                .position(|f| f.name() == name)
                .ok_or_else(|| {
                ErrorCode::ScriptExecutionError(format!(
                    "cannot find column with name {} in block, available columns: {}",
                    name,
                    set.schema
                        .fields()
                        .iter()
                        .map(|f| format!("'{}'", f.name()))
                        .join(", ")
                ))
            })?,
        };
        let col = set.block.columns().get(offset).ok_or_else(|| {
            ErrorCode::ScriptExecutionError(format!(
                "cannot read column at offset {} from block with {} columns",
                offset,
                set.block.num_columns()
            ))
        })?;
        let cell = col
            .index(row)
            .ok_or_else(|| {
                ErrorCode::ScriptExecutionError(format!(
                    "cannot read value at row {} from column with {} rows",
                    row,
                    set.block.num_rows(),
                ))
            })?
            .to_owned();

        Ok(cell)
    }

    fn num_rows(&self, set: &Self::Set) -> usize {
        set.block.num_rows()
    }

    fn is_true(&self, scalar: &Self::Var) -> databend_common_exception::Result<bool> {
        match scalar {
            Scalar::Boolean(v) => Ok(*v),
            _ => Err(ErrorCode::ScriptExecutionError(format!(
                "`is_true` called on non-boolean value {scalar}",
            ))),
        }
    }

    fn format_error(&self, value: &Self::Var) -> databend_common_exception::Result<String> {
        Ok(match value {
            Scalar::String(s) => s.clone(),
            _ => scalar_ref_to_string(&value.as_ref()),
        })
    }
}

/// Wrap the binder's SQL only when the view supplies an explicit column list.
/// The alias and columns are resolved names, not SQL fragments.
pub(super) fn view_definition(
    ctx: &QueryContext,
    subquery: &str,
    view_name: &str,
    column_names: &[String],
    field_count: usize,
) -> databend_common_exception::Result<String> {
    if column_names.is_empty() {
        return Ok(subquery.to_owned());
    }
    if field_count != column_names.len() {
        return Err(ErrorCode::BadDataArrayLength(format!(
            "column name length mismatch, expect {field_count}, got {}",
            column_names.len(),
        )));
    }
    let names = NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
    let alias = TableAlias {
        name: names.resolved_identifier(None, view_name, NamePosition::AfterAs)?,
        columns: column_names
            .iter()
            .map(|name| names.resolved_identifier(None, name, NamePosition::Ident))
            .collect::<databend_common_exception::Result<_>>()?,
        keep_database_name: false,
    };
    Ok(format!("SELECT * FROM ({subquery}) AS {alias}"))
}

/// Check if a view's subquery references itself (directly or indirectly),
/// which would create a circular dependency.
pub fn check_view_circular_dependency(
    metadata: &Metadata,
    catalog: &str,
    database: &str,
    view_name: &str,
) -> databend_common_exception::Result<()> {
    if metadata.tables().iter().any(|table| {
        table.catalog() == catalog && table.database() == database && table.name() == view_name
    }) {
        return Err(ErrorCode::ViewDependencyError(format!(
            "View dependency loop detected (view: {}.{})",
            database, view_name
        )));
    }
    Ok(())
}

#[derive(serde::Serialize)]
pub struct AuditElement<'a, T: serde::Serialize> {
    user: String,
    hostname: String,
    action_type: &'static str,
    action: &'a T,
}

impl<'a, T: serde::Serialize> AuditElement<'a, T> {
    pub fn create(user: &UserInfo, action_type: &'static str, action: &'a T) -> Self {
        AuditElement {
            action,
            action_type,
            user: user.name.clone(),
            hostname: user.hostname.clone(),
        }
    }
}
