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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Display;
use std::sync::Arc;
use std::sync::LazyLock;

use databend_common_ast::ast::CTE;
use databend_common_ast::ast::FunctionCall;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::IdentifierType;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TableReference;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_sql;
use databend_common_ast::parser::tokenize_sql;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ContextDeps;
use databend_common_expression::FunctionKind;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchemaRef;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::is_cacheable_function;
use databend_common_meta_app::schema::MATERIALIZED_VIEW_ENGINE;
use databend_common_meta_app::schema::MVInfo;
use databend_common_meta_app::schema::SecurityPolicyColumnMap;
use databend_common_meta_app::schema::TableMeta;
use databend_common_settings::ChangeValue;
use databend_common_storages_basic::view_table::QUERY;
use databend_common_storages_basic::view_table::VIEW_ENGINE;
use databend_storages_common_cache::CacheAccessor;
use databend_storages_common_cache::CacheValue;
use databend_storages_common_cache::InMemoryLruCache;
use databend_storages_common_table_meta::table::OPT_KEY_MATERIALIZED_VIEW_SOURCE_SNAPSHOT_LOCATION;
use databend_storages_common_table_meta::table::OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_SEQ;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use derive_visitor::Drive;
use derive_visitor::Visitor;
use itertools::Itertools;
use parking_lot::RwLock;
use sha2::Digest;
use sha2::Sha256;

use crate::DefinitionScope;
use crate::NameResolutionContext;
use crate::Planner;
use crate::TableEntry;
use crate::is_context_function;
use crate::is_value_function;
use crate::normalize_identifier;
use crate::optimizer::ir::PlannedQuery;
use crate::optimizer::ir::QueryPlan;
use crate::planner::binder::MVSourceBindings;
use crate::planner::context_values::resolve_context_values;
use crate::planner::plan_cache_params::LiteralParams;
use crate::planner::plan_cache_params::Param;
use crate::planner::plan_cache_params::replace_params;
use crate::planner::plan_cache_params::replaceable_in;
use crate::plans::Plan;

#[derive(Clone)]
pub struct PlanCacheItem {
    pub(crate) plan: Plan,
    pub(crate) setting_changes: Vec<(String, ChangeValue)>,
    pub(crate) variables: HashMap<String, Scalar>,
    /// Binding marked the query result cache unusable, for example because the statement calls
    /// `now()`. A plan cache hit skips binding, so the flag is kept here and applied on hit.
    pub(crate) result_cache_uncacheable: bool,
    /// The context planning took values from, such as the date of `today()` or the user of
    /// `current_user()`, and their values, see `resolve_context_values`. The plan is reused
    /// only by a query with the same values.
    pub(crate) context_deps: ContextDeps,
    pub(crate) context_values: Vec<String>,
    /// Values binding and planning added to the result cache key, such as the value of
    /// `current_role()` in a masking policy, the context of `context_deps`, or a materialized
    /// view the plan reads. A plan cache hit skips binding and planning, so they are kept here
    /// and added on hit: without them, a result would be cached under a key that other users
    /// and roles share.
    pub(crate) result_cache_key_extras: Vec<String>,
    /// The literals the plan was built with, when it is cached under the key that holds them as
    /// parameters, see `plan_cache_params`: the plan of other values is this plan with them
    /// replaced. `None` when it is cached under the whole statement.
    pub(crate) params: Option<Vec<Param>>,
}

static PLAN_CACHE: LazyLock<InMemoryLruCache<PlanCacheItem>> =
    LazyLock::new(|| InMemoryLruCache::with_items_capacity("planner_cache".to_string(), 512));

impl From<PlanCacheItem> for CacheValue<PlanCacheItem> {
    fn from(val: PlanCacheItem) -> Self {
        CacheValue::new(val, 1024)
    }
}

impl Planner {
    pub(crate) fn planner_cache_key(format_sql: &str) -> String {
        // use sha2 to encode the sql
        format!("{:x}", Sha256::digest(format_sql))
    }

    pub(crate) async fn build_plan_cache_context(
        &self,
        name_resolution_ctx: NameResolutionContext,
        stmt: &Statement,
        distributed: bool,
    ) -> Result<Option<PlanCacheContext>> {
        // The settings of `SETTINGS (...) SELECT ...` are applied before the cache is read, and
        // a cached plan is reused only under the same settings.
        let query = match stmt {
            Statement::StatementWithSettings { stmt, .. } => stmt.as_ref(),
            stmt => stmt,
        };
        if !matches!(query, Statement::Query(_))
            || !self.ctx.get_settings().get_enable_planner_cache()?
        {
            return Ok(None);
        }

        let mut visitor = TableRefVisitor {
            ctx: self.ctx.clone(),
            table_snapshots: vec![],
            name_resolution_ctx: name_resolution_ctx.clone(),
            dialect: self.ctx.get_settings().get_sql_dialect()?,
            scope: DefinitionScope::session(),
            cte_names: HashSet::new(),
            skipped_cte_names: HashSet::new(),
            cte_read_twice: false,
            views: vec![],
            visited_views: HashSet::new(),
            cache_miss: false,
            has_security_policy: false,
            mv_sources: vec![],
        };
        visitor.visit(stmt);

        if visitor.cache_miss || visitor.table_snapshots.is_empty() {
            return Ok(None);
        }
        let Some(mv_source_bindings) = self.read_mv_source_bindings(&visitor.mv_sources).await
        else {
            return Ok(None);
        };
        let mv_fingerprints = visitor
            .mv_sources
            .iter()
            .map(|source| mv_fingerprint(source.1, &mv_source_bindings[source]))
            .collect::<Vec<_>>();

        let func_ctx = self.ctx.get_function_context()?;
        // The plan of other values keys the query result cache by the statement, and binding
        // keys it by the query of `SETTINGS (...) SELECT ...`: such a statement is cached whole.
        // A CTE read twice may be bound twice, its constants with the same spans, and the
        // optimizer may fold one of them away: replacing the other then plans another query.
        let params = (matches!(stmt, Statement::Query(_)) && !visitor.cte_read_twice)
            .then(|| {
                LiteralParams::extract(stmt, self.ctx.clone(), &name_resolution_ctx, &func_ctx)
            })
            .flatten();
        let key_of = |stmt: &dyn Display| {
            self.planner_cache_key_for_stmt(
                stmt,
                visitor.has_security_policy,
                &mv_fingerprints,
                distributed,
            )
        };
        let (cache_key, params) = match params {
            Some(params) => {
                // The statement is formatted once, for its key and for the plans of its values.
                let formatted_stmt = stmt.to_string();
                (
                    key_of(&formatted_stmt)?,
                    Some(BoundParams {
                        cache_key: key_of(&params.key)?,
                        params: params.params,
                        formatted_stmt,
                    }),
                )
            }
            None => (key_of(stmt)?, None),
        };
        Ok(Some(PlanCacheContext {
            cache_key,
            table_snapshots: visitor.table_snapshots,
            skipped_cte_names: visitor.skipped_cte_names,
            mv_source_bindings,
            params,
        }))
    }

    /// The valid materialized views of each source table, once per table. `None` if one cannot
    /// be read; the statement is then not cached. Read only once the statement is known to be
    /// cacheable, as keying a plan that is not cached would read them for nothing.
    async fn read_mv_source_bindings(&self, sources: &[(String, u64)]) -> Option<MVSourceBindings> {
        let tenant = self.ctx.get_tenant();
        let mut bindings = MVSourceBindings::with_capacity(sources.len());
        for source @ (catalog, source_table_id) in sources {
            if bindings.contains_key(source) {
                continue;
            }
            let materialized_views = self
                .ctx
                .get_catalog(catalog)
                .await
                .ok()?
                .list_valid_mvs_by_source_table_id(&tenant, *source_table_id)
                .await
                .ok()?;
            bindings.insert(source.clone(), Arc::new(materialized_views));
        }
        Some(bindings)
    }

    /// `distributed` tells whether the statement is optimized for distributed execution. A
    /// distributed plan fails where the same statement is planned locally, such as in the
    /// single-node context of the task service, and a local plan leaves a cluster unused.
    fn planner_cache_key_for_stmt(
        &self,
        stmt: &dyn Display,
        has_security_policy: bool,
        mv_fingerprints: &[String],
        distributed: bool,
    ) -> Result<String> {
        let mv_fingerprint = mv_fingerprints.join("\0");
        let distribution = if distributed { "distributed" } else { "local" };
        // An unqualified name resolves in the current database. A hit only checks that each
        // table the statement reads is one the plan reads, so `SELECT ... FROM db1.t, t`
        // planned in `db2` would otherwise be reused in `db1`, still reading `db2.t`.
        let namespace = format!(
            "{}\0{}",
            self.ctx.get_current_catalog(),
            self.ctx.get_current_database()
        );
        if has_security_policy {
            return Ok(Self::planner_cache_key(&format!(
                "{}\0{}\0{}\0{}\0{}",
                self.security_policy_cache_key_prefix()?,
                namespace,
                distribution,
                mv_fingerprint,
                stmt
            )));
        }

        Ok(Self::planner_cache_key(&format!(
            "{}\0{}\0{}\0{}",
            namespace, distribution, mv_fingerprint, stmt
        )))
    }

    fn security_policy_cache_key_prefix(&self) -> Result<String> {
        let user = self
            .ctx
            .get_current_user()?
            .identity()
            .display()
            .to_string();
        let role = self
            .ctx
            .get_current_role()
            .map(|r| r.name)
            .unwrap_or_default();

        let mut secondary_roles = self.ctx.get_secondary_roles();
        if let Some(roles) = &mut secondary_roles {
            roles.sort();
        }

        Ok(format!(
            "secure\0{}\0{}\0{}",
            user,
            role,
            Self::secondary_roles_cache_key(secondary_roles.as_deref()),
        ))
    }

    fn secondary_roles_cache_key(secondary_roles: Option<&[String]>) -> String {
        match secondary_roles {
            None => "ALL".to_string(),
            Some([]) => "NONE".to_string(),
            Some(roles) => format!("SOME:{}", roles.join(",")),
        }
    }

    /// The cached plan of the statement: the one cached for its parameters, with the values of
    /// the statement, else the one cached under the whole statement.
    pub(crate) async fn get_cache(&self, cache_ctx: &PlanCacheContext) -> Option<Plan> {
        debug_assert!(!cache_ctx.table_snapshots.is_empty());

        if let Some(params) = &cache_ctx.params
            && let Some(plan) = self
                .get_cache_of_key(&params.cache_key, cache_ctx, Some(params))
                .await
        {
            return Some(plan);
        }
        self.get_cache_of_key(&cache_ctx.cache_key, cache_ctx, None)
            .await
    }

    async fn get_cache_of_key(
        &self,
        cache_key: &str,
        cache_ctx: &PlanCacheContext,
        params: Option<&BoundParams>,
    ) -> Option<Plan> {
        let cache = LazyLock::force(&PLAN_CACHE);
        let plan_item = cache.get(cache_key)?;

        let settings = self.ctx.get_settings();
        if settings.changes().len() != plan_item.setting_changes.len()
            || self.setting_changes() != plan_item.setting_changes
            || self.ctx.get_all_variables() != plan_item.variables
        {
            return None;
        }

        let Plan::Query { metadata, .. } = &plan_item.plan else {
            return None;
        };

        if !cache_ctx.matches_metadata_tables(metadata.read().tables()) {
            return None;
        }

        let plan = self.plan_of_params(&plan_item, params)?;

        if !plan_item.context_deps.is_empty() {
            let values = resolve_context_values(self.ctx.as_ref(), plan_item.context_deps)
                .await
                .ok()?;
            if values != plan_item.context_values {
                return None;
            }
            // The query depends on the context as if it were planned.
            self.ctx
                .get_function_context()
                .ok()?
                .query_specific_values
                .record_deps(plan_item.context_deps);
        }

        if plan_item.result_cache_uncacheable {
            self.ctx.result_cache_state().set_cacheable(false);
        }
        for extra in &plan_item.result_cache_key_extras {
            self.ctx
                .result_cache_state()
                .add_cache_key_extra(extra.clone());
        }
        Some(plan)
    }

    /// The cached plan for the literals `current`: the plan itself for the values it was built
    /// with, else the plan with them replaced; `None` if they cannot be.
    fn plan_of_params(
        &self,
        plan_item: &PlanCacheItem,
        current: Option<&BoundParams>,
    ) -> Option<Plan> {
        let (cached, current) = match (&plan_item.params, current) {
            (None, None) => return Some(plan_item.plan.clone()),
            (Some(cached), Some(current)) => (cached, current),
            _ => return None,
        };
        let Plan::Query {
            s_expr,
            metadata,
            bind_context,
            rewrite_kind,
            formatted_ast,
            ignore_result,
        } = &plan_item.plan
        else {
            return None;
        };
        let (s_expr, metadata) = if *cached == current.params {
            (s_expr.clone(), metadata.clone())
        } else {
            let func_ctx = self.ctx.get_function_context().ok()?;
            let expr = replace_params(
                s_expr.planned().ok()?.expr(),
                cached,
                &current.params,
                &func_ctx,
            )?;
            (
                Box::new(QueryPlan::Planned(PlannedQuery::new(expr))),
                // Building the pipeline writes the source plan of a lazily read table, with the
                // values pushed down to it, to the metadata: queries of other values must not
                // share it.
                Arc::new(RwLock::new(metadata.read().clone())),
            )
        };
        Some(Plan::Query {
            s_expr,
            metadata,
            bind_context: bind_context.clone(),
            rewrite_kind: rewrite_kind.clone(),
            // The query result cache is keyed by the statement, which holds the values.
            formatted_ast: formatted_ast
                .as_ref()
                .map(|_| current.formatted_stmt.clone()),
            ignore_result: *ignore_result,
        })
    }

    /// Caches `plan`, which took `context_values` from `context_deps`.
    pub(crate) fn set_cache(
        &self,
        cache_ctx: PlanCacheContext,
        plan: Plan,
        context_deps: ContextDeps,
        context_values: Vec<String>,
    ) -> Result<()> {
        if self
            .ctx
            .get_function_context()?
            .query_specific_values
            .recorded()
        {
            // Planning computed a value valid only for this query, such as the value of
            // `VALUES (now())`, and the plan may hold it.
            return Ok(());
        }

        // A plan that is not the plan of other values is cached under the whole statement, so
        // that it does not replace the plan another statement of the same form cached.
        let (cache_key, params) = match cache_ctx.params {
            Some(params)
                if replaceable_in(&plan, &params.params, &self.ctx.get_function_context()?) =>
            {
                (params.cache_key, Some(params.params))
            }
            _ => (cache_ctx.cache_key, None),
        };
        let plan_item = PlanCacheItem {
            plan,
            params,
            setting_changes: self.setting_changes(),
            variables: self.ctx.get_all_variables(),
            result_cache_uncacheable: !self.ctx.result_cache_state().cacheable(),
            context_deps,
            context_values,
            result_cache_key_extras: self.ctx.result_cache_state().cache_key_extras(),
        };
        let cache = LazyLock::force(&PLAN_CACHE);
        cache.insert(cache_key, plan_item);
        Ok(())
    }

    fn setting_changes(&self) -> Vec<(String, ChangeValue)> {
        self.ctx
            .get_settings()
            .changes()
            .iter()
            .map(|s| (s.key().clone(), s.value().clone()))
            .sorted_by(|a, b| Ord::cmp(&a.0, &b.0))
            .collect()
    }
}

/// Resolves the tables a statement reads, and those its views read, as binding would, and
/// tells whether a plan of the statement may be cached.
#[derive(Visitor)]
#[visitor(TableReference(enter), FunctionCall(enter))]
struct TableRefVisitor {
    ctx: Arc<dyn TableContext>,
    table_snapshots: Vec<TableSnapshot>,
    // The catalog and id of each table read, a possible source of materialized views.
    mv_sources: Vec<(String, u64)>,
    name_resolution_ctx: NameResolutionContext,
    dialect: Dialect,
    // Where the statement being visited was written: the session, or a view definition, which
    // resolves names in its own namespace.
    scope: DefinitionScope,
    // The CTEs the statement being visited defines.
    cte_names: HashSet<String>,
    // The names of the table references read as CTEs, not resolved as tables.
    skipped_cte_names: HashSet<String>,
    // Whether a name was read as a CTE more than once.
    cte_read_twice: bool,
    // The ids of the views being visited, the outermost first.
    views: Vec<u64>,
    // The ids of the views whose definitions were visited.
    visited_views: HashSet<u64>,
    cache_miss: bool,
    has_security_policy: bool,
}

/// The names of the CTEs a statement defines, at any depth.
#[derive(Visitor)]
#[visitor(CTE(enter))]
struct CteNames<'a> {
    name_resolution_ctx: &'a NameResolutionContext,
    names: HashSet<String>,
    user_materialized: bool,
}

impl CteNames<'_> {
    fn enter_cte(&mut self, cte: &CTE) {
        self.names
            .insert(normalize_identifier(&cte.alias.name, self.name_resolution_ctx).name);
        self.user_materialized |= cte.user_specified_materialized;
    }
}

pub(crate) struct PlanCacheContext {
    /// The key of the whole statement.
    cache_key: String,
    table_snapshots: Vec<TableSnapshot>,
    skipped_cte_names: HashSet<String>,
    /// The bindings the key was built from. Binding the statement on a cache miss reuses them,
    /// so the plan cached under the key is built from the same bindings.
    mv_source_bindings: MVSourceBindings,
    params: Option<BoundParams>,
}

/// The parameters of a statement.
struct BoundParams {
    /// The key of the statement without its parameters.
    cache_key: String,
    params: Vec<Param>,
    /// The statement, which keys the query result cache.
    formatted_stmt: String,
}

impl PlanCacheContext {
    /// Hands the bindings to the binder of the statement; the cache needs only the key.
    pub(crate) fn take_mv_source_bindings(&mut self) -> MVSourceBindings {
        std::mem::take(&mut self.mv_source_bindings)
    }

    /// Whether the plan reads the tables the statement names, as they are now. A reference
    /// read as a CTE is not resolved: should binding have read a table of its name instead,
    /// that table must be one the statement names elsewhere, as it is now.
    fn matches_metadata_tables(&self, tables: &[TableEntry]) -> bool {
        self.table_snapshots.iter().all(|snapshot| {
            tables
                .iter()
                .any(|table| snapshot.matches_table_entry(table))
        }) && tables
            .iter()
            .filter(|table| self.skipped_cte_names.contains(table.name()))
            .all(|table| {
                self.table_snapshots
                    .iter()
                    .any(|snapshot| snapshot.matches_table_entry(table))
            })
    }
}

/// What of the valid materialized views of a source table a cached plan depends on: a plan
/// rewritten to read one is stale once it changes. Marking an MV invalid after source DDL drops
/// it from the list, a refresh advances its table sequence.
fn mv_fingerprint(source_table_id: u64, materialized_views: &[MVInfo]) -> String {
    let mut fingerprint = format!("source:{}", source_table_id);
    for mv in materialized_views.iter().sorted_by_key(|mv| mv.mv_id) {
        let mv_options = &mv.table_meta.data.options;
        fingerprint.push_str(&format!(
            ":mv:{}:definition:{}:table_seq:{}:snapshot:{:?}:checkpoint_seq:{:?}:checkpoint_snapshot:{:?}",
            mv.mv_id,
            mv.definition.seq,
            mv.table_meta.seq,
            mv_options.get(OPT_KEY_SNAPSHOT_LOCATION),
            mv_options.get(OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_SEQ),
            mv_options.get(OPT_KEY_MATERIALIZED_VIEW_SOURCE_SNAPSHOT_LOCATION),
        ));
    }
    fingerprint
}

#[derive(Clone)]
struct TableSnapshot {
    // The name it was resolved by: a table renamed or swapped keeps its id and its metadata.
    catalog: String,
    database: String,
    name: String,
    table_id: u64,
    schema: TableSchemaRef,
    table_seq: u64,
    /// `None` for a view, which has no data of its own: its definition changes its sequence.
    snapshot_location: Option<String>,
    security_policy: SecurityPolicySnapshot,
}

impl TableSnapshot {
    fn from_resolved_table(catalog: String, database: String, table: &dyn Table) -> Option<Self> {
        if !table.plan_can_be_cached()
            || table.is_temp()
            || table.is_stage_table()
            || table.is_stream()
        {
            return None;
        }

        let snapshot_location = if table.engine() == VIEW_ENGINE {
            None
        } else {
            Some(table.options().get(OPT_KEY_SNAPSHOT_LOCATION)?.clone())
        };
        Some(Self {
            catalog,
            database,
            name: table.name().to_string(),
            table_id: table.get_id(),
            schema: table.schema(),
            table_seq: table.get_table_info().ident.seq,
            snapshot_location,
            security_policy: SecurityPolicySnapshot::from(&table.get_table_info().meta),
        })
    }

    fn has_security_policy(&self) -> bool {
        self.security_policy.has_policy()
    }

    fn matches_table_entry(&self, table_entry: &TableEntry) -> bool {
        table_entry.catalog() == self.catalog
            && table_entry.database() == self.database
            && table_entry.name() == self.name
            && self.matches_table(table_entry.table().as_ref())
    }

    fn matches_table(&self, table: &dyn Table) -> bool {
        if table.is_temp() || table.schema().ne(&self.schema) {
            return false;
        }

        table.get_id() == self.table_id
            && table.get_table_info().ident.seq == self.table_seq
            && table.options().get(OPT_KEY_SNAPSHOT_LOCATION) == self.snapshot_location.as_ref()
            && SecurityPolicySnapshot::from(&table.get_table_info().meta) == self.security_policy
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SecurityPolicySnapshot {
    column_mask_policy_columns_ids: BTreeMap<ColumnId, SecurityPolicyColumnMap>,
    row_access_policy_columns_ids: Option<SecurityPolicyColumnMap>,
    masking_where_use_unmasked_value: std::collections::BTreeSet<ColumnId>,
}

impl SecurityPolicySnapshot {
    fn has_policy(&self) -> bool {
        !self.column_mask_policy_columns_ids.is_empty()
            || self.row_access_policy_columns_ids.is_some()
    }
}

impl From<&TableMeta> for SecurityPolicySnapshot {
    fn from(meta: &TableMeta) -> Self {
        Self {
            column_mask_policy_columns_ids: meta.column_mask_policy_columns_ids.clone(),
            row_access_policy_columns_ids: meta.row_access_policy_columns_ids.clone(),
            masking_where_use_unmasked_value: meta.masking_where_use_unmasked_value.clone(),
        }
    }
}

impl TableRefVisitor {
    /// Visits `stmt`, which reads the CTEs it defines.
    fn visit(&mut self, stmt: &Statement) {
        let mut ctes = CteNames {
            name_resolution_ctx: &self.name_resolution_ctx,
            names: HashSet::new(),
            user_materialized: false,
        };
        stmt.drive(&mut ctes);
        if ctes.user_materialized {
            // A CTE the user materializes is read from a table named after the query.
            self.cache_miss = true;
            return;
        }
        let outer_cte_names = std::mem::replace(&mut self.cte_names, ctes.names);
        stmt.drive(self);
        self.cte_names = outer_cte_names;
    }

    /// Visits the definition of `view`, in its own namespace, as binding does. Views may nest
    /// deeper than the stack allows, and this walk runs before binding and its guards.
    #[recursive::recursive]
    fn visit_view(&mut self, view: &dyn Table) {
        let view_id = view.get_id();
        if self.views.contains(&view_id) {
            self.cache_miss = true;
            return;
        }
        // A definition resolves the same wherever it is read: visit it once, else views that
        // read a view twice would be visited exponentially often.
        if !self.visited_views.insert(view_id) {
            return;
        }
        let stmt = view
            .options()
            .get(QUERY)
            .and_then(|query| {
                let tokens = tokenize_sql(query).ok()?;
                parse_sql(&tokens, self.dialect).ok()
            })
            .map(|(stmt, _)| stmt);
        let Some(stmt @ Statement::Query(_)) = stmt else {
            self.cache_miss = true;
            return;
        };
        let outer_scope = std::mem::replace(
            &mut self.scope,
            DefinitionScope::from_stored_options(view.options()),
        );
        self.views.push(view_id);
        self.visit(&stmt);
        self.views.pop();
        self.scope = outer_scope;
    }

    fn enter_function_call(&mut self, func: &FunctionCall) {
        if self.cache_miss {
            return;
        }

        let func_name = func.name.name.to_lowercase();
        // If the function is not suitable for caching, we should not cache the plan. A context
        // function takes its value from the query context, which keys the cached plan.
        if !is_cacheable_function(&func_name)
            && !is_context_function(&func_name)
            && !is_value_function(&func_name)
        {
            self.cache_miss = true;
        }
    }

    fn enter_table_reference(&mut self, table_ref: &TableReference) {
        if self.cache_miss {
            return;
        }
        match table_ref {
            // Described by a `TableSnapshot` below.
            TableReference::Table { .. } => {}
            // The table references inside are visited on their own.
            TableReference::Subquery { .. } | TableReference::Join { .. } => {}
            // A stage or URI is resolved for the user who binds it: `@~` is that user's stage,
            // and a named connection is checked against that user's privileges.
            TableReference::Location { .. } => {
                self.cache_miss = true;
                return;
            }
            // Only a set-returning function is bound from the statement alone. A UDTF is bound
            // from its definition in meta, and other table functions are resolved from their
            // arguments and the session.
            TableReference::TableFunction { name, .. } => {
                let func_name = normalize_identifier(name, &self.name_resolution_ctx).name;
                if !BUILTIN_FUNCTIONS
                    .get_property(&func_name)
                    .is_some_and(|p| p.kind == FunctionKind::SRF)
                {
                    self.cache_miss = true;
                }
                return;
            }
        }
        if let TableReference::Table {
            table,
            temporal,
            with_options,
            ..
        } = table_ref
        {
            if temporal.is_some() || with_options.is_some() {
                self.cache_miss = true;
                return;
            }
            let table_name = normalize_identifier(&table.table, &self.name_resolution_ctx).name;
            // Binding reads a CTE of the name before a table. A table it reads instead is
            // checked on a cache hit, see `matches_metadata_tables`. The names are those of the
            // whole statement, not of the enclosing scope: a table named like a CTE of another
            // scope is skipped too, and the plan is then never reused.
            if self
                .scope
                .cte_resolution()
                .may_reference_cte(table.database.is_some())
                && self.cte_names.contains(&table_name)
            {
                self.cte_read_twice |= !self.skipped_cte_names.insert(table_name);
                return;
            }
            // An unqualified table is in the namespace of the definition, else of the session.
            let (default_catalog, default_database) = match self.scope.namespace() {
                Some(namespace) => namespace.clone(),
                None => (
                    self.ctx.get_current_catalog(),
                    self.ctx.get_current_database(),
                ),
            };
            // As binding names it, see `TableIdentifier::new`: an empty qualifier is omitted, a
            // lone catalog qualifier names the database, and each name is normalized again as
            // a quoted identifier.
            let normalize = |ident: &Option<Identifier>| {
                ident
                    .as_ref()
                    .map(|ident| normalize_identifier(ident, &self.name_resolution_ctx).name)
                    .filter(|name| !name.is_empty())
            };
            let mut catalog_name = normalize(&table.catalog);
            let mut database_name = normalize(&table.database);
            if database_name.is_none() {
                database_name = catalog_name.take();
            }
            let quoted = |name: String| {
                let ident = Identifier {
                    span: None,
                    name,
                    quote: Some(self.dialect.default_ident_quote()),
                    ident_type: IdentifierType::None,
                };
                normalize_identifier(&ident, &self.name_resolution_ctx).name
            };
            let catalog_name = quoted(catalog_name.unwrap_or(default_catalog));
            let database_name = quoted(database_name.unwrap_or(default_database));

            let Ok(table) = databend_common_base::runtime::block_on(self.ctx.resolve_data_source(
                &catalog_name,
                &database_name,
                &table_name,
                None,
            )) else {
                self.cache_miss = true;
                return;
            };
            if table.engine() == MATERIALIZED_VIEW_ENGINE {
                // A direct MV read may fall back to its live source endpoint, which is not
                // represented by the ordinary table snapshot.
                self.cache_miss = true;
                return;
            }
            // Its materialized views are read once the whole statement is known to be
            // cacheable: see `read_mv_source_bindings`. A table that records no MV has
            // none to read; one created later rewrites its metadata, which changes the
            // table snapshot of the cached plan.
            if table.get_table_info().meta.may_have_materialized_views() {
                self.mv_sources.push((catalog_name.clone(), table.get_id()));
            }
            let Some(snapshot) =
                TableSnapshot::from_resolved_table(catalog_name, database_name, table.as_ref())
            else {
                self.cache_miss = true;
                return;
            };
            self.has_security_policy |= snapshot.has_security_policy();
            self.table_snapshots.push(snapshot);
            if table.engine() == VIEW_ENGINE {
                self.visit_view(table.as_ref());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::TableSchema;
    use databend_common_meta_app::schema::MVDefinition;
    use databend_common_meta_app::schema::MVInfo;
    use databend_common_meta_app::schema::TableMeta;
    use databend_meta_client::types::SeqV;
    use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;

    use super::mv_fingerprint;

    fn mv(mv_id: u64, table_seq: u64, snapshot_location: &str) -> MVInfo {
        let mut table_meta = TableMeta::default();
        table_meta.options.insert(
            OPT_KEY_SNAPSHOT_LOCATION.to_string(),
            snapshot_location.to_string(),
        );
        MVInfo {
            mv_id,
            definition: SeqV::new(1, MVDefinition {
                original_query: "SELECT a FROM t".to_string(),
                query: "SELECT a FROM t".to_string(),
                logical_schema: TableSchema::empty(),
                sync_creation: false,
            }),
            table_meta: SeqV::new(table_seq, table_meta),
        }
    }

    #[test]
    fn test_mv_fingerprint_ignores_listing_order() {
        let listed = [mv(7, 1, "s7"), mv(5, 1, "s5")];
        let sorted = [mv(5, 1, "s5"), mv(7, 1, "s7")];
        assert_eq!(mv_fingerprint(10, &listed), mv_fingerprint(10, &sorted));
    }

    #[test]
    fn test_mv_fingerprint_changes_with_bindings() {
        let base = mv_fingerprint(10, &[mv(5, 1, "s5")]);
        // Another source table, a refreshed MV, an MV added, an MV marked invalid.
        for changed in [
            mv_fingerprint(11, &[mv(5, 1, "s5")]),
            mv_fingerprint(10, &[mv(5, 2, "s5")]),
            mv_fingerprint(10, &[mv(5, 1, "s5b")]),
            mv_fingerprint(10, &[mv(5, 1, "s5"), mv(6, 1, "s6")]),
            mv_fingerprint(10, &[]),
        ] {
            assert_ne!(base, changed);
        }
    }
}
