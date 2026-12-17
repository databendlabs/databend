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

use databend_common_ast::ast::FunctionCall;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TableReference;
use databend_common_ast::ast::With;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_sql;
use databend_common_ast::parser::tokenize_sql;
use databend_common_catalog::table::Table;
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

use crate::CteResolution;
use crate::DefinitionScope;
use crate::NameResolutionContext;
use crate::Planner;
use crate::is_context_function;
use crate::is_value_function;
use crate::normalize_identifier;
use crate::optimizer::ir::PlannedQuery;
use crate::optimizer::ir::QueryPlan;
use crate::planner::binder::MVSourceBindings;
use crate::planner::binder::TableIdentifier;
use crate::planner::context_values::resolve_context_values;
use crate::planner::plan_cache_params::LiteralParams;
use crate::planner::plan_cache_params::Param;
use crate::planner::plan_cache_params::replace_params;
use crate::planner::plan_cache_params::replaceable_in;
use crate::plans::Plan;

#[derive(Clone)]
pub struct PlanCacheItem {
    pub(crate) plan: Plan,
    /// The tables the statement named when it was planned, in the order it names them. The plan
    /// is reused only while the same names, which are part of the key, are these tables.
    table_snapshots: Vec<TableSnapshot>,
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

        let visitor =
            self.visit_table_refs(stmt, &DefinitionScope::session(), &name_resolution_ctx)?;
        if visitor.cache_miss {
            return Ok(None);
        }
        let has_cte = !visitor.cte_names.is_empty();
        let Some(read_tables) = self
            .resolve_read_tables(visitor.table_names, &name_resolution_ctx)
            .await
        else {
            return Ok(None);
        };
        if read_tables.table_snapshots.is_empty() {
            return Ok(None);
        }
        let Some(mv_source_bindings) = self.read_mv_source_bindings(&read_tables.mv_sources).await
        else {
            return Ok(None);
        };
        let mv_fingerprints = read_tables
            .mv_sources
            .iter()
            .map(|source| mv_fingerprint(source.1, &mv_source_bindings[source]))
            .collect::<Vec<_>>();

        let func_ctx = self.ctx.get_function_context()?;
        // The plan of other values keys the query result cache by the statement, and binding
        // keys it by the query of `SETTINGS (...) SELECT ...`: such a statement is cached whole.
        let params = if has_cte || !matches!(stmt, Statement::Query(_)) {
            None
        } else {
            LiteralParams::extract(stmt, self.ctx.clone(), &name_resolution_ctx, &func_ctx)
        };
        let key_of = |stmt: &dyn Display| {
            self.planner_cache_key_for_stmt(
                stmt,
                &read_tables.table_names,
                read_tables.has_security_policy,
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
            table_snapshots: read_tables.table_snapshots,
            mv_source_bindings,
            params,
        }))
    }

    /// Collects the table references of `stmt`, written in `scope`.
    fn visit_table_refs(
        &self,
        stmt: &Statement,
        scope: &DefinitionScope,
        name_resolution_ctx: &NameResolutionContext,
    ) -> Result<TableRefVisitor> {
        let mut visitor = TableRefVisitor {
            default_namespace: scope.namespace().cloned().unwrap_or_else(|| {
                (
                    self.ctx.get_current_catalog(),
                    self.ctx.get_current_database(),
                )
            }),
            cte_resolution: scope.cte_resolution(),
            dialect: self.ctx.get_settings().get_sql_dialect()?,
            name_resolution_ctx: name_resolution_ctx.clone(),
            table_names: vec![],
            cte_names: HashSet::new(),
            cache_miss: false,
        };
        stmt.drive(&mut visitor);
        Ok(visitor)
    }

    /// Resolves the tables a statement reads, named as [`TableRefVisitor`] collected them, and
    /// those its views read. `None` if one cannot be resolved or cached against; the statement
    /// is then not cached.
    async fn resolve_read_tables(
        &self,
        table_names: Vec<TableName>,
        name_resolution_ctx: &NameResolutionContext,
    ) -> Option<ReadTables> {
        let mut read_tables = ReadTables {
            table_snapshots: Vec::with_capacity(table_names.len()),
            table_names,
            mv_sources: vec![],
            has_security_policy: false,
        };
        let mut visited_views = HashSet::new();
        // The names a view reads are appended while the names are resolved.
        let mut next = 0;
        while let Some(name) = read_tables.table_names.get(next) {
            next += 1;
            if name.is_cte {
                continue;
            }
            let table = self
                .ctx
                .resolve_data_source(&name.catalog, &name.database, &name.table, None)
                .await
                .ok()?;
            if table.engine() == MATERIALIZED_VIEW_ENGINE {
                // A direct MV read may fall back to its live source endpoint, which is not
                // represented by the ordinary table snapshot.
                return None;
            }
            // Its materialized views are read once the whole statement is known to be
            // cacheable: see `read_mv_source_bindings`. A table that records no MV has none to
            // read; one created later rewrites its metadata, which changes the table snapshot
            // of the cached plan.
            if table.get_table_info().meta.may_have_materialized_views() {
                read_tables
                    .mv_sources
                    .push((name.catalog.clone(), table.get_id()));
            }
            let snapshot = TableSnapshot::from_resolved_table(table.as_ref())?;
            read_tables.has_security_policy |= snapshot.has_security_policy();
            read_tables.table_snapshots.push(snapshot);

            // A definition names the same tables wherever it is read: visit it once, else views
            // that read a view twice would be visited exponentially often.
            if table.engine() == VIEW_ENGINE && visited_views.insert(table.get_id()) {
                let visitor = self.visit_view(table.as_ref(), name_resolution_ctx)?;
                read_tables.table_names.extend(visitor.table_names);
            }
        }
        Some(read_tables)
    }

    /// Collects the table references of the definition of `view`, in its own namespace, as
    /// binding resolves them. `None` if a plan that reads the view cannot be cached.
    fn visit_view(
        &self,
        view: &dyn Table,
        name_resolution_ctx: &NameResolutionContext,
    ) -> Option<TableRefVisitor> {
        let tokens = tokenize_sql(view.options().get(QUERY)?).ok()?;
        let dialect = self.ctx.get_settings().get_sql_dialect().ok()?;
        let (stmt, _) = parse_sql(&tokens, dialect).ok()?;
        let scope = DefinitionScope::from_stored_options(view.options());
        let visitor = self
            .visit_table_refs(&stmt, &scope, name_resolution_ctx)
            .ok()?;
        (!visitor.cache_miss).then_some(visitor)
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
    ///
    /// `table_names` are the resolved names of `stmt` and of its views: the same text names other
    /// tables in another database, and the plan holds the names for the access check.
    fn planner_cache_key_for_stmt(
        &self,
        stmt: &dyn Display,
        table_names: &[TableName],
        has_security_policy: bool,
        mv_fingerprints: &[String],
        distributed: bool,
    ) -> Result<String> {
        let mv_fingerprint = mv_fingerprints.join("\0");
        let distribution = if distributed { "distributed" } else { "local" };
        if has_security_policy {
            return Ok(Self::planner_cache_key(&format!(
                "{}\0{:?}\0{}\0{}\0{}",
                self.security_policy_cache_key_prefix()?,
                table_names,
                distribution,
                mv_fingerprint,
                stmt
            )));
        }

        Ok(Self::planner_cache_key(&format!(
            "{:?}\0{}\0{}\0{}",
            table_names, distribution, mv_fingerprint, stmt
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

        if cache_ctx.table_snapshots != plan_item.table_snapshots {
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
        if !cache_ctx.covers_tables_of(&plan) {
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
            table_snapshots: cache_ctx.table_snapshots,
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

/// Collects the names of the tables a statement reads, and tells whether a plan of the
/// statement may be cached. It only reads the statement: the tables are resolved afterwards,
/// see [`Planner::resolve_read_tables`].
#[derive(Visitor)]
#[visitor(TableReference(enter), FunctionCall(enter), With(enter))]
struct TableRefVisitor {
    // The catalog and database of unqualified tables.
    default_namespace: (String, String),
    cte_resolution: CteResolution,
    dialect: Dialect,
    name_resolution_ctx: NameResolutionContext,
    table_names: Vec<TableName>,
    // The CTEs defined so far, at any depth.
    cte_names: HashSet<String>,
    cache_miss: bool,
}

/// A table a statement reads, by the name binding resolves it by.
#[derive(Debug)]
struct TableName {
    catalog: String,
    database: String,
    table: String,
    /// The name is one of a CTE, and is not resolved. Binding may read a table of the name
    /// instead, as the CTE may be out of scope: see [`PlanCacheContext::covers_tables_of`].
    is_cte: bool,
}

/// The tables a statement and its views read, as they are now.
struct ReadTables {
    // Those of the statement in its order, then those of each view.
    table_names: Vec<TableName>,
    // One per name that is not the name of a CTE, in the same order.
    table_snapshots: Vec<TableSnapshot>,
    // The catalog and id of each table read, a possible source of materialized views.
    mv_sources: Vec<(String, u64)>,
    has_security_policy: bool,
}

pub(crate) struct PlanCacheContext {
    /// The key of the whole statement.
    cache_key: String,
    table_snapshots: Vec<TableSnapshot>,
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

    /// Whether a change of any table `plan` reads shows in `table_snapshots`, so that a hit may
    /// compare only them: a plan that reads a table the statement does not name, whatever step of
    /// planning added it, is not cached.
    fn covers_tables_of(&self, plan: &Plan) -> bool {
        let Plan::Query { metadata, .. } = plan else {
            return false;
        };
        metadata.read().tables().iter().all(|entry| {
            let table = entry.table();
            // A statement that names a materialized view is not cached: this is a candidate to
            // rewrite the query with, which the key holds, see `mv_fingerprint`.
            table.engine() == MATERIALIZED_VIEW_ENGINE
                || self
                    .table_snapshots
                    .iter()
                    .any(|snapshot| snapshot.is_of(table.as_ref()))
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

/// A version of a table. Not its name: see [`PlanCacheItem::table_snapshots`].
#[derive(Clone, PartialEq)]
struct TableSnapshot {
    table_id: u64,
    schema: TableSchemaRef,
    table_seq: u64,
    /// `None` for a view, which has no data of its own: its definition changes its sequence.
    snapshot_location: Option<String>,
    security_policy: SecurityPolicySnapshot,
}

impl TableSnapshot {
    fn from_resolved_table(table: &dyn Table) -> Option<Self> {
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

    /// Whether `table` is of this version, at any of its snapshots.
    fn is_of(&self, table: &dyn Table) -> bool {
        table.get_id() == self.table_id && table.get_table_info().ident.seq == self.table_seq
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
    fn enter_with(&mut self, with: &With) {
        for cte in &with.ctes {
            let name = normalize_identifier(&cte.alias.name, &self.name_resolution_ctx).name;
            self.cte_names.insert(name);
        }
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
            let may_reference_cte = self
                .cte_resolution
                .may_reference_cte(table.database.is_some());
            let table = TableIdentifier::new_in_namespace(
                &self.name_resolution_ctx,
                self.dialect,
                self.default_namespace.clone(),
                &table.catalog,
                &table.database,
                &table.table,
                &None,
            );
            self.table_names.push(TableName {
                catalog: table.catalog_name(),
                database: table.database_name(),
                is_cte: may_reference_cte && self.cte_names.contains(&table.table_name()),
                table: table.table_name(),
            });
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
