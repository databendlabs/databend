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
use std::collections::BTreeSet;
use std::sync::Arc;

use chrono::SecondsFormat;
use chrono::Utc;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::database::is_system_database;
use databend_common_catalog::table_context::TableContextQueryIdentity;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::FromData;
use databend_common_expression::TableSchema;
use databend_common_expression::types::StringType;
use databend_common_expression::types::UInt64Type;
use databend_common_meta_app::schema::CatalogType;
use databend_common_meta_app::schema::DatabaseType;
use databend_common_meta_app::schema::is_dynamic_table_engine;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_pipeline_transforms::blocks::build_cast_exprs;
use databend_common_sql::DefinitionScope;
use databend_common_sql::Planner;
use databend_common_sql::QueryLineage;
use databend_common_sql::QueryLineageRelation;
use databend_common_sql::QueryLineageRelationKind;
use databend_common_sql::plans::Plan;
use databend_common_sql::plans::RefreshLineagePlan;
use databend_common_sql::plans::RefreshLineageSelector;
use databend_common_storages_basic::view_table::QUERY;
use databend_common_storages_basic::view_table::VIEW_ENGINE;
use databend_enterprise_features::materialized_view::get_materialized_view_handler;
use databend_storages_common_table_meta::table::OPT_KEY_AS_QUERY;
use databend_storages_common_table_meta::table::OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_SOURCE_TABLE_IDS;

use crate::interpreters::Interpreter;
use crate::interpreters::common::LineageEdgeIdentity;
use crate::interpreters::common::LineageOrigin;
use crate::interpreters::common::LineageProcessMetadata;
use crate::interpreters::common::LineageQueryInfo;
use crate::interpreters::common::SemanticLineageEdge;
use crate::interpreters::common::build_semantic_edges;
use crate::interpreters::common::serialize_delete_edge;
use crate::interpreters::common::serialize_upsert_edge;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::Session;
use crate::sessions::TableContextTableAccess;
use crate::table_functions::DecodedEdges;
use crate::table_functions::LineageEdgeReader;
use crate::table_functions::RawLineageEdge;

const DEFAULT_CATALOG: &str = "default";
const INVALID_SOURCE_BINDING_REASON: &str =
    "source table was dropped or replaced; existing lineage kept";
const INVALID_OUTPUT_COLUMNS_REASON: &str =
    "definition output no longer matches the table columns; existing lineage kept";

pub struct RefreshLineageInterpreter {
    ctx: Arc<QueryContext>,
    plan: RefreshLineagePlan,
}

/// These object kinds define themselves by a stored query, so REFRESH LINEAGE handles them
/// together and only differs in how the target is described.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ViewKind {
    View,
    MaterializedView,
    DynamicTable,
}

impl ViewKind {
    /// The object type shown in results and messages.
    fn object_type(self) -> &'static str {
        match self {
            Self::View => "VIEW",
            Self::MaterializedView => "MATERIALIZED_VIEW",
            Self::DynamicTable => "DYNAMIC_TABLE",
        }
    }

    /// The object type in the lineage key. A dynamic table is persisted as a table, see
    /// `object_type_name` in `lineage_log.rs`.
    fn persisted_object_type(self) -> &'static str {
        match self {
            Self::DynamicTable => "TABLE",
            kind => kind.object_type(),
        }
    }

    fn lineage_kind(self) -> &'static str {
        match self {
            Self::View => "CREATE_VIEW",
            Self::MaterializedView => "CREATE_MATERIALIZED_VIEW",
            Self::DynamicTable => "CREATE_DYNAMIC_TABLE",
        }
    }

    fn relation_kind(self) -> QueryLineageRelationKind {
        match self {
            Self::View => QueryLineageRelationKind::View,
            Self::MaterializedView => QueryLineageRelationKind::MaterializedView,
            Self::DynamicTable => QueryLineageRelationKind::DynamicTable,
        }
    }

    fn matches_engine(self, engine: &str) -> bool {
        match self {
            Self::View => engine.eq_ignore_ascii_case(VIEW_ENGINE),
            Self::MaterializedView => is_materialized_view_engine(engine),
            Self::DynamicTable => is_dynamic_table_engine(engine),
        }
    }
}

struct ViewEntry {
    kind: ViewKind,
    database: String,
    name: String,
    table_id: u64,
    created_on: i64,
    /// The stored definition: the View query, the original (logical) query of a materialized
    /// view, or the AS query of a dynamic table.
    query: Option<String>,
    definition_scope: DefinitionScope,
    /// Persisted output schema: the logical schema of a materialized view or the table schema of
    /// a dynamic table. Views have none.
    logical_schema: Option<TableSchema>,
    /// The source table ids a materialized view or a dynamic table is bound to. The stored query
    /// names the sources, but the binding is by id; if the two disagree the object is invalid
    /// and lineage must not be re-pointed at whatever table currently owns the name. Empty when
    /// the object has no id binding.
    source_table_ids: BTreeSet<u64>,
    /// Why a materialized view was marked invalid, e.g. its source was swapped or a column it
    /// reads changed. The reason is final, and the stored definition no longer describes the
    /// data the view holds. Views and dynamic tables record none.
    invalid_reason: Option<String>,
}

enum ViewLineageOutcome {
    Lineage(QueryLineage),
    /// The object exists but is invalid, e.g. its definition no longer resolves to the bound
    /// source. Existing edges are left untouched so they keep following the binding.
    InvalidSourceBinding(String),
}

impl ViewEntry {
    fn target_key(&self) -> String {
        format!(
            "{}::ID::{}",
            self.kind.persisted_object_type(),
            self.table_id
        )
    }

    fn skipped_result(&self, reason: String) -> RefreshResult {
        RefreshResult {
            object_domain: self.kind.object_type(),
            catalog: Some(DEFAULT_CATALOG.to_string()),
            database: Some(self.database.clone()),
            object_name: self.name.clone(),
            status: "SKIPPED",
            edge_count: 0,
            upsert_count: 0,
            delete_count: 0,
            error: Some(reason),
        }
    }
}

struct RefreshResult {
    object_domain: &'static str,
    catalog: Option<String>,
    database: Option<String>,
    object_name: String,
    status: &'static str,
    edge_count: u64,
    upsert_count: u64,
    delete_count: u64,
    error: Option<String>,
}

struct ViewReconciliation {
    edge_count: u64,
    upserts: Vec<SemanticLineageEdge>,
    deletes: Vec<LineageEdgeIdentity>,
    process_seed: Option<ExistingProcess>,
}

struct ExistingLineageEdge {
    identity: LineageEdgeIdentity,
    process: ExistingProcess,
}

#[derive(Clone, Default)]
struct ExistingProcess {
    updated_on: Option<i64>,
    user_name: Option<String>,
    query_parameterized_hash: Option<String>,
    query_id: Option<String>,
    query_text: Option<String>,
    query_duration_ms: Option<i64>,
    written_rows: Option<u64>,
    scan_rows: Option<u64>,
    origin: LineageOrigin,
}

impl ExistingProcess {
    fn newer_than(&self, other: &Self) -> bool {
        (
            self.updated_on,
            self.query_id.as_deref().unwrap_or_default(),
        ) > (
            other.updated_on,
            other.query_id.as_deref().unwrap_or_default(),
        )
    }
}

struct CurrentCatalogGuard {
    session: Arc<Session>,
    original: String,
}

impl CurrentCatalogGuard {
    fn set_default(ctx: &QueryContext) -> Self {
        let session = ctx.get_current_session();
        let original = session.get_current_catalog();
        session.set_current_catalog(DEFAULT_CATALOG.to_string());
        Self { session, original }
    }
}

impl Drop for CurrentCatalogGuard {
    fn drop(&mut self) {
        self.session.set_current_catalog(self.original.clone());
    }
}

impl RefreshLineageInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: RefreshLineagePlan) -> Result<Self> {
        Ok(Self { ctx, plan })
    }

    async fn list_views(&self, catalog: &dyn Catalog) -> Result<Vec<ViewEntry>> {
        let tenant = self.ctx.get_tenant();
        let mut views = Vec::new();
        for database in catalog.list_databases(&tenant).await? {
            let database_name = database.name().to_string();
            if is_system_database(&database_name) {
                continue;
            }
            for table in catalog.list_tables(&tenant, &database_name).await? {
                let kind = if table.engine().eq_ignore_ascii_case(VIEW_ENGINE) {
                    ViewKind::View
                } else if is_materialized_view_engine(table.engine()) {
                    ViewKind::MaterializedView
                } else if is_dynamic_table_engine(table.engine()) {
                    ViewKind::DynamicTable
                } else {
                    continue;
                };
                let table_info = table.get_table_info();
                if table_info.db_type != DatabaseType::NormalDB {
                    continue;
                }
                let options = &table_info.meta.options;
                let (query, logical_schema, source_table_ids) = match kind {
                    ViewKind::View => (options.get(QUERY).cloned(), None, BTreeSet::new()),
                    ViewKind::DynamicTable => (
                        options.get(OPT_KEY_AS_QUERY).cloned(),
                        Some(table_info.meta.schema.as_ref().clone()),
                        options
                            .get(OPT_KEY_SOURCE_TABLE_IDS)
                            .into_iter()
                            .flat_map(|ids| ids.split(','))
                            .filter_map(|id| id.parse::<u64>().ok())
                            .collect(),
                    ),
                    ViewKind::MaterializedView => {
                        let source_table_ids = options
                            .get(OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_ID)
                            .and_then(|id| id.parse::<u64>().ok())
                            .into_iter()
                            .collect();
                        match get_materialized_view_handler()
                            .get_mv_definition(catalog, &tenant, table_info.ident.table_id)
                            .await?
                        {
                            Some(definition) => (
                                Some(definition.data.original_query),
                                Some(definition.data.logical_schema),
                                source_table_ids,
                            ),
                            None => (None, None, source_table_ids),
                        }
                    }
                };
                views.push(ViewEntry {
                    kind,
                    database: database_name.clone(),
                    name: table.name().to_string(),
                    table_id: table_info.ident.table_id,
                    created_on: table_info.meta.created_on.timestamp_micros(),
                    definition_scope: DefinitionScope::from_stored_options(table_info.options()),
                    query,
                    logical_schema,
                    source_table_ids,
                    invalid_reason: match kind {
                        ViewKind::MaterializedView => table_info
                            .meta
                            .materialized_view_invalid_reason()
                            .map(str::to_string),
                        ViewKind::View | ViewKind::DynamicTable => None,
                    },
                });
            }
        }
        views.sort_by(|left, right| {
            (&left.database, &left.name).cmp(&(&right.database, &right.name))
        });
        Ok(views)
    }

    async fn extract_view_lineage(
        &self,
        catalog: &dyn Catalog,
        view: &ViewEntry,
    ) -> Result<ViewLineageOutcome> {
        // Checked before binding the definition, which reads the sources by name, as reads and
        // REFRESH of a materialized view do.
        if let Some(reason) = &view.invalid_reason {
            return Ok(ViewLineageOutcome::InvalidSourceBinding(format!(
                "materialized view is invalid: {reason}; existing lineage kept"
            )));
        }
        let query = view.query.as_deref().ok_or_else(|| {
            ErrorCode::Internal(format!(
                "{} '{}.{}' has no stored query",
                view.kind.object_type(),
                view.database,
                view.name
            ))
        })?;
        // Bind only: lineage must describe the stored definition, not an optimized plan
        // that may have been folded or routed through a materialized view.
        let mut planner =
            Planner::new(self.ctx.clone()).with_definition_scope(view.definition_scope.clone());
        let query_plan = planner.bind_sql(query).await?;
        let target = QueryLineageRelation {
            catalog: DEFAULT_CATALOG.to_string(),
            database: view.database.clone(),
            name: view.name.clone(),
            id: Some(view.table_id),
            catalog_type: Some(CatalogType::Default),
            kind: view.kind.relation_kind(),
        };
        let lineage = match view.kind {
            ViewKind::View => query_plan.query_lineage_for_view(target)?,
            ViewKind::MaterializedView => {
                let logical_schema = view.logical_schema.as_ref().ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "MATERIALIZED_VIEW '{}.{}' has no stored logical schema",
                        view.database, view.name
                    ))
                })?;
                let lineage =
                    query_plan.query_lineage_for_materialized_view(target, logical_schema)?;
                if let Some(reason) = Self::invalid_source_binding(view, &lineage) {
                    return Ok(ViewLineageOutcome::InvalidSourceBinding(reason));
                }
                lineage
            }
            ViewKind::DynamicTable => {
                let schema = view.logical_schema.as_ref().ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "DYNAMIC_TABLE '{}.{}' has no stored schema",
                        view.database, view.name
                    ))
                })?;
                // Compare every table the definition binds, as REFRESH DYNAMIC TABLE does. Lineage
                // sources alone miss tables behind a same-name view and tables that contribute no
                // output column, such as a join-only source.
                let Plan::Query {
                    metadata,
                    bind_context,
                    ..
                } = &query_plan
                else {
                    return Err(ErrorCode::Internal(format!(
                        "DYNAMIC_TABLE '{}.{}' definition is not a query",
                        view.database, view.name
                    )));
                };
                if metadata.read().source_table_ids() != view.source_table_ids {
                    return Ok(ViewLineageOutcome::InvalidSourceBinding(
                        INVALID_SOURCE_BINDING_REASON.to_string(),
                    ));
                }
                // Output columns map to table columns by position. A source schema change can
                // shift the outputs of the stored definition, e.g. `SELECT *` after
                // `ADD COLUMN ... FIRST`. Accept the outputs only if REFRESH DYNAMIC TABLE could
                // write them: the same count, and each castable as the write path casts it.
                // Otherwise the stored data still comes from the original columns.
                let writable = bind_context.columns.len() == schema.fields().len()
                    && build_cast_exprs(query_plan.schema(), Arc::new(DataSchema::from(schema)))
                        .is_ok();
                if !writable {
                    return Ok(ViewLineageOutcome::InvalidSourceBinding(
                        INVALID_OUTPUT_COLUMNS_REASON.to_string(),
                    ));
                }
                query_plan.query_lineage_for_dynamic_table(target, schema)?
            }
        };

        let current = catalog
            .get_table(&self.ctx.get_tenant(), &view.database, &view.name)
            .await?;
        if !view.kind.matches_engine(current.engine())
            || current.get_table_info().ident.table_id != view.table_id
        {
            return Err(ErrorCode::Internal(format!(
                "{} '{}.{}' was replaced while refreshing lineage",
                view.kind.object_type(),
                view.database,
                view.name
            )));
        }

        Ok(ViewLineageOutcome::Lineage(lineage))
    }

    /// A materialized view is bound to its source by table id. When the stored query resolves to
    /// a different table (the source was dropped and recreated under the same name), the view is
    /// permanently invalid and its lineage must keep pointing at the original binding.
    fn invalid_source_binding(view: &ViewEntry, lineage: &QueryLineage) -> Option<String> {
        if view.source_table_ids.is_empty() {
            return None;
        }
        let resolves_elsewhere = lineage
            .targets
            .iter()
            .flat_map(|target| target.sources.iter())
            .filter(|source| source.relation.kind == QueryLineageRelationKind::Table)
            .any(|source| {
                !source
                    .relation
                    .id
                    .is_some_and(|id| view.source_table_ids.contains(&id))
            });
        resolves_elsewhere.then(|| INVALID_SOURCE_BINDING_REASON.to_string())
    }

    fn existing_edge(kind: ViewKind, edge: &RawLineageEdge) -> Option<ExistingLineageEdge> {
        let lineage_kind = edge.lineage_kind.clone()?;
        (lineage_kind == kind.lineage_kind()).then(|| ExistingLineageEdge {
            identity: LineageEdgeIdentity {
                source_lineage_key: edge.source.lineage_key.clone(),
                target_lineage_key: edge.target.lineage_key.clone(),
                lineage_kind,
                column_lineage_hash: edge.column_lineage_hash.clone(),
            },
            process: ExistingProcess {
                updated_on: edge.updated_on,
                user_name: edge.user_name.clone(),
                query_parameterized_hash: edge.query_parameterized_hash.clone(),
                query_id: edge.query_info.query_id.clone(),
                query_text: edge.query_info.query_text.clone(),
                query_duration_ms: edge.query_info.query_duration_ms,
                written_rows: edge.query_info.written_rows,
                scan_rows: edge.query_info.scan_rows,
                origin: LineageOrigin {
                    parent_query_id: edge.query_info.parent_query_id.clone(),
                    task_name: edge.query_info.task_name.clone(),
                    task_run_id: edge.query_info.task_run_id,
                },
            },
        })
    }

    fn reconcile(
        desired: Vec<SemanticLineageEdge>,
        existing: Vec<ExistingLineageEdge>,
    ) -> ViewReconciliation {
        let desired = desired
            .into_iter()
            .map(|edge| (edge.identity(), edge))
            .collect::<BTreeMap<_, _>>();
        let mut current = BTreeMap::<LineageEdgeIdentity, ExistingProcess>::new();
        for edge in existing {
            match current.get_mut(&edge.identity) {
                Some(current_process) if edge.process.newer_than(current_process) => {
                    *current_process = edge.process;
                }
                None => {
                    current.insert(edge.identity, edge.process);
                }
                _ => {}
            }
        }

        let process_seed = current
            .values()
            .max_by(|left, right| {
                if left.newer_than(right) {
                    std::cmp::Ordering::Greater
                } else if right.newer_than(left) {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .cloned();
        let upserts = desired
            .iter()
            .filter(|(identity, _)| !current.contains_key(*identity))
            .map(|(_, edge)| edge.clone())
            .collect();
        let deletes = current
            .keys()
            .filter(|identity| !desired.contains_key(*identity))
            .cloned()
            .collect();

        ViewReconciliation {
            edge_count: desired.len() as u64,
            upserts,
            deletes,
            process_seed,
        }
    }

    fn canonical_create_view(view: &ViewEntry) -> String {
        let quote = |name: &str| format!("`{}`", name.replace('`', "``"));
        format!(
            "CREATE {} {}.{}.{} AS {}",
            match view.kind {
                ViewKind::View => "VIEW",
                ViewKind::MaterializedView => "MATERIALIZED VIEW",
                ViewKind::DynamicTable => "DYNAMIC TABLE",
            },
            quote(DEFAULT_CATALOG),
            quote(&view.database),
            quote(&view.name),
            view.query.as_deref().unwrap_or_default()
        )
    }

    fn backfill_process(
        view: &ViewEntry,
        seed: Option<&ExistingProcess>,
        backfilled_at: &str,
    ) -> LineageProcessMetadata {
        // A refresh is capture provenance, not the data-producing process. Preserve the original
        // CREATE VIEW snapshot when one exists and keep the refresh time in backfilled_at only.
        LineageProcessMetadata {
            event_time: seed
                .and_then(|process| process.updated_on)
                .unwrap_or(view.created_on),
            user_name: seed.and_then(|process| process.user_name.clone()),
            query_parameterized_hash: seed
                .and_then(|process| process.query_parameterized_hash.clone()),
            query_info: LineageQueryInfo {
                query_id: seed.and_then(|process| process.query_id.clone()),
                query_text: seed
                    .and_then(|process| process.query_text.clone())
                    .or_else(|| Some(Self::canonical_create_view(view))),
                query_duration_ms: seed.and_then(|process| process.query_duration_ms),
                written_rows: seed.and_then(|process| process.written_rows),
                scan_rows: seed.and_then(|process| process.scan_rows),
                backfilled_at: Some(backfilled_at.to_string()),
                origin: seed
                    .map(|process| process.origin.clone())
                    .unwrap_or_default(),
            },
        }
    }

    fn result_block(results: Vec<RefreshResult>) -> DataBlock {
        let mut object_domains = Vec::with_capacity(results.len());
        let mut catalogs = Vec::with_capacity(results.len());
        let mut databases = Vec::with_capacity(results.len());
        let mut object_names = Vec::with_capacity(results.len());
        let mut statuses = Vec::with_capacity(results.len());
        let mut edge_counts = Vec::with_capacity(results.len());
        let mut upsert_counts = Vec::with_capacity(results.len());
        let mut delete_counts = Vec::with_capacity(results.len());
        let mut errors = Vec::with_capacity(results.len());
        for result in results {
            object_domains.push(result.object_domain.to_string());
            catalogs.push(result.catalog);
            databases.push(result.database);
            object_names.push(result.object_name);
            statuses.push(result.status.to_string());
            edge_counts.push(result.edge_count);
            upsert_counts.push(result.upsert_count);
            delete_counts.push(result.delete_count);
            errors.push(result.error);
        }
        DataBlock::new_from_columns(vec![
            StringType::from_data(object_domains),
            StringType::from_opt_data(catalogs),
            StringType::from_opt_data(databases),
            StringType::from_data(object_names),
            StringType::from_data(statuses),
            UInt64Type::from_data(edge_counts),
            UInt64Type::from_data(upsert_counts),
            UInt64Type::from_data(delete_counts),
            StringType::from_opt_data(errors),
        ])
    }
}

#[async_trait::async_trait]
impl Interpreter for RefreshLineageInterpreter {
    fn name(&self) -> &str {
        "RefreshLineageInterpreter"
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            if !GlobalConfig::instance().lineage.enabled() {
                return Err(ErrorCode::InvalidConfig(
                    "REFRESH LINEAGE requires lineage to be enabled".to_string(),
                ));
            }

            let catalog = self.ctx.get_catalog(DEFAULT_CATALOG).await?;
            // Stored default-catalog View SQL commonly contains `database.table`. Make its original
            // catalog context explicit for planning and restore the caller's session on every exit.
            let _catalog_guard = CurrentCatalogGuard::set_default(self.ctx.as_ref());
            let views = match self.plan.selector {
                RefreshLineageSelector::AllViews => self.list_views(catalog.as_ref()).await?,
            };
            let target_keys = views
                .iter()
                .map(ViewEntry::target_key)
                .collect::<BTreeSet<_>>();
            let mut reader: LineageEdgeReader =
                LineageEdgeReader::try_create(self.ctx.clone()).await?;
            let existing = reader
                .read_frontier("target_lineage_key", &target_keys)
                .await?;
            let dry_run = self.plan.dry_run;
            let (results, pending_logs) =
                Self::refresh_views(&views, existing, dry_run, self.ctx.get_id(), |view| {
                    self.extract_view_lineage(catalog.as_ref(), view)
                })
                .await?;

            self.ctx.attach_query_lineage(None);
            if !dry_run {
                self.ctx.attach_pending_lineage_logs(pending_logs);
            }

            PipelineBuildResult::from_blocks(vec![Self::result_block(results)])
        })
    }
}

impl RefreshLineageInterpreter {
    async fn refresh_views<'a, F>(
        views: &'a [ViewEntry],
        existing: DecodedEdges,
        dry_run: bool,
        query_id: String,
        mut extract_lineage: impl FnMut(&'a ViewEntry) -> F,
    ) -> Result<(Vec<RefreshResult>, Vec<String>)>
    where
        F: Future<Output = Result<ViewLineageOutcome>> + Send,
    {
        let mut existing_by_target = BTreeMap::<String, Vec<RawLineageEdge>>::new();
        for edge in existing.edges {
            existing_by_target
                .entry(edge.target.lineage_key.clone())
                .or_default()
                .push(edge);
        }

        let refresh_time = Utc::now();
        let refresh_event_time = refresh_time.timestamp_micros();
        let backfilled_at = refresh_time.to_rfc3339_opts(SecondsFormat::Micros, true);
        let mut results = Vec::new();
        let mut pending_logs = Vec::new();
        for view in views {
            let target_key = view.target_key();
            // Reconciliation treats missing edges as absent, so it needs a complete set of
            // this object's definition edges. Unrelated lineage kinds are not reconciled.
            if existing
                .skipped_kinds_by_key
                .get(&target_key)
                .is_some_and(|kinds| kinds.contains(view.kind.lineage_kind()))
            {
                results.push(view.skipped_result(
                        "existing definition lineage uses an unsupported format; existing lineage kept"
                            .to_string(),
                    ));
                continue;
            }

            match extract_lineage(view).await {
                Ok(ViewLineageOutcome::InvalidSourceBinding(reason)) => {
                    results.push(view.skipped_result(reason));
                }
                Ok(ViewLineageOutcome::Lineage(lineage)) => {
                    let existing = existing_by_target
                        .get(&target_key)
                        .into_iter()
                        .flatten()
                        .filter_map(|edge| Self::existing_edge(view.kind, edge))
                        .collect();
                    let reconciliation = Self::reconcile(build_semantic_edges(lineage), existing);
                    let upsert_count = reconciliation.upserts.len() as u64;
                    let delete_count = reconciliation.deletes.len() as u64;
                    // Large tenants commonly have mostly unchanged Views. Successful no-op
                    // objects are intentionally omitted from the result set.
                    if upsert_count == 0 && delete_count == 0 {
                        continue;
                    }

                    if !dry_run {
                        let process = Self::backfill_process(
                            view,
                            reconciliation.process_seed.as_ref(),
                            &backfilled_at,
                        );
                        for edge in reconciliation.upserts {
                            pending_logs.push(serialize_upsert_edge(edge, process.clone())?);
                        }
                        for identity in reconciliation.deletes {
                            pending_logs.push(serialize_delete_edge(
                                identity,
                                refresh_event_time,
                                query_id.clone(),
                            )?);
                        }
                    }

                    results.push(RefreshResult {
                        object_domain: view.kind.object_type(),
                        catalog: Some(DEFAULT_CATALOG.to_string()),
                        database: Some(view.database.clone()),
                        object_name: view.name.clone(),
                        status: if dry_run { "DRY_RUN" } else { "REFRESHED" },
                        edge_count: reconciliation.edge_count,
                        upsert_count,
                        delete_count,
                        error: None,
                    });
                }
                Err(error) => results.push(RefreshResult {
                    object_domain: view.kind.object_type(),
                    catalog: Some(DEFAULT_CATALOG.to_string()),
                    database: Some(view.database.clone()),
                    object_name: view.name.clone(),
                    status: "ERROR",
                    edge_count: 0,
                    upsert_count: 0,
                    delete_count: 0,
                    error: Some(error.to_string()),
                }),
            }
        }

        Ok((results, pending_logs))
    }
}

#[cfg(test)]
mod tests {
    use databend_common_sql::LineageSource;
    use databend_common_sql::LineageTarget;
    use databend_common_sql::QueryLineageColumn;
    use databend_common_sql::QueryLineageColumnEdge;
    use databend_common_sql::QueryLineageKind;

    use super::*;
    use crate::table_functions::TestEdge;
    use crate::table_functions::decode_test_edges;

    #[tokio::test]
    async fn test_refresh_skips_only_targets_with_unknown_definition_edges() -> Result<()> {
        let rows = [
            TestEdge {
                target_lineage_key: Some("VIEW::ID::42"),
                target_object_type: "FUTURE_OBJECT",
                ..Default::default()
            },
            TestEdge {
                target_lineage_key: Some("VIEW::ID::42"),
                ..Default::default()
            },
            TestEdge {
                target_lineage_key: Some("VIEW::ID::43"),
                target_object_type: "FUTURE_OBJECT",
                lineage_kind: "DML",
                ..Default::default()
            },
            TestEdge {
                target_lineage_key: Some("VIEW::ID::43"),
                ..Default::default()
            },
        ];

        for dry_run in [true, false] {
            let view = |table_id, name: &str| ViewEntry {
                kind: ViewKind::View,
                database: "db".to_string(),
                name: name.to_string(),
                table_id,
                created_on: 0,
                query: None,
                definition_scope: DefinitionScope::from_stored_options(&BTreeMap::new()),
                logical_schema: None,
                source_table_ids: BTreeSet::new(),
                invalid_reason: None,
            };
            let views = vec![view(42, "protected"), view(43, "refreshable")];
            let targets = views.iter().map(ViewEntry::target_key).collect();
            let existing = decode_test_edges(&rows, "target_lineage_key", &targets)?;
            let (results, logs) = RefreshLineageInterpreter::refresh_views(
                &views,
                existing,
                dry_run,
                "refresh-query".to_string(),
                |view| async move {
                    assert_eq!(
                        view.name, "refreshable",
                        "protected view must not be rebound"
                    );
                    Ok(ViewLineageOutcome::Lineage(view_lineage(
                        view.table_id,
                        "src",
                        "a",
                        "x",
                    )))
                },
            )
            .await?;

            let statuses = results
                .iter()
                .map(|result| {
                    (
                        result.object_name.as_str(),
                        result.status,
                        result.upsert_count,
                        result.delete_count,
                    )
                })
                .collect::<Vec<_>>();
            let refreshed_status = if dry_run { "DRY_RUN" } else { "REFRESHED" };
            assert_eq!(statuses, [
                ("protected", "SKIPPED", 0, 0),
                ("refreshable", refreshed_status, 1, 1)
            ]);
            if dry_run {
                assert!(logs.is_empty());
            } else {
                let logs = logs
                    .iter()
                    .map(|log| serde_json::from_str::<serde_json::Value>(log).unwrap())
                    .collect::<Vec<_>>();
                assert_eq!(logs.len(), 2);
                assert_eq!(logs[0]["operation"], "UPSERT_EDGE");
                assert_eq!(logs[0]["target"]["lineage_key"], "VIEW::ID::43");
                assert_eq!(logs[1]["operation"], "DELETE_EDGE");
                assert_eq!(logs[1]["target_lineage_key"], "VIEW::ID::43");
            }
        }
        Ok(())
    }

    #[test]
    fn test_reconcile_unchanged_missing_and_hash_change() {
        let desired = desired_edge("src", "a", "x");
        let identity = desired.identity();

        let unchanged =
            RefreshLineageInterpreter::reconcile(vec![desired.clone()], vec![existing_edge(
                identity.clone(),
                10,
            )]);
        assert_eq!(unchanged.edge_count, 1);
        assert!(unchanged.upserts.is_empty());
        assert!(unchanged.deletes.is_empty());

        let missing = RefreshLineageInterpreter::reconcile(vec![desired.clone()], vec![]);
        assert_eq!(missing.upserts.len(), 1);
        assert!(missing.deletes.is_empty());

        let mut old_identity = identity;
        old_identity.column_lineage_hash = "old-column-hash".to_string();
        let changed = RefreshLineageInterpreter::reconcile(vec![desired], vec![existing_edge(
            old_identity.clone(),
            10,
        )]);
        assert_eq!(changed.edge_count, 1);
        assert_eq!(changed.upserts.len(), 1);
        assert_eq!(changed.deletes, vec![old_identity]);
    }

    #[test]
    fn test_reconcile_removes_stale_edges_and_keeps_latest_process() {
        let desired_a = desired_edge("src_a", "a", "x");
        let desired_b = desired_edge("src_b", "b", "y");
        let stale = desired_edge("old_src", "c", "z").identity();
        let existing = vec![
            existing_edge(desired_a.identity(), 10),
            existing_edge(desired_b.identity(), 20),
            existing_edge(stale.clone(), 15),
        ];

        let reconciliation =
            RefreshLineageInterpreter::reconcile(vec![desired_a, desired_b], existing);
        assert_eq!(reconciliation.edge_count, 2);
        assert!(reconciliation.upserts.is_empty());
        assert_eq!(reconciliation.deletes, vec![stale]);
        assert_eq!(
            reconciliation
                .process_seed
                .as_ref()
                .and_then(|process| process.updated_on),
            Some(20)
        );

        let constant = RefreshLineageInterpreter::reconcile(vec![], vec![]);
        assert_eq!(constant.edge_count, 0);
        assert!(constant.upserts.is_empty());
        assert!(constant.deletes.is_empty());
    }

    fn desired_edge(
        source_name: &str,
        source_column: &str,
        target_column: &str,
    ) -> SemanticLineageEdge {
        build_semantic_edges(view_lineage(42, source_name, source_column, target_column))
            .pop()
            .unwrap()
    }

    fn view_lineage(
        target_id: u64,
        source_name: &str,
        source_column: &str,
        target_column: &str,
    ) -> QueryLineage {
        QueryLineage {
            kind: QueryLineageKind::CreateView,
            targets: vec![LineageTarget {
                relation: QueryLineageRelation {
                    catalog: DEFAULT_CATALOG.to_string(),
                    database: "db".to_string(),
                    name: "view".to_string(),
                    id: Some(target_id),
                    catalog_type: Some(CatalogType::Default),
                    kind: QueryLineageRelationKind::View,
                },
                sources: vec![LineageSource {
                    relation: QueryLineageRelation {
                        catalog: DEFAULT_CATALOG.to_string(),
                        database: "db".to_string(),
                        name: source_name.to_string(),
                        id: Some(10),
                        catalog_type: Some(CatalogType::Default),
                        kind: QueryLineageRelationKind::Table,
                    },
                    columns: vec![QueryLineageColumnEdge {
                        source: QueryLineageColumn {
                            id: 1,
                            name: source_column.to_string(),
                        },
                        target: QueryLineageColumn {
                            id: 2,
                            name: target_column.to_string(),
                        },
                    }],
                }],
            }],
        }
    }

    fn existing_edge(identity: LineageEdgeIdentity, updated_on: i64) -> ExistingLineageEdge {
        ExistingLineageEdge {
            identity,
            process: existing_process(updated_on),
        }
    }

    fn existing_process(updated_on: i64) -> ExistingProcess {
        ExistingProcess {
            updated_on: Some(updated_on),
            ..Default::default()
        }
    }
}
