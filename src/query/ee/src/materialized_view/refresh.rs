// Copyright 2023 Databend Cloud
//
// Licensed under the Elastic License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_ast::ast::BinaryOperator;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FormatOptions;
use databend_common_ast::ast::InsertOperation;
use databend_common_ast::ast::InsertSource;
use databend_common_ast::ast::InsertStmt;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::MatchOperation;
use databend_common_ast::ast::MatchedClause;
use databend_common_ast::ast::MergeIntoStmt;
use databend_common_ast::ast::MergeOption;
use databend_common_ast::ast::MutationSource;
use databend_common_ast::ast::MutationUpdateExpr;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::SetExpr;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TableAlias;
use databend_common_ast::ast::TableRef;
use databend_common_ast::ast::TableReference;
use databend_common_ast::ast::UnmatchedClause;
use databend_common_ast::ast::format_sql;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContextSession;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::DatabaseType;
use databend_common_meta_app::schema::MATERIALIZED_VIEW_SOURCE_ROW_ID_COLUMN;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::UpsertTableOptionReq;
use databend_common_sql::MaterializedViewChecker;
use databend_common_sql::MaterializedViewTopN;
use databend_common_sql::Planner;
use databend_common_sql::check_materialized_view_invalid;
use databend_common_sql::is_materialized_view_physical_schema_changed;
use databend_common_sql::materialized_view_ident;
use databend_common_sql::parse_materialized_view_query;
use databend_common_sql::plans::Plan;
use databend_common_sql::record_materialized_view_schema_changed;
use databend_common_sql::validate_materialized_view_source;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::ChangesDesc;
use databend_enterprise_materialized_view::get_materialized_view_handler;
use databend_meta_client::types::MatchSeq;
use databend_query::interpreters::InsertInterpreter;
use databend_query::interpreters::MutationInterpreter;
use databend_query::interpreters::PostCommitHooks;
use databend_query::interpreters::QueryFinishHooks;
use databend_query::interpreters::commit_transaction;
use databend_query::schedulers::ServiceQueryExecutor;
use databend_query::sessions::QueryContext;
use databend_query::sessions::TableContextSettings;
use databend_query::sessions::TableContextTableAccess;
use databend_query::sessions::TableContextTableManagement;
use databend_storages_common_table_meta::table::FUSE_ENGINE;
use databend_storages_common_table_meta::table::MATERIALIZED_VIEW_SOURCE_SCHEMA_CHANGED_REASON;
use databend_storages_common_table_meta::table::OPT_KEY_CHANGE_TRACKING;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_MATERIALIZED_VIEW_SOURCE_SNAPSHOT_LOCATION;
use databend_storages_common_table_meta::table::OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_SEQ;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use databend_storages_common_table_meta::table::StreamMode;
use log::info;

enum RefreshStrategy {
    CheckpointOnly,
    Rebuild(Statement),
    Merge(Statement),
    Append(Statement),
    /// Replace top-N storage with the first rows of persisted rows and appended rows.
    MergeTopN(Statement),
}

pub struct MaterializedViewRefresh<'a> {
    mv_table: &'a FuseTable,
    ctx: Arc<QueryContext>,
    catalog: String,
    database: String,
    view_name: String,
    source_table: FuseTable,
    physical_query: String,
    source_database: String,
    source_table_name: String,
    is_aggregating: bool,
    is_top_n: bool,
    checkpoint: Option<(u64, Option<String>)>,
    source_seq: u64,
    end_snapshot: Option<String>,
}

impl<'a> MaterializedViewRefresh<'a> {
    pub async fn create(
        mv_table: &'a FuseTable,
        ctx: Arc<QueryContext>,
        catalog: &str,
        database: &str,
        view_name: &str,
        max_batch_size: Option<u64>,
    ) -> Result<Option<Self>> {
        let mv_meta = &mv_table.get_table_info().meta;
        let source_table_id = mv_meta
            .materialized_view_source_table_id()
            .map_err(ErrorCode::from)?;
        let checkpoint = match (
            mv_meta
                .options
                .get(OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_SEQ),
            mv_meta
                .options
                .get(OPT_KEY_MATERIALIZED_VIEW_SOURCE_SNAPSHOT_LOCATION),
        ) {
            (None, None) => None,
            (Some(seq), location) => Some((
                seq.parse::<u64>().map_err(|error| {
                    ErrorCode::InvalidMaterializedView(format!(
                        "invalid materialized view source offset '{seq}': {error}"
                    ))
                })?,
                location.cloned(),
            )),
            (None, Some(_)) => {
                return Err(ErrorCode::InvalidMaterializedView(
                    "materialized view source checkpoint is incomplete",
                ));
            }
        };

        let catalog_obj = ctx.get_catalog(catalog).await?;
        // Validity is an admission check, not a refresh fence: a reason written after it changes
        // the MV TableMeta, so the commit's exact sequence condition fails.
        let mv_name = format!("{}.{}", database, view_name);
        check_materialized_view_invalid(mv_meta, &mv_name)?;
        let definition = get_materialized_view_handler()
            .get_mv_definition(catalog_obj.as_ref(), &ctx.get_tenant(), mv_table.get_id())
            .await?
            .ok_or_else(|| {
                ErrorCode::InvalidMaterializedView(format!(
                    "materialized view {mv_name} has no definition; recreate the materialized view"
                ))
            })?;
        Self::validate_definition(
            ctx.clone(),
            mv_table,
            &mv_name,
            &definition.data.query,
            source_table_id,
        )
        .await?;
        let source_meta = catalog_obj
            .get_table_meta_by_id(source_table_id)
            .await?
            .ok_or_else(|| {
                ErrorCode::InvalidMaterializedView(format!(
                    "materialized view {}.{} source table changed: expected table id {} no longer exists",
                    database, view_name, source_table_id
                ))
            })?;
        if source_meta.data.drop_on.is_some() {
            return Err(ErrorCode::UnknownTable(format!(
                "materialized view {}.{} source table id {} has been dropped",
                database, view_name, source_table_id
            )));
        }
        // A change of a column the MV reads, recorded at CREATE, that still binds.
        if mv_meta
            .is_materialized_view_source_schema_changed(&source_meta.data.schema)
            .map_err(ErrorCode::from)?
        {
            record_materialized_view_schema_changed(mv_table.get_id()).await;
            return Err(ErrorCode::InvalidMaterializedView(format!(
                "materialized view {mv_name} is invalid: {MATERIALIZED_VIEW_SOURCE_SCHEMA_CHANGED_REASON}; recreate the materialized view"
            )));
        }
        let mut source_seq = source_meta.seq;
        let mut source_snapshot_location = source_meta
            .data
            .options
            .get(OPT_KEY_SNAPSHOT_LOCATION)
            .cloned();
        let change_tracking_enabled = source_meta
            .data
            .options
            .get(OPT_KEY_CHANGE_TRACKING)
            .and_then(|value| value.parse::<bool>().ok())
            .unwrap_or(false);
        if !change_tracking_enabled {
            return Err(ErrorCode::InvalidMaterializedView(format!(
                "materialized view {}.{} source table id {} does not have CHANGE_TRACKING enabled",
                database, view_name, source_table_id
            )));
        }
        if checkpoint
            .as_ref()
            .is_some_and(|(mv_source_seq, _)| *mv_source_seq > source_seq)
        {
            let mv_source_seq = checkpoint.as_ref().unwrap().0;
            return Err(ErrorCode::InvalidMaterializedView(format!(
                "materialized view {}.{} offset {} is newer than source table version {}",
                database, view_name, mv_source_seq, source_seq
            )));
        }

        if checkpoint.as_ref() == Some(&(source_seq, source_snapshot_location.clone())) {
            return Ok(None);
        }

        info!(
            "materialized view {}.{} refresh offsets: source_table_id={}, mv_offset={:?}, source_offset={}, initial_refresh={}, changed={}",
            database,
            view_name,
            source_table_id,
            checkpoint.as_ref().map(|(seq, _)| seq),
            source_seq,
            checkpoint.is_none(),
            checkpoint
                .as_ref()
                .is_none_or(|(mv_source_seq, _)| *mv_source_seq != source_seq)
        );

        let logical_query = parse_materialized_view_query(
            &definition.data.original_query,
            "invalid materialized view logical query",
        )?;
        let checker = MaterializedViewChecker::check_query(&logical_query);
        let is_aggregating = checker.is_aggregating();
        let is_top_n = checker.is_top_n();

        let source_database_id = source_meta
            .data
            .options
            .get(OPT_KEY_DATABASE_ID)
            .ok_or_else(|| ErrorCode::Internal("source table database id is missing"))?
            .parse::<u64>()?;
        let source_database = catalog_obj.get_db_name_by_id(source_database_id).await?;
        let source_table_name = catalog_obj
            .get_table_name_by_id(source_table_id)
            .await?
            .ok_or_else(|| {
                ErrorCode::UnknownTable(format!(
                    "materialized view source table id {} not found",
                    source_table_id
                ))
            })?;
        let source_table_info = TableInfo::new_full(
            &source_database,
            &source_table_name,
            TableIdent::new(source_table_id, source_seq),
            source_meta.data.clone(),
            catalog_obj.info(),
            DatabaseType::NormalDB,
        );
        let source_table = catalog_obj.get_table_by_info(&source_table_info)?;
        let mut source_table = FuseTable::try_from_table(source_table.as_ref())?.clone();
        if let Some((mv_source_seq, Some(_))) = &checkpoint {
            source_table
                .check_changes_valid(&source_table.get_table_info().desc, *mv_source_seq)?;
        }

        if let Some(batch_limit) = max_batch_size {
            if let Some((batch_table, batch_seq)) = source_table
                .find_stream_batch_snapshot(
                    checkpoint
                        .as_ref()
                        .and_then(|(_, location)| location.as_ref()),
                    &StreamMode::Standard,
                    batch_limit,
                    ctx.get_settings()
                        .get_enable_stream_batch_snapshot_forward_scan()?,
                    ctx.get_settings().get_s3_storage_class()?,
                )
                .await?
            {
                source_seq = batch_seq;
                source_snapshot_location = batch_table.snapshot_loc();
                source_table = batch_table.as_ref().clone();
            }
        }

        Ok(Some(Self {
            mv_table,
            ctx,
            catalog: catalog.to_string(),
            database: database.to_string(),
            view_name: view_name.to_string(),
            source_table,
            physical_query: definition.data.query.clone(),
            source_database,
            source_table_name,
            is_aggregating,
            is_top_n,
            checkpoint,
            source_seq,
            end_snapshot: source_snapshot_location,
        }))
    }

    /// Bind the physical definition `physical_query` of MV `mv_table`, named `mv_name`, and check
    /// that it reads the source `expected_source_table_id` and still produces the stored schema of
    /// the MV, so REFRESH does not write rows of other types into the MV. A changed schema is
    /// recorded.
    async fn validate_definition(
        ctx: Arc<QueryContext>,
        mv_table: &dyn Table,
        mv_name: &str,
        physical_query: &str,
        expected_source_table_id: u64,
    ) -> Result<()> {
        let query = parse_materialized_view_query(
            physical_query,
            "invalid materialized view physical query",
        )?;
        let mut planner = Planner::new_with_query_executor(
            ctx.clone(),
            Arc::new(ServiceQueryExecutor::new(QueryContext::create_from(
                ctx.as_ref(),
            ))),
        );
        let plan = planner
            .plan_stmt_without_materialized_view_rewrite(&Statement::Query(Box::new(query)), false)
            .await
            .map_err(|error| {
                // The definition reads the source by the database and table name it had at CREATE.
                let reason = match error.code() {
                    ErrorCode::UNKNOWN_DATABASE => "source database was dropped or renamed",
                    ErrorCode::UNKNOWN_TABLE => "source table was dropped or renamed",
                    _ => "definition no longer binds to the source table",
                };
                ErrorCode::InvalidMaterializedView(format!(
                    "materialized view {mv_name} is invalid: {reason}, expected source table id {expected_source_table_id}: {error}"
                ))
            })?;
        let Plan::Query {
            metadata,
            bind_context,
            ..
        } = plan
        else {
            return Err(ErrorCode::InvalidMaterializedView(format!(
                "materialized view {mv_name} physical definition is not a query"
            )));
        };
        validate_materialized_view_source(&metadata, expected_source_table_id, mv_name)?;
        if is_materialized_view_physical_schema_changed(
            &bind_context,
            metadata,
            &mv_table.get_table_info().meta.schema,
        )? {
            record_materialized_view_schema_changed(mv_table.get_id()).await;
            return Err(ErrorCode::InvalidMaterializedView(format!(
                "materialized view {mv_name} is invalid: {MATERIALIZED_VIEW_SOURCE_SCHEMA_CHANGED_REASON}; recreate the materialized view"
            )));
        }
        Ok(())
    }

    /// Bind a qualified table name to an exact `Table` instance for this query context.
    ///
    /// MV refresh uses this to pin internal CHANGE_TRACKING scans and full rebuilds to the source
    /// endpoint captured during refresh initialization. Later source commits must not make a
    /// refresh read newer data while it still records the captured checkpoint. Evicting first also
    /// replaces any table instance cached earlier in the same query context.
    fn attach_source(
        &self,
        catalog: &str,
        database: &str,
        table: &str,
        source: Arc<dyn Table>,
    ) -> Result<()> {
        self.ctx.evict_table_from_cache(catalog, database, table)?;
        self.ctx.attach_table(catalog, database, table, source);
        Ok(())
    }

    async fn execute_statement(&self, statement: &Statement) -> Result<()> {
        let mut planner = Planner::new_with_query_executor(
            self.ctx.clone(),
            Arc::new(ServiceQueryExecutor::new(QueryContext::create_from(
                self.ctx.as_ref(),
            ))),
        );
        let plan = planner.plan_stmt(statement, false).await?;
        let interpreter = match plan {
            Plan::Insert(insert) => InsertInterpreter::try_create_materialized_view_refresh(
                self.ctx.clone(),
                *insert,
                self.mv_table.get_id(),
            )?,
            Plan::DataMutation { s_expr, schema, .. } => {
                let mutation = s_expr.mutation()?.clone();
                Arc::new(MutationInterpreter::try_create_materialized_view_refresh(
                    self.ctx.clone(),
                    (*s_expr).into_planned()?,
                    schema,
                    mutation.metadata,
                    self.mv_table.get_id(),
                )?)
            }
            _ => {
                return Err(ErrorCode::Internal(
                    "materialized view refresh produced an unsupported internal statement",
                ));
            }
        };
        let stream = interpreter
            .execute_with_hooks(self.ctx.clone(), QueryFinishHooks::nested_with_hooks())
            .await?;
        futures::pin_mut!(stream);
        use futures::TryStreamExt;
        while stream.try_next().await?.is_some() {}
        Ok(())
    }

    fn column_ref(table: Option<&str>, column: &str) -> Expr {
        Expr::ColumnRef {
            span: None,
            column: ColumnRef {
                database: None,
                table: table.map(materialized_view_ident),
                column: ColumnID::Name(materialized_view_ident(column)),
            },
        }
    }

    fn string_literal(value: &str) -> Expr {
        Expr::Literal {
            span: None,
            value: Literal::String(value.to_string()),
        }
    }

    fn apply_changes_query(
        query: &mut Query,
        changes_query: Query,
        change_action: &str,
    ) -> Result<()> {
        let SetExpr::Select(select) = &mut query.body else {
            return Err(ErrorCode::Internal(
                "materialized view physical query must be a SELECT",
            ));
        };
        let [source] = select.from.as_mut_slice() else {
            return Err(ErrorCode::Internal(
                "materialized view refresh requires exactly one base table",
            ));
        };
        let alias = match source {
            TableReference::Table { alias, .. } => alias.clone(),
            _ => None,
        };
        *source = TableReference::Subquery {
            span: None,
            lateral: false,
            subquery: Box::new(changes_query),
            alias,
            pivot: None,
            unpivot: None,
        };

        let insert_filter = Expr::BinaryOp {
            span: None,
            op: BinaryOperator::Eq,
            left: Box::new(Self::column_ref(None, "change$action")),
            right: Box::new(Self::string_literal(change_action)),
        };
        select.selection = Some(match select.selection.take() {
            Some(filter) => Expr::BinaryOp {
                span: None,
                op: BinaryOperator::And,
                left: Box::new(filter),
                right: Box::new(insert_filter),
            },
            None => insert_filter,
        });
        Ok(())
    }

    fn build_standard_refresh_source(
        &self,
        physical_query: &str,
        changes_query: &Query,
    ) -> Result<Query> {
        let mut upserts = parse_materialized_view_query(
            physical_query,
            "invalid materialized view physical query",
        )?;
        Self::apply_changes_query(&mut upserts, changes_query.clone(), "INSERT")?;

        let mut deletes = parse_materialized_view_query(
            physical_query,
            "invalid materialized view physical query",
        )?;
        Self::apply_changes_query(&mut deletes, changes_query.clone(), "DELETE")?;

        let upserts = format_sql(&upserts, FormatOptions::SESSION_SQL)?;
        let deletes = format_sql(&deletes, FormatOptions::SESSION_SQL)?;
        let row_id = format_sql(
            &materialized_view_ident(MATERIALIZED_VIEW_SOURCE_ROW_ID_COLUMN),
            FormatOptions::SESSION_SQL,
        )?;
        parse_materialized_view_query(
            &format!(
                "WITH upserts AS ({upserts}), deletes AS ({deletes}) \
                 SELECT 'UPSERT' AS _mv_refresh_action, upserts.* FROM upserts \
                 UNION ALL \
                 SELECT 'DELETE' AS _mv_refresh_action, deletes.* FROM deletes \
                 WHERE NOT EXISTS (SELECT 1 FROM upserts \
                 WHERE upserts.{row_id} = deletes.{row_id})"
            ),
            "invalid materialized view standard refresh query",
        )
    }

    fn build_standard_refresh_merge(&self, source: Query) -> Statement {
        let schema = self.mv_table.schema();
        let fields = schema.fields();
        let update_list = fields
            .iter()
            .map(|field| MutationUpdateExpr {
                table: Some(materialized_view_ident("mv")),
                name: materialized_view_ident(field.name()),
                expr: Self::column_ref(Some("changes"), field.name()),
            })
            .collect();
        let columns = fields
            .iter()
            .map(|field| materialized_view_ident(field.name()))
            .collect();
        let values = fields
            .iter()
            .map(|field| Self::column_ref(Some("changes"), field.name()))
            .collect();
        let action_is = |action| Expr::BinaryOp {
            span: None,
            op: BinaryOperator::Eq,
            left: Box::new(Self::column_ref(Some("changes"), "_mv_refresh_action")),
            right: Box::new(Self::string_literal(action)),
        };

        Statement::MergeInto(MergeIntoStmt {
            hints: None,
            catalog: Some(materialized_view_ident(&self.catalog)),
            database: Some(materialized_view_ident(&self.database)),
            table_ident: materialized_view_ident(&self.view_name),
            source: Self::changes_source(source),
            target_alias: Some(TableAlias {
                name: materialized_view_ident("mv"),
                columns: vec![],
                keep_database_name: false,
            }),
            join_expr: Expr::BinaryOp {
                span: None,
                op: BinaryOperator::Eq,
                left: Box::new(Self::column_ref(
                    Some("mv"),
                    MATERIALIZED_VIEW_SOURCE_ROW_ID_COLUMN,
                )),
                right: Box::new(Self::column_ref(
                    Some("changes"),
                    MATERIALIZED_VIEW_SOURCE_ROW_ID_COLUMN,
                )),
            },
            merge_options: vec![
                MergeOption::Match(MatchedClause {
                    selection: Some(action_is("DELETE")),
                    operation: MatchOperation::Delete,
                }),
                MergeOption::Match(MatchedClause {
                    selection: Some(action_is("UPSERT")),
                    operation: MatchOperation::Update {
                        update_list,
                        is_star: false,
                    },
                }),
                MergeOption::Unmatch(UnmatchedClause {
                    selection: Some(action_is("UPSERT")),
                    insert_operation: InsertOperation {
                        columns: Some(columns),
                        values,
                        is_star: false,
                    },
                }),
            ],
        })
    }

    fn changes_source(changes_query: Query) -> MutationSource {
        MutationSource::Select {
            query: Box::new(changes_query),
            source_alias: TableAlias {
                name: materialized_view_ident("changes"),
                columns: vec![],
                keep_database_name: false,
            },
        }
    }

    fn target_insert(&self, query: Query, overwrite: bool) -> Statement {
        Statement::Insert(InsertStmt {
            hints: None,
            with: None,
            table: TableRef {
                catalog: Some(materialized_view_ident(&self.catalog)),
                database: Some(materialized_view_ident(&self.database)),
                table: materialized_view_ident(&self.view_name),
            },
            columns: vec![],
            source: InsertSource::Select {
                query: Box::new(query),
            },
            overwrite,
        })
    }

    fn rebuild_strategy(&self, physical_query: &str) -> Result<RefreshStrategy> {
        let query = parse_materialized_view_query(
            physical_query,
            "invalid materialized view physical query",
        )?;
        let insert_stmt = self.target_insert(query, true);
        Ok(RefreshStrategy::Rebuild(insert_stmt))
    }

    async fn plan_refresh_strategy(&self) -> Result<RefreshStrategy> {
        let source_table = &self.source_table;
        let physical_query = &self.physical_query;
        let source_database = &self.source_database;
        let source_table_name = &self.source_table_name;
        let checkpoint = &self.checkpoint;
        let end_snapshot = &self.end_snapshot;
        // 1. An empty source has no snapshot. Overwrite the MV to remove any previously persisted rows.
        if end_snapshot.is_none() {
            self.attach_source(
                &self.catalog,
                source_database,
                source_table_name,
                Arc::new(source_table.clone()),
            )?;
            return self.rebuild_strategy(physical_query);
        }

        // 2. The data endpoint is unchanged. No storage write is needed; only advance metadata if its
        // source sequence changed independently of the snapshot.
        if checkpoint
            .as_ref()
            .is_some_and(|(_, start_snapshot)| start_snapshot == end_snapshot)
        {
            return Ok(RefreshStrategy::CheckpointOnly);
        }

        // 3. With no previous data endpoint, scan the captured source snapshot directly. A changes
        // scan would eagerly expand every block on the coordinator; a normal scan can distribute
        // lazy segment partitions. Keep the captured table attached so later source commits cannot
        // move the scan past the checkpoint we will persist.
        let Some((checkpoint_seq, Some(start_snapshot))) = checkpoint else {
            self.attach_source(
                &self.catalog,
                source_database,
                source_table_name,
                Arc::new(source_table.clone()),
            )?;
            return self.rebuild_strategy(physical_query);
        };
        let checkpoint_seq = *checkpoint_seq;
        let start_snapshot = Some(start_snapshot.clone());
        let changes_source_name =
            format!("_mv_changes_{}_{}", self.mv_table.get_id(), checkpoint_seq);
        let changes = source_table
            .get_changes_query(
                self.ctx.clone(),
                &StreamMode::Standard,
                &start_snapshot,
                format!(
                    "{}.{}",
                    format_sql(
                        &materialized_view_ident(source_database),
                        FormatOptions::SESSION_SQL
                    )?,
                    format_sql(
                        &materialized_view_ident(&changes_source_name),
                        FormatOptions::SESSION_SQL
                    )?
                ),
                checkpoint_seq,
            )
            .await?;

        // 4. Aggregate states cannot retract UPDATE/DELETE effects, and a top-N MV does not keep
        // the rows that would replace a removed one. Recompute from the current source and
        // replace all persisted rows.
        if (self.is_aggregating || self.is_top_n) && changes.mode == StreamMode::Standard {
            self.attach_source(
                &self.catalog,
                source_database,
                source_table_name,
                Arc::new(source_table.clone()),
            )?;
            return self.rebuild_strategy(physical_query);
        }

        let changes_source_table = source_table.with_changes_desc(ChangesDesc {
            mode: changes.mode.clone(),
            seq: checkpoint_seq,
            location: start_snapshot,
            desc: String::new(),
        });
        self.attach_source(
            &self.catalog,
            source_database,
            &changes_source_name,
            Arc::new(changes_source_table),
        )?;
        let changes_query =
            parse_materialized_view_query(&changes.query, "invalid CHANGE_TRACKING query")?;
        let mut query = parse_materialized_view_query(
            physical_query,
            "invalid materialized view physical query",
        )?;
        Self::apply_changes_query(&mut query, changes_query.clone(), "INSERT")?;
        // 5. Standard non-aggregate changes apply UPDATE/DELETE/INSERT through one internal MERGE.
        if changes.mode == StreamMode::Standard {
            let source = self.build_standard_refresh_source(physical_query, &changes_query)?;
            return Ok(RefreshStrategy::Merge(
                self.build_standard_refresh_merge(source),
            ));
        }

        // 6. AppendOnly top-N changes can only push persisted rows out. Keep the first rows of
        // the persisted rows and the appended rows that pass the definition.
        if self.is_top_n {
            let query = self.build_top_n_refresh_query(query).await?;
            return Ok(RefreshStrategy::MergeTopN(self.target_insert(query, true)));
        }

        // 7. AppendOnly changes can be appended directly. Duplicate group keys left by
        // incremental aggregate appends are merged later when compact/recluster writes a new block.
        Ok(RefreshStrategy::Append(self.target_insert(query, false)))
    }

    /// Build `first n rows of (MV storage UNION ALL appended rows)` for a top-N refresh.
    ///
    /// Storage is read through a FUSE-engine alias of the MV table. Binding the MV itself would
    /// read its logical output, which lacks the physical row-id column and would itself plan a
    /// hybrid read of the source.
    async fn build_top_n_refresh_query(&self, delta: Query) -> Result<Query> {
        let physical = parse_materialized_view_query(
            &self.physical_query,
            "invalid materialized view physical query",
        )?;
        if MaterializedViewTopN::from_physical_query(&physical)?.is_none() {
            return Err(ErrorCode::InvalidMaterializedView(format!(
                "materialized view {}.{} physical definition has no ORDER BY ... LIMIT",
                self.database, self.view_name
            )));
        }

        let mv_info = self.mv_table.get_table_info();
        let storage_name = format!(
            "_mv_storage_{}_{}",
            self.mv_table.get_id(),
            mv_info.ident.seq
        );
        let mut storage_info = mv_info.clone();
        storage_info.name = storage_name.clone();
        storage_info.meta.engine = FUSE_ENGINE.to_string();
        let storage = self
            .ctx
            .get_catalog(&self.catalog)
            .await?
            .get_table_by_info(&storage_info)?;
        self.attach_source(&self.catalog, &self.database, &storage_name, storage)?;

        let columns = self
            .mv_table
            .schema()
            .fields()
            .iter()
            .map(|field| {
                format_sql(
                    &materialized_view_ident(field.name()),
                    FormatOptions::SESSION_SQL,
                )
            })
            .collect::<std::result::Result<Vec<_>, _>>()?
            .join(", ");
        let order_by = physical
            .order_by
            .iter()
            .map(|item| format_sql(item, FormatOptions::SESSION_SQL))
            .collect::<std::result::Result<Vec<_>, _>>()?
            .join(", ");
        let limit = physical
            .limit
            .iter()
            .map(|limit| format_sql(limit, FormatOptions::SESSION_SQL))
            .collect::<std::result::Result<Vec<_>, _>>()?
            .join(", ");
        let delta = format_sql(&delta, FormatOptions::SESSION_SQL)?;
        parse_materialized_view_query(
            &format!(
                "SELECT {columns} FROM (\
                 SELECT {columns} FROM {}.{} \
                 UNION ALL \
                 SELECT {columns} FROM ({delta}) AS _mv_delta\
                 ) AS _mv_top_n ORDER BY {order_by} LIMIT {limit}",
                format_sql(
                    &materialized_view_ident(&self.database),
                    FormatOptions::SESSION_SQL
                )?,
                format_sql(
                    &materialized_view_ident(&storage_name),
                    FormatOptions::SESSION_SQL
                )?,
            ),
            "invalid materialized view top-N refresh query",
        )
    }

    fn checkpoint_options(&self) -> HashMap<String, Option<String>> {
        HashMap::from([
            (
                OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_SEQ.to_string(),
                Some(self.source_seq.to_string()),
            ),
            (
                OPT_KEY_MATERIALIZED_VIEW_SOURCE_SNAPSHOT_LOCATION.to_string(),
                self.end_snapshot.clone(),
            ),
        ])
    }

    async fn execute_refresh(&self) -> Result<Option<PostCommitHooks>> {
        let strategy = self.plan_refresh_strategy().await?;
        if let Some(statement) = match &strategy {
            RefreshStrategy::CheckpointOnly => None,
            RefreshStrategy::Rebuild(statement)
            | RefreshStrategy::Merge(statement)
            | RefreshStrategy::Append(statement)
            | RefreshStrategy::MergeTopN(statement) => Some(statement),
        } {
            self.execute_statement(statement).await?;
        }
        let checkpoint_options = self.checkpoint_options();

        let txn_mgr = self.ctx.txn_mgr();
        let updated = txn_mgr
            .lock()
            .update_table_options(self.mv_table.get_id(), checkpoint_options.clone());
        // An append-only source endpoint can advance while all changed rows are rejected by the
        // MV predicate. FUSE then legitimately skips the empty INSERT commit, so there is no table
        // mutation in the transaction buffer to decorate with checkpoint options.
        if !updated {
            let catalog = self.ctx.get_catalog(&self.catalog).await?;
            catalog
                .upsert_table_option(
                    &self.ctx.get_tenant(),
                    &self.database,
                    UpsertTableOptionReq {
                        table_id: self.mv_table.get_id(),
                        seq: MatchSeq::Exact(self.mv_table.get_table_info().ident.seq),
                        options: checkpoint_options,
                    },
                )
                .await?;
        }
        commit_transaction(self.ctx.clone()).await
    }

    /// Commit the refresh and checkpoint while the handler holds the lifecycle lock.
    /// The handler dispatches the returned hooks only after releasing that lock.
    pub async fn execute(&self) -> Result<Option<PostCommitHooks>> {
        let txn_mgr = self.ctx.txn_mgr();
        if txn_mgr.lock().is_active() {
            return Err(ErrorCode::InvalidOperation(
                "REFRESH MATERIALIZED VIEW cannot run inside an active transaction",
            ));
        }
        txn_mgr.lock().begin();

        match self.execute_refresh().await {
            Ok(hooks) => Ok(hooks),
            Err(error) => {
                // commit_transaction() clears the transaction itself once entered. This
                // explicit clear covers planning and refresh failures before commit starts.
                txn_mgr.lock().clear();
                Err(error)
            }
        }
    }
}
