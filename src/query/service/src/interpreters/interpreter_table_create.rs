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

use std::str::FromStr;
use std::sync::Arc;

use chrono::Duration;
use chrono::Utc;
use databend_common_ast::ast::Engine;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::catalog::StagedExternalCtas;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::is_internal_column;
use databend_common_license::license::Feature;
use databend_common_license::license::Feature::ComputedColumn;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::schema::CatalogType;
use databend_common_meta_app::schema::CommitTableMetaReq;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::schema::CreateTableCloneMeta;
use databend_common_meta_app::schema::CreateTableIndexReq;
use databend_common_meta_app::schema::CreateTableReply;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::DropTableByIdReq;
use databend_common_meta_app::schema::OPT_KEY_CLONE_GROUP_ID;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::TableNameIdent;
use databend_common_meta_app::schema::TablePartition;
use databend_common_meta_app::schema::UpdateTableMetaReq;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::always_callback;
use databend_common_sql::DefaultExprBinder;
use databend_common_sql::QueryLineage;
use databend_common_sql::QueryLineageRelation;
use databend_common_sql::QueryLineageRelationKind;
use databend_common_sql::plans::CLONE_EXPERIMENTAL_DISABLED_MESSAGE;
use databend_common_sql::plans::CloneTableSource;
use databend_common_sql::plans::CreateTablePlan;
use databend_common_storages_fuse::FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER;
use databend_common_storages_fuse::FUSE_OPT_KEY_AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD;
use databend_common_storages_fuse::FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE;
use databend_common_storages_fuse::FUSE_OPT_KEY_ENABLE_AUTO_VACUUM;
use databend_common_storages_fuse::FUSE_OPT_KEY_ENABLE_SEGMENT_ZONE_MAP;
use databend_common_storages_fuse::FuseSegmentFormat;
use databend_common_storages_fuse::FuseStorageFormat;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::InvertedIndexUserDictionary;
use databend_common_storages_fuse::io::MAX_INVERTED_INDEX_USER_DICTIONARY_SIZE;
use databend_common_users::UserApiProvider;
use databend_meta_client::types::MatchSeq;
use databend_storages_common_session::TempTblMgrRef;
use databend_storages_common_session::abort_staged_temp_table;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_USER_DICTIONARY_LOCATION;
use databend_storages_common_table_meta::table::OPT_KEY_CHANGE_TRACKING;
use databend_storages_common_table_meta::table::OPT_KEY_CHANGE_TRACKING_BEGIN_VER;
use databend_storages_common_table_meta::table::OPT_KEY_COMMENT;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_ENABLE_COPY_DEDUP_FULL_PATH;
use databend_storages_common_table_meta::table::OPT_KEY_PARTITION_BY;
use databend_storages_common_table_meta::table::OPT_KEY_SEGMENT_FORMAT;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use databend_storages_common_table_meta::table::OPT_KEY_STORAGE_FORMAT;
use databend_storages_common_table_meta::table::OPT_KEY_STORAGE_PREFIX;
use databend_storages_common_table_meta::table::OPT_KEY_TEMP_PREFIX;
use databend_storages_common_table_meta::table::cluster_type_from_options;
use log::error;
use log::info;

use crate::ee_features::get_attach_table_handler;
use crate::interpreters::InsertInterpreter;
use crate::interpreters::Interpreter;
use crate::interpreters::common::grant_table_ownership;
use crate::interpreters::common::lineage_enabled;
use crate::interpreters::common::table_option_validation::is_valid_analyze_count_min_sketch_error_rate;
use crate::interpreters::common::table_option_validation::is_valid_analyze_frequency_columns;
use crate::interpreters::common::table_option_validation::is_valid_analyze_histogram_algorithm;
use crate::interpreters::common::table_option_validation::is_valid_analyze_histogram_kll_relative_error;
use crate::interpreters::common::table_option_validation::is_valid_analyze_top_n_size;
use crate::interpreters::common::table_option_validation::is_valid_approx_distinct_columns;
use crate::interpreters::common::table_option_validation::is_valid_block_per_segment;
use crate::interpreters::common::table_option_validation::is_valid_bloom_index_columns;
use crate::interpreters::common::table_option_validation::is_valid_bloom_index_type;
use crate::interpreters::common::table_option_validation::is_valid_change_tracking;
use crate::interpreters::common::table_option_validation::is_valid_create_opt;
use crate::interpreters::common::table_option_validation::is_valid_data_page_bytes;
use crate::interpreters::common::table_option_validation::is_valid_data_page_rows;
use crate::interpreters::common::table_option_validation::is_valid_data_retention_period;
use crate::interpreters::common::table_option_validation::is_valid_fuse_parquet_dictionary_opt;
use crate::interpreters::common::table_option_validation::is_valid_fuse_partial_update_opt;
use crate::interpreters::common::table_option_validation::is_valid_fuse_virtual_column_opt;
use crate::interpreters::common::table_option_validation::is_valid_option_of_type;
use crate::interpreters::common::table_option_validation::is_valid_random_seed;
use crate::interpreters::common::table_option_validation::is_valid_recluster_depth;
use crate::interpreters::common::table_option_validation::is_valid_row_per_block;
use crate::interpreters::common::table_option_validation::is_valid_s3_storage_class;
use crate::interpreters::common::table_option_validation::is_valid_string_dictionary_page_size;
use crate::interpreters::common::table_option_validation::is_valid_vector_block_size;
use crate::interpreters::common::table_option_validation::is_valid_virtual_column_layout_options;
use crate::interpreters::hook::vacuum_hook::hook_clear_m_cte_temp_table;
use crate::interpreters::hook::vacuum_hook::hook_disk_temp_dir;
use crate::interpreters::hook::vacuum_hook::hook_vacuum_temp_files;
use crate::pipelines::PipelineBuildResult;
use crate::servers::http::v1::ClientSessionManager;
use crate::sessions::QueryContext;
use crate::sessions::TableContextAuthorization;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sql::plans::Insert;
use crate::sql::plans::InsertInputSource;
use crate::sql::plans::Plan;
use crate::storages::StorageDescription;

/// Attempts to refresh the clone source after a concurrent source commit changed its version.
const CLONE_SOURCE_REFRESH_ATTEMPTS: usize = 3;

#[derive(Clone, Debug)]
pub struct CreateTableInterpreter {
    ctx: Arc<QueryContext>,
    plan: CreateTablePlan,
}

impl CreateTableInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: CreateTablePlan) -> Result<Self> {
        Ok(CreateTableInterpreter { ctx, plan })
    }
}

async fn cleanup_staged_temp_table(
    mgr: TempTblMgrRef,
    table_id: u64,
    temp_prefix: &str,
) -> Result<()> {
    if let Err(e) = abort_staged_temp_table(mgr.clone(), table_id, temp_prefix).await {
        log::warn!(
            "Failed to clean up staged temporary table id {}: {:?}",
            table_id,
            e
        );
    }
    ClientSessionManager::instance().remove_temp_tbl_mgr(temp_prefix.to_string(), &mgr);
    Ok(())
}

#[async_trait::async_trait]
impl Interpreter for CreateTableInterpreter {
    fn name(&self) -> &str {
        "CreateTableInterpreter"
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            if self.plan.clone.is_some()
                && !self
                    .ctx
                    .get_settings()
                    .get_enable_experimental_clone_table()?
            {
                return Err(ErrorCode::Unimplemented(
                    CLONE_EXPERIMENTAL_DISABLED_MESSAGE,
                ));
            }

            let tenant = &self.plan.tenant;

            let has_computed_column = self
                .plan
                .schema
                .fields()
                .iter()
                .any(|f| f.computed_expr().is_some());
            // CLONE checks the final schema after historical projection and source refresh.
            if self.plan.clone.is_none() && has_computed_column {
                LicenseManagerSwitch::instance()
                    .check_enterprise_enabled(self.ctx.get_license_key(), ComputedColumn)?;
            }

            let quota_api = UserApiProvider::instance().tenant_quota_api(tenant);
            let quota = quota_api.get_quota(MatchSeq::GE(0)).await?.data;
            let engine = self.plan.engine;
            let catalog = self.ctx.get_catalog(self.plan.catalog.as_str()).await?;
            if quota.max_tables_per_database > 0 {
                // Note:
                // max_tables_per_database is a config quota. Default is 0.
                // If a database has lot of tables, list_tables will be slow.
                // So We check get it when max_tables_per_database != 0
                let tables = catalog
                    .list_tables(&self.plan.tenant, &self.plan.database)
                    .await?;
                if tables.len() >= quota.max_tables_per_database as usize {
                    return Err(ErrorCode::TenantQuotaExceeded(format!(
                        "Max tables per database quota exceeded: {}",
                        quota.max_tables_per_database
                    )));
                }
            }

            let engine_desc: Option<StorageDescription> = catalog
                .get_table_engines()
                .iter()
                .find(|desc| {
                    desc.engine_name.to_string().to_lowercase() == engine.to_string().to_lowercase()
                })
                .cloned();

            if let Some(engine) = engine_desc {
                if self.plan.cluster_key.is_some() && !engine.support_cluster_key {
                    return Err(ErrorCode::UnsupportedEngineParams(format!(
                        "Unsupported cluster key for engine: {}",
                        engine.engine_name
                    )));
                }
            }

            if self.plan.ttl.is_some() {
                // TTL definitions are currently supported only by persistent FUSE tables.
                if self.plan.engine != Engine::Fuse {
                    return Err(ErrorCode::UnsupportedEngineParams(format!(
                        "Unsupported TTL for engine: {}",
                        self.plan.engine
                    )));
                }
                // TTL is currently supported only for persistent, non-transient tables.
                if self.plan.options.contains_key("TRANSIENT") {
                    return Err(ErrorCode::BadArguments(
                        "TTL is not supported for TRANSIENT tables",
                    ));
                }
                if self.plan.options.contains_key(OPT_KEY_TEMP_PREFIX) {
                    return Err(ErrorCode::BadArguments(
                        "TTL is not supported for TEMPORARY tables",
                    ));
                }
            }

            if self.plan.clone.is_some() {
                return self.create_table_clone().await;
            }

            match &self.plan.as_select {
                Some(select_plan_node) => {
                    self.create_table_as_select(select_plan_node.clone()).await
                }
                None => self.create_table().await,
            }
        })
    }
}

impl CreateTableInterpreter {
    #[async_backtrace::framed]
    async fn create_table_as_select(&self, select_plan: Box<Plan>) -> Result<PipelineBuildResult> {
        assert!(
            !self.plan.options.contains_key(OPT_KEY_STORAGE_PREFIX),
            "There should be no ATTACH TABLE AS SELECT plan"
        );

        let tenant = self.ctx.get_tenant();

        let catalog = self.ctx.get_catalog(&self.plan.catalog).await?;
        // Tables of an external catalog (iceberg) are committed by the catalog itself right
        // away: they cannot be staged as dropped and they have no meta table id to commit.
        let external_catalog = catalog.is_external();

        let mut req = self.build_request()?;
        let dictionary_indexes = self.take_dictionary_indexes(&mut req.table_meta).await?;

        if external_catalog && let Some(staged) = catalog.stage_external_ctas(req.clone()).await? {
            return self
                .execute_staged_external_ctas(catalog, staged, select_plan)
                .await;
        }

        // create a dropped table first.
        if !external_catalog {
            req.as_dropped = true;
            req.table_meta.drop_on = Some(Utc::now());
        }
        let table_meta = req.table_meta.clone();
        // The prefix is moved into the pipeline's 'static finish hook, while the request itself can
        // be consumed by the catalog.
        let temp_prefix = req.table_meta.options.get(OPT_KEY_TEMP_PREFIX).cloned();
        let catalog_name = req.catalog_name.clone();
        let reply = catalog.create_table(req).await?;
        if !reply.new_table && self.plan.create_option != CreateOption::CreateOrReplace {
            self.ctx.attach_query_lineage(None);
            return Ok(PipelineBuildResult::create());
        }
        let table_id = reply.table_id;
        if let Some(prefix) = temp_prefix.as_deref()
            && let Err(e) = self.register_temp_table(prefix).await
        {
            cleanup_staged_temp_table(
                self.ctx.get_current_session().temp_tbl_mgr(),
                table_id,
                prefix,
            )
            .await?;
            return Err(e);
        }

        self.ctx.update_query_lineage_target_id(
            &self.plan.catalog,
            &self.plan.database,
            &self.plan.table,
            table_id,
        );
        let prev_table_id = reply.prev_table_id;
        let orphan_table_name = reply.orphan_table_name.clone();
        let table_id_seq = reply
            .table_id_seq
            .expect("internal error: table_id_seq must have been set. CTAS(replace) of table");
        let db_id = reply.db_id;

        if temp_prefix.is_none() && !external_catalog {
            grant_table_ownership(&self.ctx, &self.plan.catalog, reply.db_id, reply.table_id)
                .await?;
        }

        // If the table creation query contains column definitions, like 'CREATE TABLE t1(a int) AS SELECT * from t2',
        // we use the definitions to create the table schema. It may happen that the "AS SELECT" query's schema doesn't
        // match the table's schema. For example,
        //
        //   mysql> create table t2(a int, b int);
        //   mysql> create table t1(x string, y string) as select * from t2;
        //
        // For the situation above, we implicitly cast the data type when inserting data.
        // The casting and schema checking is in interpreter_insert.rs, function check_schema_cast.

        let mut table_info = TableInfo::new(
            &self.plan.database,
            &self.plan.table,
            TableIdent::new(table_id, table_id_seq),
            table_meta,
        );

        // The staged table is not visible yet, so the dictionary-backed indexes are in place
        // strictly before any data is written through `table_info`.
        let has_dictionary_indexes = !dictionary_indexes.is_empty();
        let mut result = self
            .register_dictionary_indexes(catalog.as_ref(), &table_info, dictionary_indexes)
            .await;
        if result.is_ok() && has_dictionary_indexes {
            result = catalog
                .get_table_meta_by_id(table_id)
                .await
                .and_then(|meta| {
                    meta.ok_or_else(|| {
                        ErrorCode::UnknownTable(format!(
                            "table `{}` disappeared while registering its inverted indexes",
                            table_info.desc
                        ))
                    })
                })
                .map(|meta| table_info.meta = meta.data);
        }
        if let Err(e) = result {
            if let Some(prefix) = &temp_prefix {
                cleanup_staged_temp_table(
                    self.ctx.get_current_session().temp_tbl_mgr(),
                    table_id,
                    prefix,
                )
                .await?;
            }
            return Err(e);
        }

        let insert_plan = Insert {
            catalog: self.plan.catalog.clone(),
            database: self.plan.database.clone(),
            table: self.plan.table.clone(),
            schema: self.plan.schema.clone(),
            overwrite: false,
            source: InsertInputSource::SelectPlan(select_plan),
            // An external catalog resolves the table it created from the catalog; the staged
            // table info has no iceberg engine options to read it with.
            table_info: if external_catalog {
                None
            } else {
                Some(table_info)
            },
            lineage_target_table_id: None,
            lineage_target_catalog_type: if self.plan.engine == Engine::Iceberg {
                CatalogType::Iceberg
            } else {
                CatalogType::Default
            },
        };

        let insert_interpreter = if self.plan.engine == Engine::DynamicTable {
            InsertInterpreter::try_create_refresh(self.ctx.clone(), insert_plan, table_id)
        } else {
            InsertInterpreter::try_create(self.ctx.clone(), insert_plan)
        };
        let pipeline_result = match insert_interpreter {
            Ok(interpreter) => interpreter.execute2().await,
            Err(e) => Err(e),
        };
        let mut pipeline = match pipeline_result {
            Ok(pipeline) => pipeline,
            Err(e) => {
                if let Some(prefix) = &temp_prefix {
                    cleanup_staged_temp_table(
                        self.ctx.get_current_session().temp_tbl_mgr(),
                        table_id,
                        prefix,
                    )
                    .await?;
                }
                return Err(e);
            }
        };

        let db_name = self.plan.database.clone();
        let table_name = self.plan.table.clone();

        let query_ctx = self.ctx.clone();
        pipeline
            .main_pipeline
            .set_on_finished(always_callback(move |_: &ExecutionInfo| {
                hook_clear_m_cte_temp_table(&query_ctx)?;
                hook_vacuum_temp_files(&query_ctx)?;
                hook_disk_temp_dir(&query_ctx)?;
                Ok(())
            }));
        // Add a callback to restore table visibility upon successful insert pipeline completion.
        // As there might be previous on_finish callbacks(e.g. refresh/compact/re-cluster hooks) which
        // depend on the table being visible, this callback is added at the beginning of the on_finish
        // callback list.
        //
        // If the un-drop fails, data inserted and the table will be invisible, and available for vacuum.

        if !external_catalog {
            pipeline.main_pipeline.lift_on_finished(move |info: &ExecutionInfo| {
                let qualified_table_name = format!("{}.{}", db_name, table_name);

                if info.res.is_ok() {
                    info!(
                        "create_table_as_select {} success, commit table meta data by table id {}",
                        qualified_table_name, table_id
                    );
                    let fut = async move {
                        let req = CommitTableMetaReq {
                            name_ident: TableNameIdent {
                                tenant,
                                db_name,
                                table_name,
                            },
                            db_id,
                            table_id,
                            prev_table_id,
                            catalog_name,
                            orphan_table_name,
                        };
                        catalog.commit_table_meta(req).await
                    };

                    GlobalIORuntime::instance().block_on(fut).map_err(|e| {
                        info!("create {} as select failed. {:?}", qualified_table_name, e);
                        e
                    })?;
                }

                Ok(())
            });
        } else {
            let qualified_table_name = format!("{}.{}", db_name, table_name);
            pipeline
                .main_pipeline
                .lift_on_finished(move |info: &ExecutionInfo| {
                    if info.res.is_ok() {
                        info!(
                            "create_table_as_select {} success, committed by the external catalog",
                            qualified_table_name
                        );
                    }
                    Ok(())
                });
        }

        if let Some(temp_prefix) = temp_prefix {
            let temp_tbl_mgr = self.ctx.get_current_session().temp_tbl_mgr();
            pipeline
                .main_pipeline
                .set_on_finished(always_callback(move |info: &ExecutionInfo| {
                    // Abort only the staged table created by this CTAS. A successfully committed
                    // table has already been moved out of staged_tables, but avoid cleanup entirely
                    // on success so this hook never handles unrelated temporary tables.
                    if info.res.is_ok() {
                        return Ok(());
                    }

                    GlobalIORuntime::instance().block_on(cleanup_staged_temp_table(
                        temp_tbl_mgr,
                        table_id,
                        &temp_prefix,
                    ))
                }));
        }

        Ok(pipeline)
    }

    async fn execute_staged_external_ctas(
        &self,
        catalog: Arc<dyn Catalog>,
        staged: StagedExternalCtas,
        select_plan: Box<Plan>,
    ) -> Result<PipelineBuildResult> {
        let (staged_table_info, rollback_drop_on_error) = match staged {
            StagedExternalCtas::AlreadyExistsSkip => {
                self.ctx.attach_query_lineage(None);
                return Ok(PipelineBuildResult::create());
            }
            StagedExternalCtas::Staged {
                table_info,
                rollback_drop_on_error,
            } => (*table_info, rollback_drop_on_error),
        };

        self.ctx.update_query_lineage_target_id(
            &self.plan.catalog,
            &self.plan.database,
            &self.plan.table,
            0,
        );

        let target_schema = staged_table_info.schema();
        let target_engine = staged_table_info.engine().to_string();
        let insert_plan = Insert {
            catalog: self.plan.catalog.clone(),
            database: self.plan.database.clone(),
            table: self.plan.table.clone(),
            schema: target_schema,
            overwrite: false,
            source: InsertInputSource::SelectPlan(select_plan),
            table_info: Some(staged_table_info),
            lineage_target_table_id: None,
            lineage_target_catalog_type: if self.plan.engine == Engine::Iceberg {
                CatalogType::Iceberg
            } else {
                CatalogType::Default
            },
        };

        let drop_rollback = |ctl: Arc<dyn Catalog>,
                             tenant: databend_common_meta_app::tenant::Tenant,
                             db: String,
                             tbl: String,
                             engine: String| async move {
            let _ = ctl
                .drop_table_by_id(DropTableByIdReq {
                    if_exists: true,
                    tenant,
                    tb_id: 0,
                    table_name: tbl,
                    db_id: 0,
                    db_name: db,
                    engine,
                    temp_prefix: String::new(),
                })
                .await;
            Ok::<(), ErrorCode>(())
        };

        let tenant = self.ctx.get_tenant();
        let db_name = self.plan.database.clone();
        let table_name = self.plan.table.clone();

        let pipeline_result = match InsertInterpreter::try_create(self.ctx.clone(), insert_plan) {
            Ok(interpreter) => interpreter.execute2().await,
            Err(e) => Err(e),
        };
        let mut pipeline = match pipeline_result {
            Ok(p) => p,
            Err(e) => {
                if rollback_drop_on_error {
                    let _ =
                        drop_rollback(catalog, tenant, db_name, table_name, target_engine).await;
                }
                return Err(e);
            }
        };

        let query_ctx = self.ctx.clone();
        pipeline
            .main_pipeline
            .set_on_finished(always_callback(move |_: &ExecutionInfo| {
                hook_clear_m_cte_temp_table(&query_ctx)?;
                hook_vacuum_temp_files(&query_ctx)?;
                hook_disk_temp_dir(&query_ctx)?;
                Ok(())
            }));

        if rollback_drop_on_error {
            let ctl = catalog.clone();
            let db_rb = db_name.clone();
            let tbl_rb = table_name.clone();
            pipeline
                .main_pipeline
                .set_on_finished(always_callback(move |info: &ExecutionInfo| {
                    if info.res.is_err() {
                        let _ = GlobalIORuntime::instance().block_on(drop_rollback(
                            ctl,
                            tenant,
                            db_rb,
                            tbl_rb,
                            target_engine,
                        ));
                    }
                    Ok(())
                }));
        }

        let qualified_table_name = format!("{db_name}.{table_name}");
        pipeline
            .main_pipeline
            .lift_on_finished(move |info: &ExecutionInfo| {
                if info.res.is_ok() {
                    info!(
                        "create_table_as_select {} success, atomically committed by external catalog",
                        qualified_table_name
                    );
                }
                Ok(())
            });

        Ok(pipeline)
    }

    #[async_backtrace::framed]
    async fn create_table_clone(&self) -> Result<PipelineBuildResult> {
        let clone = self
            .plan
            .clone
            .as_ref()
            .ok_or_else(|| ErrorCode::Internal("missing CREATE TABLE CLONE plan"))?;
        let catalog = self.ctx.get_catalog(&self.plan.catalog).await?;
        let tenant = self.ctx.get_tenant();
        let storage_class = self.ctx.get_settings().get_s3_storage_class()?;
        let source_table_id = clone.table_info.ident.table_id;

        // Meta CASes the source TableMeta sequence captured in the request, so the anchor, schema
        // and policies always describe one source version. A concurrent source commit between two
        // attempts only moves that version forward; refresh the source and rebuild the request.
        // TIMESTAMP/OFFSET keep the time point resolved during binding. TAG is resolved again
        // when rebuilding a request, so the successful attempt may select a different snapshot
        // if the tag changed between attempts.
        let mut source_info = clone.table_info.clone();
        let mut attempts = 0;
        let (reply, mut staged_table_meta, source_snapshot, dictionaries, catalog_name) = loop {
            let (req, source_snapshot) = self.build_clone_request(&source_info, clone).await?;
            // Read immutable dictionary snapshots before the source CAS. After it succeeds,
            // the source may drop its index and vacuum the old dictionary while we stage ours.
            // Never reread the original stage, whose content and permissions may have changed.
            let source_table = catalog.get_table_by_info(&source_info)?;
            let source = FuseTable::try_from_table(source_table.as_ref())?;
            let dictionaries = Self::read_clone_dictionaries(source, &req.table_meta).await?;
            let staged_table_meta = req.table_meta.clone();
            let catalog_name = req.catalog_name.clone();
            match catalog.create_table(req).await {
                Ok(reply) => {
                    break (
                        reply,
                        staged_table_meta,
                        source_snapshot,
                        dictionaries,
                        catalog_name,
                    );
                }
                Err(err)
                    if attempts < CLONE_SOURCE_REFRESH_ATTEMPTS
                        && err.code() == ErrorCode::TABLE_VERSION_MISMATCHED =>
                {
                    attempts += 1;
                    let latest = catalog
                        .get_table_meta_by_id(source_table_id)
                        .await?
                        .ok_or_else(|| {
                            ErrorCode::UnknownTable(format!(
                                "clone source table {source_table_id} no longer exists"
                            ))
                        })?;
                    source_info.ident.seq = latest.seq;
                    source_info.meta = latest.data;
                }
                Err(err) => return Err(err),
            }
        };
        if !reply.new_table && self.plan.create_option != CreateOption::CreateOrReplace {
            return Ok(PipelineBuildResult::create());
        }

        let table_id = reply.table_id;
        let table_id_seq = reply.table_id_seq.ok_or_else(|| {
            ErrorCode::Internal("CREATE TABLE CLONE did not return staged table sequence")
        })?;
        if staged_table_meta
            .options
            .get(OPT_KEY_CHANGE_TRACKING)
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        {
            staged_table_meta.options.insert(
                OPT_KEY_CHANGE_TRACKING_BEGIN_VER.to_string(),
                table_id_seq.to_string(),
            );
        }
        let staged_table_info = TableInfo::new(
            &self.plan.database,
            &self.plan.table,
            TableIdent::new(table_id, table_id_seq),
            staged_table_meta.clone(),
        );
        let target =
            FuseTable::create_without_refresh_table_info(staged_table_info, storage_class)?;
        // Dictionaries are small table-owned auxiliary files, not shared data blocks. Copy
        // them before publication without registering new indexes or changing their versions.
        // On failure the target stays dropped, just like a failed anchor write.
        for (name, dictionary) in dictionaries {
            let location = dictionary.upload(&target).await?;
            let index = staged_table_meta.indexes.get_mut(&name).ok_or_else(|| {
                ErrorCode::Internal(format!("clone dictionary index '{name}' disappeared"))
            })?;
            index.options.insert(
                INVERTED_INDEX_OPT_USER_DICTIONARY_LOCATION.to_string(),
                location,
            );
        }
        if let Some(snapshot) = source_snapshot {
            Self::write_clone_anchor(&target, &mut staged_table_meta, &snapshot).await?;
        }
        staged_table_meta.updated_on = Utc::now();

        // The anchor references exactly the segments of the staged placeholder head, which any
        // concurrent GC mark already protects. No LVT fence is needed on this fresh table, and a
        // fence would only fail spuriously when an ancestor VACUUM publishes in this window.
        catalog
            .update_single_table_meta(
                &tenant,
                UpdateTableMetaReq {
                    table_id,
                    seq: MatchSeq::Exact(table_id_seq),
                    new_table_meta: staged_table_meta.clone(),
                    base_snapshot_location: None,
                    lvt_check: None,
                },
                target.get_table_info(),
            )
            .await?;

        let commit_req = CommitTableMetaReq {
            name_ident: TableNameIdent {
                tenant: tenant.clone(),
                db_name: self.plan.database.clone(),
                table_name: self.plan.table.clone(),
            },
            db_id: reply.db_id,
            table_id,
            prev_table_id: reply.prev_table_id,
            catalog_name,
            orphan_table_name: reply.orphan_table_name.clone(),
        };
        catalog.commit_table_meta(commit_req).await?;
        if lineage_enabled() {
            // A clone copies the source as of one snapshot, so it is recorded as CTAS. The
            // published schema is that snapshot's, which is what the target columns hold.
            let relation = |database: &str, name: &str, id| QueryLineageRelation {
                catalog: self.plan.catalog.clone(),
                database: database.to_string(),
                name: name.to_string(),
                id: Some(id),
                catalog_type: Some(CatalogType::Default),
                kind: QueryLineageRelationKind::Table,
            };
            self.ctx
                .attach_query_lineage(Some(QueryLineage::for_table_clone(
                    relation(&clone.source_database, &source_info.name, source_table_id),
                    relation(&self.plan.database, &self.plan.table, table_id),
                    &staged_table_meta.schema,
                )));
        }
        if let Some(anchor_location) = staged_table_meta.options.get(OPT_KEY_SNAPSHOT_LOCATION) {
            // The target was built before dictionary paths were replaced. Use the
            // published metadata, not its stale TableInfo or the source's hint.
            FuseTable::write_last_snapshot_hint(
                self.ctx.as_ref(),
                target.get_operator_ref(),
                target.meta_location_generator(),
                anchor_location,
                &staged_table_meta,
            )
            .await;
        }
        grant_table_ownership(&self.ctx, &self.plan.catalog, reply.db_id, reply.table_id).await?;

        Ok(PipelineBuildResult::create())
    }

    async fn read_clone_dictionaries(
        source: &FuseTable,
        table_meta: &TableMeta,
    ) -> Result<Vec<(String, InvertedIndexUserDictionary)>> {
        let mut dictionaries = Vec::new();
        for (name, index) in &table_meta.indexes {
            let Some(location) = index
                .options
                .get(INVERTED_INDEX_OPT_USER_DICTIONARY_LOCATION)
            else {
                continue;
            };
            let operator = source.get_operator_ref();
            // Apply the existing dictionary size limit before downloading, as stage reads do.
            let size = operator.stat(location).await?.content_length();
            if size > MAX_INVERTED_INDEX_USER_DICTIONARY_SIZE as u64 {
                return Err(ErrorCode::IndexOptionInvalid(format!(
                    "clone user dictionary `{location}` exceeds the {MAX_INVERTED_INDEX_USER_DICTIONARY_SIZE} bytes limit"
                )));
            }
            let content = operator.read(location).await?.to_vec();
            dictionaries.push((name.clone(), InvertedIndexUserDictionary::try_new(content)?));
        }
        Ok(dictionaries)
    }

    /// Build the staged CREATE request for one observed source version. The selected source
    /// snapshot is returned so the caller can write the target-owned anchor after Meta accepts it.
    async fn build_clone_request(
        &self,
        source_info: &TableInfo,
        clone: &CloneTableSource,
    ) -> Result<(CreateTableReq, Option<Arc<TableSnapshot>>)> {
        let storage_class = self.ctx.get_settings().get_s3_storage_class()?;
        let target_database_id = self
            .plan
            .options
            .get(OPT_KEY_DATABASE_ID)
            .cloned()
            .ok_or_else(|| {
                ErrorCode::Internal("CREATE TABLE CLONE target database ID is missing")
            })?;

        let source =
            FuseTable::create_without_refresh_table_info(source_info.clone(), storage_class)?;
        let source_snapshot_location = match &clone.navigation {
            Some(point) => Some(
                source
                    .navigate_to_location(self.ctx.clone(), point)
                    .await?
                    .ok_or_else(|| {
                        ErrorCode::TableHistoricalDataNotFound("Empty Table has no historical data")
                    })?,
            ),
            None => source.snapshot_loc(),
        };
        let source_snapshot = match (&clone.navigation, source_snapshot_location.clone()) {
            // A historical snapshot may be vacuumed after navigation; report missing history
            // like other navigation paths instead of a raw storage error.
            (Some(_), Some(location)) => Some(
                FuseTable::read_navigation_snapshot(location, source.get_operator(), "CLONE AT")
                    .await?
                    .0,
            ),
            _ => {
                source
                    .read_table_snapshot_with_location(source_snapshot_location.clone())
                    .await?
            }
        };
        let snapshot_timestamp = source_snapshot
            .as_ref()
            .map(|snapshot| {
                snapshot.timestamp.ok_or_else(|| {
                    ErrorCode::TableHistoricalDataNotFound(
                        "The selected snapshot has no timestamp and cannot be retained safely",
                    )
                })
            })
            .transpose()?
            // Empty tables have no historical objects to retain, but still need a timestamp so
            // Meta always performs and CASes the source LVT check.
            .unwrap_or_else(Utc::now);

        let mut table_meta = source
            .build_clone_table_meta(
                self.ctx.clone(),
                target_database_id,
                source_snapshot.as_deref(),
            )
            .await?;
        if table_meta
            .schema
            .fields()
            .iter()
            .any(|field| field.computed_expr().is_some())
        {
            LicenseManagerSwitch::instance()
                .check_enterprise_enabled(self.ctx.get_license_key(), ComputedColumn)?;
        }
        self.validate_create_table_meta(&table_meta)?;
        let now = Utc::now();
        table_meta.created_on = now;
        table_meta.updated_on = now;
        table_meta.drop_on = Some(now);

        let mut req = self.build_request_with_meta(table_meta);
        req.as_dropped = true;
        req.table_meta.options.insert(
            OPT_KEY_CLONE_GROUP_ID.to_string(),
            source.clone_group_id()?.to_string(),
        );
        if let Some(source_snapshot_location) = source_snapshot_location {
            // Protect the selected source root as soon as the binding is committed. This closes
            // the interval before the target-owned anchor is written and installed.
            req.table_meta.options.insert(
                OPT_KEY_SNAPSHOT_LOCATION.to_string(),
                source_snapshot_location,
            );
        }
        req.clone = Some(CreateTableCloneMeta {
            source_table_id: source_info.ident.table_id,
            source_table_seq: MatchSeq::Exact(source_info.ident.seq),
            snapshot_timestamp,
        });
        Ok((req, source_snapshot))
    }

    /// Write the target-owned root snapshot and point the staged metadata at it. A clone root is
    /// a new snapshot that shares immutable segment and block pointers but deliberately has no
    /// predecessor in the source snapshot chain.
    async fn write_clone_anchor(
        target: &FuseTable,
        staged_table_meta: &mut TableMeta,
        snapshot: &Arc<TableSnapshot>,
    ) -> Result<()> {
        let cluster_key_info = staged_table_meta.cluster_key_meta().map(|cluster_key| {
            ClusterKeyInfo::new(
                cluster_key,
                cluster_type_from_options(&staged_table_meta.options),
            )
        });
        // Share external statistics only if fresh for the selected source snapshot. The new root
        // has no predecessor and would otherwise accept stale statistics with the same row count.
        let statistics_location = target
            .read_table_snapshot_statistics(Some(snapshot))
            .await?
            .filter(|statistics| statistics.is_fresh_for(snapshot))
            .and_then(|_| snapshot.table_statistics_location.clone());
        let anchor = TableSnapshot::try_new(
            None,
            None,
            staged_table_meta.schema.as_ref().clone(),
            snapshot.summary.clone(),
            snapshot.segments.clone(),
            cluster_key_info,
            statistics_location,
            TableMetaTimestamps::new(None, Duration::zero()),
        )?
        .with_format_version(snapshot.format_version);
        let anchor_location = target
            .meta_location_generator()
            .gen_snapshot_location(&anchor.snapshot_id, anchor.format_version)?;
        target
            .get_operator_ref()
            .write(&anchor_location, anchor.to_bytes()?)
            .await?;
        staged_table_meta
            .options
            .insert(OPT_KEY_SNAPSHOT_LOCATION.to_string(), anchor_location);
        Ok(())
    }

    #[async_backtrace::framed]
    async fn create_table(&self) -> Result<PipelineBuildResult> {
        let catalog = self.ctx.get_catalog(self.plan.catalog.as_str()).await?;
        let mut req = if let Some(storage_prefix) = self.plan.options.get(OPT_KEY_STORAGE_PREFIX) {
            self.build_attach_request(storage_prefix).await
        } else {
            self.build_request()
        }?;
        let dictionary_indexes = self.take_dictionary_indexes(&mut req.table_meta).await?;

        if !catalog.support_partition()
            && (req.table_properties.is_some() || req.table_partition.is_some())
        {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "Current Catalog Type is {:?}, only Iceberg Catalog supports CREATE TABLE with PARTITION BY or PROPERTIES",
                catalog.info().catalog_type()
            )));
        }

        let staged = !dictionary_indexes.is_empty();
        if staged {
            req.as_dropped = true;
            req.table_meta.drop_on = Some(Utc::now());
        }
        let reply = catalog.create_table(req.clone()).await?;
        // IF NOT EXISTS on an existing table creates nothing: keep its owner and skip setup.
        if !reply.new_table && self.plan.create_option != CreateOption::CreateOrReplace {
            // Keep the previous idempotent registration/TTL refresh for temporary tables.
            if let Some(prefix) = req.table_meta.options.get(OPT_KEY_TEMP_PREFIX) {
                self.register_temp_table(prefix).await?;
            }
            return Ok(PipelineBuildResult::create());
        }
        if let Err(e) = self
            .finish_create_table(catalog.as_ref(), &req, &reply, dictionary_indexes)
            .await
        {
            if staged && let Some(prefix) = req.table_meta.options.get(OPT_KEY_TEMP_PREFIX) {
                cleanup_staged_temp_table(
                    self.ctx.get_current_session().temp_tbl_mgr(),
                    reply.table_id,
                    prefix,
                )
                .await?;
            }
            // Persistent staged tables remain dropped and are reclaimed by vacuum.
            return Err(e);
        }

        Ok(PipelineBuildResult::create())
    }

    /// Initializes the created table and publishes it after its dictionary indexes are ready.
    async fn finish_create_table(
        &self,
        catalog: &dyn Catalog,
        req: &CreateTableReq,
        reply: &CreateTableReply,
        dictionary_indexes: Vec<(String, TableIndex, InvertedIndexUserDictionary)>,
    ) -> Result<()> {
        let temp_prefix = req.table_meta.options.get(OPT_KEY_TEMP_PREFIX);
        if let Some(prefix) = temp_prefix {
            self.register_temp_table(prefix).await?;
        }
        if temp_prefix.is_none() && !catalog.is_external() {
            grant_table_ownership(&self.ctx, &self.plan.catalog, reply.db_id, reply.table_id)
                .await?;
        }
        if req.as_dropped {
            let table_id_seq = reply.table_id_seq.ok_or_else(|| {
                ErrorCode::Internal("Staged table creation did not return table_id_seq")
            })?;
            let table_info = TableInfo::new(
                &self.plan.database,
                &self.plan.table,
                TableIdent::new(reply.table_id, table_id_seq),
                req.table_meta.clone(),
            );
            self.register_dictionary_indexes(catalog, &table_info, dictionary_indexes)
                .await?;
            // Publish only after every index is ready, until then the old table stays visible.
            catalog
                .commit_table_meta(CommitTableMetaReq {
                    name_ident: req.name_ident.clone(),
                    db_id: reply.db_id,
                    table_id: reply.table_id,
                    prev_table_id: reply.prev_table_id,
                    catalog_name: req.catalog_name.clone(),
                    orphan_table_name: reply.orphan_table_name.clone(),
                })
                .await?;
        }
        Ok(())
    }

    /// Takes the inline indexes that declare a `user_dictionary` out of `table_meta`, together
    /// with their dictionary read from the stage. They are registered after `create_table`,
    /// once the table storage prefix that the dictionary location depends on exists.
    async fn take_dictionary_indexes(
        &self,
        table_meta: &mut TableMeta,
    ) -> Result<Vec<(String, TableIndex, InvertedIndexUserDictionary)>> {
        let mut indexes = Vec::new();
        for (name, user_dictionary) in self.plan.index_user_dictionaries.iter().flatten() {
            let Some(index) = table_meta.indexes.remove(name) else {
                continue;
            };
            let content = user_dictionary
                .read(MAX_INVERTED_INDEX_USER_DICTIONARY_SIZE)
                .await?;
            let user_dictionary = InvertedIndexUserDictionary::try_new(content)?;
            indexes.push((name.clone(), index, user_dictionary));
        }
        Ok(indexes)
    }

    /// Uploads each dictionary and registers its index with the resulting location.
    async fn register_dictionary_indexes(
        &self,
        catalog: &dyn Catalog,
        table_info: &TableInfo,
        indexes: Vec<(String, TableIndex, InvertedIndexUserDictionary)>,
    ) -> Result<()> {
        if indexes.is_empty() {
            return Ok(());
        }
        let table = catalog.get_table_by_info(table_info)?;
        let fuse_table = FuseTable::try_from_table(table.as_ref())?;

        let tenant = self.ctx.get_tenant();
        for (name, mut index, dictionary) in indexes {
            let location = dictionary.upload(fuse_table).await?;
            index.options.insert(
                INVERTED_INDEX_OPT_USER_DICTIONARY_LOCATION.to_string(),
                location,
            );
            let req = CreateTableIndexReq {
                create_option: CreateOption::Create,
                index_type: index.index_type,
                tenant: tenant.clone(),
                table_id: table_info.ident.table_id,
                name,
                column_ids: index.column_ids,
                sync_creation: index.sync_creation,
                options: index.options,
            };
            catalog.create_table_index(req).await?;
        }
        Ok(())
    }

    /// Build CreateTableReq from CreateTablePlanV2.
    ///
    /// - Rebuild `DataSchema` with default exprs.
    /// - Update cluster key of table meta.
    pub(crate) fn build_request(&self) -> Result<CreateTableReq> {
        let fields = self.plan.schema.fields().clone();
        let field_comments = if self.plan.field_comments.is_empty() {
            vec!["".to_string(); fields.len()]
        } else {
            self.plan.field_comments.clone()
        };
        let schema = TableSchemaRefExt::create(fields);
        let field_stats_truncate_len = self
            .plan
            .field_stats_truncate_len
            .iter()
            .enumerate()
            .filter_map(|(i, opt_len)| opt_len.map(|len| (schema.fields()[i].column_id(), len)))
            .collect();
        let mut options = self.plan.options.clone();

        if matches!(self.plan.engine, Engine::Fuse | Engine::DynamicTable) {
            let settings = self.ctx.get_settings();
            // change default to 1 when all query server is ready to processing it.
            if settings.get_copy_dedup_full_path_by_default()? {
                options.insert(
                    OPT_KEY_ENABLE_COPY_DEDUP_FULL_PATH.to_string(),
                    "true".to_string(),
                );
            };

            if !options.contains_key(FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE) {
                options.insert(
                    FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE.to_string(),
                    "1".to_string(),
                );
            }
        }
        let comment = options.remove(OPT_KEY_COMMENT);
        let indexes = self.plan.table_indexes.clone().unwrap_or_default();
        let constraints = self.plan.table_constraints.clone().unwrap_or_default();

        let mut table_meta = TableMeta {
            schema,
            engine: self.plan.engine.to_string(),
            storage_params: self.plan.storage_params.clone(),
            partition_key_seq: u32::from(options.contains_key(OPT_KEY_PARTITION_BY)),
            partition_key_id: options.contains_key(OPT_KEY_PARTITION_BY).then_some(1),
            options,
            engine_options: self.plan.engine_options.clone(),
            field_comments,
            field_stats_truncate_len,
            drop_on: None,
            statistics: Default::default(),
            comment: comment.unwrap_or_default(),
            indexes,
            constraints,
            ..Default::default()
        };

        if let Some(cluster_key) = &self.plan.cluster_key {
            table_meta.cluster_key_seq += 1;
            table_meta.cluster_key_v2 = Some((table_meta.cluster_key_seq, cluster_key.clone()));
        }

        table_meta.ttl = self.plan.ttl.clone();

        self.validate_create_table_meta(&table_meta)?;
        Ok(self.build_request_with_meta(table_meta))
    }

    /// Validate the final metadata sent to Meta. CLONE calls this after projecting source
    /// metadata onto the selected snapshot, avoiding an intermediate TableMeta.
    fn validate_create_table_meta(&self, table_meta: &TableMeta) -> Result<()> {
        let mut default_expr_binder = DefaultExprBinder::try_new(self.ctx.clone())?;
        for field in table_meta.schema.fields() {
            if field.default_expr().is_some() {
                let _ = default_expr_binder.get_scalar(field)?;
            }
            is_valid_column(field.name())?;
        }

        // Validate storage_format; rejects the removed `native` format.
        if let Some(storage_format) = table_meta.options.get(OPT_KEY_STORAGE_FORMAT) {
            FuseStorageFormat::from_str(storage_format)?;
        }
        if let Some(segment_format) = table_meta.options.get(OPT_KEY_SEGMENT_FORMAT) {
            FuseSegmentFormat::from_str(segment_format)?;
        }

        is_valid_s3_storage_class(
            &table_meta.options,
            table_meta.storage_params.as_ref(),
            table_meta.options.contains_key(OPT_KEY_TEMP_PREFIX),
        )?;
        is_valid_block_per_segment(&table_meta.options)?;
        is_valid_row_per_block(&table_meta.options)?;
        is_valid_recluster_depth(&table_meta.options)?;
        is_valid_vector_block_size(&table_meta.options)?;
        // check bloom_index_columns.
        is_valid_bloom_index_columns(&table_meta.options, table_meta.schema.clone())?;
        is_valid_bloom_index_type(&table_meta.options)?;
        is_valid_approx_distinct_columns(&table_meta.options, table_meta.schema.clone())?;
        is_valid_change_tracking(&table_meta.options)?;
        // check random seed
        is_valid_random_seed(&table_meta.options)?;
        // check table level data_retention_period_in_hours
        is_valid_data_retention_period(&table_meta.options)?;
        // check enable_parquet_encoding
        is_valid_fuse_parquet_dictionary_opt(&table_meta.options)?;
        is_valid_fuse_partial_update_opt(&table_meta.options)?;
        // check enable_virtual_column
        is_valid_fuse_virtual_column_opt(&table_meta.options)?;
        is_valid_virtual_column_layout_options(&table_meta.options)?;
        is_valid_data_page_rows(&table_meta.options)?;
        is_valid_data_page_bytes(&table_meta.options)?;
        is_valid_string_dictionary_page_size(&table_meta.options)?;
        is_valid_analyze_histogram_algorithm(&table_meta.options)?;
        is_valid_analyze_histogram_kll_relative_error(&table_meta.options)?;
        is_valid_analyze_frequency_columns(&table_meta.options, table_meta.schema.clone())?;
        is_valid_analyze_top_n_size(&table_meta.options)?;
        is_valid_analyze_count_min_sketch_error_rate(&table_meta.options)?;

        // Same as settings of FUSE_OPT_KEY_ENABLE_AUTO_VACUUM, expect value type is unsigned integer
        is_valid_option_of_type::<u32>(&table_meta.options, FUSE_OPT_KEY_ENABLE_AUTO_VACUUM)?;
        // check enable auto analyze.
        is_valid_option_of_type::<u32>(&table_meta.options, FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE)?;
        is_valid_option_of_type::<u32>(&table_meta.options, FUSE_OPT_KEY_ENABLE_SEGMENT_ZONE_MAP)?;
        is_valid_option_of_type::<u32>(&table_meta.options, FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER)?;
        is_valid_option_of_type::<u64>(
            &table_meta.options,
            FUSE_OPT_KEY_AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD,
        )?;

        for key in table_meta.options.keys() {
            let key = key.to_lowercase();
            // PARTITION BY is normalized internal metadata; a clone inherits clone_group_id from
            // its source before this validation runs.
            if key != OPT_KEY_PARTITION_BY
                && key != OPT_KEY_CLONE_GROUP_ID
                && !is_valid_create_opt(&key, &self.plan.engine)
            {
                let msg = format!(
                    "table option {key} is invalid for create table statement with engine {}",
                    self.plan.engine
                );
                error!("{msg}");
                return Err(ErrorCode::TableOptionInvalid(msg));
            }
        }
        Ok(())
    }

    fn build_request_with_meta(&self, table_meta: TableMeta) -> CreateTableReq {
        CreateTableReq {
            create_option: self.plan.create_option,
            catalog_name: if self.plan.create_option.is_overriding() {
                Some(self.plan.catalog.to_string())
            } else {
                None
            },
            name_ident: TableNameIdent {
                tenant: self.plan.tenant.clone(),
                db_name: self.plan.database.to_string(),
                table_name: self.plan.table.to_string(),
            },
            table_meta,
            source_table_option: None,
            as_dropped: false,
            clone: None,
            materialized_view: None,
            table_properties: self.plan.table_properties.clone(),
            table_partition: self.plan.table_partition.as_ref().map(|table_partition| {
                TablePartition::Identity {
                    columns: table_partition.clone(),
                }
            }),
        }
    }

    async fn build_attach_request(&self, storage_prefix: &str) -> Result<CreateTableReq> {
        LicenseManagerSwitch::instance()
            .check_enterprise_enabled(self.ctx.get_license_key(), Feature::AttacheTable)?;

        let handler = get_attach_table_handler();
        handler
            .build_attach_table_request(storage_prefix, &self.plan)
            .await
    }

    async fn register_temp_table(&self, prefix: &str) -> Result<()> {
        let session = self.ctx.get_current_session();
        if let Some(id) = session.get_client_session_id() {
            let client_session_manager = ClientSessionManager::instance();
            client_session_manager.add_temp_tbl_mgr(prefix.to_string(), session.temp_tbl_mgr());
            client_session_manager
                .refresh_session_handle(
                    self.ctx.get_tenant(),
                    self.ctx.get_current_user()?.name,
                    &id,
                )
                .await?;
        }
        Ok(())
    }
}

pub fn is_valid_column(name: &str) -> Result<()> {
    if is_internal_column(name) {
        return Err(ErrorCode::TableWithInternalColumnName(format!(
            "Cannot create table has column with the same name as internal column: {}",
            name
        )));
    }
    Ok(())
}
