//  Copyright 2021 Datafuse Labs.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use std::any::Any;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_base::base::WatchNotify;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::cluster_info::Cluster;
use databend_common_catalog::database::Database;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::merge_into_join::MergeIntoJoin;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::query_kind::QueryKind;
use databend_common_catalog::runtime_filter_info::RuntimeBloomFilter;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::runtime_filter_info::RuntimeFilterReady;
use databend_common_catalog::runtime_filter_info::RuntimeFilterReport;
use databend_common_catalog::session_type::SessionType;
use databend_common_catalog::statistics::data_cache_statistics::DataCacheMetrics;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_args::TableArgs;
use databend_common_catalog::table_context::ContextError;
use databend_common_catalog::table_context::FilteredCopyFiles;
use databend_common_catalog::table_context::ProcessInfo;
use databend_common_catalog::table_context::StageAttachment;
use databend_common_catalog::table_context::commit::CommitTracker;
use databend_common_catalog::table_context::commit::Publication;
use databend_common_catalog::table_context::commit::publish_table_meta;
use databend_common_catalog::table_context::prelude::*;
use databend_common_catalog::table_function::TableFunction;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_io::prelude::InputFormatSettings;
use databend_common_io::prelude::OutputFormatSettings;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::principal::UDTFServer;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_meta_app::schema::CommitTableMetaReply;
use databend_common_meta_app::schema::CommitTableMetaReq;
use databend_common_meta_app::schema::CreateDatabaseReply;
use databend_common_meta_app::schema::CreateDatabaseReq;
use databend_common_meta_app::schema::CreateDictionaryReply;
use databend_common_meta_app::schema::CreateDictionaryReq;
use databend_common_meta_app::schema::CreateLockRevReply;
use databend_common_meta_app::schema::CreateLockRevReq;
use databend_common_meta_app::schema::CreateSequenceReply;
use databend_common_meta_app::schema::CreateSequenceReq;
use databend_common_meta_app::schema::CreateTableIndexReq;
use databend_common_meta_app::schema::CreateTableReply;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::DeleteLockRevReq;
use databend_common_meta_app::schema::DictionaryMeta;
use databend_common_meta_app::schema::DropDatabaseReply;
use databend_common_meta_app::schema::DropDatabaseReq;
use databend_common_meta_app::schema::DropSequenceReply;
use databend_common_meta_app::schema::DropSequenceReq;
use databend_common_meta_app::schema::DropTableByIdReq;
use databend_common_meta_app::schema::DropTableIndexReq;
use databend_common_meta_app::schema::DropTableReply;
use databend_common_meta_app::schema::ExtendLockRevReq;
use databend_common_meta_app::schema::GetAutoIncrementNextValueReply;
use databend_common_meta_app::schema::GetAutoIncrementNextValueReq;
use databend_common_meta_app::schema::GetDictionaryReply;
use databend_common_meta_app::schema::GetSequenceNextValueReply;
use databend_common_meta_app::schema::GetSequenceNextValueReq;
use databend_common_meta_app::schema::GetSequenceReply;
use databend_common_meta_app::schema::GetSequenceReq;
use databend_common_meta_app::schema::GetTableCopiedFileReply;
use databend_common_meta_app::schema::GetTableCopiedFileReq;
use databend_common_meta_app::schema::ListDictionaryReq;
use databend_common_meta_app::schema::ListLockRevReq;
use databend_common_meta_app::schema::ListLocksReq;
use databend_common_meta_app::schema::ListSequencesReply;
use databend_common_meta_app::schema::ListSequencesReq;
use databend_common_meta_app::schema::LockInfo;
use databend_common_meta_app::schema::LockMeta;
use databend_common_meta_app::schema::MVDefinition;
use databend_common_meta_app::schema::RenameDatabaseReply;
use databend_common_meta_app::schema::RenameDatabaseReq;
use databend_common_meta_app::schema::RenameDictionaryReq;
use databend_common_meta_app::schema::RenameTableReply;
use databend_common_meta_app::schema::RenameTableReq;
use databend_common_meta_app::schema::SetTableColumnMaskPolicyReply;
use databend_common_meta_app::schema::SetTableColumnMaskPolicyReq;
use databend_common_meta_app::schema::SetTableRowAccessPolicyReply;
use databend_common_meta_app::schema::SetTableRowAccessPolicyReq;
use databend_common_meta_app::schema::SwapTableReply;
use databend_common_meta_app::schema::SwapTableReq;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::TruncateTableReply;
use databend_common_meta_app::schema::TruncateTableReq;
use databend_common_meta_app::schema::UndropDatabaseReply;
use databend_common_meta_app::schema::UndropDatabaseReq;
use databend_common_meta_app::schema::UndropTableReq;
use databend_common_meta_app::schema::UpdateMultiTableMetaReq;
use databend_common_meta_app::schema::UpdateMultiTableMetaResult;
use databend_common_meta_app::schema::UpdateTempTableReq;
use databend_common_meta_app::schema::UpsertTableOptionReply;
use databend_common_meta_app::schema::UpsertTableOptionReq;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::schema::dictionary_name_ident::DictionaryNameIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::LockGuard;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::PlanProfile;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_settings::Settings;
use databend_common_storage::DataOperator;
use databend_common_storage::FileStatus;
use databend_common_storage::StageFileInfo;
use databend_common_storages_fuse::FUSE_TBL_SNAPSHOT_PREFIX;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::load_last_snapshot_hint;
use databend_common_users::GrantObjectVisibilityChecker;
use databend_common_users::Object;
use databend_meta_client::types::MetaId;
use databend_meta_client::types::SeqV;
use databend_query::interpreters::Interpreter;
use databend_query::interpreters::QueryFinishHooks;
use databend_query::pipelines::PipelineBuildResult;
use databend_query::sessions::BuildInfoRef;
use databend_query::sessions::QueryContext;
use databend_query::test_kits::*;
use databend_storages_common_session::SessionState;
use databend_storages_common_session::TxnManagerRef;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::Versioned;
use futures::TryStreamExt;
use tokio::sync::Notify;
use tokio::time::timeout;
use walkdir::WalkDir;

#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_occ_retry() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;

    let db = fixture.default_db_name();
    let tbl = fixture.default_table_name();
    fixture.create_default_table().await?;

    let table = fixture.latest_default_table().await?;

    // insert one row `id = 1` into the table, without committing
    {
        let num_blocks = 1;
        let rows_per_block = 1;
        let value_start_from = 1;
        let stream =
            TestFixture::gen_sample_blocks_stream_ex(num_blocks, rows_per_block, value_start_from);

        let blocks = stream.try_collect().await?;
        fixture
            .append_commit_blocks(table.clone(), blocks, false, false)
            .await?;
    }

    // insert another row `id = 5` into the table, and do commit the insertion
    {
        let num_blocks = 1;
        let rows_per_block = 1;
        let value_start_from = 5;
        let stream =
            TestFixture::gen_sample_blocks_stream_ex(num_blocks, rows_per_block, value_start_from);

        let blocks = stream.try_collect().await?;
        fixture
            .append_commit_blocks(table.clone(), blocks, false, true)
            .await?;
    }

    // let's check it out
    let qry = format!("select * from {}.{} order by id ", db, tbl);
    let strm = fixture.execute_query(qry.as_str()).await?;
    let blocks = strm.try_collect::<Vec<DataBlock>>().await?;

    let expected = vec![
        "+----------+----------+",
        "| Column 0 | Column 1 |",
        "+----------+----------+",
        "| 5        | (10, 15) |",
        "+----------+----------+",
    ];
    databend_common_expression::block_debug::assert_blocks_sorted_eq(expected, blocks.as_slice());

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_last_snapshot_hint() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    fixture.create_default_table().await?;

    let table = fixture.latest_default_table().await?;

    let num_blocks = 1;
    let rows_per_block = 1;
    let value_start_from = 1;
    let stream =
        TestFixture::gen_sample_blocks_stream_ex(num_blocks, rows_per_block, value_start_from);

    let blocks = stream.try_collect().await?;
    fixture
        .append_commit_blocks(table.clone(), blocks, false, true)
        .await?;

    // check last snapshot hit file
    let table = fixture.latest_default_table().await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let last_snapshot_location = fuse_table.snapshot_loc().unwrap();
    let operator = fuse_table.get_operator();
    let storage_meta_data = operator.info();
    let storage_prefix = storage_meta_data.root();

    let expected_snapshot_full_path = format!("{}{}", storage_prefix, last_snapshot_location);

    let hint = load_last_snapshot_hint(fuse_table.meta_location_generator().prefix(), &operator)
        .await?
        .unwrap();

    assert_eq!(hint.snapshot_full_path, expected_snapshot_full_path);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_commit_to_meta_server() -> anyhow::Result<()> {
    struct Case {
        update_meta_error: Option<ErrorCode>,
        expected_error: Option<ErrorCode>,
        expected_snapshot_left: usize,
        case_name: &'static str,
    }

    impl Case {
        async fn run(&self) -> Result<()> {
            let fixture = TestFixture::setup().await?;
            fixture.create_default_database().await?;
            fixture.create_default_table().await?;

            let ctx = fixture.new_query_ctx().await?;
            let catalog = ctx.get_catalog("default").await?;

            let table = fixture.latest_default_table().await?;
            let fuse_table = FuseTable::try_from_table(table.as_ref())?;

            let new_segments = vec![("do not care".to_string(), SegmentInfo::VERSION)];
            let new_snapshot = TableSnapshot::try_new(
                None,
                None,
                table.schema().as_ref().clone(),
                Statistics::default(),
                new_segments,
                None,
                None,
                TestFixture::default_table_meta_timestamps(),
            )
            .unwrap();

            let faked_catalog = FakedCatalog {
                cat: catalog,
                error_injection: self.update_meta_error.clone(),
                paused_commit: None,
            };
            let ctx = Arc::new(CtxDelegation::new(ctx, faked_catalog));
            let r = fuse_table
                .commit_to_meta_server(
                    ctx.as_ref(),
                    fuse_table.get_table_info(),
                    fuse_table.meta_location_generator(),
                    new_snapshot,
                    None,
                    &None,
                    fuse_table.get_operator_ref(),
                )
                .await;

            if self.update_meta_error.is_some() {
                assert_eq!(
                    r.unwrap_err().code(),
                    self.expected_error.as_ref().unwrap().code(),
                    "case name {}",
                    self.case_name
                );
            } else {
                assert!(r.is_ok(), "case name {}", self.case_name);
            }

            let operator = fuse_table.get_operator();
            let table_data_prefix = fuse_table.meta_location_generator().prefix();
            let storage_meta_data = operator.info();
            let storage_prefix = storage_meta_data.root();

            let mut ss_count = 0;
            // check snapshot dir
            for entry in WalkDir::new(format!(
                "{}/{}/{}",
                storage_prefix, table_data_prefix, FUSE_TBL_SNAPSHOT_PREFIX
            )) {
                let entry = entry.unwrap();
                if entry.file_type().is_file() {
                    ss_count += 1;
                }
            }
            assert_eq!(
                ss_count, self.expected_snapshot_left,
                "case name {}",
                self.case_name
            );

            Ok(())
        }
    }

    {
        let injected_error = None;
        // no error, expect one snapshot left there
        let expected_snapshot_left = 1;
        let case = Case {
            update_meta_error: injected_error.clone(),
            expected_error: injected_error,
            expected_snapshot_left,
            case_name: "normal, not meta store error",
        };
        case.run().await?;
    }

    {
        let injected_error = Some(ErrorCode::MetaStorageError("does not matter".to_owned()));
        // error may have side effects, expect one snapshot
        // left there (snapshot not removed if committing failed)
        // in case the meta store state changed (by this operation)
        let expected_snapshot_left = 1;
        let case = Case {
            update_meta_error: injected_error.clone(),
            expected_error: injected_error,
            expected_snapshot_left,
            case_name: "meta store error which may have side effects",
        };
        case.run().await?;
    }

    Ok(())
}

// Hold the metadata reply across KILL and optionally discard it to simulate
// a connection failure after Meta has made the update visible.
#[derive(Debug, Default)]
struct PausedCommit {
    reply_ready: Notify,
    release_reply: Notify,
    lose_reply: bool,
}

async fn setup_with_temp_tables() -> Result<TestFixture> {
    TestFixture::setup_with_custom_and_session_type(
        OSSSetup {
            config: ConfigBuilder::create().config(),
        },
        SessionType::MySQL,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_kill_waits_for_in_flight_metadata_commit() -> anyhow::Result<()> {
    let fixture = setup_with_temp_tables().await?;
    fixture.create_default_database().await?;
    fixture.create_default_table().await?;

    let db = fixture.default_db_name();
    execute_command(
        fixture.new_query_ctx().await?,
        &format!("CREATE TEMP TABLE {db}.commit_temp (a UInt64) ENGINE=FUSE"),
    )
    .await?;

    for (reject, lose_reply, top_level, expected_error) in [
        (true, false, true, Some(ErrorCode::QUERY_KILLED)),
        (false, false, true, None),
        (false, true, true, Some(ErrorCode::COMMIT_OUTCOME_UNKNOWN)),
        (false, false, false, Some(ErrorCode::QUERY_KILLED)),
    ] {
        let ctx = fixture.new_query_ctx().await?;
        let table = fixture.latest_default_table().await?;
        let table_info = table.get_table_info();
        let mut new_table_meta = table_info.meta.clone();
        let marker = format!("commit_outcome_{reject}_{lose_reply}_{top_level}");
        new_table_meta
            .options
            .insert(marker.clone(), "1".to_string());
        let temp_table = ctx.get_table("default", &db, "commit_temp").await?;
        let temp_info = temp_table.get_table_info();
        let mut new_temp_meta = temp_info.meta.clone();
        new_temp_meta.options.insert(marker.clone(), "1".into());
        let req = UpdateMultiTableMetaReq {
            update_table_metas: vec![(
                databend_common_meta_app::schema::UpdateTableMetaReq {
                    table_id: table_info.ident.table_id,
                    seq: databend_meta_client::types::MatchSeq::Exact(
                        table_info.ident.seq + u64::from(reject),
                    ),
                    new_table_meta,
                    base_snapshot_location: None,
                    lvt_check: None,
                },
                table_info.clone(),
            )],
            update_temp_tables: vec![UpdateTempTableReq {
                table_id: temp_info.ident.table_id,
                desc: temp_info.desc.clone(),
                new_table_meta: new_temp_meta,
                copied_files: Default::default(),
            }],
            ..Default::default()
        };
        let paused_commit = Arc::new(PausedCommit {
            lose_reply,
            ..Default::default()
        });
        let catalog = Arc::new(FakedCatalog {
            cat: ctx.get_default_catalog()?,
            error_injection: None,
            paused_commit: Some(paused_commit.clone()),
        });
        let interpreter = PublishMetaInterpreter {
            ctx: ctx.clone(),
            catalog,
            req,
        };
        let mut execute = Box::pin(async {
            let hooks = if top_level {
                QueryFinishHooks::top_level()
            } else {
                QueryFinishHooks::nested()
            };
            interpreter.execute_with_hooks(ctx.clone(), hooks).await
        });
        tokio::select! {
            _ = &mut execute => panic!("metadata update did not pause"),
            result = timeout(Duration::from_secs(10), paused_commit.reply_ready.notified()) => result?,
        }
        ctx.get_current_session()
            .force_kill_query(ErrorCode::QueryKilled("test KILL QUERY"));
        // A task that drops the future or returns the cancellation immediately
        // fails here without releasing the metadata reply.
        assert!(
            timeout(Duration::from_millis(100), &mut execute)
                .await
                .is_err()
        );
        paused_commit.release_reply.notify_one();
        let result = timeout(Duration::from_secs(10), execute).await?;
        match (result, expected_error) {
            (Ok(_), None) => {}
            (Err(error), Some(code)) => {
                assert_eq!(error.code(), code);
                if lose_reply {
                    assert!(error.message().contains("test lost metadata reply"));
                }
                if !top_level {
                    assert!(error.message().contains("Do not retry blindly"));
                }
            }
            _ => panic!("unexpected statement outcome for {marker}"),
        }
        let read_ctx = fixture.new_query_ctx().await?;
        for table in [
            fixture.latest_default_table().await?,
            read_ctx.get_table("default", &db, "commit_temp").await?,
        ] {
            assert_eq!(
                table
                    .get_table_info()
                    .meta
                    .options
                    .get(&marker)
                    .map(String::as_str),
                (!reject).then_some("1"),
                "{}: {marker}",
                table.name(),
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_mixed_insert_all_publishes_both_tables() -> anyhow::Result<()> {
    let fixture = setup_with_temp_tables().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!("CREATE TABLE {db}.mixed_persistent (a UInt64)"))
        .await?;
    fixture
        .execute_command(&format!("CREATE TEMP TABLE {db}.mixed_temp (a UInt64)"))
        .await?;

    let insert = format!(
        "INSERT ALL INTO {db}.mixed_temp INTO {db}.mixed_persistent SELECT number FROM numbers(3)"
    );
    for (transaction_end, expected_rows) in [("ROLLBACK", 0), ("COMMIT", 3)] {
        fixture.execute_command("BEGIN").await?;
        fixture.execute_command(&insert).await?;
        fixture.execute_command(transaction_end).await?;
        for name in ["mixed_temp", "mixed_persistent"] {
            let ctx = fixture.new_query_ctx().await?;
            let table = ctx.get_table("default", &db, name).await?;
            let fuse = FuseTable::try_from_table(table.as_ref())?;
            let rows = fuse
                .read_table_snapshot()
                .await?
                .map_or(0, |s| s.summary.row_count);
            assert_eq!(rows, expected_rows, "{transaction_end}: {name}");
        }
    }
    Ok(())
}

struct PublishMetaInterpreter {
    ctx: Arc<QueryContext>,
    catalog: Arc<FakedCatalog>,
    req: UpdateMultiTableMetaReq,
}

#[async_trait::async_trait]
impl Interpreter for PublishMetaInterpreter {
    fn name(&self) -> &str {
        "PublishMetaInterpreter"
    }

    fn is_ddl(&self) -> bool {
        false
    }

    fn has_final_commit_pipeline(&self) -> bool {
        true
    }

    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            let mut pipeline = PipelineBuildResult::create();
            pipeline
                .main_pipeline
                .add_pipe(Pipe::create(0, 0, vec![PipeItem::create(
                    ProcessorPtr::create(Box::new(PublishMetaProcessor {
                        ctx: self.ctx.clone(),
                        catalog: self.catalog.clone(),
                        req: Some(self.req.clone()),
                    })),
                    vec![],
                    vec![],
                )]));
            Ok(pipeline)
        })
    }
}

struct PublishMetaProcessor {
    ctx: Arc<QueryContext>,
    catalog: Arc<FakedCatalog>,
    req: Option<UpdateMultiTableMetaReq>,
}

#[async_trait::async_trait]
impl Processor for PublishMetaProcessor {
    fn name(&self) -> String {
        "PublishMetaProcessor".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        Ok(if self.req.is_some() {
            Event::Async
        } else {
            Event::Finished
        })
    }

    async fn async_process(&mut self) -> Result<()> {
        let req = self.req.take().unwrap();
        let tenant = self.ctx.get_tenant();
        let result = publish_table_meta(
            self.ctx.as_ref(),
            self.catalog.as_ref(),
            &tenant,
            req,
            Publication::PipelineCommit,
        )
        .await?;
        databend_common_catalog::catalog::require_table_meta_update(result)?;
        Ok(())
    }
}

struct CtxDelegation {
    ctx: Arc<dyn TableContext>,
    catalog: Arc<FakedCatalog>,
}

impl CtxDelegation {
    fn new(ctx: Arc<QueryContext>, faked_cat: FakedCatalog) -> Self {
        Self {
            ctx,
            catalog: Arc::new(faked_cat),
        }
    }
}

#[async_trait::async_trait]
impl TableContext for CtxDelegation {
    fn broadcast_registry(&self) -> &BroadcastRegistry {
        self.ctx.broadcast_registry()
    }

    fn copy_state(&self) -> &CopyState {
        self.ctx.copy_state()
    }

    fn fragment_id(&self) -> &FragmentId {
        self.ctx.fragment_id()
    }

    fn mutation_state(&self) -> &MutationState {
        self.ctx.mutation_state()
    }

    fn read_block_thresholds(&self) -> &ReadBlockThresholdsState {
        self.ctx.read_block_thresholds()
    }

    fn result_cache_state(&self) -> &ResultCacheState {
        self.ctx.result_cache_state()
    }

    fn written_segment_locations(&self) -> &SegmentLocationsState {
        self.ctx.written_segment_locations()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl TableContextQueryState for CtxDelegation {
    fn check_aborting(&self) -> Result<(), ContextError> {
        self.ctx.check_aborting()
    }

    fn commit_tracker(&self) -> Option<Arc<CommitTracker>> {
        self.ctx.commit_tracker()
    }

    fn get_abort_notify(&self) -> Arc<WatchNotify> {
        self.ctx.get_abort_notify()
    }

    fn get_error(&self) -> Option<ErrorCode<ContextError>> {
        todo!()
    }

    fn get_nodes_memory_usage(&self) -> usize {
        self.ctx.get_nodes_memory_usage()
    }

    fn push_warning(&self, _warn: String) {
        todo!()
    }
}

impl TableContextTelemetry for CtxDelegation {
    fn get_processes_info(&self) -> Vec<ProcessInfo> {
        todo!()
    }

    fn get_queued_queries(&self) -> Vec<ProcessInfo> {
        todo!()
    }
    fn get_status_info(&self) -> String {
        "".to_string()
    }

    fn set_status_info(&self, _info: &str) {}

    fn get_data_cache_metrics(&self) -> &DataCacheMetrics {
        todo!()
    }

    fn get_query_queued_duration(&self) -> Duration {
        todo!()
    }

    fn set_query_queued_duration(&self, _queued_duration: Duration) {
        todo!()
    }
}

impl TableContextQueryInfo for CtxDelegation {
    fn get_fuse_version(&self) -> String {
        todo!()
    }

    fn get_version(&self) -> BuildInfoRef {
        todo!()
    }

    fn get_input_format_settings(&self) -> Result<InputFormatSettings> {
        todo!()
    }

    fn get_output_format_settings(&self) -> Result<OutputFormatSettings> {
        todo!()
    }

    fn get_query_kind(&self) -> QueryKind {
        todo!()
    }
}

impl TableContextProgress for CtxDelegation {
    fn incr_total_scan_value(&self, _value: ProgressValues) {
        todo!()
    }

    fn get_total_scan_value(&self) -> ProgressValues {
        todo!()
    }

    fn get_scan_progress(&self) -> Arc<Progress> {
        todo!()
    }

    fn get_scan_progress_value(&self) -> ProgressValues {
        todo!()
    }

    fn get_write_progress(&self) -> Arc<Progress> {
        self.ctx.get_write_progress()
    }

    fn get_write_progress_value(&self) -> ProgressValues {
        todo!()
    }

    fn get_result_progress(&self) -> Arc<Progress> {
        todo!()
    }

    fn get_result_progress_value(&self) -> ProgressValues {
        todo!()
    }
}

#[async_trait::async_trait]
impl TableContextCluster for CtxDelegation {
    fn get_cluster(&self) -> Arc<Cluster> {
        todo!()
    }

    fn set_cluster(&self, _: Arc<Cluster>) {
        todo!()
    }

    async fn get_warehouse_cluster(&self) -> Result<Arc<Cluster>> {
        todo!()
    }
}

impl TableContextSession for CtxDelegation {
    fn get_connection_id(&self) -> String {
        todo!()
    }

    fn txn_mgr(&self) -> TxnManagerRef {
        self.ctx.txn_mgr()
    }

    fn session_state(&self) -> Result<SessionState> {
        todo!()
    }
}

impl TableContextSettings for CtxDelegation {
    fn get_function_context(&self) -> Result<FunctionContext> {
        todo!()
    }

    fn get_settings(&self) -> Arc<Settings> {
        Settings::create(Tenant::new_literal("fake_settings"))
    }

    fn get_session_settings(&self) -> Arc<Settings> {
        todo!()
    }

    fn get_shared_settings(&self) -> Arc<Settings> {
        Settings::create(Tenant::new_literal("fake_shared_settings"))
    }
}

impl TableContextCachePolicy for CtxDelegation {
    fn cache_policy(&self) -> CachePolicy {
        self.ctx.cache_policy()
    }

    fn set_cache_policy(&self, policy: CachePolicy) {
        self.ctx.set_cache_policy(policy)
    }
}

impl TableContextLicense for CtxDelegation {
    fn get_license_key(&self) -> String {
        todo!()
    }
}

#[async_trait::async_trait]
impl TableContextAuthorization for CtxDelegation {
    fn get_current_user(&self) -> Result<UserInfo> {
        todo!()
    }

    fn get_current_role(&self) -> Option<RoleInfo> {
        todo!()
    }

    fn get_secondary_roles(&self) -> Option<Vec<String>> {
        todo!()
    }

    async fn get_all_available_roles(&self) -> Result<Vec<RoleInfo>> {
        todo!()
    }

    async fn get_all_effective_roles(&self) -> Result<Vec<RoleInfo>> {
        todo!()
    }

    async fn validate_privilege(
        &self,
        _object: &GrantObject,
        _privilege: UserPrivilegeType,
        _check_current_role_only: bool,
    ) -> Result<()> {
        todo!()
    }

    async fn get_visibility_checker(
        &self,
        _ignore_ownership: bool,
        _object: Object,
    ) -> Result<Arc<GrantObjectVisibilityChecker>> {
        todo!()
    }

    async fn get_db_table_grant_checker(&self) -> Result<GrantObjectVisibilityChecker> {
        todo!()
    }
}

#[async_trait::async_trait]
impl TableContextCte for CtxDelegation {
    fn add_m_cte_temp_table(&self, _database_name: &str, _table_name: &str) {
        todo!()
    }

    async fn drop_m_cte_temp_table(&self) -> Result<()> {
        todo!()
    }

    fn add_recursive_cte_temp_table(
        &self,
        _catalog_name: &str,
        _database_name: &str,
        _table_name: &str,
    ) {
        todo!()
    }

    async fn drop_recursive_cte_temp_table(&self) -> Result<()> {
        todo!()
    }
}

impl TableContextMergeInto for CtxDelegation {
    fn set_merge_into_join(&self, _join: MergeIntoJoin) {
        todo!()
    }

    fn get_merge_into_join(&self) -> MergeIntoJoin {
        todo!()
    }
}

impl TableContextQueryIdentity for CtxDelegation {
    fn get_id(&self) -> String {
        self.ctx.get_id()
    }

    fn attach_query_str(&self, _kind: QueryKind, _query: String) {}

    fn attach_query_hash(&self, _text_hash: String, _parameterized_hash: String) {
        todo!()
    }

    fn get_query_str(&self) -> String {
        todo!()
    }

    fn get_query_parameterized_hash(&self) -> String {
        todo!()
    }

    fn get_query_text_hash(&self) -> String {
        todo!()
    }

    fn get_last_query_id(&self, _index: i32) -> Option<String> {
        todo!()
    }

    fn get_query_id_history(&self) -> HashSet<String> {
        todo!()
    }
}

impl TableContextQueryProfile for CtxDelegation {
    fn get_queries_profile(&self) -> HashMap<String, Vec<PlanProfile>> {
        todo!()
    }

    fn add_query_profiles(&self, _: &HashMap<u32, PlanProfile>) {
        todo!()
    }

    fn get_query_profiles(&self) -> Vec<PlanProfile> {
        todo!()
    }
}

impl TableContextStage for CtxDelegation {
    fn get_stage_attachment(&self) -> Option<StageAttachment> {
        todo!()
    }
}

#[async_trait::async_trait]
impl TableContextCopy for CtxDelegation {
    async fn filter_out_copied_files(
        &self,
        _catalog_name: &str,
        _database_name: &str,
        _table_name: &str,
        _files: &[StageFileInfo],
        _path_prefix: Option<String>,
        _max_files: Option<usize>,
    ) -> Result<FilteredCopyFiles> {
        todo!()
    }

    fn add_file_status(&self, _file_path: &str, _file_status: FileStatus) -> Result<()> {
        todo!()
    }
}

impl TableContextTableFactory for CtxDelegation {
    fn build_table_from_source_plan(&self, _plan: &DataSourcePlan) -> Result<Arc<dyn Table>> {
        todo!()
    }
}

#[async_trait::async_trait]
impl TableContextTableAccess for CtxDelegation {
    async fn get_catalog(&self, _catalog_name: &str) -> Result<Arc<dyn Catalog>> {
        Ok(self.catalog.clone())
    }

    fn get_default_catalog(&self) -> Result<Arc<dyn Catalog>> {
        Ok(self.catalog.clone())
    }

    fn get_current_catalog(&self) -> String {
        "default".to_owned()
    }

    fn get_current_database(&self) -> String {
        self.ctx.get_current_database()
    }

    fn get_tenant(&self) -> Tenant {
        self.ctx.get_tenant()
    }

    fn get_application_level_data_operator(&self) -> Result<DataOperator> {
        self.ctx.get_application_level_data_operator()
    }

    async fn get_table(
        &self,
        _catalog: &str,
        _database: &str,
        _table: &str,
    ) -> Result<Arc<dyn Table>> {
        todo!()
    }

    async fn resolve_data_source(
        &self,
        _catalog: &str,
        _database: &str,
        _table: &str,
        _max_batch_size: Option<u64>,
    ) -> Result<Arc<dyn Table>> {
        todo!()
    }

    async fn acquire_table_lock(
        self: Arc<Self>,
        _catalog_name: &str,
        _db_name: &str,
        _tbl_name: &str,
        _lock_opt: &LockTableOption,
    ) -> Result<Option<Arc<LockGuard>>> {
        todo!()
    }

    async fn acquire_table_lock_by_id(
        self: Arc<Self>,
        _catalog_name: &str,
        _table_id: u64,
        _lock_opt: &LockTableOption,
    ) -> Result<Option<Arc<LockGuard>>> {
        todo!()
    }

    fn get_temp_table_prefix(&self) -> Result<String> {
        todo!()
    }

    fn is_temp_table(&self, _catalog_name: &str, _database_name: &str, _table_name: &str) -> bool {
        false
    }
}

#[async_trait::async_trait]
impl TableContextTableManagement for CtxDelegation {
    fn evict_table_from_cache(&self, _catalog: &str, _database: &str, _table: &str) -> Result<()> {
        todo!()
    }

    fn get_table_meta_timestamps(
        &self,
        table: &dyn Table,
        previous_snapshot: Option<Arc<TableSnapshot>>,
    ) -> Result<TableMetaTimestamps> {
        self.ctx.get_table_meta_timestamps(table, previous_snapshot)
    }
}

impl TableContextSpillProgress for CtxDelegation {
    fn get_join_spill_progress(&self) -> Arc<Progress> {
        self.ctx.get_join_spill_progress()
    }

    fn get_group_by_spill_progress(&self) -> Arc<Progress> {
        self.ctx.get_group_by_spill_progress()
    }

    fn get_aggregate_spill_progress(&self) -> Arc<Progress> {
        self.ctx.get_aggregate_spill_progress()
    }

    fn get_window_partition_spill_progress(&self) -> Arc<Progress> {
        self.ctx.get_window_partition_spill_progress()
    }

    fn get_join_spill_progress_value(&self) -> ProgressValues {
        todo!()
    }

    fn get_group_by_spill_progress_value(&self) -> ProgressValues {
        todo!()
    }

    fn get_aggregate_spill_progress_value(&self) -> ProgressValues {
        todo!()
    }

    fn get_window_partition_spill_progress_value(&self) -> ProgressValues {
        todo!()
    }
}

impl TableContextPerf for CtxDelegation {}

impl TableContextPartitionStats for CtxDelegation {
    fn get_partition(&self) -> Option<PartInfoPtr> {
        todo!()
    }

    fn get_partitions(&self, _num: usize) -> Vec<PartInfoPtr> {
        todo!()
    }

    fn partition_num(&self) -> usize {
        todo!()
    }

    fn set_partitions(&self, _partitions: Partitions) -> Result<()> {
        todo!()
    }

    fn get_enable_sort_spill(&self) -> bool {
        todo!()
    }

    fn set_enable_sort_spill(&self, _enable: bool) {
        todo!()
    }
}

impl TableContextRuntimeFilter for CtxDelegation {
    fn set_runtime_filter_ready(&self, _table_index: usize, _ready: Arc<RuntimeFilterReady>) {
        todo!()
    }

    fn get_runtime_filter_ready(&self, _table_index: usize) -> Vec<Arc<RuntimeFilterReady>> {
        todo!()
    }

    fn clear_runtime_filter(&self) {
        todo!()
    }

    fn get_runtime_filters(&self, _id: usize) -> Vec<RuntimeFilterEntry> {
        Vec::<RuntimeFilterEntry>::new()
    }

    fn runtime_filter_reports(&self) -> HashMap<usize, Vec<RuntimeFilterReport>> {
        HashMap::new()
    }

    fn get_bloom_runtime_filter_with_id(
        &self,
        _id: usize,
    ) -> Vec<(Expr<String>, RuntimeBloomFilter)> {
        todo!()
    }

    fn get_inlist_runtime_filter_with_id(&self, _id: usize) -> Vec<Expr<String>> {
        todo!()
    }

    fn get_min_max_runtime_filter_with_id(&self, _id: usize) -> Vec<Expr<String>> {
        todo!()
    }

    fn has_bloom_runtime_filters(&self, _id: usize) -> bool {
        todo!()
    }
}

impl TableContextResultCache for CtxDelegation {
    fn get_result_cache_key(&self, query_id: &str) -> Option<String> {
        self.ctx.get_result_cache_key(query_id)
    }

    fn set_query_id_result_cache(&self, query_id: String, result_cache_key: String) {
        self.ctx
            .set_query_id_result_cache(query_id, result_cache_key)
    }
}

impl TableContextStream for CtxDelegation {}

impl TableContextVariables for CtxDelegation {
    fn set_variable(&self, _key: String, _value: Scalar) {}

    fn unset_variable(&self, _key: &str) {}

    fn get_variable(&self, _key: &str) -> Option<Scalar> {
        None
    }

    fn get_all_variables(&self) -> HashMap<String, Scalar> {
        HashMap::new()
    }
}

#[derive(Clone, Debug)]
struct FakedCatalog {
    cat: Arc<dyn Catalog>,
    error_injection: Option<ErrorCode>,
    paused_commit: Option<Arc<PausedCommit>>,
}

#[async_trait::async_trait]
impl Catalog for FakedCatalog {
    fn name(&self) -> String {
        "FakedCatalog".to_string()
    }

    fn info(&self) -> Arc<CatalogInfo> {
        self.cat.info()
    }

    fn disable_table_info_refresh(self: Arc<Self>) -> Result<Arc<dyn Catalog>> {
        todo!()
    }

    async fn get_database(&self, _tenant: &Tenant, _db_name: &str) -> Result<Arc<dyn Database>> {
        todo!()
    }

    async fn list_databases(&self, _tenant: &Tenant) -> Result<Vec<Arc<dyn Database>>> {
        todo!()
    }

    async fn list_databases_history(&self, _tenant: &Tenant) -> Result<Vec<Arc<dyn Database>>> {
        todo!()
    }

    async fn create_database(&self, _req: CreateDatabaseReq) -> Result<CreateDatabaseReply> {
        todo!()
    }

    async fn drop_database(&self, _req: DropDatabaseReq) -> Result<DropDatabaseReply> {
        todo!()
    }

    async fn undrop_database(&self, _req: UndropDatabaseReq) -> Result<UndropDatabaseReply> {
        todo!()
    }

    async fn rename_database(&self, _req: RenameDatabaseReq) -> Result<RenameDatabaseReply> {
        todo!()
    }

    fn get_table_by_info(&self, table_info: &TableInfo) -> Result<Arc<dyn Table>> {
        self.cat.get_table_by_info(table_info)
    }

    async fn get_table_meta_by_id(&self, table_id: MetaId) -> Result<Option<SeqV<TableMeta>>> {
        self.cat.get_table_meta_by_id(table_id).await
    }

    async fn get_mv_definition(
        &self,
        tenant: &Tenant,
        mv_id: u64,
    ) -> Result<Option<SeqV<MVDefinition>>> {
        self.cat.get_mv_definition(tenant, mv_id).await
    }

    #[async_backtrace::framed]
    async fn mget_table_names_by_ids(
        &self,
        tenant: &Tenant,
        table_id: &[MetaId],
        get_dropped_table: bool,
    ) -> Result<Vec<Option<String>>> {
        self.cat
            .mget_table_names_by_ids(tenant, table_id, get_dropped_table)
            .await
    }

    async fn get_table_name_by_id(&self, table_id: MetaId) -> Result<Option<String>> {
        self.cat.get_table_name_by_id(table_id).await
    }

    async fn get_db_name_by_id(&self, db_id: MetaId) -> Result<String> {
        self.cat.get_db_name_by_id(db_id).await
    }

    async fn mget_databases(
        &self,
        tenant: &Tenant,
        db_names: &[DatabaseNameIdent],
    ) -> Result<Vec<Arc<dyn Database>>> {
        self.cat.mget_databases(tenant, db_names).await
    }

    #[async_backtrace::framed]
    async fn mget_database_names_by_ids(
        &self,
        tenant: &Tenant,
        db_ids: &[MetaId],
    ) -> Result<Vec<Option<String>>> {
        self.cat.mget_database_names_by_ids(tenant, db_ids).await
    }

    async fn get_table(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
        _table_name: &str,
    ) -> Result<Arc<dyn Table>> {
        todo!()
    }

    async fn mget_tables(
        &self,
        tenant: &Tenant,
        db_name: &str,
        table_names: &[String],
    ) -> Result<Vec<Arc<dyn Table>>> {
        self.cat.mget_tables(tenant, db_name, table_names).await
    }

    async fn get_table_history(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
        _table_name: &str,
    ) -> Result<Vec<Arc<dyn Table>>> {
        todo!()
    }

    async fn list_tables(&self, _tenant: &Tenant, _db_name: &str) -> Result<Vec<Arc<dyn Table>>> {
        todo!()
    }

    async fn list_tables_names(&self, _tenant: &Tenant, _db_name: &str) -> Result<Vec<String>> {
        todo!()
    }

    async fn list_tables_history(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
    ) -> Result<Vec<Arc<dyn Table>>> {
        todo!()
    }

    async fn create_table(&self, _req: CreateTableReq) -> Result<CreateTableReply> {
        todo!()
    }

    async fn drop_table_by_id(&self, _req: DropTableByIdReq) -> Result<DropTableReply> {
        todo!()
    }

    async fn undrop_table(&self, _req: UndropTableReq) -> Result<()> {
        todo!()
    }

    async fn commit_table_meta(&self, _req: CommitTableMetaReq) -> Result<CommitTableMetaReply> {
        todo!()
    }

    async fn rename_table(&self, _req: RenameTableReq) -> Result<RenameTableReply> {
        todo!()
    }

    async fn swap_table(&self, _req: SwapTableReq) -> Result<SwapTableReply> {
        todo!()
    }

    async fn upsert_table_option(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
        _req: UpsertTableOptionReq,
    ) -> Result<UpsertTableOptionReply> {
        todo!()
    }

    async fn set_table_column_mask_policy(
        &self,
        _req: SetTableColumnMaskPolicyReq,
    ) -> Result<SetTableColumnMaskPolicyReply> {
        todo!()
    }

    async fn set_table_row_access_policy(
        &self,
        _req: SetTableRowAccessPolicyReq,
    ) -> Result<SetTableRowAccessPolicyReply> {
        todo!()
    }

    #[async_backtrace::framed]
    async fn create_table_index(&self, _req: CreateTableIndexReq) -> Result<()> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn drop_table_index(&self, _req: DropTableIndexReq) -> Result<()> {
        unimplemented!()
    }

    async fn get_table_copied_file_info(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
        _req: GetTableCopiedFileReq,
    ) -> Result<GetTableCopiedFileReply> {
        todo!()
    }

    async fn truncate_table(
        &self,
        _table_info: &TableInfo,
        _req: TruncateTableReq,
    ) -> Result<TruncateTableReply> {
        todo!()
    }

    fn as_any(&self) -> &dyn Any {
        todo!()
    }

    async fn list_lock_revisions(&self, _req: ListLockRevReq) -> Result<Vec<(u64, LockMeta)>> {
        unimplemented!()
    }

    async fn create_lock_revision(&self, _req: CreateLockRevReq) -> Result<CreateLockRevReply> {
        unimplemented!()
    }

    async fn extend_lock_revision(&self, _req: ExtendLockRevReq) -> Result<()> {
        unimplemented!()
    }

    async fn delete_lock_revision(&self, _req: DeleteLockRevReq) -> Result<()> {
        unimplemented!()
    }

    async fn list_locks(&self, _req: ListLocksReq) -> Result<Vec<LockInfo>> {
        unimplemented!()
    }

    async fn create_sequence(&self, _req: CreateSequenceReq) -> Result<CreateSequenceReply> {
        unimplemented!()
    }
    async fn get_sequence(
        &self,
        _req: GetSequenceReq,
        _visibility_checker: &Option<Arc<GrantObjectVisibilityChecker>>,
    ) -> Result<GetSequenceReply> {
        unimplemented!()
    }
    async fn list_sequences(&self, _req: ListSequencesReq) -> Result<ListSequencesReply> {
        unimplemented!()
    }
    async fn get_sequence_next_value(
        &self,
        _req: GetSequenceNextValueReq,
        _visibility_checker: &Option<Arc<GrantObjectVisibilityChecker>>,
    ) -> Result<GetSequenceNextValueReply> {
        unimplemented!()
    }

    async fn drop_sequence(&self, _req: DropSequenceReq) -> Result<DropSequenceReply> {
        unimplemented!()
    }

    async fn retryable_update_multi_table_meta(
        &self,
        tenant: &Tenant,
        req: UpdateMultiTableMetaReq,
    ) -> Result<UpdateMultiTableMetaResult> {
        if let Some(e) = &self.error_injection {
            return Err(e.clone());
        }
        let reply = self
            .cat
            .retryable_update_multi_table_meta(tenant, req)
            .await?;
        if let Some(pause) = &self.paused_commit {
            pause.reply_ready.notify_one();
            pause.release_reply.notified().await;
            if pause.lose_reply {
                return Err(ErrorCode::MetaServiceError("test lost metadata reply"));
            }
        }
        Ok(reply)
    }

    async fn create_dictionary(&self, _req: CreateDictionaryReq) -> Result<CreateDictionaryReply> {
        todo!()
    }

    async fn drop_dictionary(
        &self,
        _dict_ident: DictionaryNameIdent,
    ) -> Result<Option<SeqV<DictionaryMeta>>> {
        todo!()
    }

    async fn get_dictionary(
        &self,
        _req: DictionaryNameIdent,
    ) -> Result<Option<GetDictionaryReply>> {
        todo!()
    }

    async fn list_dictionaries(
        &self,
        _req: ListDictionaryReq,
    ) -> Result<Vec<(String, DictionaryMeta)>> {
        todo!()
    }

    async fn rename_dictionary(&self, _req: RenameDictionaryReq) -> Result<()> {
        todo!()
    }

    async fn get_autoincrement_next_value(
        &self,
        _req: GetAutoIncrementNextValueReq,
    ) -> Result<GetAutoIncrementNextValueReply> {
        todo!()
    }

    fn transform_udtf_as_table_function(
        &self,
        _ctx: &dyn TableContext,
        _table_args: &TableArgs,
        _udtf: UDTFServer,
        _func_name: &str,
    ) -> Result<Arc<dyn TableFunction>> {
        todo!()
    }
}
