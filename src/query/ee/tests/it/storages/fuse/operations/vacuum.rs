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

use std::collections::HashSet;
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use databend_common_catalog::table_context::CheckAbort;
use databend_common_config::MetaConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_api::kv_pb_api::KVPbApi;
use databend_common_meta_api::kv_pb_api::UpsertPB;
use databend_common_meta_api::send_txn;
use databend_common_meta_api::txn_core_util::txn_replace_exact;
use databend_common_meta_app::principal::AutoIncrementKey;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::principal::TenantOwnershipObjectIdent;
use databend_common_meta_app::schema::AutoIncrementStorageIdent;
use databend_common_meta_app::schema::DBIdTableName;
use databend_common_meta_app::schema::DatabaseId;
use databend_common_meta_app::schema::LeastVisibleTime;
use databend_common_meta_app::schema::MVDefinitionIdent;
use databend_common_meta_app::schema::OPT_KEY_CLONE_GROUP_ID;
use databend_common_meta_app::schema::SourceTableMV;
use databend_common_meta_app::schema::SourceTableMVIdent;
use databend_common_meta_app::schema::TableCloneBinding;
use databend_common_meta_app::schema::TableCloneByGroupIdent;
use databend_common_meta_app::schema::TableId;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::least_visible_time_ident::LeastVisibleTimeIdent;
use databend_common_meta_app::storage::StorageParams;
use databend_common_meta_store::MetaStore;
use databend_common_meta_store::MetaStoreProvider;
use databend_common_storage::DataOperator;
use databend_common_storages_fuse::FuseTable;
use databend_enterprise_features::vacuum::VacuumTempOptions;
use databend_enterprise_query::storages::fuse::operations::vacuum_drop_tables::do_vacuum_drop_table;
use databend_enterprise_query::storages::fuse::operations::vacuum_drop_tables::vacuum_drop_tables_by_table_info;
use databend_enterprise_query::storages::fuse::operations::vacuum_temporary_files::do_vacuum_temporary_files;
use databend_enterprise_query::storages::fuse::vacuum_drop_tables;
use databend_enterprise_query::test_kits::context::EESetup;
use databend_meta_client::kvapi::KvApiExt;
use databend_meta_client::kvapi::ListOptions;
use databend_meta_client::types::TxnRequest;
use databend_query::sessions::TableContextSettings;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::*;
use databend_storages_common_io::Files;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_SEGMENT_FORMAT;
use databend_storages_common_table_meta::table::OPT_KEY_TABLE_COMPRESSION;
use opendal::EntryMode;
use opendal::ErrorKind;
use opendal::Metadata;
use opendal::OperatorBuilder;
use opendal::raw::Access;
use opendal::raw::AccessorInfo;
use opendal::raw::OpStat;
use opendal::raw::RpStat;

#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_do_vacuum_drop_tables() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;

    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;

    fixture.create_default_database().await?;
    fixture.create_default_table().await?;

    let number_of_block = 1;
    append_sample_data(number_of_block, &fixture).await?;

    let table = fixture.latest_default_table().await?;

    check_data_dir(
        &fixture,
        "test_fuse_do_vacuum_drop_table: verify generate files",
        1,
        0,
        1,
        1,
        1,
        1,
        None,
        None,
    )
    .await?;

    // do gc.
    let db = fixture.default_db_name();
    let tbl = fixture.default_table_name();
    let qry = format!("drop table {}.{}", db, tbl);
    fixture.execute_command(&qry).await?;
    let ctx = fixture.new_query_ctx().await?;
    let threads_nums = ctx.get_settings().get_max_threads()? as usize;

    {
        vacuum_drop_tables(
            ctx.clone(),
            threads_nums,
            vec![table.get_table_info().clone()],
            HashSet::new(),
        )
        .await?;

        // after vacuum drop tables, verify the files number
        check_data_dir(
            &fixture,
            "test_fuse_do_vacuum_drop_table: verify generate retention files",
            0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
        )
        .await?;
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_drop_clone_group_reclaims_only_authorized_leaf() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture.enable_experimental_clone_table()?;
    let db = fixture.default_db_name();
    let source_name = fixture.default_table_name();
    let clone_name = format!("{}_clone", source_name);

    fixture.create_default_database().await?;
    fixture.create_default_table().await?;
    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.{clone_name} CLONE {db}.{source_name}"
        ))
        .await?;

    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let source = catalog.get_table(&tenant, &db, &source_name).await?;
    let clone = catalog.get_table(&tenant, &db, &clone_name).await?;
    let source_fuse = FuseTable::try_from_table(source.as_ref())?;
    let clone_fuse = FuseTable::try_from_table(clone.as_ref())?;

    let source_prefix = FuseTable::parse_storage_prefix_from_table_info(source.get_table_info())?;
    let clone_prefix = FuseTable::parse_storage_prefix_from_table_info(clone.get_table_info())?;
    let source_marker = [source_prefix.as_str(), "/vacuum_clone_group_marker"].concat();
    let clone_marker = [clone_prefix.as_str(), "/vacuum_clone_group_marker"].concat();
    source_fuse
        .get_operator_ref()
        .write(&source_marker, "source")
        .await?;
    clone_fuse
        .get_operator_ref()
        .write(&clone_marker, "clone")
        .await?;

    // Malformed clone metadata must fail closed even if the caller authorizes the table ID.
    let mut malformed_info = source.get_table_info().clone();
    malformed_info.meta.options.insert(
        OPT_KEY_CLONE_GROUP_ID.to_string(),
        "not-a-table-id".to_string(),
    );
    let failed = vacuum_drop_tables(
        ctx.clone(),
        1,
        vec![malformed_info],
        HashSet::from([source.get_id()]),
    )
    .await?;
    assert_eq!(failed, HashSet::from([source.get_id()]));
    source_fuse.get_operator_ref().stat(&source_marker).await?;

    // An ancestor is deferred unless the coordinator proves it has no existing clone child.
    let failed = vacuum_drop_tables(
        ctx.clone(),
        1,
        vec![source.get_table_info().clone()],
        HashSet::new(),
    )
    .await?;
    assert_eq!(failed, HashSet::from([source.get_id()]));
    source_fuse.get_operator_ref().stat(&source_marker).await?;
    clone_fuse.get_operator_ref().stat(&clone_marker).await?;

    // A leaf clone can be reclaimed independently while its live source directory remains.
    let failed = vacuum_drop_tables(
        ctx.clone(),
        1,
        vec![clone.get_table_info().clone()],
        HashSet::from([clone.get_id()]),
    )
    .await?;
    assert!(failed.is_empty());
    source_fuse.get_operator_ref().stat(&source_marker).await?;
    assert_eq!(
        clone_fuse
            .get_operator_ref()
            .stat(&clone_marker)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_drop_clone_cleans_metadata() -> anyhow::Result<()> {
    let meta = new_local_meta().await;
    let mut ee_setup = EESetup::new();
    ee_setup.config_mut().meta.endpoints = meta.inner().endpoints.clone();
    let fixture = TestFixture::setup_with_custom(ee_setup).await?;
    fixture.enable_experimental_clone_table()?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;

    let db = fixture.default_db_name();
    let source_name = fixture.default_table_name();
    let clone_name = format!("{}_vacuum_leaf", source_name);
    fixture.create_default_database().await?;
    fixture.create_default_table().await?;
    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.{clone_name} CLONE {db}.{source_name}"
        ))
        .await?;

    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let source = catalog.get_table(&tenant, &db, &source_name).await?;
    let clone = catalog.get_table(&tenant, &db, &clone_name).await?;
    let source_fuse = FuseTable::try_from_table(source.as_ref())?;
    let clone_fuse = FuseTable::try_from_table(clone.as_ref())?;
    let group_id = source_fuse.clone_group_id()?;
    let db_id = DatabaseId::new(
        catalog
            .get_database(&tenant, &db)
            .await?
            .get_db_info()
            .database_id
            .db_id,
    );
    let clone_id = clone.get_id();
    let binding = TableCloneByGroupIdent::new(group_id, clone_id);
    let source_prefix = FuseTable::parse_storage_prefix_from_table_info(source.get_table_info())?;
    let clone_prefix = FuseTable::parse_storage_prefix_from_table_info(clone.get_table_info())?;
    let source_marker = [source_prefix.as_str(), "/vacuum_clone_source_marker"].concat();
    let clone_marker = [clone_prefix.as_str(), "/vacuum_clone_leaf_marker"].concat();
    source_fuse
        .get_operator_ref()
        .write(&source_marker, "source")
        .await?;
    clone_fuse
        .get_operator_ref()
        .write(&clone_marker, "clone")
        .await?;
    assert!(meta.get_pb(&binding).await?.is_some());

    fixture
        .execute_command(&format!("DROP TABLE {db}.{clone_name}"))
        .await?;

    // A member whose own binding is missing is not a verified lineage member. It must stay
    // retained and, unlike a normal deferral, surface in the user-facing warning.
    meta.upsert_pb(&UpsertPB::delete(binding)).await?;
    let vacuum_ctx = fixture.new_query_ctx().await?;
    execute_command(vacuum_ctx.clone(), "VACUUM DROP TABLE").await?;
    assert!(
        vacuum_ctx
            .pop_warnings()
            .join("\n")
            .contains(&clone_id.to_string())
    );
    clone_fuse.get_operator_ref().stat(&clone_marker).await?;
    assert!(meta.get_pb(&TableId::new(clone_id)).await?.is_some());
    meta.upsert_pb(&UpsertPB::insert(binding, TableCloneBinding {
        source_table_id: source.get_id(),
    }))
    .await?;

    // A disconnected binding can hide a live lineage member. The coordinator must fail closed
    // for the entire group rather than authorize an apparently leaf clone.
    let disconnected_binding = TableCloneByGroupIdent::new(group_id, u64::MAX - 1);
    meta.upsert_pb(&UpsertPB::insert(disconnected_binding, TableCloneBinding {
        source_table_id: u64::MAX,
    }))
    .await?;
    fixture.execute_command("VACUUM DROP TABLE").await?;
    clone_fuse.get_operator_ref().stat(&clone_marker).await?;
    assert!(meta.get_pb(&TableId::new(clone_id)).await?.is_some());
    assert!(meta.get_pb(&binding).await?.is_some());

    meta.upsert_pb(&UpsertPB::delete(disconnected_binding))
        .await?;
    fixture.execute_command("VACUUM DROP TABLE").await?;

    // Once the graph is valid, the SQL coordinator discovers that the dropped clone is a safe
    // leaf, reclaims only its directory, and removes its TableMeta and lineage binding.
    assert_eq!(
        clone_fuse
            .get_operator_ref()
            .stat(&clone_marker)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );
    source_fuse.get_operator_ref().stat(&source_marker).await?;
    assert!(meta.get_pb(&TableId::new(clone_id)).await?.is_none());
    assert!(meta.get_pb(&binding).await?.is_none());
    assert!(meta.get_pb(&TableId::new(source.get_id())).await?.is_some());

    // Recreate a clone member and seed independent member LVTs. Database GC must clean each LVT
    // with its corresponding TableMeta.
    let batch_clone_name = format!("{}_vacuum_database", source_name);
    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.{batch_clone_name} CLONE {db}.{source_name}"
        ))
        .await?;
    let batch_clone = catalog.get_table(&tenant, &db, &batch_clone_name).await?;
    let batch_clone_id = batch_clone.get_id();
    let batch_binding = TableCloneByGroupIdent::new(group_id, batch_clone_id);
    let source_lvt_ident = LeastVisibleTimeIdent::new(&tenant, source.get_id());
    let clone_lvt_ident = LeastVisibleTimeIdent::new(&tenant, batch_clone_id);
    for lvt_ident in [&source_lvt_ident, &clone_lvt_ident] {
        catalog
            .set_table_lvt(lvt_ident, &LeastVisibleTime::new(Utc::now()))
            .await?;
        assert!(meta.get_pb(lvt_ident).await?.is_some());
    }
    assert!(meta.get_pb(&batch_binding).await?.is_some());

    fixture
        .execute_command(&format!("DROP DATABASE {db}"))
        .await?;
    // Reclaim the leaf before its deferred source. The leaf's LVT is removed with it;
    // the source LVT remains independent until the next vacuum round. Deferring a source that
    // still has a clone child is normal and must not be reported as a failure.
    let vacuum_ctx = fixture.new_query_ctx().await?;
    execute_command(vacuum_ctx.clone(), "VACUUM DROP TABLE").await?;
    assert!(
        !vacuum_ctx
            .pop_warnings()
            .join("\n")
            .contains("Failed to vacuum dropped tables")
    );
    assert!(meta.get_pb(&TableId::new(source.get_id())).await?.is_some());
    assert!(meta.get_pb(&TableId::new(batch_clone_id)).await?.is_none());
    assert!(meta.get_pb(&batch_binding).await?.is_none());
    assert!(meta.get_pb(&clone_lvt_ident).await?.is_none());
    assert!(meta.get_pb(&source_lvt_ident).await?.is_some());
    // A normal deferral is not a failure, but must still retain the ancestor's directory and
    // its containing database metadata until a later round can safely reclaim the ancestor.
    source_fuse.get_operator_ref().stat(&source_marker).await?;
    assert!(meta.get_pb(&db_id).await?.is_some());

    fixture.execute_command("VACUUM DROP TABLE").await?;
    assert!(meta.get_pb(&TableId::new(source.get_id())).await?.is_none());
    assert!(meta.get_pb(&source_lvt_ident).await?.is_none());
    assert!(meta.get_pb(&db_id).await?.is_none());
    assert_eq!(
        source_fuse
            .get_operator_ref()
            .stat(&source_marker)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_do_vacuum_temporary_files() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let operator = DataOperator::instance().spill_operator();
    operator.write("test_dir/test1", vec![1, 2]).await?;
    operator.write("test_dir/test2", vec![1, 2]).await?;
    operator.write("test_dir/test3", vec![1, 2]).await?;

    let size = operator.list_with("test_dir/").recursive(true).await?.len();
    assert!((3..=4).contains(&size));

    struct NoAbort;
    struct AbortRightNow;
    impl CheckAbort for NoAbort {
        fn try_check_aborting(&self) -> Result<()> {
            Ok(())
        }
    }

    impl CheckAbort for AbortRightNow {
        fn try_check_aborting(&self) -> Result<()> {
            Err(ErrorCode::AbortedQuery(""))
        }
    }

    // check abort

    let r = do_vacuum_temporary_files(
        "test_dir/".to_string(),
        &VacuumTempOptions::VacuumCommand(
            Arc::new(AbortRightNow),
            Some(Duration::from_secs(2)),
            Arc::new(|_| {}),
        ),
        1,
    )
    .await;

    assert!(r.is_err_and(|e| e.code() == ErrorCode::ABORTED_QUERY));

    let no_abort = Arc::new(NoAbort);
    tokio::time::sleep(Duration::from_secs(2)).await;
    do_vacuum_temporary_files(
        "test_dir/".to_string(),
        &VacuumTempOptions::VacuumCommand(
            no_abort.clone(),
            Some(Duration::from_secs(2)),
            Arc::new(|_| {}),
        ),
        1,
    )
    .await?;

    let size = operator.list("test_dir/").await?.len();
    assert!((2..=3).contains(&size));

    operator.write("test_dir/test4/test4", vec![1, 2]).await?;
    operator.write("test_dir/test5/test5", vec![1, 2]).await?;
    operator
        .write("test_dir/test5/finished", vec![1, 2])
        .await?;

    do_vacuum_temporary_files(
        "test_dir/".to_string(),
        &VacuumTempOptions::VacuumCommand(
            no_abort.clone(),
            Some(Duration::from_secs(2)),
            Arc::new(|_| {}),
        ),
        2,
    )
    .await?;
    let size = operator.list("test_dir/").await?.len();
    assert!((2..=3).contains(&size));

    tokio::time::sleep(Duration::from_secs(3)).await;
    do_vacuum_temporary_files(
        "test_dir/".to_string(),
        &VacuumTempOptions::VacuumCommand(
            no_abort.clone(),
            Some(Duration::from_secs(3)),
            Arc::new(|_| {}),
        ),
        1000,
    )
    .await?;

    dbg!(operator.list_with("test_dir/").await?);

    let size = operator.list("test_dir/").await?.len();
    assert!((0..=1).contains(&size));

    Ok(())
}

mod test_accessor {
    use std::future::Future;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use opendal::raw::MaybeSend;
    use opendal::raw::OpDelete;
    use opendal::raw::OpList;
    use opendal::raw::RpDelete;
    use opendal::raw::RpList;
    use opendal::raw::oio;
    use opendal::raw::oio::Entry;

    use super::*;

    // Accessor that throws an error when deleting dir or files.
    #[derive(Debug)]
    pub(crate) struct AccessorFaultyDeletion {
        hit_delete: AtomicBool,
    }

    impl AccessorFaultyDeletion {
        pub(crate) fn with_delete_fault() -> Self {
            AccessorFaultyDeletion {
                hit_delete: AtomicBool::new(false),
            }
        }

        pub(crate) fn hit_delete_operation(&self) -> bool {
            self.hit_delete.load(Ordering::Acquire)
        }
    }

    pub struct VecLister(Vec<String>);
    impl oio::List for VecLister {
        fn next(&mut self) -> impl Future<Output = opendal::Result<Option<Entry>>> + MaybeSend {
            let me = &mut self.0;
            async move {
                Ok(me.pop().map(|v| {
                    Entry::new(
                        &v,
                        if v.ends_with('/') {
                            Metadata::new(EntryMode::DIR)
                        } else {
                            Metadata::new(EntryMode::FILE)
                        },
                    )
                }))
            }
        }
    }

    impl Access for AccessorFaultyDeletion {
        type Reader = ();
        type Writer = ();
        type Lister = VecLister;
        type Deleter = ();

        fn info(&self) -> Arc<AccessorInfo> {
            let info = AccessorInfo::default();
            info.set_native_capability(opendal::Capability {
                stat: true,
                create_dir: true,
                delete: true,
                delete_max_size: Some(1000),
                list: true,
                ..Default::default()
            });
            info.into()
        }

        async fn stat(&self, path: &str, _args: OpStat) -> opendal::Result<RpStat> {
            let stat = if path.ends_with('/') {
                RpStat::new(Metadata::new(EntryMode::DIR))
            } else {
                RpStat::new(Metadata::new(EntryMode::FILE))
            };
            Ok(stat)
        }

        async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
            self.hit_delete.store(true, Ordering::Release);
            Err(opendal::Error::new(
                opendal::ErrorKind::Unexpected,
                "does not matter (delete)",
            ))
        }

        async fn list(
            &self,
            _path: &str,
            _args: OpList,
        ) -> opendal::Result<(RpList, Self::Lister)> {
            // Return an empty list; otherwise we need to impl other methods.
            Ok((RpList::default(), VecLister(vec![])))
        }
    }

    // Accessor that records batch-delete behaviour, used to verify how
    // `storage_delete_batch_size` interacts with the backend's `delete_max_size`.
    //
    // - `chunk_count` counts calls to `Access::delete()`, i.e. the number of outer
    //   chunks `remove_file_in_batch` splits into (each becomes one `delete_files`
    //   future). This reveals whether cross-chunk parallelism is preserved.
    // - `flush_sizes` records the key count of each opendal flush.
    #[derive(Debug)]
    pub(crate) struct RecordingAccessor {
        // `None` models a backend that advertises no batch-delete capability (like `fs`).
        delete_max_size: Option<usize>,
        chunk_count: Arc<AtomicUsize>,
        flush_sizes: Arc<Mutex<Vec<usize>>>,
    }

    impl RecordingAccessor {
        pub(crate) fn new(delete_max_size: usize) -> Self {
            Self::with_capability(Some(delete_max_size))
        }

        pub(crate) fn with_capability(delete_max_size: Option<usize>) -> Self {
            Self {
                delete_max_size,
                chunk_count: Arc::new(AtomicUsize::new(0)),
                flush_sizes: Arc::new(Mutex::new(Vec::new())),
            }
        }

        pub(crate) fn chunk_count(&self) -> usize {
            self.chunk_count.load(Ordering::Acquire)
        }

        pub(crate) fn flush_sizes(&self) -> Arc<Mutex<Vec<usize>>> {
            self.flush_sizes.clone()
        }
    }

    pub struct RecordingDeleter {
        size: usize,
        flush_sizes: Arc<Mutex<Vec<usize>>>,
    }

    impl oio::Delete for RecordingDeleter {
        fn delete(&mut self, _path: &str, _args: OpDelete) -> opendal::Result<()> {
            self.size += 1;
            Ok(())
        }

        async fn flush(&mut self) -> opendal::Result<usize> {
            let n = self.size;
            if n > 0 {
                self.flush_sizes.lock().unwrap().push(n);
            }
            self.size = 0;
            Ok(n)
        }
    }

    impl Access for RecordingAccessor {
        type Reader = ();
        type Writer = ();
        type Lister = ();
        type Deleter = RecordingDeleter;

        fn info(&self) -> Arc<AccessorInfo> {
            let info = AccessorInfo::default();
            info.set_native_capability(opendal::Capability {
                delete: true,
                delete_max_size: self.delete_max_size,
                ..Default::default()
            });
            info.into()
        }

        async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
            self.chunk_count.fetch_add(1, Ordering::AcqRel);
            Ok((RpDelete::default(), RecordingDeleter {
                size: 0,
                flush_sizes: self.flush_sizes.clone(),
            }))
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_do_vacuum_drop_table_deletion_error() -> anyhow::Result<()> {
    // do_vacuum_drop_table should return Err if file deletion failed

    let mut table_info = TableInfo::default();
    table_info
        .meta
        .options
        .insert(OPT_KEY_DATABASE_ID.to_owned(), "1".to_owned());
    table_info.desc = "`default`.`t`".to_string();

    use test_accessor::AccessorFaultyDeletion;
    // Operator with mocked accessor that will fail on `remove_all`
    //
    // Note that:
    // In real case, `Accessor::batch` will be called (instead of Accessor::delete)
    // but all that we need here is let Operator::remove_all failed
    let faulty_accessor = std::sync::Arc::new(AccessorFaultyDeletion::with_delete_fault());
    let operator = OperatorBuilder::new(faulty_accessor.clone()).finish();

    let tables = vec![(table_info, operator)];
    let failed_tables = do_vacuum_drop_table(None, tables).await?;
    assert!(!failed_tables.is_empty());
    // verify that accessor.delete() was called
    assert!(faulty_accessor.hit_delete_operation());

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_vacuum_drop_tables_in_parallel_with_deletion_error() -> anyhow::Result<()> {
    let mut table_info = TableInfo::default();
    table_info
        .meta
        .options
        .insert(OPT_KEY_DATABASE_ID.to_owned(), "1".to_owned());
    table_info.desc = "`default`.`t`".to_string();
    use test_accessor::AccessorFaultyDeletion;

    // Case 1: non-parallel vacuum dropped tables
    {
        let faulty_accessor = std::sync::Arc::new(AccessorFaultyDeletion::with_delete_fault());
        let operator = OperatorBuilder::new(faulty_accessor.clone()).finish();

        let table = (table_info.clone(), operator);

        // with one table and one thread, `vacuum_drop_tables_by_table_info` will NOT run in parallel
        let tables = vec![table];
        let num_threads = 1;
        let failed_tables = vacuum_drop_tables_by_table_info(None, num_threads, tables).await?;
        // verify that accessor.delete() was called
        assert!(faulty_accessor.hit_delete_operation());

        // verify that errors of deletions are not swallowed
        assert!(!failed_tables.is_empty());
    }

    // Case 2: parallel vacuum dropped tables
    {
        let faulty_accessor = std::sync::Arc::new(AccessorFaultyDeletion::with_delete_fault());
        let operator = OperatorBuilder::new(faulty_accessor.clone()).finish();

        let table = (table_info, operator);
        // with 2 tables and 2 threads, `vacuum_drop_tables_by_table_info` will run in parallel (one table per thread)
        let tables = vec![table.clone(), table];
        let num_threads = 2;
        let failed_tables = vacuum_drop_tables_by_table_info(None, num_threads, tables).await?;
        // verify that accessor.delete() was called
        assert!(faulty_accessor.hit_delete_operation());
        // verify that errors of deletions are not swallowed
        assert!(!failed_tables.is_empty());
    }

    Ok(())
}

// fuse table on external storage is same as internal storage.
#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_do_vacuum_drop_table_external_storage() -> anyhow::Result<()> {
    let meta = TableMeta {
        storage_params: Some(StorageParams::default()),
        ..Default::default()
    };

    let table_info = TableInfo {
        desc: "`default`.`t`".to_string(),
        meta,
        ..Default::default()
    };

    // Accessor passed in does NOT matter in this case, `do_vacuum_drop_table` should
    // mark the table as failed before accessor is used.
    use test_accessor::AccessorFaultyDeletion;
    let accessor = std::sync::Arc::new(AccessorFaultyDeletion::with_delete_fault());
    let operator = OperatorBuilder::new(accessor.clone()).finish();

    let tables = vec![(table_info, operator)];
    let failed_tables = do_vacuum_drop_table(None, tables).await?;
    assert!(!failed_tables.is_empty());

    // verify that accessor.delete() was NOT called
    assert!(!accessor.hit_delete_operation());

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_vacuum_drop_tables_abort_and_status() -> anyhow::Result<()> {
    use databend_common_catalog::table_context::TableContext;
    use opendal::raw::OpList;
    use opendal::raw::RpList;
    use opendal::raw::oio;

    #[derive(Debug)]
    struct BlockingListAccessor {
        started: Arc<tokio::sync::Notify>,
    }

    struct PendingLister;
    impl oio::List for PendingLister {
        async fn next(&mut self) -> opendal::Result<Option<oio::Entry>> {
            std::future::pending().await
        }
    }

    impl Access for BlockingListAccessor {
        type Reader = ();
        type Writer = ();
        type Lister = PendingLister;
        type Deleter = ();

        fn info(&self) -> Arc<AccessorInfo> {
            let info = AccessorInfo::default();
            info.set_native_capability(opendal::Capability {
                stat: true,
                list: true,
                list_with_recursive: true,
                delete: true,
                ..Default::default()
            });
            Arc::new(info)
        }

        async fn stat(&self, _path: &str, _args: OpStat) -> opendal::Result<RpStat> {
            Ok(RpStat::new(Metadata::new(EntryMode::DIR)))
        }

        async fn list(
            &self,
            _path: &str,
            _args: OpList,
        ) -> opendal::Result<(RpList, Self::Lister)> {
            self.started.notify_one();
            Ok((RpList::default(), PendingLister))
        }
    }

    #[derive(Debug)]
    struct EmptyListAccessor {
        finished: Arc<tokio::sync::Notify>,
    }

    struct EmptyLister {
        finished: Option<Arc<tokio::sync::Notify>>,
    }
    impl oio::List for EmptyLister {
        async fn next(&mut self) -> opendal::Result<Option<oio::Entry>> {
            if let Some(finished) = self.finished.take() {
                finished.notify_one();
            }
            Ok(None)
        }
    }

    impl Access for EmptyListAccessor {
        type Reader = ();
        type Writer = ();
        type Lister = EmptyLister;
        type Deleter = ();

        fn info(&self) -> Arc<AccessorInfo> {
            let info = AccessorInfo::default();
            info.set_native_capability(opendal::Capability {
                stat: true,
                list: true,
                list_with_recursive: true,
                delete: true,
                ..Default::default()
            });
            Arc::new(info)
        }

        async fn stat(&self, _path: &str, _args: OpStat) -> opendal::Result<RpStat> {
            Err(opendal::Error::new(
                opendal::ErrorKind::NotFound,
                "not found",
            ))
        }

        async fn list(&self, _path: &str, args: OpList) -> opendal::Result<(RpList, Self::Lister)> {
            // Only signal completion for the actual removal listing, not a limit=1 stat probe.
            let finished = args.limit().is_none().then(|| self.finished.clone());
            Ok((RpList::default(), EmptyLister { finished }))
        }
    }

    let fixture = TestFixture::setup().await?;

    let mut table_a = TableInfo {
        name: "dropped_a".to_string(),
        ident: databend_common_meta_app::schema::TableIdent::new(101, 0),
        ..Default::default()
    };
    table_a
        .meta
        .options
        .insert(OPT_KEY_DATABASE_ID.to_owned(), "1".to_owned());

    let mut table_b = table_a.clone();
    table_b.name = "dropped_b".to_string();
    table_b.ident.table_id = 102;

    // 1. Parallel mode: table A stalls while table B finishes immediately; status stays
    //    stage-level instead of blaming finished table B, and kill aborts promptly.
    {
        let ctx = fixture.new_query_ctx().await?;
        let started = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(tokio::sync::Notify::new());
        let blocking_op = OperatorBuilder::new(BlockingListAccessor {
            started: started.clone(),
        })
        .finish();
        let empty_op = OperatorBuilder::new(EmptyListAccessor {
            finished: finished.clone(),
        })
        .finish();

        let session = ctx.get_current_session();
        let table_ctx: Arc<dyn TableContext> = ctx.clone();
        let kill_ctx = table_ctx.clone();
        let killer = databend_common_base::runtime::spawn(async move {
            started.notified().await;
            finished.notified().await;
            let status = kill_ctx.get_status_info();
            assert_eq!(status, "Vacuuming dropped tables in parallel (2 tables)");
            session.force_kill_query(ErrorCode::AbortedQuery("killed in parallel test"));
        });

        let (res, kill_res) = tokio::time::timeout(Duration::from_secs(5), async {
            let res = vacuum_drop_tables_by_table_info(Some(table_ctx), 2, vec![
                (table_a.clone(), blocking_op),
                (table_b, empty_op),
            ])
            .await;
            (res, killer.await)
        })
        .await
        .expect("parallel vacuum_drop_tables_by_table_info must exit promptly on abort");
        kill_res?;

        let err = res.expect_err("abort must return Err instead of swallowing into failed_tables");
        assert!(err.is_abort(), "expected abort error, got: {err:?}");
    }

    // 2. Serial mode: reports table-specific status and aborts promptly on kill.
    {
        let ctx = fixture.new_query_ctx().await?;
        let started = Arc::new(tokio::sync::Notify::new());
        let blocking_op = OperatorBuilder::new(BlockingListAccessor {
            started: started.clone(),
        })
        .finish();

        let session = ctx.get_current_session();
        let table_ctx: Arc<dyn TableContext> = ctx.clone();
        let kill_ctx = table_ctx.clone();
        let killer = databend_common_base::runtime::spawn(async move {
            started.notified().await;
            let status = kill_ctx.get_status_info();
            assert!(
                status.contains("Vacuuming dropped table \"dropped_a\" dir"),
                "unexpected serial status: {status}"
            );
            session.force_kill_query(ErrorCode::AbortedQuery("killed in serial test"));
        });

        let (res, kill_res) = tokio::time::timeout(Duration::from_secs(5), async {
            let res =
                vacuum_drop_tables_by_table_info(Some(table_ctx), 1, vec![(table_a, blocking_op)])
                    .await;
            (res, killer.await)
        })
        .await
        .expect("serial vacuum_drop_tables_by_table_info must exit promptly on abort");
        kill_res?;

        let err = res.expect_err("abort must return Err instead of swallowing into failed_tables");
        assert!(err.is_abort(), "expected abort error, got: {err:?}");
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_remove_files_in_batch_do_not_swallow_errors() -> anyhow::Result<()> {
    // errors should not be swallowed in remove_file_in_batch
    let faulty_accessor = Arc::new(test_accessor::AccessorFaultyDeletion::with_delete_fault());
    let operator = OperatorBuilder::new(faulty_accessor.clone()).finish();
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let file_util = Files::create(ctx, operator);

    // files to be deleted does not matter, faulty_accessor will always fail to delete
    let r = file_util.remove_file_in_batch(vec!["1", "2"]).await;
    assert!(r.is_err());

    // verify that accessor.delete() was called
    assert!(faulty_accessor.hit_delete_operation());

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_remove_files_in_batch_respects_delete_batch_size() -> anyhow::Result<()> {
    // The batch size must come from `storage_delete_batch_size`, not from
    // `max_threads` (the old `locations.len() / max_threads` behaviour). The
    // setting is chosen below the backend delete limit so it, and not the
    // backend cap, is the binding constraint.
    let recording = Arc::new(test_accessor::RecordingAccessor::new(1000));
    let flush_sizes = recording.flush_sizes();
    let operator = OperatorBuilder::new(recording.clone()).finish();

    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;

    // With the old formula this many threads would shrink the batch to
    // 500 / 32 ~= 15; the setting must override that.
    ctx.get_settings().set_max_threads(32)?;
    ctx.get_settings()
        .set_setting("storage_delete_batch_size".to_string(), "200".to_string())?;

    let file_util = Files::create(ctx, operator);

    // 500 files with batch size 200 -> chunks of [200, 200, 100].
    let files: Vec<String> = (0..500).map(|i| format!("f{i}")).collect();
    file_util.remove_file_in_batch(&files).await?;

    let mut sizes = flush_sizes.lock().unwrap().clone();
    sizes.sort_unstable();
    assert_eq!(
        sizes,
        vec![100, 200, 200],
        "expected batches of the configured size regardless of max_threads, got {sizes:?}"
    );
    // 3 outer chunks -> parallelism preserved.
    assert_eq!(recording.chunk_count(), 3);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_remove_files_in_batch_clamps_to_backend_delete_limit() -> anyhow::Result<()> {
    // For backends whose batch-delete capability is below `storage_delete_batch_size`
    // (e.g. Azure=256, GCS=100), the outer chunk size must be clamped to the backend
    // limit. Otherwise opendal would flush backend-sized sub-batches serially inside a
    // single delete_files future, bypassing execute_futures_in_parallel and losing
    // cross-chunk concurrency.
    let recording = Arc::new(test_accessor::RecordingAccessor::new(100));
    let flush_sizes = recording.flush_sizes();
    let operator = OperatorBuilder::new(recording.clone()).finish();

    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;

    ctx.get_settings().set_max_threads(32)?;
    // Request 1000, but the backend only supports 100 per request.
    ctx.get_settings()
        .set_setting("storage_delete_batch_size".to_string(), "1000".to_string())?;

    let file_util = Files::create(ctx, operator);

    // 250 files: clamped to 100 -> chunks of [100, 100, 50], i.e. 3 outer chunks
    // that can run in parallel, instead of one 250-file future flushing 3 serial batches.
    let files: Vec<String> = (0..250).map(|i| format!("f{i}")).collect();
    file_util.remove_file_in_batch(&files).await?;

    let mut sizes = flush_sizes.lock().unwrap().clone();
    sizes.sort_unstable();
    assert_eq!(
        sizes,
        vec![50, 100, 100],
        "expected batches clamped to backend delete_max_size, got {sizes:?}"
    );
    // 3 outer chunks -> cross-chunk parallelism preserved for small-limit backends.
    assert_eq!(recording.chunk_count(), 3);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_remove_files_in_batch_no_batch_capability() -> anyhow::Result<()> {
    // A backend advertising no batch-delete capability (`delete_max_size` unset, like `fs`)
    // deletes one key per request. The chunk size must fall back to 1 so files are split into
    // single-key tasks that run at `permit` concurrency, instead of collapsing into a single
    // delete_files future that opendal would then flush one key at a time serially.
    let recording = Arc::new(test_accessor::RecordingAccessor::with_capability(None));
    let flush_sizes = recording.flush_sizes();
    let operator = OperatorBuilder::new(recording.clone()).finish();

    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;

    ctx.get_settings().set_max_threads(32)?;
    ctx.get_settings()
        .set_setting("storage_delete_batch_size".to_string(), "1000".to_string())?;

    let file_util = Files::create(ctx, operator);

    // 5 files on a no-batch backend -> batch size 1 -> 5 single-key chunks, not one future.
    let files: Vec<String> = (0..5).map(|i| format!("f{i}")).collect();
    file_util.remove_file_in_batch(&files).await?;

    let sizes = flush_sizes.lock().unwrap().clone();
    assert_eq!(
        sizes,
        vec![1, 1, 1, 1, 1],
        "expected single-key batches on a no-batch backend, got {sizes:?}"
    );
    // 5 outer chunks -> each key is an independent task eligible for parallel execution.
    assert_eq!(recording.chunk_count(), 5);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_dropped_table_clean_autoincrement() -> anyhow::Result<()> {
    // 1. Prepare local meta service
    let meta = new_local_meta().await;
    let endpoints = meta.inner().endpoints.clone();

    // Modify config to use local meta store
    let mut ee_setup = EESetup::new();
    let config = ee_setup.config_mut();
    config.meta.endpoints = endpoints.clone();

    // 2. Setup test fixture by using local meta store
    let fixture = TestFixture::setup_with_custom(ee_setup).await?;

    // Adjust retention period to 0, so that dropped tables will be vacuumed immediately
    let session = fixture.default_session();
    session.get_settings().set_data_retention_time_in_days(0)?;

    // 3. Prepare test db and table
    let ctx = fixture.new_query_ctx().await?;
    let db_name = "test_vacuum_clean_ownership";
    let tbl_name = "t";
    fixture
        .execute_command(format!("create database {db_name}").as_str())
        .await?;
    fixture
        .execute_command(
            format!("create table {db_name}.{tbl_name} (a int autoincrement)").as_str(),
        )
        .await?;

    // 4. Ensure that table auto increment sequence exist right after table is created
    let tenant = ctx.get_tenant();
    let table = ctx
        .get_default_catalog()?
        .get_table(&tenant, db_name, tbl_name)
        .await?;

    let auto_increment_key_0 = AutoIncrementKey::new(table.get_id(), 0);
    let sequence_storage_ident_0 =
        AutoIncrementStorageIdent::new_generic(&tenant, auto_increment_key_0);

    let v = meta.get_pb(&sequence_storage_ident_0).await?;
    assert!(v.is_some());

    // 5. Ensure that table auto increment sequence exist right after table is replace
    fixture
        .execute_command(
            format!("create or replace table {db_name}.{tbl_name} (a int autoincrement, b int autoincrement)").as_str(),
        )
        .await?;
    let table = ctx
        .get_default_catalog()?
        .get_table(&tenant, db_name, tbl_name)
        .await?;

    let auto_increment_key_1 = AutoIncrementKey::new(table.get_id(), 0);
    let sequence_storage_ident_1 =
        AutoIncrementStorageIdent::new_generic(&tenant, auto_increment_key_1);
    let auto_increment_key_2 = AutoIncrementKey::new(table.get_id(), 1);
    let sequence_storage_ident_2 =
        AutoIncrementStorageIdent::new_generic(&tenant, auto_increment_key_2);

    let v = meta.get_pb(&sequence_storage_ident_0).await?;
    assert!(v.is_some());
    let v = meta.get_pb(&sequence_storage_ident_1).await?;
    assert!(v.is_some());
    let v = meta.get_pb(&sequence_storage_ident_2).await?;
    assert!(v.is_some());

    // 6. Ensure that column b auto increment sequence exist right after column b is drop
    fixture
        .execute_command(format!("alter table {db_name}.{tbl_name} drop column b").as_str())
        .await?;
    let v = meta.get_pb(&sequence_storage_ident_2).await?;
    assert!(v.is_some());

    // 7. Drop test table
    fixture
        .execute_command(format!("drop table {db_name}.{tbl_name}").as_str())
        .await?;

    // 8. Vacuum dropped tables through the compatibility alias.
    fixture.execute_command("vacuum dropped objects").await?;

    // 9. Ensure that table auto increment sequence is cleaned up
    let v = meta.get_pb(&sequence_storage_ident_0).await?;
    assert!(v.is_none());
    let v = meta.get_pb(&sequence_storage_ident_1).await?;
    assert!(v.is_none());
    let v = meta.get_pb(&sequence_storage_ident_2).await?;
    assert!(v.is_none());

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_dropped_database_cleans_materialized_view() -> anyhow::Result<()> {
    let meta = new_local_meta().await;
    let endpoints = meta.inner().endpoints.clone();

    let mut ee_setup = EESetup::new();
    ee_setup.config_mut().meta.endpoints = endpoints;
    let fixture = TestFixture::setup_with_custom(ee_setup).await?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;

    let db_name = "test_vacuum_dropped_mv";
    let source_name = "source";
    let mv_name = "mv";
    fixture
        .execute_command(&format!("create database {db_name}"))
        .await?;
    fixture
        .execute_command(&format!(
            "create table {db_name}.{source_name} change_tracking = true as \
             select number from numbers(3)"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "create materialized view {db_name}.{mv_name} as \
             select number from {db_name}.{source_name} where 1 = 1"
        ))
        .await?;

    let ctx = fixture.new_query_ctx().await?;
    let tenant = ctx.get_tenant();
    let catalog = ctx.get_default_catalog()?;
    let mv_table = catalog.get_table(&tenant, db_name, mv_name).await?;
    let mv_table_id = mv_table.get_id();
    let source_table_id = mv_table
        .get_table_info()
        .meta
        .materialized_view_source_table_id()?;
    let definition_ident = MVDefinitionIdent::new(&tenant, mv_table_id);
    let source_index_ident =
        SourceTableMVIdent::new_generic(&tenant, SourceTableMV::new(source_table_id, mv_table_id));

    assert!(meta.get_pb(&definition_ident).await?.is_some());
    assert!(meta.get_pb(&source_index_ident).await?.is_some());

    let fuse_table = FuseTable::try_from_table(mv_table.as_ref())?;
    let operator = fuse_table.get_operator();
    let storage_prefix = format!(
        "{}/",
        FuseTable::parse_storage_prefix_from_table_info(mv_table.get_table_info())?
    );
    // Phase 1 creates an empty MV. Simulate data written by maintenance so
    // vacuum still has physical MV data to remove.
    operator
        .write(&format!("{}vacuum-test-data", storage_prefix), vec![1, 2])
        .await?;

    fixture
        .execute_command(&format!("drop database {db_name}"))
        .await?;

    fixture.execute_command("vacuum drop table").await?;

    assert!(meta.get_pb(&definition_ident).await?.is_none());
    assert!(meta.get_pb(&source_index_ident).await?.is_none());
    assert!(
        operator
            .list_with(&storage_prefix)
            .recursive(true)
            .await?
            .is_empty(),
        "vacuum must remove materialized view physical data from a dropped database"
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_dropped_table_clean_ownership() -> anyhow::Result<()> {
    // 1. Prepare local meta service
    let meta = new_local_meta().await;
    let endpoints = meta.inner().endpoints.clone();

    // Modify config to use local meta store
    let mut ee_setup = EESetup::new();
    let config = ee_setup.config_mut();
    config.meta.endpoints = endpoints.clone();

    // 2. Setup test fixture by using local meta store
    let fixture = TestFixture::setup_with_custom(ee_setup).await?;

    // Adjust retention period to 0, so that dropped tables will be vacuumed immediately
    let session = fixture.default_session();
    session.get_settings().set_data_retention_time_in_days(0)?;

    // 3. Prepare test db and table
    let ctx = fixture.new_query_ctx().await?;
    let db_name = "test_vacuum_clean_ownership";
    let tbl_name = "t";
    fixture
        .execute_command(format!("create database {db_name}").as_str())
        .await?;
    fixture
        .execute_command(format!("create table {db_name}.{tbl_name} (a int)").as_str())
        .await?;

    // 4. Ensure that table ownership exist right after table is created
    let tenant = ctx.get_tenant();
    let table = ctx
        .get_default_catalog()?
        .get_table(&tenant, db_name, tbl_name)
        .await?;

    let db = ctx
        .get_default_catalog()?
        .get_database(&tenant, db_name)
        .await?;

    let db_id = db.get_db_info().database_id.db_id;
    let catalog_name = fixture.default_catalog_name();
    let table_ownership = OwnershipObject::Table {
        catalog_name: catalog_name.clone(),
        db_id,
        table_id: table.get_id(),
    };
    let table_ownership_key = TenantOwnershipObjectIdent::new(tenant.clone(), table_ownership);
    let v = meta.get_pb(&table_ownership_key).await?;
    assert!(v.is_some());

    // 4. Check that DbIdTableName mapping exists
    let db_id_table_name = DBIdTableName {
        db_id,
        table_name: tbl_name.to_owned(),
    };

    let (seq, _) = meta.get_pb_seq_and_value(&db_id_table_name).await?;
    assert!(seq > 0);

    // 5. Drop test database
    fixture
        .execute_command(format!("drop database {db_name}").as_str())
        .await?;

    // 6. Vacuum dropped tables
    fixture.execute_command("vacuum drop table").await?;

    // 7. Ensure that table ownership is cleaned up
    let table_ownership = OwnershipObject::Table {
        catalog_name,
        db_id: db.get_db_info().database_id.db_id,
        table_id: table.get_id(),
    };

    let table_ownership_key = TenantOwnershipObjectIdent::new(tenant, table_ownership);
    let v = meta.get_pb(&table_ownership_key).await?;
    assert!(v.is_none());

    // 8. Check that DbIdTableName mapping is cleaned up
    let (seq, _) = meta.get_pb_seq_and_value(&db_id_table_name).await?;
    assert_eq!(seq, 0);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_gc_in_progress_db_not_undroppable() -> anyhow::Result<()> {
    // 1. Prepare local meta service
    let meta = new_local_meta().await;
    let endpoints = meta.inner().endpoints.clone();

    // Modify config to use local meta store
    let mut ee_setup = EESetup::new();
    let config = ee_setup.config_mut();
    config.meta.endpoints = endpoints.clone();

    // 2. Setup test fixture by using local meta store
    let fixture = TestFixture::setup_with_custom(ee_setup).await?;

    // Adjust retention period to 0, so that dropped tables will be available for vacuum immediately
    let session = fixture.default_session();
    session.get_settings().set_data_retention_time_in_days(0)?;

    // 3. Prepare test db and table
    let ctx = fixture.new_query_ctx().await?;
    let db_name = "test_vacuum_clean_ownership";
    let tbl_name = "t";
    fixture
        .execute_command(format!("create database {db_name}").as_str())
        .await?;
    fixture
        .execute_command(format!("create table {db_name}.{tbl_name} (a int)").as_str())
        .await?;

    let tenant = ctx.get_tenant();
    let db = ctx
        .get_default_catalog()?
        .get_database(&tenant, db_name)
        .await?;

    let db_id = db.get_db_info().database_id.db_id;

    // Drop the database
    fixture
        .execute_command(format!("drop database {db_name}").as_str())
        .await?;

    // 4. Simulate gc_in_progress

    let db_id_key = DatabaseId { db_id };
    let mut seq_db_meta = meta.get_pb(&db_id_key).await?.unwrap();

    seq_db_meta.gc_in_progress = true;

    let mut txn = TxnRequest::default();
    txn_replace_exact(&mut txn, &db_id_key, seq_db_meta.seq, &seq_db_meta.data).unwrap();
    let (success, _) = send_txn(&meta, txn).await?;

    assert!(success, "update gc_in_progress to true should work");

    // 5. Undrop database should fail with UnknownDatabase error
    let res = fixture
        .execute_command(format!("undrop database {db_name}").as_str())
        .await;
    assert!(res.is_err());
    assert_eq!(res.unwrap_err().code(), ErrorCode::UNKNOWN_DATABASE);

    // Database should be inaccessible
    let res = ctx
        .get_default_catalog()?
        .get_database(&tenant, db_name)
        .await;

    let Err(e) = res else {
        panic!("get_database should fail")
    };
    assert_eq!(e.code(), ErrorCode::UNKNOWN_DATABASE);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_drop_create_or_replace() -> anyhow::Result<()> {
    // vacuum dropped tables by specific database names
    test_vacuum_drop_create_or_replace_impl(&[
        "vacuum drop table from db1",
        "vacuum drop table from db2",
    ])
    .await?;

    // vacuum dropped tables all
    test_vacuum_drop_create_or_replace_impl(&["vacuum drop table"]).await?;
    Ok(())
}

async fn test_vacuum_drop_create_or_replace_impl(vacuum_stmts: &[&str]) -> anyhow::Result<()> {
    // Setup
    let meta = new_local_meta().await;
    let endpoints = meta.inner().endpoints.clone();

    let mut ee_setup = EESetup::new();
    let config = ee_setup.config_mut();
    config.meta.endpoints = endpoints.clone();

    let fixture = TestFixture::setup_with_custom(ee_setup).await?;

    // Adjust retention period to 0, so that dropped tables will be available for vacuum immediately
    let session = fixture.default_session();
    session.get_settings().set_data_retention_time_in_days(0)?;

    // Prepare test dbs and tables
    //   - 2 db ids
    //   - 6 table ids
    //   - db2.t1 explicitly dropped

    let sqls = vec![
        "create database db1",
        "create or replace table db1.t1 (a int)",
        "create or replace table db1.t1 (a int) as select 1",
        "create or replace table db1.t1 (a int) as select 2",
        "create database db2",
        "create or replace table db2.t1 (a int) as select 1",
        "create or replace table db2.t1 (a int) as select 2",
        "create or replace table db2.t1 (a int) as select 3",
        "DROP TABLE DB2.T1",
    ];

    for sql in sqls {
        fixture.execute_command(sql).await?;
    }

    // there should be 6 table ids : create or replace table 6 times
    let prefix = "__fd_table_by_id";
    let items = meta.list_kv_collect(ListOptions::unlimited(prefix)).await?;
    assert_eq!(items.len(), 6);

    // there should be ownerships for 2 db ids and 1 table id: CREATE OR REPLACE revokes the
    // replaced table's ownership, and DROP TABLE revokes db2.t1's
    let prefix = "__fd_object_owners";
    let items = meta.list_kv_collect(ListOptions::unlimited(prefix)).await?;
    assert_eq!(items.len(), 3);

    for sql in vacuum_stmts {
        fixture.execute_command(sql).await?;
    }

    // After vacuum, 1 table ids left
    let prefix = "__fd_table_by_id";
    let items = meta.list_kv_collect(ListOptions::unlimited(prefix)).await?;
    assert_eq!(items.len(), 1);

    let prefix = "__fd_table_id_to_name";
    let items = meta.list_kv_collect(ListOptions::unlimited(prefix)).await?;
    assert_eq!(items.len(), 1);

    // There are ownership objs of  2 dbs and 1 tables
    let prefix = "__fd_object_owners";
    let items = meta.list_kv_collect(ListOptions::unlimited(prefix)).await?;
    assert_eq!(items.len(), 3);

    // db1.t1 should still be accessible
    fixture.execute_command("select * from db1.t1").await?;
    // db2.t1 should not exist
    assert!(
        fixture
            .execute_command("select * from db2.t1")
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_dropped_tables_with_invalid_options() -> anyhow::Result<()> {
    let meta = new_local_meta().await;
    let mut ee_setup = EESetup::new();
    ee_setup.config_mut().meta.endpoints = meta.inner().endpoints.clone();
    let fixture = TestFixture::setup_with_custom(ee_setup).await?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;

    let db_name = "test_vacuum_invalid_options";
    fixture
        .execute_command(&format!("create database {db_name}"))
        .await?;
    let ctx = fixture.new_query_ctx().await?;
    let tenant = ctx.get_tenant();
    let catalog = ctx.get_default_catalog()?;
    let mut dropped_tables = Vec::new();
    for (option, value) in [
        (OPT_KEY_TABLE_COMPRESSION, "ztsd"),
        (OPT_KEY_SEGMENT_FORMAT, "invalid"),
    ] {
        fixture
            .execute_command(&format!("create table {db_name}.{option} as select 1 as a"))
            .await?;
        let table = catalog.get_table(&tenant, db_name, option).await?;
        let operator = FuseTable::try_from_table(table.as_ref())?.get_operator();
        let prefix = format!(
            "{}/",
            FuseTable::parse_storage_prefix_from_table_info(table.get_table_info())?
        );
        assert!(
            !operator
                .list_with(&prefix)
                .recursive(true)
                .await?
                .is_empty()
        );

        fixture
            .execute_command(&format!(
                "create or replace table {db_name}.{option} as select 2 as a"
            ))
            .await?;

        // Current DDL rejects these options. Inject legacy metadata left behind
        // by CREATE OR REPLACE after an older version accepted an invalid option.
        let key = TableId::new(table.get_id());
        let mut seq_meta = meta.get_pb(&key).await?.unwrap();
        seq_meta.options.insert(option.to_owned(), value.to_owned());
        let mut txn = TxnRequest::default();
        txn_replace_exact(&mut txn, &key, seq_meta.seq, &seq_meta.data)?;
        assert!(send_txn(&meta, txn).await?.0);
        dropped_tables.push((key, operator, prefix));
    }

    fixture
        .execute_command(&format!("vacuum dropped objects from {db_name}"))
        .await?;
    for (key, operator, prefix) in dropped_tables {
        assert!(meta.get_pb(&key).await?.is_none());
        assert!(
            operator
                .list_with(&prefix)
                .recursive(true)
                .await?
                .is_empty()
        );
    }
    for option in [OPT_KEY_TABLE_COMPRESSION, OPT_KEY_SEGMENT_FORMAT] {
        fixture
            .execute_command(&format!("select * from {db_name}.{option}"))
            .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_dropped_tables_isolates_initialization_failures() -> anyhow::Result<()> {
    let meta = new_local_meta().await;
    let mut ee_setup = EESetup::new();
    ee_setup.config_mut().meta.endpoints = meta.inner().endpoints.clone();
    let fixture = TestFixture::setup_with_custom(ee_setup).await?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;

    let db_name = "test_vacuum_initialization_failures";
    fixture
        .execute_command(&format!("create database {db_name}"))
        .await?;
    let ctx = fixture.new_query_ctx().await?;
    let tenant = ctx.get_tenant();
    let catalog = ctx.get_default_catalog()?;
    let db_id = catalog
        .get_database(&tenant, db_name)
        .await?
        .get_db_info()
        .database_id;
    let mut tables = Vec::new();
    for name in [
        "missing_database_id",
        "legacy_part_prefix",
        "unknown_engine",
        "healthy",
    ] {
        let sql = if name == "healthy" {
            format!(
                "create dynamic table {db_name}.{name} as select a from {db_name}.missing_database_id"
            )
        } else {
            format!("create table {db_name}.{name} (a int)")
        };
        fixture.execute_command(&sql).await?;
        let table = catalog.get_table(&tenant, db_name, name).await?;
        let operator = FuseTable::try_from_table(table.as_ref())?.get_operator();
        let path = format!(
            "{}/vacuum-test-data",
            FuseTable::parse_storage_prefix_from_table_info(table.get_table_info())?
        );
        operator.write(&path, vec![1, 2]).await?;
        tables.push((table.get_table_info().clone(), operator, path));
    }
    fixture
        .execute_command(&format!("drop database {db_name}"))
        .await?;

    for (info, _, _) in &tables {
        let key = TableId::new(info.ident.table_id);
        let mut seq_meta = meta.get_pb(&key).await?.unwrap();
        match info.name.as_str() {
            "missing_database_id" => {
                seq_meta.options.remove(OPT_KEY_DATABASE_ID);
            }
            "legacy_part_prefix" => seq_meta.part_prefix = "legacy".to_owned(),
            "unknown_engine" => seq_meta.engine = "UNKNOWN_ENGINE".to_owned(),
            _ => continue,
        }
        let mut txn = TxnRequest::default();
        txn_replace_exact(&mut txn, &key, seq_meta.seq, &seq_meta.data)?;
        assert!(send_txn(&meta, txn).await?.0);
    }

    execute_command(ctx.clone(), "vacuum dropped objects").await?;
    let warnings = ctx.pop_warnings().join("\n");
    assert!(meta.get_pb(&db_id).await?.is_some());
    for (info, operator, path) in &tables {
        let key = TableId::new(info.ident.table_id);
        if info.name == "healthy" {
            assert!(meta.get_pb(&key).await?.is_none());
            assert!(!operator.exists(path).await?);
            continue;
        }
        let mut seq_meta = meta.get_pb(&key).await?.unwrap();
        assert!(operator.exists(path).await?);
        assert!(warnings.contains(&info.ident.table_id.to_string()));

        // Repair the failed objects, retaining the current GC/drop state.
        seq_meta.options.clone_from(&info.meta.options);
        seq_meta.part_prefix.clone_from(&info.meta.part_prefix);
        seq_meta.engine.clone_from(&info.meta.engine);
        let mut txn = TxnRequest::default();
        txn_replace_exact(&mut txn, &key, seq_meta.seq, &seq_meta.data)?;
        assert!(send_txn(&meta, txn).await?.0);
    }

    fixture.execute_command("vacuum dropped objects").await?;
    assert!(meta.get_pb(&db_id).await?.is_none());
    for (info, operator, path) in tables {
        assert!(
            meta.get_pb(&TableId::new(info.ident.table_id))
                .await?
                .is_none()
        );
        assert!(!operator.exists(&path).await?);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_dropped_tables_reclaims_retired_engine_metadata() -> anyhow::Result<()> {
    let meta = new_local_meta().await;
    let mut ee_setup = EESetup::new();
    ee_setup.config_mut().meta.endpoints = meta.inner().endpoints.clone();
    let fixture = TestFixture::setup_with_custom(ee_setup).await?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;

    let db_name = "test_vacuum_retired_engine";
    fixture
        .execute_command(&format!("create database {db_name}"))
        .await?;
    let ctx = fixture.new_query_ctx().await?;
    let tenant = ctx.get_tenant();
    let catalog = ctx.get_default_catalog()?;
    let db_id = catalog
        .get_database(&tenant, db_name)
        .await?
        .get_db_info()
        .database_id;
    let mut tables = Vec::new();
    for name in ["retired_engine", "unknown_engine"] {
        fixture
            .execute_command(&format!("create table {db_name}.{name} (a int)"))
            .await?;
        let table = catalog.get_table(&tenant, db_name, name).await?;
        let operator = FuseTable::try_from_table(table.as_ref())?.get_operator();
        let path = format!(
            "{}/vacuum-test-data",
            FuseTable::parse_storage_prefix_from_table_info(table.get_table_info())?
        );
        operator.write(&path, vec![1, 2]).await?;
        tables.push((table.get_table_info().clone(), operator, path));
    }
    fixture
        .execute_command(&format!("drop database {db_name}"))
        .await?;

    // Simulate metadata left behind by a removed engine (DELTA) and by an engine
    // this binary does not know about.
    for (info, _, _) in &tables {
        let key = TableId::new(info.ident.table_id);
        let mut seq_meta = meta.get_pb(&key).await?.unwrap();
        seq_meta.engine = match info.name.as_str() {
            "retired_engine" => "DELTA".to_owned(),
            _ => "UNKNOWN_ENGINE".to_owned(),
        };
        let mut txn = TxnRequest::default();
        txn_replace_exact(&mut txn, &key, seq_meta.seq, &seq_meta.data)?;
        assert!(send_txn(&meta, txn).await?.0);
    }

    execute_command(ctx.clone(), "vacuum dropped objects").await?;
    let warnings = ctx.pop_warnings().join("\n");
    // The unknown-engine table is retained, so its database must be retained too.
    assert!(meta.get_pb(&db_id).await?.is_some());
    for (info, operator, path) in &tables {
        let key = TableId::new(info.ident.table_id);
        if info.name == "retired_engine" {
            // Metadata-only reclaim: meta is removed and storage is not touched.
            assert!(meta.get_pb(&key).await?.is_none());
            assert!(operator.exists(path).await?);
            assert!(!warnings.contains(&info.desc));
        } else {
            assert!(meta.get_pb(&key).await?.is_some());
            assert!(operator.exists(path).await?);
            assert!(warnings.contains(&format!(
                "Unknown table engine UNKNOWN_ENGINE for table {} (id: {})",
                info.desc, info.ident.table_id
            )));
        }
    }
    Ok(())
}

async fn new_local_meta() -> MetaStore {
    let meta_config = MetaConfig::default();
    let config = meta_config.to_meta_grpc_client_conf();
    let provider = MetaStoreProvider::new(config);
    provider.create_default_meta_store().await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_dropped_table_clean_tag_refs() -> anyhow::Result<()> {
    use databend_common_meta_api::tag_api::TagApi;
    use databend_common_meta_app::schema::CreateTagReq;
    use databend_common_meta_app::schema::SetObjectTagsReq;
    use databend_common_meta_app::schema::TagMeta;
    use databend_common_meta_app::schema::TagNameIdent;
    use databend_common_meta_app::schema::TaggableObject;

    // 1. Prepare local meta service
    let meta = new_local_meta().await;
    let endpoints = meta.inner().endpoints.clone();

    // Modify config to use local meta store
    let mut ee_setup = EESetup::new();
    let config = ee_setup.config_mut();
    config.meta.endpoints = endpoints.clone();

    // 2. Setup test fixture by using local meta store
    let fixture = TestFixture::setup_with_custom(ee_setup).await?;

    // Adjust retention period to 0, so that dropped tables will be vacuumed immediately
    let session = fixture.default_session();
    session.get_settings().set_data_retention_time_in_days(0)?;

    // 3. Prepare test db and table
    let ctx = fixture.new_query_ctx().await?;
    let db_name = "test_vacuum_clean_tag_refs";
    let tbl_name = "t";
    fixture
        .execute_command(format!("create database {db_name}").as_str())
        .await?;
    fixture
        .execute_command(format!("create table {db_name}.{tbl_name} (a int)").as_str())
        .await?;

    // 4. Get table and database IDs
    let tenant = ctx.get_tenant();
    let table = ctx
        .get_default_catalog()?
        .get_table(&tenant, db_name, tbl_name)
        .await?;
    let table_id = table.get_id();

    let db = ctx
        .get_default_catalog()?
        .get_database(&tenant, db_name)
        .await?;
    let db_id = db.get_db_info().database_id.db_id;

    // 5. Create a tag and set it on both table and database
    let tag_name = "test_env_tag";
    let tag_ident = TagNameIdent::new(&tenant, tag_name);
    let create_tag_req = CreateTagReq {
        name_ident: tag_ident.clone(),
        meta: TagMeta {
            allowed_values: Some(vec!["dev".to_string(), "prod".to_string()]),
            comment: "test tag".to_string(),
            created_on: chrono::Utc::now(),
            updated_on: None,
            drop_on: None,
        },
    };
    let create_result = meta.create_tag(create_tag_req).await?;
    let tag_id = create_result.unwrap().tag_id;

    // Set tag on table
    let table_object = TaggableObject::Table { table_id };
    let set_table_tag_req = SetObjectTagsReq {
        tenant: tenant.clone(),
        taggable_object: table_object.clone(),
        tags: vec![(tag_id, "dev".to_string())],
    };
    meta.set_object_tags(set_table_tag_req).await?.unwrap();

    // Set tag on database
    let db_object = TaggableObject::Database { db_id };
    let set_db_tag_req = SetObjectTagsReq {
        tenant: tenant.clone(),
        taggable_object: db_object.clone(),
        tags: vec![(tag_id, "prod".to_string())],
    };
    meta.set_object_tags(set_db_tag_req).await?.unwrap();

    // 6. Verify tag references exist
    let table_tags = meta.get_object_tags(&tenant, &table_object).await?;
    assert_eq!(table_tags.len(), 1);
    assert_eq!(table_tags[0].tag_id, tag_id);
    assert_eq!(table_tags[0].tag_value.data.tag_allowed_value, "dev");

    let db_tags = meta.get_object_tags(&tenant, &db_object).await?;
    assert_eq!(db_tags.len(), 1);
    assert_eq!(db_tags[0].tag_id, tag_id);
    assert_eq!(db_tags[0].tag_value.data.tag_allowed_value, "prod");

    // 7. Drop database (this will mark both database and table as dropped)
    // Database tag refs should be cleaned immediately by DROP DATABASE
    // Table tag refs should still exist (cleaned by VACUUM later)
    fixture
        .execute_command(format!("drop database {db_name}").as_str())
        .await?;

    // Database tag refs should be cleaned by DROP DATABASE
    let db_tags = meta.get_object_tags(&tenant, &db_object).await?;
    assert!(
        db_tags.is_empty(),
        "db tag refs should be cleaned by DROP DATABASE"
    );

    // Table tag refs should still exist after DROP DATABASE
    // (only cleaned by VACUUM when table is permanently removed)
    let table_tags = meta.get_object_tags(&tenant, &table_object).await?;
    assert_eq!(
        table_tags.len(),
        1,
        "table tag refs should still exist after DROP DATABASE"
    );

    // 8. Vacuum dropped tables
    fixture.execute_command("vacuum drop table").await?;

    // 9. Verify table tag references are cleaned up after vacuum
    let table_tags = meta.get_object_tags(&tenant, &table_object).await?;
    assert!(
        table_tags.is_empty(),
        "table tag refs should be cleaned up after vacuum"
    );

    // 10. Tag definition should still exist (only references are cleaned)
    let tag = meta.get_tag(&tag_ident).await?;
    assert!(tag.is_some(), "tag definition should still exist");

    // Cleanup: drop the tag
    let _ = meta.drop_tag(&tag_ident).await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_dropped_table_clean_policies() -> anyhow::Result<()> {
    use databend_common_meta_app::data_mask::MaskPolicyIdTableId;
    use databend_common_meta_app::data_mask::MaskPolicyTableIdIdent;
    use databend_common_meta_app::row_access_policy::RowAccessPolicyTableIdIdent;
    use databend_common_meta_app::row_access_policy::row_access_policy_table_id_ident::RowAccessPolicyIdTableId;

    // 1. Prepare local meta service
    let meta = new_local_meta().await;
    let endpoints = meta.inner().endpoints.clone();

    // Modify config to use local meta store
    let mut ee_setup = EESetup::new();
    let config = ee_setup.config_mut();
    config.meta.endpoints = endpoints.clone();

    // 2. Setup test fixture by using local meta store
    let fixture = TestFixture::setup_with_custom(ee_setup).await?;

    // Adjust retention period to 0, so that dropped tables will be vacuumed immediately
    let session = fixture.default_session();
    session.get_settings().set_data_retention_time_in_days(0)?;

    // Enable row access policy feature
    fixture
        .execute_command("set global enable_experimental_row_access_policy = 1")
        .await?;

    // 3. Prepare test db and table
    let ctx = fixture.new_query_ctx().await?;
    let db_name = "test_vacuum_clean_policies";
    let tbl_name = "t";
    fixture
        .execute_command(format!("create database {db_name}").as_str())
        .await?;
    fixture
        .execute_command(
            format!("create table {db_name}.{tbl_name} (id int, name string, email string)")
                .as_str(),
        )
        .await?;

    // 4. Create masking policies and row access policy
    fixture
        .execute_command(
            "CREATE MASKING POLICY email_mask AS (val STRING) RETURNS STRING -> CASE WHEN current_role() = 'admin' THEN val ELSE '***' END",
        )
        .await?;

    fixture
        .execute_command(
            "CREATE MASKING POLICY name_mask AS (val STRING) RETURNS STRING -> CASE WHEN current_role() = 'admin' THEN val ELSE 'REDACTED' END",
        )
        .await?;

    fixture
        .execute_command(
            "CREATE ROW ACCESS POLICY row_filter AS (id int) RETURNS boolean -> current_role() = 'admin' OR id > 0",
        )
        .await?;

    // 5. Apply policies to table columns
    fixture
        .execute_command(
            format!(
                "ALTER TABLE {db_name}.{tbl_name} MODIFY COLUMN email SET MASKING POLICY email_mask"
            )
            .as_str(),
        )
        .await?;

    fixture
        .execute_command(
            format!(
                "ALTER TABLE {db_name}.{tbl_name} MODIFY COLUMN name SET MASKING POLICY name_mask"
            )
            .as_str(),
        )
        .await?;

    fixture
        .execute_command(
            format!("ALTER TABLE {db_name}.{tbl_name} ADD ROW ACCESS POLICY row_filter ON (id)")
                .as_str(),
        )
        .await?;

    // 6. Get table ID and verify policy references exist
    let tenant = ctx.get_tenant();
    let table = ctx
        .get_default_catalog()?
        .get_table(&tenant, db_name, tbl_name)
        .await?;
    let table_id = table.get_id();

    // Get policy IDs from table metadata
    let table_meta = table.get_table_info().meta.clone();

    // Verify masking policy references exist
    assert!(
        !table_meta.column_mask_policy_columns_ids.is_empty(),
        "masking policy references should exist after applying policies"
    );

    // Verify row access policy reference exists
    assert!(
        table_meta.row_access_policy_columns_ids.is_some(),
        "row access policy reference should exist after applying policy"
    );

    let mask_policy_ids: Vec<u64> = table_meta
        .column_mask_policy_columns_ids
        .values()
        .map(|policy_map| policy_map.policy_id)
        .collect();

    let row_policy_id = table_meta
        .row_access_policy_columns_ids
        .as_ref()
        .unwrap()
        .policy_id;

    // Verify policy references in meta store
    for policy_id in &mask_policy_ids {
        let mask_policy_key =
            MaskPolicyTableIdIdent::new_generic(tenant.clone(), MaskPolicyIdTableId {
                policy_id: *policy_id,
                table_id,
            });
        let v = meta.get_pb(&mask_policy_key).await?;
        assert!(
            v.is_some(),
            "masking policy reference should exist in meta store"
        );
    }

    let row_policy_key =
        RowAccessPolicyTableIdIdent::new_generic(tenant.clone(), RowAccessPolicyIdTableId {
            policy_id: row_policy_id,
            table_id,
        });
    let v = meta.get_pb(&row_policy_key).await?;
    assert!(
        v.is_some(),
        "row access policy reference should exist in meta store"
    );

    // 7. Drop database (this will mark both database and table as dropped)
    fixture
        .execute_command(format!("drop database {db_name}").as_str())
        .await?;

    // 8. Vacuum dropped tables
    fixture.execute_command("vacuum drop table").await?;

    // 9. Ensure that policy references are cleaned up
    for policy_id in &mask_policy_ids {
        let mask_policy_key =
            MaskPolicyTableIdIdent::new_generic(tenant.clone(), MaskPolicyIdTableId {
                policy_id: *policy_id,
                table_id,
            });
        let v = meta.get_pb(&mask_policy_key).await?;
        assert!(
            v.is_none(),
            "masking policy reference should be cleaned up after vacuum"
        );
    }

    let row_policy_key =
        RowAccessPolicyTableIdIdent::new_generic(tenant.clone(), RowAccessPolicyIdTableId {
            policy_id: row_policy_id,
            table_id,
        });
    let v = meta.get_pb(&row_policy_key).await?;
    assert!(
        v.is_none(),
        "row access policy reference should be cleaned up after vacuum"
    );

    Ok(())
}
