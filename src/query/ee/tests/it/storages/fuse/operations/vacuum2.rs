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
use std::sync::Arc;
use std::time::Duration;

use databend_common_catalog::session_type::SessionType;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::schema::CreateTableCloneMeta;
use databend_common_meta_app::schema::CreateTableIndexReq;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::CreateTableTagReq;
use databend_common_meta_app::schema::LeastVisibleTime;
use databend_common_meta_app::schema::OPT_KEY_CLONE_GROUP_ID;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::TableLvtCheck;
use databend_common_meta_app::schema::TableNameIdent;
use databend_common_meta_app::schema::UpdateTableMetaReq;
use databend_common_meta_app::schema::least_visible_time_ident::LeastVisibleTimeIdent;
use databend_common_sql::plans::VacuumTablesPlan;
use databend_common_storage::DataOperator;
use databend_common_storage::FaultInjection;
use databend_common_storage::FaultKind;
use databend_common_storage::FaultOp;
use databend_common_storage::FaultRule;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::FuseCaches;
use databend_common_storages_fuse::io::InvertedIndexUserDictionary;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_common_storages_fuse::io::SegmentsIO;
use databend_common_storages_fuse::io::TableMetaLocationGenerator;
use databend_common_storages_fuse::io::snapshot_history;
use databend_enterprise_features::vacuum::VacuumMode;
use databend_enterprise_query::storages::fuse::operations::vacuum_table_v2::do_vacuum2;
use databend_enterprise_query::table_ref::RealTableRefHandler;
use databend_enterprise_query::test_kits::context::EESetup;
use databend_meta_client::types::MatchSeq;
use databend_query::interpreters::Interpreter;
use databend_query::interpreters::VacuumTablesInterpreter;
use databend_query::sessions::QueryContext;
use databend_query::sessions::TableContext;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::execute_command;
use databend_query::test_kits::expects_ok;
use databend_query::test_kits::query_count;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_io::dedup_file_locations;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::try_extract_uuid_v7_timestamp_from_path;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_USER_DICTIONARY_LOCATION;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use futures::TryStreamExt;

async fn table_storage_files(
    ctx: &QueryContext,
    db_name: &str,
    table_name: &str,
) -> Result<Vec<String>> {
    let tenant = ctx.get_tenant();
    let catalog = ctx.get_default_catalog()?;
    let table = catalog.get_table(&tenant, db_name, table_name).await?;
    let database = catalog.get_database(&tenant, db_name).await?;
    let table_path = format!(
        "{}/{}/",
        database.get_db_info().database_id.db_id,
        table.get_id()
    );

    let operator = DataOperator::instance().operator();
    let mut lister = operator.lister_with(&table_path).recursive(true).await?;
    let mut files = Vec::new();
    while let Some(entry) = lister.try_next().await? {
        if entry.metadata().is_file() {
            files.push(entry.path().to_string());
        }
    }
    Ok(files)
}

async fn assert_only_current_snapshot_files(
    ctx: &QueryContext,
    db_name: &str,
    table_name: &str,
) -> Result<()> {
    let files = table_storage_files(ctx, db_name, table_name).await?;

    // Vacuum keeps the current snapshot and its location hint.
    assert_eq!(files.len(), 2);
    assert!(files.iter().any(|path| path.contains("/_ss/")));
    assert!(
        files
            .iter()
            .any(|path| path.contains("last_snapshot_location_hint_v2"))
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_table_command() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;

    let database = "vacuum_table_db";
    let table = "t";
    for statement in [
        format!("create database {database}"),
        format!("create table {database}.{table} (c int) as select 1"),
        format!("insert into {database}.{table} values (2)"),
        format!("truncate table {database}.{table}"),
    ] {
        fixture.execute_command(&statement).await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    assert!(table_storage_files(&ctx, database, table).await?.len() > 2);

    fixture
        .execute_command(&format!("vacuum table {database}.{table}"))
        .await?;
    assert_only_current_snapshot_files(&ctx, database, table).await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum2_protects_dictionaries_from_refreshed_owner() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture.enable_experimental_clone_table()?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    for sql in [
        format!("CREATE TABLE {db}.dict_source(c STRING)"),
        format!("INSERT INTO {db}.dict_source VALUES ('old')"),
        format!("CREATE TABLE {db}.dict_clone CLONE {db}.dict_source"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_catalog("default").await?;
    for name in ["dict_source", "dict_clone"] {
        // Keep the pre-DDL object: VACUUM must refresh both its GC root and the
        // dictionary references, for an ordinary owner as well as a clone.
        let stale = catalog.get_table(&ctx.get_tenant(), &db, name).await?;
        let fuse = FuseTable::try_from_table(stale.as_ref())?;
        let location = InvertedIndexUserDictionary::try_new(b"AI,noun,AI\n".to_vec())?
            .upload(fuse)
            .await?;
        catalog
            .create_table_index(CreateTableIndexReq {
                create_option: CreateOption::Create,
                table_id: stale.get_id(),
                tenant: ctx.get_tenant(),
                name: "japanese_idx".into(),
                column_ids: vec![0],
                sync_creation: false,
                options: [
                    ("tokenizer".to_string(), "japanese".to_string()),
                    (
                        INVERTED_INDEX_OPT_USER_DICTIONARY_LOCATION.to_string(),
                        location.clone(),
                    ),
                ]
                .into(),
                index_type: TableIndexType::Inverted,
            })
            .await?;
        fixture
            .execute_command(&format!("INSERT INTO {db}.{name} VALUES ('new')"))
            .await?;
        let latest = catalog.get_table(&ctx.get_tenant(), &db, name).await?;
        let snapshot = FuseTable::try_from_table(latest.as_ref())?
            .read_table_snapshot()
            .await?
            .unwrap();
        assert!(
            snapshot.timestamp.unwrap()
                > try_extract_uuid_v7_timestamp_from_path(&location)?.unwrap()
        );

        do_vacuum2(stale.as_ref(), ctx.clone(), VacuumMode::Explicit {
            respect_flash_back: true,
        })
        .await?;
        let latest = catalog.get_table(&ctx.get_tenant(), &db, name).await?;
        assert_eq!(
            latest.get_table_info().meta.indexes["japanese_idx"].options
                [INVERTED_INDEX_OPT_USER_DICTIONARY_LOCATION],
            location
        );
        assert!(
            fuse.get_operator_ref().exists(&location).await?,
            "VACUUM removed the active dictionary of {name}: {location}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_table_reports_a_failed_delete() -> anyhow::Result<()> {
    // A vacuum that cannot delete an object must say so, not report success and leave the
    // object behind unnoticed (the shape of #14043).
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;

    let database = "vacuum_fault_db";
    let table = "t";
    for statement in [
        format!("create database {database}"),
        format!("create table {database}.{table} (c int) as select 1"),
        format!("insert into {database}.{table} values (2)"),
        format!("truncate table {database}.{table}"),
    ] {
        fixture.execute_command(&statement).await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    let files_before = table_storage_files(&ctx, database, table).await?;

    // Scope the fault to this table so other tests in the process are unaffected.
    let tenant = ctx.get_tenant();
    let catalog = ctx.get_catalog("default").await?;
    let fuse_table = catalog.get_table(&tenant, database, table).await?;
    let prefix = FuseTable::try_from_table(fuse_table.as_ref())?
        .meta_location_generator()
        .prefix()
        .to_string();
    let fault = FaultInjection::install(FaultRule::new(
        FaultOp::Delete,
        format!("{prefix}/_sg/"),
        FaultKind::Permanent,
    ));
    let result = fixture
        .execute_command(&format!("vacuum table {database}.{table}"))
        .await;
    let hits = fault.hits();
    fault.remove();

    assert!(hits >= 1, "the vacuum never tried to delete a segment");
    let err = result.expect_err("vacuum must fail when a delete fails");
    assert_ne!(err.code(), ErrorCode::UNWIND_ERROR, "must not panic: {err}");

    // The segments it could not delete are still there, and a later vacuum finishes the job.
    let files_after = table_storage_files(&ctx, database, table).await?;
    assert!(
        files_after.iter().any(|f| f.contains("_sg/")),
        "a failed delete must leave the object in place: before {files_before:?}, after {files_after:?}"
    );
    fixture
        .execute_command(&format!("vacuum table {database}.{table}"))
        .await?;
    assert_only_current_snapshot_files(&ctx, database, table).await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_table_purge_uses_vacuum2() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;

    let database = "optimize_purge_db";
    let table = "t";
    for statement in [
        format!("create database {database}"),
        format!("create table {database}.{table} (c int) as select 1"),
        format!("insert into {database}.{table} values (2)"),
        format!("truncate table {database}.{table}"),
    ] {
        fixture.execute_command(&statement).await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    assert!(table_storage_files(&ctx, database, table).await?.len() > 2);

    fixture
        .execute_command(&format!("optimize table {database}.{table} purge"))
        .await?;
    assert_only_current_snapshot_files(&ctx, database, table).await?;

    Ok(())
}

// NOTE: SHOULD specify flavor = "multi_thread", otherwise query execution might be hanged
#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_tables_commands() -> anyhow::Result<()> {
    let ee_setup = EESetup::new();
    let fixture = TestFixture::setup_with_custom(ee_setup).await?;
    let session = fixture.default_session();
    session.get_settings().set_data_retention_time_in_days(0)?;

    let ctx = fixture.new_query_ctx().await?;
    let setup_statements = [
        // Create Fuse and non-Fuse tables in a named database.
        "create database db1",
        "create table db1.t1 (c int) as select 1",
        "insert into db1.t1 values (1)",
        "truncate table db1.t1",
        "create table db1.t2 (c int) engine = memory as select 1",
        "truncate table db1.t2",
        // Create Fuse and non-Fuse tables in the default database.
        "create table default.t1 (c int) as select 1",
        "insert into default.t1 values (1)",
        "truncate table default.t1",
        "create table default.t2 (c int) engine = memory as select 1",
        "truncate table default.t2",
    ];

    for statement in setup_statements {
        fixture.execute_command(statement).await?;
    }

    assert!(table_storage_files(&ctx, "db1", "t1").await?.len() > 2);
    assert!(table_storage_files(&ctx, "default", "t1").await?.len() > 2);

    // A scoped command vacuums only the selected database and skips non-Fuse tables.
    fixture.execute_command("vacuum tables from db1").await?;
    assert_only_current_snapshot_files(&ctx, "db1", "t1").await?;
    assert!(table_storage_files(&ctx, "default", "t1").await?.len() > 2);

    // The unscoped command processes all non-system databases.
    fixture.execute_command("vacuum tables").await?;
    assert_only_current_snapshot_files(&ctx, "default", "t1").await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_tables_propagates_query_abort() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;

    let database = "vacuum_abort_db";
    for statement in [
        format!("create database {database}"),
        format!("create table {database}.t1 (c int) as select 1"),
        format!("insert into {database}.t1 values (2)"),
        format!("truncate table {database}.t1"),
        format!("create table {database}.t2 (c int) as select 1"),
        format!("insert into {database}.t2 values (2)"),
        format!("truncate table {database}.t2"),
    ] {
        fixture.execute_command(&statement).await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    for table in ["t1", "t2"] {
        assert!(table_storage_files(&ctx, database, table).await?.len() > 2);
    }

    ctx.get_current_session()
        .force_kill_query(ErrorCode::AbortedQuery("cancel batch vacuum"));
    let result = VacuumTablesInterpreter::try_create(ctx.clone(), VacuumTablesPlan {
        catalog: "default".to_string(),
        database: Some(database.to_string()),
    })?
    .execute2()
    .await;

    match result {
        Err(error) => assert_eq!(error.code(), ErrorCode::ABORTED_QUERY),
        Ok(_) => panic!("batch vacuum must propagate query cancellation"),
    }
    for table in ["t1", "t2"] {
        assert!(
            table_storage_files(&ctx, database, table).await?.len() > 2,
            "batch vacuum must stop without processing remaining tables after cancellation"
        );
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_table_preserves_tagged_snapshot() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    RealTableRefHandler::init()?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;

    let database = "vacuum_tag_db";
    let table = "t";
    for statement in [
        "set enable_experimental_table_ref=1".to_string(),
        format!("create database {database}"),
        format!("create table {database}.{table} (c int)"),
        format!("insert into {database}.{table} values (1), (2)"),
        format!("alter table {database}.{table} create tag before_vacuum"),
        format!("truncate table {database}.{table}"),
        format!("insert into {database}.{table} values (3)"),
        format!("vacuum table {database}.{table}"),
    ] {
        fixture.execute_command(&statement).await?;
    }

    let tagged_stream = fixture
        .execute_query(&format!(
            "select c from {database}.{table} at (tag => \"before_vacuum\")"
        ))
        .await?;
    let tagged_blocks: Vec<DataBlock> = tagged_stream.try_collect().await?;
    assert_eq!(
        tagged_blocks.iter().map(DataBlock::num_rows).sum::<usize>(),
        2,
        "vacuum must preserve data referenced only by a live table tag"
    );

    let current_stream = fixture
        .execute_query(&format!("select c from {database}.{table}"))
        .await?;
    let current_blocks: Vec<DataBlock> = current_stream.try_collect().await?;
    assert_eq!(
        current_blocks
            .iter()
            .map(DataBlock::num_rows)
            .sum::<usize>(),
        1
    );

    Ok(())
}

/// Segment zone map files are swept like segments: the gc root's and tagged
/// snapshots' files stay, older ones go, and nothing stays once no snapshot
/// points at a zone map. Each recluster round builds one zone map.
#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_table_keeps_referenced_segment_zone_map() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    RealTableRefHandler::init()?;
    let settings = fixture.default_session().get_settings();
    settings.set_data_retention_time_in_days(0)?;
    for (name, value) in [
        ("enable_compact_after_write", "0"),
        // With one block per segment every segment is full, and threshold 0
        // refreshes the zone map after every recluster round.
        ("segment_zone_map_full_segment_threshold", "0"),
        ("enable_experimental_table_ref", "1"),
    ] {
        settings.set_setting(name.to_string(), value.to_string())?;
    }

    // Two overlapping inserts give each recluster round one block to merge.
    let database = "vacuum_zm_db";
    let table = "t";
    for statement in [
        format!("create database {database}"),
        format!("create table {database}.{table} (c int) cluster by (c) block_per_segment = 1"),
        format!("insert into {database}.{table} values (1), (3)"),
        format!("insert into {database}.{table} values (2), (4)"),
        format!("optimize table {database}.{table} recluster"),
        format!("insert into {database}.{table} values (11), (13)"),
        format!("insert into {database}.{table} values (12), (14)"),
        format!("optimize table {database}.{table} recluster"),
        format!("alter table {database}.{table} create tag eight_rows"),
        format!("insert into {database}.{table} values (21), (23)"),
        format!("insert into {database}.{table} values (22), (24)"),
        format!("optimize table {database}.{table} recluster"),
    ] {
        fixture.execute_command(&statement).await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    let segment_zone_map_files = |files: Vec<String>| {
        files
            .into_iter()
            .filter(|path| path.contains("/_zm/"))
            .collect::<Vec<_>>()
    };
    let current_zone_map = || async {
        let stream = fixture
            .execute_query(&format!(
                "select segment_zone_map_location from fuse_snapshot('{database}', '{table}') \
                 order by timestamp desc limit 1"
            ))
            .await?;
        let blocks: Vec<DataBlock> = stream.try_collect().await?;
        let location = blocks[0].get_by_offset(0).index(0).unwrap().to_owned();
        Ok::<_, ErrorCode>(location.as_string().cloned())
    };

    // One zone map per recluster round.
    let files = table_storage_files(&ctx, database, table).await?;
    assert_eq!(segment_zone_map_files(files).len(), 3);
    let head_zone_map = current_zone_map()
        .await?
        .expect("head points at a zone map");

    fixture
        .execute_command(&format!("vacuum table {database}.{table}"))
        .await?;
    // The head's and the tagged snapshot's zone maps survive.
    let files = segment_zone_map_files(table_storage_files(&ctx, database, table).await?);
    assert_eq!(files.len(), 2);
    assert!(files.iter().any(|path| path.ends_with(&head_zone_map)));
    assert_eq!(
        current_zone_map().await?.as_deref(),
        Some(head_zone_map.as_str())
    );

    // The surviving zone maps still prune correctly.
    let stream = fixture
        .execute_query(&format!(
            "select c from {database}.{table} where c >= 12 order by c"
        ))
        .await?;
    let blocks: Vec<DataBlock> = stream.try_collect().await?;
    assert_eq!(blocks.iter().map(DataBlock::num_rows).sum::<usize>(), 7);
    let stream = fixture
        .execute_query(&format!(
            "select c from {database}.{table} at (tag => \"eight_rows\") where c >= 12"
        ))
        .await?;
    let blocks: Vec<DataBlock> = stream.try_collect().await?;
    assert_eq!(blocks.iter().map(DataBlock::num_rows).sum::<usize>(), 3);

    // Without the tag and after a truncate, no snapshot points at a zone map.
    for statement in [
        format!("alter table {database}.{table} drop tag eight_rows"),
        format!("truncate table {database}.{table}"),
        format!("vacuum table {database}.{table}"),
    ] {
        fixture.execute_command(&statement).await?;
    }
    assert_eq!(current_zone_map().await?, None);
    let files = table_storage_files(&ctx, database, table).await?;
    assert!(segment_zone_map_files(files).is_empty());

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_all_command() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;

    let database = "vacuum_all_db";
    fixture
        .execute_command(&format!("create database {database}"))
        .await?;
    fixture
        .execute_command(&format!(
            "create table {database}.active (c int) as select 1"
        ))
        .await?;
    fixture
        .execute_command(&format!("insert into {database}.active values (2)"))
        .await?;
    fixture
        .execute_command(&format!("truncate table {database}.active"))
        .await?;
    fixture
        .execute_command(&format!(
            "create table {database}.dropped (c int) as select 1"
        ))
        .await?;

    let ctx = fixture.new_query_ctx().await?;
    let tenant = ctx.get_tenant();
    let dropped = ctx
        .get_default_catalog()?
        .get_table(&tenant, database, "dropped")
        .await?;
    let dropped = FuseTable::try_from_table(dropped.as_ref())?;
    let dropped_operator = dropped.get_operator();
    let mut dropped_prefix =
        FuseTable::parse_storage_prefix_from_table_info(dropped.get_table_info())?;
    dropped_prefix.push('/');
    assert!(
        !dropped_operator
            .list_with(&dropped_prefix)
            .recursive(true)
            .await?
            .is_empty()
    );

    fixture
        .execute_command(&format!("drop table {database}.dropped"))
        .await?;
    fixture.execute_command("vacuum all").await?;

    assert_only_current_snapshot_files(&ctx, database, "active").await?;
    assert!(
        dropped_operator
            .list_with(&dropped_prefix)
            .recursive(true)
            .await?
            .is_empty()
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum2_respect_flash_back_selects_lvt_snapshot() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(1)?;
    fixture.create_default_database().await?;

    let db_name = fixture.default_db_name();
    let tbl_name = "t_respect_flash_back";
    fixture
        .execute_command(&format!("create table {db_name}.{tbl_name} (c int)"))
        .await?;

    for value in 1..=4 {
        fixture
            .execute_command(&format!(
                "insert into {db_name}.{tbl_name} values ({value})"
            ))
            .await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let table = catalog
        .get_table(&ctx.get_tenant(), &db_name, tbl_name)
        .await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let latest_location = fuse_table.snapshot_loc().unwrap();
    let snapshot_version = TableMetaLocationGenerator::snapshot_version(&latest_location);
    let snapshots: Vec<_> = snapshot_history(
        &FuseCaches::instance().snapshots,
        fuse_table.get_operator(),
        latest_location,
        snapshot_version,
        fuse_table.meta_location_generator().clone(),
    )
    .try_collect()
    .await?;
    assert_eq!(snapshots.len(), 4);

    // Start with S4 -> S3 -> S2 -> S1, then flash back to S2. Object
    // listing still sees S4 and S3, but the current chain is S2 -> S1.
    let lvt_snapshot = &snapshots[0].0;
    let abandoned_gc_root = &snapshots[1].0;
    let flashback_snapshot = &snapshots[2].0;
    fixture
        .execute_command(&format!(
            "alter table {db_name}.{tbl_name} flashback to (snapshot => '{}')",
            flashback_snapshot.snapshot_id.simple()
        ))
        .await?;

    let table_ctx: Arc<dyn TableContext> = ctx;
    let table = catalog
        .get_table(&table_ctx.get_tenant(), &db_name, tbl_name)
        .await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let current_snapshot = fuse_table.read_table_snapshot().await?.unwrap();
    assert_eq!(current_snapshot.snapshot_id, flashback_snapshot.snapshot_id);

    // Fix LVT at S4. The persisted LVT is monotonic, so set_lvt() keeps this
    // value even though the current snapshot is S2.
    catalog
        .set_table_lvt(
            &LeastVisibleTimeIdent::new(table_ctx.get_tenant(), fuse_table.get_id()),
            &LeastVisibleTime::new(lvt_snapshot.timestamp.unwrap()),
        )
        .await?;

    // Without flashback protection, object listing uses S4 as the anchor and
    // selects its predecessor S3, which belongs to the abandoned branch.
    let selection = fuse_table
        .prepare_snapshot_gc_selection(
            &table_ctx,
            VacuumMode::Explicit {
                respect_flash_back: false,
            },
            &LeastVisibleTime::new(lvt_snapshot.timestamp.unwrap()),
        )
        .await?
        .expect("S3 should be selected as the GC root");
    assert_eq!(selection.gc_root.snapshot_id, abandoned_gc_root.snapshot_id);

    // With flashback protection, vacuum walks the current committed chain from
    // S2. It selects S2 and does not use a snapshot from the abandoned branch.
    let selection = fuse_table
        .prepare_snapshot_gc_selection(
            &table_ctx,
            VacuumMode::Explicit {
                respect_flash_back: true,
            },
            &LeastVisibleTime::new(lvt_snapshot.timestamp.unwrap()),
        )
        .await?
        .expect("S2 should be selected as the GC root");
    assert_eq!(
        selection.gc_root.snapshot_id,
        flashback_snapshot.snapshot_id
    );
    assert_eq!(selection.gc_root.timestamp, flashback_snapshot.timestamp);
    Ok(())
}

async fn inverted_index_locations(table: &FuseTable) -> Result<HashSet<String>> {
    let Some(snapshot) = table.read_table_snapshot().await? else {
        return Ok(HashSet::new());
    };
    let reader = SegmentInfoReader::new(table.get_operator(), table.schema());
    let mut locations = HashSet::new();
    for (location, ver) in &snapshot.segments {
        let segment = reader
            .read(&(location.clone(), *ver), &CachePolicy::BYPASS)
            .await?;
        for block in segment.block_metas()? {
            locations.extend(
                block
                    .inverted_index_metas
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .map(|meta| meta.location.0.clone()),
            );
        }
    }
    Ok(locations)
}

async fn setup_clone_gc_test(source: &str, cloned: &str) -> anyhow::Result<TestFixture> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture.enable_experimental_clone_table()?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    for sql in [
        format!("CREATE TABLE {db}.{source}(c INT)"),
        format!("INSERT INTO {db}.{source} VALUES (1)"),
        format!("CREATE TABLE {db}.{cloned} CLONE {db}.{source}"),
    ] {
        fixture.execute_command(&sql).await?;
    }
    Ok(fixture)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum2_preserves_clone_only_inverted_index() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture.enable_experimental_clone_table()?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    for sql in [
        format!("CREATE TABLE {db}.index_source(c STRING)"),
        format!("INSERT INTO {db}.index_source VALUES ('clone-only token')"),
        format!("CREATE INVERTED INDEX idx ON {db}.index_source(c)"),
        format!("REFRESH INVERTED INDEX idx ON {db}.index_source"),
        format!("CREATE TABLE {db}.index_clone CLONE {db}.index_source"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let source = catalog.get_table(&tenant, &db, "index_source").await?;
    let source = FuseTable::try_from_table(source.as_ref())?;
    let index_locations = inverted_index_locations(source).await?;
    assert!(!index_locations.is_empty());
    for sql in [
        format!("TRUNCATE TABLE {db}.index_source"),
        format!("INSERT INTO {db}.index_source VALUES ('source replacement')"),
        format!("VACUUM TABLE {db}.index_source"),
    ] {
        fixture.execute_command(&sql).await?;
    }
    for location in &index_locations {
        assert!(
            source.get_operator_ref().exists(location).await?,
            "source VACUUM removed clone-owned inverted index {location}"
        );
    }
    fixture
        .execute_command(&format!("VACUUM TABLE {db}.index_clone"))
        .await?;
    for location in &index_locations {
        assert!(
            source.get_operator_ref().exists(location).await?,
            "clone VACUUM crossed into the source inverted-index prefix: {location}"
        );
    }

    // The dedicated dropped-index cleanup bypasses VACUUM TABLE's segment protection. It must
    // defer the entire index version while a clone can still use it, including its retry marker.
    fixture
        .execute_command(&format!("DROP INVERTED INDEX idx ON {db}.index_source"))
        .await?;
    let cleanup =
        format!("SELECT count() FROM fuse_vacuum_drop_inverted_index('{db}', 'index_source')");
    fixture.execute_command(&cleanup).await?;
    assert!(
        catalog
            .list_marked_deleted_table_indexes(&tenant, Some(source.get_id()))
            .await?
            .table_indexes
            .contains_key(&source.get_id())
    );
    for location in &index_locations {
        assert!(source.get_operator_ref().exists(location).await?);
    }

    // SQLLogic covers same-name replacement and transitive references. Here only check the
    // physical files and retry marker after the last definition is dropped on a still-live clone.
    fixture
        .execute_command(&format!("DROP INVERTED INDEX idx ON {db}.index_clone"))
        .await?;
    fixture.execute_command(&cleanup).await?;
    for location in &index_locations {
        assert!(!source.get_operator_ref().exists(location).await?);
    }
    assert!(
        catalog
            .list_marked_deleted_table_indexes(&tenant, Some(source.get_id()))
            .await?
            .table_indexes
            .is_empty()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_first_clone_invalidates_pre_group_vacuum_after_flashback() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture.enable_experimental_clone_table()?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!("CREATE TABLE {db}.source(c INT) AS SELECT 1"))
        .await?;
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let first = catalog.get_table(&tenant, &db, "source").await?;
    let first = FuseTable::try_from_table(first.as_ref())?;
    let first_location = first.snapshot_loc().unwrap();
    let first_snapshot = first.read_table_snapshot().await?.unwrap();
    fixture
        .execute_command(&format!("INSERT INTO {db}.source VALUES (2)"))
        .await?;

    // Capture a real owner selection and mark while the source has no clone group or LVT.
    let source = catalog.get_table(&tenant, &db, "source").await?;
    let source = FuseTable::try_from_table(source.as_ref())?;
    let ident = LeastVisibleTimeIdent::new(&tenant, source.get_id());
    assert!(catalog.get_table_lvt(&ident).await?.is_none());
    let selection = source
        .prepare_snapshot_gc_selection(
            &(ctx.clone() as Arc<dyn TableContext>),
            VacuumMode::Explicit {
                respect_flash_back: true,
            },
            &LeastVisibleTime::unbounded(),
        )
        .await?
        .unwrap();
    assert!(selection.snapshots_to_gc.contains(&first_location));
    let mut segments = HashSet::new();
    let mut mark = source
        .mark_clone_descendants(ctx.clone(), &catalog, &mut segments, true, 1, |_| {})
        .await?;
    assert!(mark.descendant_ids.is_empty());
    assert!(mark.lvt_updates.is_empty());
    fixture
        .execute_command(&format!(
            "ALTER TABLE {db}.source FLASHBACK TO (SNAPSHOT => '{}')",
            first_snapshot.snapshot_id.simple()
        ))
        .await?;
    assert!(catalog.get_table_lvt(&ident).await?.is_none());
    fixture
        .execute_command(&format!("CREATE TABLE {db}.child CLONE {db}.source"))
        .await?;

    // An installed clone's rescan protects shared data, but its local anchor does not pin the
    // owner's historical snapshot file. First entry must invalidate the pre-group owner mark.
    source
        .mark_new_clone_descendants(ctx.clone(), &catalog, &mut mark, &mut segments, 1, |_| {})
        .await?;
    assert_eq!(mark.descendant_ids.len(), 1);
    assert!(
        first_snapshot
            .segments
            .iter()
            .all(|segment| segments.contains(segment))
    );
    assert!(!mark.protected_snapshots.contains(&first_location));
    assert!(
        catalog
            .get_table_lvt(&ident)
            .await?
            .unwrap()
            .data
            .is_unbounded()
    );
    assert!(
        !catalog
            .set_table_lvts(&tenant, &[(source.get_id(), 0, selection.gc_root_lvt)])
            .await?
    );
    let current = catalog.get_table(&tenant, &db, "source").await?;
    assert_eq!(
        FuseTable::try_from_table(current.as_ref())?.snapshot_loc(),
        Some(first_location.clone())
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_staged_clone_pins_only_selected_root_during_vacuum() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture.enable_experimental_clone_table()?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!("CREATE TABLE {db}.source(c INT) AS SELECT 1"))
        .await?;
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let source = catalog.get_table(&tenant, &db, "source").await?;
    let obsolete = FuseTable::try_from_table(source.as_ref())?
        .snapshot_loc()
        .unwrap();
    for sql in [
        format!("TRUNCATE TABLE {db}.source"),
        format!("INSERT INTO {db}.source VALUES (2)"),
    ] {
        fixture.execute_command(&sql).await?;
    }
    let source = catalog.get_table(&tenant, &db, "source").await?;
    let fuse = FuseTable::try_from_table(source.as_ref())?;
    let pinned_location = fuse.snapshot_loc().unwrap();
    let pinned = fuse.read_table_snapshot().await?.unwrap();
    let mut meta = fuse
        .build_clone_table_meta(
            ctx.clone(),
            source.options()[OPT_KEY_DATABASE_ID].clone(),
            Some(&pinned),
        )
        .await?;
    meta.drop_on = Some(chrono::Utc::now());
    meta.options.insert(
        OPT_KEY_CLONE_GROUP_ID.to_string(),
        source.get_id().to_string(),
    );
    meta.options.insert(
        OPT_KEY_SNAPSHOT_LOCATION.to_string(),
        pinned_location.clone(),
    );
    // Stop after the staged transaction, as if anchor creation failed or the node exited.
    let staged = catalog
        .create_table(CreateTableReq {
            create_option: CreateOption::Create,
            catalog_name: None,
            name_ident: TableNameIdent::new(&tenant, &db, "failed_clone"),
            table_meta: meta,
            source_table_option: None,
            as_dropped: true,
            clone: Some(CreateTableCloneMeta {
                source_table_id: source.get_id(),
                source_table_seq: MatchSeq::Exact(source.get_table_info().ident.seq),
                snapshot_timestamp: pinned.timestamp.unwrap(),
            }),
            materialized_view: None,
            table_properties: None,
            table_partition: None,
        })
        .await?;
    let mut pinned_files = vec![pinned_location.clone()];
    let reader = SegmentInfoReader::new(fuse.get_operator(), fuse.schema());
    for (location, ver) in &pinned.segments {
        let segment = reader
            .read(&(location.clone(), *ver), &CachePolicy::BYPASS)
            .await?;
        pinned_files.push(location.clone());
        pinned_files.extend(
            segment
                .block_metas()?
                .iter()
                .map(|block| block.location.0.clone()),
        );
    }
    // Advancing the source again makes each sweep exercise the placeholder, including its head file.
    for value in [3, 4] {
        fixture
            .execute_command(&format!("TRUNCATE TABLE {db}.source"))
            .await?;
        let truncated = catalog.get_table(&tenant, &db, "source").await?;
        let obsolete_this_round = FuseTable::try_from_table(truncated.as_ref())?
            .snapshot_loc()
            .unwrap();
        assert_ne!(obsolete_this_round, pinned_location);
        fixture
            .execute_command(&format!("INSERT INTO {db}.source VALUES ({value})"))
            .await?;
        let current = catalog.get_table(&tenant, &db, "source").await?;
        let current = FuseTable::try_from_table(current.as_ref())?;
        let mark = current
            .mark_clone_descendants(ctx.clone(), &catalog, &mut HashSet::new(), true, 1, |_| {})
            .await?;
        assert!(
            mark.lvt_updates.is_empty(),
            "a placeholder must not advance its LVT"
        );
        assert!(mark.protected_snapshots.contains(&pinned_location));
        let referenced = current
            .get_snapshot_referenced_segments(ctx.clone(), |_| {})
            .await?
            .unwrap();
        assert!(
            pinned
                .segments
                .iter()
                .all(|segment| referenced.contains(segment))
        );
        assert!(fuse.get_operator_ref().exists(&obsolete_this_round).await?);
        do_vacuum2(current, ctx.clone(), VacuumMode::Explicit {
            respect_flash_back: true,
        })
        .await?;
        assert!(
            !fuse.get_operator_ref().exists(&obsolete_this_round).await?,
            "VACUUM must reclaim the obsolete snapshot in round {value}"
        );
        assert!(
            !fuse.get_operator_ref().exists(&obsolete).await?,
            "VACUUM must actually reclaim history"
        );
        for path in &pinned_files {
            assert!(
                fuse.get_operator_ref().exists(path).await?,
                "removed placeholder reference {path}"
            );
        }
    }
    assert!(
        catalog
            .get_table_lvt(&LeastVisibleTimeIdent::new(&tenant, staged.table_id))
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum2_rejects_published_clone_non_local_head() -> anyhow::Result<()> {
    let fixture = setup_clone_gc_test("source", "owner").await?;
    let db = fixture.default_db_name();
    for sql in [
        format!("CREATE TABLE {db}.leaf CLONE {db}.owner"),
        format!("TRUNCATE TABLE {db}.owner"),
        format!("INSERT INTO {db}.owner VALUES (2)"),
    ] {
        fixture.execute_command(&sql).await?;
    }
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let source = catalog.get_table(&tenant, &db, "source").await?;
    let source_location = FuseTable::try_from_table(source.as_ref())?
        .snapshot_loc()
        .unwrap();
    let (prefix, name) = source_location.rsplit_once('/').unwrap();
    let missing_location = format!("{prefix}/missing_{name}");
    let owner = catalog.get_table(&tenant, &db, "owner").await?;
    let leaf = catalog.get_table(&tenant, &db, "leaf").await?;
    let expected_prefix = FuseTable::try_from_table(leaf.as_ref())?
        .meta_location_generator()
        .snapshot_location_prefix()
        .to_string();
    let ids = [source.get_id(), owner.get_id(), leaf.get_id()];
    let observed_lvts = catalog.mget_table_lvts(&tenant, &ids).await?;
    let mut files = Vec::new();
    for name in ["source", "owner", "leaf"] {
        files.extend(table_storage_files(&ctx, &db, name).await?);
    }
    let operator = FuseTable::try_from_table(source.as_ref())?.get_operator();
    assert!(operator.exists(&source_location).await?);
    assert!(!operator.exists(&missing_location).await?);

    // The owner is not the clone-group root. Both IDs must be reported accurately, without
    // relying on the owner-derived TableInfo.desc used to instantiate each descendant.
    assert_ne!(source.get_id(), owner.get_id());
    for location in [source_location, missing_location] {
        let leaf = catalog.get_table(&tenant, &db, "leaf").await?;
        let info = leaf.get_table_info();
        let mut meta = info.meta.clone();
        assert!(meta.drop_on.is_none());
        meta.options
            .insert(OPT_KEY_SNAPSHOT_LOCATION.to_string(), location.clone());
        catalog
            .update_single_table_meta(
                &tenant,
                UpdateTableMetaReq {
                    table_id: leaf.get_id(),
                    seq: MatchSeq::Exact(info.ident.seq),
                    new_table_meta: meta,
                    base_snapshot_location: FuseTable::try_from_table(leaf.as_ref())?
                        .snapshot_loc(),
                    lvt_check: None,
                },
                info,
            )
            .await?;
        let owner = catalog.get_table(&tenant, &db, "owner").await?;
        let error = do_vacuum2(
            FuseTable::try_from_table(owner.as_ref())?,
            fixture.new_query_ctx().await?,
            VacuumMode::Explicit {
                respect_flash_back: true,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), ErrorCode::INTERNAL);
        for expected in [
            format!("clone descendant {}", leaf.get_id()),
            format!("clone group {}", source.get_id()),
            format!("VACUUM of table {}", owner.get_id()),
            format!("head: {location}"),
            format!("expected snapshot prefix: {expected_prefix}"),
        ] {
            assert!(error.message().contains(&expected), "{error}");
        }
        // Even a missing non-local head must fail before object IO, LVT publication or sweep.
        assert_eq!(catalog.mget_table_lvts(&tenant, &ids).await?, observed_lvts);
        let operator = DataOperator::instance().operator();
        for path in &files {
            assert!(operator.exists(path).await?, "VACUUM removed {path}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_clone_tag_scan_after_lvt_publication() -> anyhow::Result<()> {
    let fixture = setup_clone_gc_test("tag_source", "tag_clone").await?;
    let database = fixture.default_db_name();
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let cloned = catalog.get_table(&tenant, &database, "tag_clone").await?;
    let cloned = FuseTable::try_from_table(cloned.as_ref())?;
    let tag_location = cloned.snapshot_loc().unwrap();
    let tag_snapshot = cloned.read_table_snapshot().await?.unwrap();
    fixture
        .execute_command(&format!("TRUNCATE TABLE {database}.tag_clone"))
        .await?;
    // Descendant marking intentionally ignores a VACUUM caller's session retention. Use a
    // table-level policy so this test reaches the late-tag race with only the empty head marked.
    fixture
        .execute_command(&format!(
            "ALTER TABLE {database}.tag_clone SET OPTIONS(\
             data_retention_num_snapshots_to_keep = 1)"
        ))
        .await?;

    let source = catalog.get_table(&tenant, &database, "tag_source").await?;
    let source = FuseTable::try_from_table(source.as_ref())?;
    let mut segments = HashSet::new();
    let mut mark = source
        .mark_clone_descendants(ctx.clone(), &catalog, &mut segments, true, 1, |_| {})
        .await?;
    assert!(
        segments.is_empty(),
        "the marked head has no tag-only segments"
    );

    // Deterministically publish a historical tag between root mark and LVT publication.
    let cloned = catalog.get_table(&tenant, &database, "tag_clone").await?;
    catalog
        .create_table_tag(CreateTableTagReq {
            tenant: tenant.clone(),
            table_id: cloned.get_id(),
            seq: MatchSeq::Exact(cloned.get_table_info().ident.seq),
            tag_name: "late_tag".to_string(),
            snapshot_loc: tag_location.clone(),
            expire_at: None,
            lvt_check: TableLvtCheck {
                time: tag_snapshot.timestamp.unwrap(),
                touch: false,
            },
        })
        .await?;
    // A staged clone created in this window must protect both the selected snapshot file and
    // its segments. Leave it without an anchor so the rescan exercises the placeholder too.
    let mut meta = FuseTable::try_from_table(cloned.as_ref())?
        .build_clone_table_meta(
            ctx.clone(),
            cloned.options()[OPT_KEY_DATABASE_ID].clone(),
            Some(&tag_snapshot),
        )
        .await?;
    meta.drop_on = Some(chrono::Utc::now());
    meta.options
        .insert(OPT_KEY_SNAPSHOT_LOCATION.to_string(), tag_location.clone());
    catalog
        .create_table(CreateTableReq {
            create_option: CreateOption::Create,
            catalog_name: None,
            name_ident: TableNameIdent::new(&tenant, &database, "late_clone"),
            table_meta: meta,
            source_table_option: None,
            as_dropped: true,
            clone: Some(CreateTableCloneMeta {
                source_table_id: cloned.get_id(),
                source_table_seq: MatchSeq::Exact(cloned.get_table_info().ident.seq),
                snapshot_timestamp: tag_snapshot.timestamp.unwrap(),
            }),
            materialized_view: None,
            table_properties: None,
            table_partition: None,
        })
        .await?;
    // Neither creation touches the head fence, so publication succeeds. The post-publication
    // scans must protect both even though the snapshot now predates the published lower bound.
    assert!(catalog.set_table_lvts(&tenant, &mark.lvt_updates).await?);
    assert!(
        catalog
            .get_table_lvt(&LeastVisibleTimeIdent::new(&tenant, cloned.get_id()))
            .await?
            .unwrap()
            .data
            .time
            > tag_snapshot.timestamp.unwrap()
    );
    let expected = tag_snapshot
        .segments
        .iter()
        .cloned()
        .collect::<HashSet<_>>();
    source
        .mark_new_clone_descendants(ctx.clone(), &catalog, &mut mark, &mut segments, 1, |_| {})
        .await?;
    assert_eq!(
        segments, expected,
        "the late clone's placeholder must be protected"
    );
    assert!(mark.protected_snapshots.contains(&tag_location));
    assert_eq!(mark.descendant_ids.len(), 2);
    let mut tag_segments = HashSet::new();
    source
        .extend_clone_descendant_tag_segments(
            &catalog,
            &mark.descendant_ids,
            1,
            &mut tag_segments,
            CachePolicy::DEFAULT,
        )
        .await?;
    assert_eq!(tag_segments, expected);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_clone_forward_commit_keeps_gc_mark_valid() -> anyhow::Result<()> {
    let fixture = setup_clone_gc_test("forward_source", "forward_clone").await?;
    let db = fixture.default_db_name();
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let cloned = catalog.get_table(&tenant, &db, "forward_clone").await?;
    let clone_id = cloned.get_id();
    let clone_lvt_ident = LeastVisibleTimeIdent::new(&tenant, clone_id);

    fixture
        .execute_command(&format!(
            "ALTER TABLE {db}.forward_clone SET OPTIONS(\
             data_retention_num_snapshots_to_keep = 1)"
        ))
        .await?;
    fixture
        .execute_command(&format!("TRUNCATE TABLE {db}.forward_clone"))
        .await?;

    let source = catalog.get_table(&tenant, &db, "forward_source").await?;
    let source = FuseTable::try_from_table(source.as_ref())?;
    let mut protected = HashSet::new();
    let marks = source
        .mark_clone_descendants(ctx.clone(), &catalog, &mut protected, true, 1, |_| {})
        .await?;
    assert!(protected.is_empty());
    let mark = marks
        .lvt_updates
        .iter()
        .find(|(table_id, _, _)| *table_id == clone_id)
        .expect("clone mark must be present");

    // A forward commit after mark creates only objects newer than the selected GC boundary. It
    // must not touch the LVT sequence or force a long-running clone-group scan to restart.
    fixture
        .execute_command(&format!("INSERT INTO {db}.forward_clone VALUES (2)"))
        .await?;
    assert!(catalog.get_table_lvt(&clone_lvt_ident).await?.is_none());
    assert!(catalog.set_table_lvts(&tenant, &marks.lvt_updates).await?);

    let cloned = catalog.get_table(&tenant, &db, "forward_clone").await?;
    let cloned = FuseTable::try_from_table(cloned.as_ref())?;
    let head = cloned
        .read_table_snapshot()
        .await?
        .expect("forward clone must have a head");
    assert!(head.timestamp.unwrap() > mark.2.time);
    let segment_cutoff = FuseTable::vacuum2_until_prefix(
        cloned.meta_location_generator().segment_location_prefix(),
        mark.2.time,
    );
    assert!(
        head.segments
            .iter()
            .all(|(location, _)| location >= &segment_cutoff),
        "forward-commit segments must be outside the marked sweep range"
    );
    assert_eq!(
        query_count(
            fixture
                .execute_query(&format!(
                    "SELECT count() FROM {db}.forward_clone WHERE c = 2"
                ))
                .await?
        )
        .await?,
        1
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_clone_flashback_before_publication_invalidates_mark() -> anyhow::Result<()> {
    let fixture = setup_clone_gc_test("fence_source", "fence_clone").await?;
    let db = fixture.default_db_name();
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let source = catalog.get_table(&tenant, &db, "fence_source").await?;
    let source = FuseTable::try_from_table(source.as_ref())?;
    let cloned = catalog.get_table(&tenant, &db, "fence_clone").await?;
    let ident = LeastVisibleTimeIdent::new(&tenant, cloned.get_id());
    let old = FuseTable::try_from_table(cloned.as_ref())?
        .read_table_snapshot()
        .await?
        .unwrap();
    let flashback = format!(
        "ALTER TABLE {db}.fence_clone FLASHBACK TO (SNAPSHOT => '{}')",
        old.snapshot_id.simple()
    );
    for sql in [
        format!("TRUNCATE TABLE {db}.fence_clone"),
        format!(
            "ALTER TABLE {db}.fence_clone SET OPTIONS(\
             data_retention_num_snapshots_to_keep = 1)"
        ),
    ] {
        fixture.execute_command(&sql).await?;
    }

    let mut segments = HashSet::new();
    let marks = source
        .mark_clone_descendants(ctx.clone(), &catalog, &mut segments, true, 1, |_| {})
        .await?;
    assert!(segments.is_empty());
    assert_eq!(marks.lvt_updates[0].1, 0);
    fixture.execute_command(&flashback).await?;
    let first = catalog.get_table_lvt(&ident).await?.unwrap();
    assert!(first.data.is_unbounded());
    assert!(!catalog.set_table_lvts(&tenant, &marks.lvt_updates).await?);

    // Forward commits do not touch the fence. A second FLASHBACK must touch even an unchanged
    // lower-bound value so every historical publication invalidates an outstanding mark.
    fixture
        .execute_command(&format!("INSERT INTO {db}.fence_clone VALUES (2)"))
        .await?;
    assert_eq!(catalog.get_table_lvt(&ident).await?.unwrap().seq, first.seq);
    fixture.execute_command(&flashback).await?;
    let second = catalog.get_table_lvt(&ident).await?.unwrap();
    assert!(second.seq > first.seq);
    assert_eq!(second.data, first.data);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_publication_before_flashback_expires_owner_and_descendant_targets()
-> anyhow::Result<()> {
    let fixture = setup_clone_gc_test("fence_source", "fence_clone").await?;
    let db = fixture.default_db_name();
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let source = catalog.get_table(&tenant, &db, "fence_source").await?;
    let source = FuseTable::try_from_table(source.as_ref())?;
    let cloned = catalog.get_table(&tenant, &db, "fence_clone").await?;
    let old = FuseTable::try_from_table(cloned.as_ref())?
        .read_table_snapshot()
        .await?
        .unwrap();
    let clone_flashback = format!(
        "ALTER TABLE {db}.fence_clone FLASHBACK TO (SNAPSHOT => '{}')",
        old.snapshot_id.simple()
    );
    for sql in [
        format!("TRUNCATE TABLE {db}.fence_clone"),
        format!(
            "ALTER TABLE {db}.fence_clone SET OPTIONS(\
             data_retention_num_snapshots_to_keep = 1)"
        ),
    ] {
        fixture.execute_command(&sql).await?;
    }

    let marks = source
        .mark_clone_descendants(ctx.clone(), &catalog, &mut HashSet::new(), true, 1, |_| {})
        .await?;
    assert!(catalog.set_table_lvts(&tenant, &marks.lvt_updates).await?);
    let err = fixture.execute_command(&clone_flashback).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::TABLE_SNAPSHOT_EXPIRED);

    // The owner uses the same fence protocol as marked descendants.
    let source_snapshot = source.read_table_snapshot().await?.unwrap();
    let source_ident = LeastVisibleTimeIdent::new(&tenant, source.get_id());
    let source_fence = catalog.get_table_lvt(&source_ident).await?.unwrap();
    assert!(source_fence.data.is_unbounded());
    fixture
        .execute_command(&format!("TRUNCATE TABLE {db}.fence_source"))
        .await?;
    let current_source = catalog.get_table(&tenant, &db, "fence_source").await?;
    let selection = FuseTable::try_from_table(current_source.as_ref())?
        .prepare_snapshot_gc_selection(
            &(ctx.clone() as Arc<dyn TableContext>),
            VacuumMode::Explicit {
                respect_flash_back: true,
            },
            &LeastVisibleTime::unbounded(),
        )
        .await?
        .unwrap();
    fixture
        .execute_command(&format!(
            "ALTER TABLE {db}.fence_source FLASHBACK TO (SNAPSHOT => '{}')",
            source_snapshot.snapshot_id.simple(),
        ))
        .await?;
    assert!(
        !catalog
            .set_table_lvts(&tenant, &[(
                source.get_id(),
                source_fence.seq,
                selection.gc_root_lvt
            )])
            .await?
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum_incomplete_descendant_mark_does_not_sweep() -> anyhow::Result<()> {
    let fixture = setup_clone_gc_test("source", "child").await?;
    let db = fixture.default_db_name();
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let child = catalog.get_table(&tenant, &db, "child").await?;
    let child = FuseTable::try_from_table(child.as_ref())?;
    let anchor_location = child.snapshot_loc().unwrap();
    let segment = child.read_table_snapshot().await?.unwrap().segments[0]
        .0
        .clone();
    // Both descendants and the owner will have disjoint heads. Only child history references
    // the source segment, but that history cannot be fully marked once its anchor is missing.
    for sql in [
        format!("TRUNCATE TABLE {db}.child"),
        format!("INSERT INTO {db}.child VALUES (2)"),
        format!("CREATE TABLE {db}.other CLONE {db}.child"),
        format!("TRUNCATE TABLE {db}.source"),
        format!("INSERT INTO {db}.source VALUES (3)"),
    ] {
        fixture.execute_command(&sql).await?;
    }
    child.get_operator().delete(&anchor_location).await?;
    FuseCaches::instance().snapshots.evict(&anchor_location);
    // Keep the lower bound below the missing anchor during the clone-aware mark.
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(1)?;
    fixture
        .execute_command(&format!(
            "ALTER TABLE {db}.source SET OPTIONS(data_retention_num_snapshots_to_keep = 1)"
        ))
        .await?;
    fixture
        .default_session()
        .get_settings()
        .set_max_threads(3)?;
    let source = catalog.get_table(&tenant, &db, "source").await?;
    let source_lvt = LeastVisibleTimeIdent::new(&tenant, source.get_id());
    let child_lvt = LeastVisibleTimeIdent::new(&tenant, child.get_id());
    let source_before = catalog.get_table_lvt(&source_lvt).await?;
    fixture
        .execute_command(&format!("VACUUM TABLE {db}.source"))
        .await?;
    assert_eq!(catalog.get_table_lvt(&source_lvt).await?, source_before);
    assert!(catalog.get_table_lvt(&child_lvt).await?.is_none());
    assert!(child.get_operator().exists(&segment).await?);
    Ok(())
}

/// Regression test for chunked reads of protected gc-root segments.
///
/// `do_vacuum2` reads the gc-root's protected segments in chunks of
/// `VACUUM2_SEGMENT_READ_CHUNK_SIZE` (1000) rather than all at once, so that peak
/// memory does not scale with the number of protected segments. Every chunk must
/// contribute its block locations to the protected set: if a single chunk were
/// skipped or its results dropped, the blocks it protects would be misclassified
/// as garbage and deleted, silently corrupting a live table.
///
/// This test forces the segment count past the chunk boundary (one block per
/// segment, one row per block) and then asserts every block still referenced by
/// the surviving snapshot is present on storage after vacuum.
#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum2_protected_segments_span_multiple_chunks() -> anyhow::Result<()> {
    // Must exceed the chunk size used by do_vacuum2, so the read loop runs more
    // than one iteration and a lost chunk would be observable.
    const SEGMENT_COUNT: usize = 1001;

    let ee_setup = EESetup::new();
    let fixture = TestFixture::setup_with_custom(ee_setup).await?;

    let session = fixture.default_session();
    // Retention 0 so the previous snapshot becomes collectable immediately.
    session.get_settings().set_data_retention_time_in_days(0)?;
    // Auto compaction would merge the many tiny segments back together and
    // defeat the point of the test.
    session
        .get_settings()
        .set_auto_compaction_imperfect_blocks_threshold(0)?;

    let ctx = fixture.new_query_ctx().await?;
    fixture.create_default_database().await?;
    let db_name = fixture.default_db_name();
    let tbl_name = "t_chunked";

    fixture
        .execute_command(&format!(
            "create table {}.{} (c int) row_per_block=1 block_per_segment=1",
            db_name, tbl_name
        ))
        .await?;

    // One row per block and one block per segment, so each row lands in its own
    // segment and the gc-root ends up with SEGMENT_COUNT protected segments.
    fixture
        .execute_command(&format!(
            "insert into {}.{} select number from numbers({})",
            db_name, tbl_name, SEGMENT_COUNT
        ))
        .await?;

    // A second write creates a newer snapshot, so the first one becomes eligible
    // for collection and vacuum has actual work to do.
    fixture
        .execute_command(&format!("insert into {}.{} values (-1)", db_name, tbl_name))
        .await?;

    // Confirm the setup actually crossed the chunk boundary. If table option
    // semantics change and segments get merged, the test would silently stop
    // covering the multi-chunk path, so fail loudly instead.
    let table = ctx
        .get_default_catalog()?
        .get_table(&ctx.get_tenant(), &db_name, tbl_name)
        .await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let snapshot = fuse_table
        .read_table_snapshot()
        .await?
        .expect("snapshot should exist after inserts");
    assert!(
        snapshot.segments.len() > 1000,
        "expected more than 1000 protected segments to cross the chunk boundary, got {}",
        snapshot.segments.len()
    );

    // Blocks referenced by the surviving snapshot: none of these may be removed.
    let segments_io =
        SegmentsIO::create(ctx.clone(), fuse_table.get_operator(), fuse_table.schema());
    let mut live_blocks = Vec::new();
    for chunk in snapshot.segments.chunks(500) {
        let segments = segments_io
            .read_segments::<Arc<CompactSegmentInfo>>(chunk, CachePolicy::READ_ONLY)
            .await?;
        for segment in segments {
            for block in segment?.block_metas()?.iter() {
                live_blocks.push(block.location.0.clone());
            }
        }
    }
    assert_eq!(live_blocks.len(), SEGMENT_COUNT + 1);

    let stream = fixture
        .execute_query(&format!(
            "select * from fuse_vacuum2('{}', '{}')",
            db_name, tbl_name
        ))
        .await?;
    let vacuum_result: Vec<DataBlock> = stream.try_collect().await?;
    assert_eq!(
        vacuum_result
            .iter()
            .map(|block| block.num_rows())
            .sum::<usize>(),
        0,
        "vacuum2 should not return per-file result rows"
    );

    // The core assertion: every block still referenced by the live snapshot must
    // survive. Dropping any protected-segment chunk during the read would leave
    // that chunk's blocks unprotected and delete them here.
    let operator = fuse_table.get_operator();
    let mut missing = Vec::new();
    for loc in &live_blocks {
        if !operator.exists(loc).await? {
            missing.push(loc.clone());
        }
    }
    assert!(
        missing.is_empty(),
        "vacuum deleted {} live block(s) still referenced by the current snapshot; \
         first few: {:?}",
        missing.len(),
        &missing[..missing.len().min(5)]
    );

    // Sanity check that the table is still readable end to end and no rows were
    // lost: scanning every row would fail outright if a live block was deleted.
    let stream = fixture
        .execute_query(&format!("select c from {}.{}", db_name, tbl_name))
        .await?;
    let blocks: Vec<DataBlock> = stream.try_collect().await?;
    let scanned_rows: usize = blocks.iter().map(|b| b.num_rows()).sum();
    assert_eq!(scanned_rows, SEGMENT_COUNT + 1);

    Ok(())
}

/// An old transaction may have written block objects before a newer snapshot becomes the
/// vacuum gc-root. Vacuum may delete those uncommitted objects, but the old transaction must
/// then fail to commit so no committed snapshot can reference a deleted block.
#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum2_rejects_transaction_whose_blocks_were_collected() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;
    fixture.create_default_database().await?;

    let db_name = fixture.default_db_name();
    let tbl_name = "t_concurrent_txn";
    fixture
        .execute_command(&format!("create table {db_name}.{tbl_name} (c int)"))
        .await?;
    fixture
        .execute_command(&format!("insert into {db_name}.{tbl_name} values (1)"))
        .await?;

    let catalog_ctx = fixture.new_query_ctx().await?;
    let table = catalog_ctx
        .get_default_catalog()?
        .get_table(&fixture.default_tenant(), &db_name, tbl_name)
        .await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let operator = fuse_table.get_operator();
    let block_prefix = fuse_table
        .meta_location_generator()
        .block_location_prefix()
        .to_string();
    let blocks_before_txn = operator
        .list(&block_prefix)
        .await?
        .into_iter()
        .filter(|entry| entry.metadata().is_file())
        .map(|entry| entry.path().to_string())
        .collect::<HashSet<_>>();

    let txn_session = fixture.new_session_with_type(SessionType::Dummy).await?;
    txn_session
        .get_settings()
        .set_data_retention_time_in_days(0)?;
    let txn_ctx = txn_session
        .create_query_context(&databend_common_version::BUILD_INFO)
        .await?;
    execute_command(txn_ctx.clone(), "begin").await?;
    execute_command(
        txn_ctx.clone(),
        &format!("insert into {db_name}.{tbl_name} values (2)"),
    )
    .await?;

    let blocks_after_txn = operator
        .list(&block_prefix)
        .await?
        .into_iter()
        .filter(|entry| entry.metadata().is_file())
        .map(|entry| entry.path().to_string())
        .collect::<HashSet<_>>();
    let txn_blocks = blocks_after_txn
        .difference(&blocks_before_txn)
        .cloned()
        .collect::<Vec<_>>();
    assert!(
        !txn_blocks.is_empty(),
        "transaction insert should write at least one uncommitted block"
    );

    // Ensure the next committed snapshot has a strictly later logical timestamp than the
    // transaction's block objects and can therefore become their gc-root cutoff.
    tokio::time::sleep(Duration::from_millis(2)).await;
    fixture
        .execute_command(&format!("insert into {db_name}.{tbl_name} values (3)"))
        .await?;
    fixture
        .execute_command(&format!(
            "call system$fuse_vacuum2('{db_name}', '{tbl_name}')"
        ))
        .await?;

    for path in &txn_blocks {
        assert!(
            !operator.exists(path).await?,
            "vacuum should collect uncommitted block older than the gc-root: {path}"
        );
    }

    let commit_error = execute_command(txn_ctx, "commit")
        .await
        .expect_err("transaction must not commit a snapshot referencing collected blocks");
    assert!(
        matches!(
            commit_error.code(),
            ErrorCode::STORAGE_NOT_FOUND
                | ErrorCode::TABLE_VERSION_MISMATCHED
                | ErrorCode::SNAPSHOT_TIMESTAMP_CONFLICT
                | ErrorCode::UNRESOLVABLE_CONFLICT
        ),
        "unexpected transaction rejection after vacuum collected its blocks: {commit_error}"
    );

    let stream = fixture
        .execute_query(&format!("select c from {db_name}.{tbl_name}"))
        .await?;
    let blocks: Vec<DataBlock> = stream.try_collect().await?;
    let committed_rows: usize = blocks.iter().map(|block| block.num_rows()).sum();
    assert_eq!(committed_rows, 2);

    Ok(())
}

/// Verifies that dedup_file_locations correctly removes duplicates and reports samples.
#[test]
fn test_dedup_file_locations() {
    // Simulate the vacuum2 scenario: bloom index paths generated from blocks
    // with and without the 'h' prefix map to the same location.
    let mut locations = vec![
        "548052/604310/_i_b_v2/019bdabd0292702a96f51f3b3ea64335_v4.parquet".to_string(),
        "548052/604310/_i_b_v2/019bdabd02927061af2ed18c2562b79e_v4.parquet".to_string(),
        "548052/604310/_i_b_v2/019c0df29e8a7016a6a1be466e094ec3_v4.parquet".to_string(),
        // Duplicates (same paths appearing again)
        "548052/604310/_i_b_v2/019bdabd0292702a96f51f3b3ea64335_v4.parquet".to_string(),
        "548052/604310/_i_b_v2/019bdabd02927061af2ed18c2562b79e_v4.parquet".to_string(),
    ];

    let (duplicates, samples) = dedup_file_locations(&mut locations);

    assert_eq!(duplicates, 2);
    assert_eq!(locations.len(), 3);
    assert_eq!(samples.len(), 2);
    assert_eq!(
        samples[0],
        "548052/604310/_i_b_v2/019bdabd0292702a96f51f3b3ea64335_v4.parquet"
    );
    assert_eq!(
        samples[1],
        "548052/604310/_i_b_v2/019bdabd02927061af2ed18c2562b79e_v4.parquet"
    );
}

/// VACUUM keeps every group file of a split block and the Bloom files of those groups. It removes
/// a group file that no block serves any more, with its Bloom file. With dual-write, it also
/// removes the whole block the second UPDATE replaced.
#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum2_keeps_column_group_files() -> anyhow::Result<()> {
    for dual_write in [false, true] {
        assert_vacuum2_keeps_column_group_files(dual_write).await?;
    }
    Ok(())
}

async fn assert_vacuum2_keeps_column_group_files(dual_write: bool) -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    fixture
        .default_session()
        .get_settings()
        .set_data_retention_time_in_days(0)?;
    fixture.create_default_database().await?;
    let db_name = fixture.default_db_name();
    let tbl_name = "t_column_groups";
    for sql in [
        format!(
            "set enable_partial_update_dual_write = {}",
            u8::from(dual_write)
        ),
        format!(
            "create table {db_name}.{tbl_name} (id int not null, a int, b string) \
             enable_partial_update = true"
        ),
        format!("insert into {db_name}.{tbl_name} select number, number, 'b' from numbers(10)"),
        // The block takes a group file of `a`.
        format!("update {db_name}.{tbl_name} set a = a + 10 where id < 5"),
        // A newer group file serves `a`; no block serves the previous one.
        format!("update {db_name}.{tbl_name} set a = a + 10 where id < 5"),
        format!("vacuum table {db_name}.{tbl_name}"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    let table = ctx
        .get_default_catalog()?
        .get_table(&fixture.default_tenant(), &db_name, tbl_name)
        .await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let snapshot = fuse_table.read_table_snapshot().await?.unwrap();
    let segments = SegmentsIO::create(ctx.clone(), fuse_table.get_operator(), table.schema())
        .read_segments::<Arc<CompactSegmentInfo>>(&snapshot.segments, CachePolicy::READ_ONLY)
        .await?;
    let mut data_files = HashSet::new();
    let mut bloom_files = HashSet::new();
    for segment in segments {
        for block in segment?.block_metas()? {
            assert_eq!(block.column_groups.len(), 2);
            assert_eq!(block.is_dual_write(), dual_write);
            for group in &block.column_groups {
                data_files.insert(group.location.0.clone());
                bloom_files.extend(group.bloom.as_ref().map(|bloom| bloom.location.0.clone()));
            }
        }
    }
    assert_eq!(bloom_files.len(), 2);

    let file_name = |path: &str| path.rsplit('/').next().unwrap().to_string();
    let files = table_storage_files(&ctx, &db_name, tbl_name).await?;
    let stored = |dir: &str| {
        files
            .iter()
            .filter(|path| path.contains(dir))
            .map(|path| file_name(path))
            .collect::<HashSet<_>>()
    };
    let names = |paths: &HashSet<String>| {
        paths
            .iter()
            .map(|path| file_name(path))
            .collect::<HashSet<_>>()
    };
    let names_in = |paths: &HashSet<String>, dir: &str| {
        paths
            .iter()
            .filter(|path| path.contains(dir))
            .map(|path| file_name(path))
            .collect::<HashSet<_>>()
    };
    // The block is a whole block file under `_b/`, the legacy file or the dual-write copy, and
    // a column group file under `_cg/`.
    assert_eq!(names_in(&data_files, "/_b/").len(), 1);
    assert_eq!(names_in(&data_files, "/_cg/").len(), 1);
    assert_eq!(stored("/_b/"), names_in(&data_files, "/_b/"));
    assert_eq!(stored("/_cg/"), names_in(&data_files, "/_cg/"));
    assert_eq!(stored("/_i_b_v2/"), names(&bloom_files));

    let rows = fixture
        .execute_query(&format!(
            "select sum(id), sum(a), count(b) from {db_name}.{tbl_name}"
        ))
        .await?
        .try_collect::<Vec<DataBlock>>()
        .await?;
    assert_eq!(
        databend_common_expression::block_debug::pretty_format_blocks(&rows)?,
        [
            "+----------+----------+----------+",
            "| Column 0 | Column 1 | Column 2 |",
            "+----------+----------+----------+",
            "| 45       | 145      | 10       |",
            "+----------+----------+----------+",
        ]
        .join("\n")
    );
    Ok(())
}

async fn table_blocks(
    ctx: &Arc<QueryContext>,
    tenant: &databend_common_meta_app::tenant::Tenant,
    db_name: &str,
    table_name: &str,
) -> Result<Vec<Arc<databend_storages_common_table_meta::meta::BlockMeta>>> {
    let table = ctx
        .get_default_catalog()?
        .get_table(tenant, db_name, table_name)
        .await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let snapshot = fuse_table.read_table_snapshot().await?.unwrap();
    let segments = SegmentsIO::create(ctx.clone(), fuse_table.get_operator(), table.schema())
        .read_segments::<Arc<CompactSegmentInfo>>(&snapshot.segments, CachePolicy::READ_ONLY)
        .await?;
    let mut blocks = Vec::new();
    for segment in segments {
        blocks.extend(segment?.block_metas()?);
    }
    Ok(blocks)
}

/// A legacy block whose ngram index was refreshed (`h..._v4.parquet`) and then split by
/// STORED-column materialization stores that Bloom file in `column_groups[0].bloom` with
/// `bloom_filter_index_location == None`. VACUUM must protect it (and any clone referencing
/// an earlier refreshed Bloom file) while still removing superseded refreshed Bloom files.
#[tokio::test(flavor = "multi_thread")]
async fn test_vacuum2_keeps_refreshed_bloom_for_split_block() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
    let settings = fixture.default_session().get_settings();
    settings.set_data_retention_time_in_days(0)?;
    settings.set_setting(
        "data_retention_num_snapshots_to_keep".to_string(),
        "1".to_string(),
    )?;
    settings.set_setting("enable_compact_after_write".to_string(), "0".to_string())?;
    fixture.enable_experimental_clone_table()?;
    fixture.create_default_database().await?;
    let db_name = fixture.default_db_name();
    let tbl_name = "t_split_ngram";
    let clone_name = "t_split_ngram_clone";

    for sql in [
        format!("create table {db_name}.{tbl_name} (id int not null, body string)"),
        format!("insert into {db_name}.{tbl_name} values (1, 'alpha storage'), (2, 'beta fusion')"),
        format!("create async ngram index idx on {db_name}.{tbl_name}(body) gram_size = 3"),
        format!("optimize table {db_name}.{tbl_name} refresh"),
        // Clone holds a reference to the first refreshed Bloom file (gram_size = 3).
        format!("create table {db_name}.{clone_name} clone {db_name}.{tbl_name}"),
        // Second refresh creates an orphan once superseded by the third refresh below.
        format!(
            "create or replace async ngram index idx on {db_name}.{tbl_name}(body) gram_size = 4"
        ),
        format!("optimize table {db_name}.{tbl_name} refresh"),
        format!(
            "create or replace async ngram index idx on {db_name}.{tbl_name}(body) gram_size = 5"
        ),
        format!("optimize table {db_name}.{tbl_name} refresh"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    // Ensure the split snapshot (the GC root) has a strictly later millisecond timestamp
    // than the refreshed Bloom UUID v7 objects above.
    tokio::time::sleep(Duration::from_millis(5)).await;

    for sql in [
        format!(
            "alter table {db_name}.{tbl_name} add column tag string as (concat('t_', id::string)) stored"
        ),
        format!("optimize table {db_name}.{tbl_name} refresh stored column"),
        format!("vacuum table {db_name}.{tbl_name}"),
        format!("vacuum table {db_name}.{clone_name}"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    let tenant = fixture.default_tenant();
    let file_name = |path: &str| path.rsplit('/').next().unwrap().to_string();
    let mut refreshed_blooms = Vec::with_capacity(2);
    for (table_name, expect_split) in [(tbl_name, true), (clone_name, false)] {
        let mut names = HashSet::new();
        for block in table_blocks(&ctx, &tenant, &db_name, table_name).await? {
            assert_eq!(block.is_split(), expect_split);
            assert_eq!(block.bloom_filter_index_location.is_none(), expect_split);
            names.extend(
                block
                    .bloom_index_locations()
                    .map(|loc| file_name(&loc.0))
                    .filter(|name| name.starts_with('h')),
            );
        }
        assert_eq!(names.len(), 1);
        refreshed_blooms.push(names);
    }
    assert_ne!(refreshed_blooms[0], refreshed_blooms[1]);

    let expected_live: HashSet<_> = refreshed_blooms[0]
        .union(&refreshed_blooms[1])
        .cloned()
        .collect();
    let files = table_storage_files(&ctx, &db_name, tbl_name).await?;
    let stored_refreshed_blooms: HashSet<_> = files
        .iter()
        .filter(|path| path.contains("/_i_b_v2/"))
        .map(|path| file_name(path))
        .filter(|name| name.starts_with('h'))
        .collect();
    // Both the split block's Bloom and the clone's Bloom survive; the superseded gram_size=4
    // Bloom file was purged.
    assert_eq!(stored_refreshed_blooms, expected_live);

    expects_ok(
        "split block ngram query after vacuum",
        fixture
            .execute_query(&format!(
                "select id, tag from {db_name}.{tbl_name} where body like '%fusion%'"
            ))
            .await,
        vec![
            "+----------+----------+",
            "| Column 0 | Column 1 |",
            "+----------+----------+",
            "| 2        | 't_2'    |",
            "+----------+----------+",
        ],
    )
    .await?;
    expects_ok(
        "clone ngram query after vacuum",
        fixture
            .execute_query(&format!(
                "select id from {db_name}.{clone_name} where body like '%storage%'"
            ))
            .await,
        vec![
            "+----------+",
            "| Column 0 |",
            "+----------+",
            "| 1        |",
            "+----------+",
        ],
    )
    .await?;
    Ok(())
}
