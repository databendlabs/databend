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

use databend_common_storage::read_parquet_schema_async_rs;
use databend_common_storages_fuse::FUSE_TBL_VIRTUAL_BLOCK_PREFIX;
use databend_common_storages_fuse::FUSE_TBL_VIRTUAL_BLOCK_PREFIX_V1;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::MetaWriter;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_common_storages_fuse::io::TableMetaLocationGenerator;
use databend_common_storages_fuse::operations::VirtualColumnVacuumResult;
use databend_common_storages_fuse::operations::commit_refresh_virtual_column;
use databend_common_storages_fuse::operations::do_vacuum_virtual_column;
use databend_common_storages_fuse::operations::prepare_refresh_virtual_column;
use databend_common_storages_fuse::statistics::merge_statistics;
use databend_query::pipelines::PipelineBuildResult;
use databend_query::pipelines::executor::ExecutorSettings;
use databend_query::pipelines::executor::PipelineCompleteExecutor;
use databend_query::sessions::QueryContext;
use databend_query::sessions::TableContextSettings;
use databend_query::test_kits::*;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_cache::Table;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::Versioned;

/// Create a variant table, insert data, and refresh virtual columns.
async fn setup_table_with_virtual_columns(num_blocks: usize) -> anyhow::Result<TestFixture> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    fixture.create_variant_table().await?;
    append_variant_sample_data(num_blocks, &fixture).await?;

    let ctx = fixture.new_query_ctx().await?;
    let table = fixture.latest_default_table().await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;

    let results = prepare_refresh_virtual_column(ctx.clone(), fuse_table, None, true, None).await?;
    if !results.is_empty() {
        let mut build_res = PipelineBuildResult::create();
        commit_refresh_virtual_column(
            ctx.clone(),
            fuse_table,
            &mut build_res.main_pipeline,
            results,
        )
        .await?;
        let settings = ctx.get_settings();
        build_res.set_max_threads(settings.get_max_threads()? as usize);
        let settings = ExecutorSettings::try_create(ctx.clone())?;
        if build_res.main_pipeline.is_complete_pipeline()? {
            let mut pipelines = build_res.sources_pipelines;
            pipelines.push(build_res.main_pipeline);
            let executor = PipelineCompleteExecutor::from_pipelines(pipelines, settings)?;
            ctx.set_executor(executor.get_inner())?;
            executor.execute().await?;
        }
    }
    Ok(fixture)
}

async fn prepare_vacuum_virtual_column_for_test(
    ctx: Arc<QueryContext>,
    fuse_table: &FuseTable,
) -> anyhow::Result<(VirtualColumnVacuumResult, bool)> {
    let mut build_res = PipelineBuildResult::create();
    let vacuum_result =
        do_vacuum_virtual_column(ctx.clone(), fuse_table, &mut build_res.main_pipeline).await?;

    Ok((vacuum_result, build_res.main_pipeline.is_empty()))
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_do_refresh_virtual_column() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;

    fixture
        .default_session()
        .get_settings()
        .set_enable_experimental_virtual_column(0)?;
    fixture.create_default_database().await?;
    fixture.create_variant_table().await?;
    fixture
        .execute_command(&format!(
            "alter table {}.{} set options(enable_virtual_column = false)",
            fixture.default_db_name(),
            fixture.default_table_name()
        ))
        .await?;

    let number_of_block = 2;
    append_variant_sample_data(number_of_block, &fixture).await?;

    fixture
        .default_session()
        .get_settings()
        .set_enable_experimental_virtual_column(1)?;
    fixture
        .execute_command(&format!(
            "alter table {}.{} set options(enable_virtual_column = true)",
            fixture.default_db_name(),
            fixture.default_table_name()
        ))
        .await?;

    let table_ctx = fixture.new_query_ctx().await?;

    let table = fixture.latest_default_table().await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;

    let results =
        prepare_refresh_virtual_column(table_ctx.clone(), fuse_table, None, true, None).await?;

    assert!(!results.is_empty());

    let mut build_res = PipelineBuildResult::create();
    let _ = commit_refresh_virtual_column(
        table_ctx.clone(),
        fuse_table,
        &mut build_res.main_pipeline,
        results,
    )
    .await?;

    let settings = table_ctx.get_settings();
    build_res.set_max_threads(settings.get_max_threads()? as usize);
    let settings = ExecutorSettings::try_create(table_ctx.clone())?;

    if build_res.main_pipeline.is_complete_pipeline()? {
        let mut pipelines = build_res.sources_pipelines;
        pipelines.push(build_res.main_pipeline);

        let complete_executor = PipelineCompleteExecutor::from_pipelines(pipelines, settings)?;
        table_ctx.set_executor(complete_executor.get_inner())?;
        complete_executor.execute().await?;
    }

    let table = fixture.latest_default_table().await?;
    let table_schema = table.schema();
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let dal = fuse_table.get_operator_ref();
    let snapshot_opt = fuse_table.read_table_snapshot().await?;
    let snapshot = snapshot_opt.unwrap();

    let segment_reader = SegmentInfoReader::new(fuse_table.get_operator(), table_schema.clone());

    for (location, ver) in &snapshot.segments {
        let segment_info = segment_reader
            .read(&(location.to_string(), *ver), &CachePolicy::BYPASS)
            .await?;

        let block_metas = segment_info.block_metas()?;
        for block_meta in block_metas {
            assert!(block_meta.virtual_block_meta.is_some());
            let virtual_block_meta = block_meta.virtual_block_meta.clone().unwrap();

            let virtual_loc = virtual_block_meta.virtual_location.0;
            assert!(dal.exists(&virtual_loc).await?);

            let schema = read_parquet_schema_async_rs(dal, &virtual_loc, None)
                .await
                .ok();
            assert!(schema.is_some());
            let schema = schema.unwrap();
            assert_eq!(schema.fields.len(), 2);
            assert_eq!(schema.fields[0].name(), "1_v.a");
            assert_eq!(schema.fields[1].name(), "1_v.b");
        }
    }

    Ok(())
}

// Inject a legacy _vb/ directory with a file. Vacuum prepare should not remove
// files before the commit/cleanup phase runs.
#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_do_vacuum_virtual_column_prepares_without_cleanup() -> anyhow::Result<()> {
    let fixture = setup_table_with_virtual_columns(1).await?;

    let ctx = fixture.new_query_ctx().await?;
    let table = fixture.latest_default_table().await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let dal = fuse_table.get_operator_ref();

    let prefix = fuse_table
        .meta_location_generator()
        .prefix()
        .trim_start_matches('/');
    let v1_prefix = format!("{}/{}/", prefix, FUSE_TBL_VIRTUAL_BLOCK_PREFIX_V1);
    dal.create_dir(&v1_prefix).await?;
    let legacy_file = format!("{}legacy-file", v1_prefix);
    dal.write(&legacy_file, "legacy").await?;
    assert!(dal.exists(&legacy_file).await?);

    let (vacuum_result, pipeline_is_empty) =
        prepare_vacuum_virtual_column_for_test(ctx, fuse_table).await?;
    assert!(!vacuum_result.need_commit);
    assert!(vacuum_result.need_cleanup);
    assert_eq!(vacuum_result.removed_files, 0);
    assert!(pipeline_is_empty);
    assert!(dal.exists(&legacy_file).await?);
    Ok(())
}

// Simulate a table with both _vb_v2 blocks and one legacy _vb block (by tampering
// a block's virtual_location prefix). Vacuum prepare should build a commit
// pipeline but should not change metadata until that pipeline is executed.
#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_do_vacuum_virtual_column_prepares_legacy_block_commit() -> anyhow::Result<()> {
    let fixture = setup_table_with_virtual_columns(2).await?;

    let table = fixture.latest_default_table().await?;
    assert!(table.get_table_info().meta.virtual_schema.is_none());

    // Tamper block[0] in segment[0]: change _vb_v2 prefix to _vb (legacy).
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let operator = fuse_table.get_operator();
    let snapshot = fuse_table.read_table_snapshot().await?.unwrap();
    let reader = SegmentInfoReader::new(fuse_table.get_operator(), table.schema());
    let (seg_loc, seg_ver) = snapshot.segments[0].clone();

    let seg = reader
        .read(&(seg_loc.clone(), seg_ver), &CachePolicy::BYPASS)
        .await?;

    let mut seg_info = SegmentInfo::try_from(seg.as_ref())?;
    let original_virtual_segment_schema = seg_info
        .summary
        .virtual_segment_schema
        .clone()
        .expect("segment should have virtual_segment_schema");
    let mut blocks = seg_info.blocks.clone();
    let mut bm = Arc::unwrap_or_clone(blocks[0].clone());
    let vbm = bm
        .virtual_block_meta
        .as_mut()
        .expect("block should have virtual_block_meta");
    vbm.virtual_location.0 = vbm.virtual_location.0.replace(
        FUSE_TBL_VIRTUAL_BLOCK_PREFIX,
        FUSE_TBL_VIRTUAL_BLOCK_PREFIX_V1,
    );
    blocks[0] = Arc::new(bm);
    seg_info.blocks = blocks;
    seg_info.format_version = SegmentInfo::VERSION;

    let loc_gen = fuse_table.meta_location_generator();
    let new_seg_loc =
        loc_gen.gen_segment_info_location(TestFixture::default_table_meta_timestamps(), false);
    seg_info.write_meta(&operator, &new_seg_loc).await?;

    // Commit a new snapshot with the tampered segment appended.
    let ctx = fixture.new_query_ctx().await?;
    let mut new_snap = TableSnapshot::try_from_previous(
        snapshot.clone(),
        fuse_table.cluster_key_info(),
        Some(fuse_table.get_table_info().ident.seq),
        TestFixture::default_table_meta_timestamps(),
    )?;
    let mut segs = snapshot.segments.clone();
    segs.push((new_seg_loc.clone(), SegmentInfo::VERSION));
    new_snap.segments = segs;
    new_snap.summary = merge_statistics(snapshot.summary.clone(), &seg_info.summary, None);
    fuse_table
        .commit_to_meta_server(
            ctx.as_ref(),
            fuse_table.get_table_info(),
            loc_gen,
            new_snap,
            None,
            &None,
            &operator,
        )
        .await?;

    // Prepare vacuum without executing the commit pipeline.
    let latest_table = fixture.latest_default_table().await?;
    let latest_fuse = FuseTable::try_from_table(latest_table.as_ref())?;
    let vacuum_ctx = fixture.new_query_ctx().await?;
    let (vacuum_result, pipeline_is_empty) =
        prepare_vacuum_virtual_column_for_test(vacuum_ctx, latest_fuse).await?;
    assert!(vacuum_result.need_commit);
    assert!(vacuum_result.need_cleanup);
    assert_eq!(vacuum_result.removed_files, 1);
    assert!(!pipeline_is_empty);

    // Verify table-level virtual schema stays unused and the segment-local
    // schema is unchanged because the commit pipeline was not executed.
    let table = fixture.latest_default_table().await?;
    assert!(table.get_table_info().meta.virtual_schema.is_none());

    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let reader = SegmentInfoReader::new(fuse_table.get_operator(), table.schema());
    let tampered_segment = reader
        .read(
            &(new_seg_loc.clone(), SegmentInfo::VERSION),
            &CachePolicy::BYPASS,
        )
        .await?;
    assert_eq!(
        tampered_segment.summary.virtual_segment_schema.as_ref(),
        Some(&original_virtual_segment_schema)
    );

    let snap = fuse_table.read_table_snapshot().await?.unwrap();
    let mut legacy_ref_count = 0;
    for (loc, ver) in &snap.segments {
        let seg = reader
            .read(&(loc.to_string(), *ver), &CachePolicy::BYPASS)
            .await?;
        for bm in seg.block_metas()? {
            if let Some(vbm) = &bm.virtual_block_meta
                && TableMetaLocationGenerator::is_legacy_virtual_block_location(
                    &vbm.virtual_location.0,
                )
            {
                legacy_ref_count += 1;
            }
        }
    }
    assert_eq!(legacy_ref_count, 1);
    Ok(())
}

async fn wait_for_table_lock_waiter(
    ctx: &Arc<QueryContext>,
    table_id: u64,
    waiter_query_id: &str,
) -> anyhow::Result<()> {
    use std::time::Duration;

    use databend_common_catalog::table_context::TableContextTableAccess;
    use databend_common_meta_app::schema::ListLockRevReq;
    use databend_common_meta_app::schema::LockKey;

    let catalog = ctx.get_catalog("default").await?;
    let req = ListLockRevReq::new(LockKey::Table {
        tenant: ctx.get_tenant(),
        table_id,
    });
    for _ in 0..500 {
        let revs = catalog.list_lock_revisions(req.clone()).await?;
        if revs
            .iter()
            .any(|(_, meta)| meta.query_id == waiter_query_id)
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    anyhow::bail!(
        "query {} never entered table lock queue for table_id={}",
        waiter_query_id,
        table_id
    )
}

// Pause VACUUM VIRTUAL COLUMN after collecting snapshot references while holding
// the table lock, launch REFRESH VIRTUAL COLUMN concurrently, wait until refresh
// is observably queued on the table lock in Meta, let vacuum finish its `_vb_v2`
// sweep and release the lock, and verify with caches bypassed that every
// committed `_vb_v2` sidecar exists.
#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_refresh_virtual_column_excluded_from_concurrent_vacuum_sweep()
-> anyhow::Result<()> {
    use databend_common_catalog::lock::LockTableOption;
    use databend_common_catalog::table_context::TableContextQueryIdentity;
    use databend_common_storages_fuse::operations::cleanup_vacuum_virtual_column_files;
    use databend_query::sessions::TableContextTableAccess;
    use databend_query::sessions::TableContextTableManagement;

    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.t_vac_race(id INT, v VARIANT) enable_virtual_column = false"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.t_vac_race VALUES (1, '{{\"a\":1,\"b\":\"x\"}}'), (2, '{{\"a\":2,\"b\":\"y\"}}')"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "ALTER TABLE {db}.t_vac_race SET OPTIONS(enable_virtual_column = true)"
        ))
        .await?;

    // 1. Vacuum acquires the table lock and collects snapshot-referenced segments
    //    (currently 0 `_vb_v2` sidecars), then pauses before listing/deleting `_vb_v2/`.
    let vacuum_ctx = fixture.new_query_ctx().await?;
    let table_before = vacuum_ctx.get_table("default", &db, "t_vac_race").await?;
    let table_id = table_before.get_id();
    let lock_guard = vacuum_ctx
        .clone()
        .acquire_table_lock_by_id("default", table_id, &LockTableOption::LockWithRetry)
        .await?;
    assert!(
        lock_guard.is_some(),
        "table lock must be enabled by default"
    );

    let fuse_before = FuseTable::try_from_table(table_before.as_ref())?.clone();
    let _referenced = fuse_before
        .get_snapshot_referenced_segments(vacuum_ctx.clone(), |_| {})
        .await?;

    // 2. Start REFRESH VIRTUAL COLUMN concurrently and wait until its lock revision
    //    is registered in Meta behind `vacuum_ctx`.
    let refresh_ctx = fixture.new_query_ctx().await?;
    let refresh_query_id = refresh_ctx.get_id();
    let refresh_sql = format!("REFRESH VIRTUAL COLUMN FOR {db}.t_vac_race");
    // Use Databend's GlobalIORuntime so worker threads inherit TestFixture's
    // named GlobalInstance registry (unlike plain #[tokio::test] worker threads).
    let refresh_handle = databend_common_base::runtime::GlobalIORuntime::instance()
        .spawn(async move { execute_command(refresh_ctx, &refresh_sql).await });

    wait_for_table_lock_waiter(&vacuum_ctx, table_id, &refresh_query_id).await?;
    assert!(
        !refresh_handle.is_finished(),
        "refresh must remain blocked while vacuum holds the table lock"
    );

    // 3. Vacuum runs its `_vb_v2` sweep and releases the table lock.
    cleanup_vacuum_virtual_column_files(vacuum_ctx.clone(), &fuse_before).await?;
    drop(lock_guard);

    // 4. Refresh now completes and publishes its snapshot; every committed sidecar must exist.
    refresh_handle.await??;

    let verify_ctx = fixture.new_query_ctx().await?;
    verify_ctx.evict_table_from_cache("default", &db, "t_vac_race")?;
    let table_after = verify_ctx.get_table("default", &db, "t_vac_race").await?;
    let fuse_after = FuseTable::try_from_table(table_after.as_ref())?;
    let dal = fuse_after.get_operator_ref();
    let snap = fuse_after
        .read_table_snapshot_with_policy(CachePolicy::BYPASS)
        .await?
        .expect("committed snapshot");
    let seg_reader = SegmentInfoReader::new(fuse_after.get_operator(), table_after.schema());

    let mut checked_sidecars = 0usize;
    for (seg_loc, seg_ver) in &snap.segments {
        let seg = seg_reader
            .read(&(seg_loc.to_string(), *seg_ver), &CachePolicy::BYPASS)
            .await?;
        for bm in seg.block_metas()? {
            let vbm = bm
                .virtual_block_meta
                .as_ref()
                .expect("refreshed block must carry virtual_block_meta");
            assert!(
                dal.exists(&vbm.virtual_location.0).await?,
                "committed sidecar {} was deleted by concurrent vacuum",
                vbm.virtual_location.0
            );
            checked_sidecars += 1;
        }
    }
    assert_eq!(checked_sidecars, 1);
    Ok(())
}

// Verify both REFRESH VIRTUAL COLUMN and VACUUM VIRTUAL COLUMN pin their target
// by table ID across lock acquisition: replacing the table name via RENAME TABLE
// while the maintenance statement waits on the original table lock must abort
// with "Maintenance target changed" without touching the replacement table's
// snapshot or files.
#[tokio::test(flavor = "multi_thread")]
async fn test_fuse_refresh_and_vacuum_abort_on_concurrent_table_rename_replacement()
-> anyhow::Result<()> {
    use databend_common_catalog::lock::LockTableOption;
    use databend_common_catalog::table_context::TableContextQueryIdentity;
    use databend_query::sessions::TableContextTableAccess;
    use databend_query::sessions::TableContextTableManagement;

    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    for (idx, sql_template) in [
        "REFRESH VIRTUAL COLUMN FOR {tbl}",
        "VACUUM VIRTUAL COLUMN FROM {tbl}",
    ]
    .into_iter()
    .enumerate()
    {
        let target = format!("t_pin_target_{idx}");
        let moved = format!("t_pin_moved_{idx}");
        let replacement = format!("t_pin_replacement_{idx}");

        for tbl in [&target, &replacement] {
            fixture
                .execute_command(&format!(
                    "CREATE TABLE {db}.{tbl}(id INT, v VARIANT) enable_virtual_column = false"
                ))
                .await?;
            fixture
                .execute_command(&format!(
                    "INSERT INTO {db}.{tbl} VALUES (1, '{{\"k\":10}}')"
                ))
                .await?;
            fixture
                .execute_command(&format!(
                    "ALTER TABLE {db}.{tbl} SET OPTIONS(enable_virtual_column = true)"
                ))
                .await?;
        }

        // Upload an unreferenced orphan file under replacement's `_vb_v2/` prefix so
        // an unpinned vacuum redirected to `replacement` would visibly delete it.
        let inspect_ctx = fixture.new_query_ctx().await?;
        let target_tbl = inspect_ctx.get_table("default", &db, &target).await?;
        let target_id = target_tbl.get_id();
        let rep_tbl = inspect_ctx.get_table("default", &db, &replacement).await?;
        let rep_id = rep_tbl.get_id();
        let rep_fuse = FuseTable::try_from_table(rep_tbl.as_ref())?;
        let rep_snap_before = rep_fuse
            .read_table_snapshot_with_policy(CachePolicy::BYPASS)
            .await?
            .expect("replacement snapshot");
        let rep_prefix = rep_fuse
            .meta_location_generator()
            .prefix()
            .trim_start_matches('/')
            .to_string();
        let rep_orphan = format!("{rep_prefix}/{FUSE_TBL_VIRTUAL_BLOCK_PREFIX}/canary.parquet");
        rep_fuse
            .get_operator_ref()
            .write(&rep_orphan, vec![0u8; 8])
            .await?;

        // Hold target's table lock, park maintenance on target_id, then swap replacement into target's name.
        let holder_ctx = fixture.new_query_ctx().await?;
        let guard = holder_ctx
            .clone()
            .acquire_table_lock_by_id("default", target_id, &LockTableOption::LockWithRetry)
            .await?;
        assert!(guard.is_some());

        let maint_ctx = fixture.new_query_ctx().await?;
        let maint_qid = maint_ctx.get_id();
        let sql = sql_template.replace("{tbl}", &format!("{db}.{target}"));
        let maint_handle = databend_common_base::runtime::GlobalIORuntime::instance()
            .spawn(async move { execute_command(maint_ctx, &sql).await });

        wait_for_table_lock_waiter(&holder_ctx, target_id, &maint_qid).await?;

        fixture
            .execute_command(&format!("RENAME TABLE {db}.{target} TO {db}.{moved}"))
            .await?;
        fixture
            .execute_command(&format!("RENAME TABLE {db}.{replacement} TO {db}.{target}"))
            .await?;
        drop(guard);

        let err = maint_handle
            .await?
            .expect_err("maintenance must abort when target table ID changes across lock");
        assert!(
            err.message().contains("Maintenance target changed"),
            "unexpected error: {err}"
        );

        let check_ctx = fixture.new_query_ctx().await?;
        check_ctx.evict_table_from_cache("default", &db, &target)?;
        let after_tbl = check_ctx.get_table("default", &db, &target).await?;
        assert_eq!(after_tbl.get_id(), rep_id);
        let after_fuse = FuseTable::try_from_table(after_tbl.as_ref())?;
        let rep_snap_after = after_fuse
            .read_table_snapshot_with_policy(CachePolicy::BYPASS)
            .await?
            .expect("replacement snapshot after abort");
        assert_eq!(
            rep_snap_after.snapshot_id, rep_snap_before.snapshot_id,
            "replacement snapshot must remain untouched"
        );
        assert!(
            after_fuse.get_operator_ref().exists(&rep_orphan).await?,
            "replacement files must remain untouched"
        );
    }
    Ok(())
}
