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

//! Storage failures on the fuse write and read paths, driven by
//! `databend_common_storage::FaultInjection`.
//!
//! The rule registry is process-global: rules are scoped to the test table's storage prefix
//! and to the fixture's storage root (another fixture's table can have the same relative
//! prefix) so that other tests running in the same process are not affected, and these tests
//! still run one at a time to keep the hit counters unambiguous.

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::Value;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberScalar;
use databend_common_sql::Planner;
use databend_common_storage::FaultInjection;
use databend_common_storage::FaultKind;
use databend_common_storage::FaultOp;
use databend_common_storage::FaultRule;
use databend_common_storages_fuse::io::FuseCaches;
use databend_query::interpreters::InterpreterFactory;
use databend_query::sessions::TableContextTableAccess;
use databend_query::storages::fuse::FuseTable;
use databend_query::test_kits::*;
use futures::TryStreamExt;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Row count computed from the data itself: `count(*)` alone is answered from statistics, and
/// a filter the statistics show true for every row (`id > 0`) reads no block when no column is
/// output, so `sum(id)` makes the scan read `id`.
async fn count(fixture: &TestFixture) -> Result<u64> {
    let sql = format!(
        "SELECT count(id), sum(id) FROM {}.{} WHERE id > 0",
        fixture.default_db_name(),
        fixture.default_table_name()
    );
    let blocks: Vec<DataBlock> = fixture.execute_query(&sql).await?.try_collect().await?;
    match blocks[0].get_by_offset(0).value() {
        Value::Scalar(Scalar::Number(NumberScalar::UInt64(s))) => Ok(s),
        Value::Column(Column::Number(NumberColumn::UInt64(c))) => Ok(c[0]),
        other => Err(ErrorCode::BadDataValueType(format!(
            "expected UInt64, got {other:?}"
        ))),
    }
}

/// Fixture with a two-row default table; the returned string is the table's storage prefix,
/// to scope fault rules to this table only.
async fn setup() -> Result<(TestFixture, String)> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    fixture.create_default_table().await?;
    fixture
        .execute_command(&format!(
            "INSERT INTO {}.{} VALUES (1, (1, 1)), (2, (2, 2))",
            fixture.default_db_name(),
            fixture.default_table_name()
        ))
        .await?;
    let table = fixture.latest_default_table().await?;
    let prefix = FuseTable::try_from_table(table.as_ref())?
        .meta_location_generator()
        .prefix()
        .to_string();
    Ok((fixture, prefix))
}

#[tokio::test(flavor = "multi_thread")]
async fn test_failed_snapshot_write_fails_the_statement_and_leaves_the_table_intact() -> Result<()>
{
    let _serial = SERIAL.lock().await;
    let (fixture, prefix) = setup().await?;
    assert_eq!(count(&fixture).await?, 2);

    // Every snapshot write fails: the commit cannot succeed, the statement must report it,
    // and the table must still be exactly what it was before.
    let fault = FaultInjection::install(
        FaultRule::new(
            FaultOp::Write,
            format!("{prefix}/_ss/"),
            FaultKind::Permanent,
        )
        .in_root(fixture.storage_root()),
    );
    let insert = format!(
        "INSERT INTO {}.{} VALUES (3, (3, 3))",
        fixture.default_db_name(),
        fixture.default_table_name()
    );
    let err = fixture.execute_command(&insert).await.unwrap_err();
    assert_ne!(
        err.code(),
        ErrorCode::UNWIND_ERROR,
        "storage failure must not panic: {err}"
    );
    assert!(fault.hits() >= 1, "the fault was never exercised");
    fault.remove();

    assert_eq!(
        count(&fixture).await?,
        2,
        "a failed commit must not change the table"
    );

    // The table is usable afterwards.
    fixture.execute_command(&insert).await?;
    assert_eq!(count(&fixture).await?, 3);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_missing_block_is_reported_as_an_error() -> Result<()> {
    let _serial = SERIAL.lock().await;
    let (fixture, prefix) = setup().await?;
    let db = fixture.default_db_name();
    let name = fixture.default_table_name();
    let sql = format!("SELECT sum(id) FROM {db}.{name} WHERE id > 0");
    let err = run_with_missing_files(&fixture, &prefix, "_b", &sql).await;
    assert_eq!(err.code(), ErrorCode::STORAGE_NOT_FOUND, "{err}");
    let expected = format!(
        "Block file of table '{db}'.'{name}' is missing. A concurrent VACUUM or \
         `DROP TABLE ... ALL` may have purged the file during this read."
    );
    assert!(err.message().contains(&expected), "{err}");
    assert!(!err.message().contains("TRANSIENT"), "{err}");

    assert_eq!(count(&fixture).await?, 2);
    Ok(())
}

/// Fixture with a TRANSIENT table `t_transient` written by `inserts`; the returned strings
/// are its database and storage prefix.
async fn setup_transient(inserts: usize) -> Result<(TestFixture, String, String)> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!("CREATE TRANSIENT TABLE {db}.t_transient (id INT)"))
        .await?;
    for i in 0..inserts {
        fixture
            .execute_command(&format!(
                "INSERT INTO {db}.t_transient VALUES ({}), ({})",
                2 * i + 1,
                2 * i + 2
            ))
            .await?;
    }
    let prefix = transient_table(&fixture, &db)
        .await?
        .meta_location_generator()
        .prefix()
        .to_string();
    Ok((fixture, db, prefix))
}

async fn transient_table(fixture: &TestFixture, db: &str) -> Result<FuseTable> {
    let ctx = fixture.new_query_ctx().await?;
    let table = ctx
        .get_catalog("default")
        .await?
        .get_table(&ctx.get_tenant(), db, "t_transient")
        .await?;
    Ok(FuseTable::try_from_table(table.as_ref())?.clone())
}

/// Runs `sql` with reads under this table's `dir` returning NotFound.
async fn run_with_missing_files(
    fixture: &TestFixture,
    prefix: &str,
    dir: &str,
    sql: &str,
) -> ErrorCode {
    let fault = FaultInjection::install(
        FaultRule::new(
            FaultOp::Read,
            format!("{prefix}/{dir}/"),
            FaultKind::NotFound,
        )
        .in_root(fixture.storage_root()),
    );
    let err = match fixture.execute_query(sql).await {
        Ok(stream) => stream
            .try_collect::<Vec<DataBlock>>()
            .await
            .expect_err("the statement must fail"),
        Err(err) => err,
    };
    assert!(fault.hits() >= 1, "the fault was never exercised: {err}");
    fault.remove();
    err
}

fn assert_names_transient_table(err: &ErrorCode, file_kind: &str, db: &str, prefix: &str) {
    assert_eq!(err.code(), ErrorCode::STORAGE_NOT_FOUND, "{err}");
    let expected = format!(
        "{file_kind} of TRANSIENT table '{db}'.'t_transient' is missing. TRANSIENT tables keep \
         no history by design, so concurrent writes can purge old files; retry or stagger their \
         schedules."
    );
    assert!(err.message().contains(&expected), "{err}");
    // The error of the object store is kept, with the path of the file.
    assert!(err.message().contains(prefix), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_missing_block_of_transient_table_names_the_cause() -> Result<()> {
    let _serial = SERIAL.lock().await;
    let (fixture, db, prefix) = setup_transient(1).await?;
    let sql = format!("SELECT sum(id) FROM {db}.t_transient WHERE id > 0");
    let err = run_with_missing_files(&fixture, &prefix, "_b", &sql).await;
    assert_names_transient_table(&err, "Block file", &db, &prefix);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_missing_block_in_writes_of_transient_table_names_the_cause() -> Result<()> {
    let _serial = SERIAL.lock().await;
    let (fixture, db, prefix) = setup_transient(2).await?;
    // DELETE and UPDATE read the blocks they rewrite; COMPACT reads the blocks it merges.
    for sql in [
        format!("DELETE FROM {db}.t_transient WHERE id = 1"),
        format!("UPDATE {db}.t_transient SET id = 0 WHERE id = 1"),
        format!("OPTIMIZE TABLE {db}.t_transient COMPACT"),
    ] {
        let err = run_with_missing_files(&fixture, &prefix, "_b", &sql).await;
        assert_names_transient_table(&err, "Block file", &db, &prefix);
    }
    Ok(())
}

/// Drops the cached segments of `table`, so that the next statement reads the segment files.
async fn evict_segments(table: &FuseTable) -> Result<()> {
    let snapshot = table
        .read_table_snapshot()
        .await?
        .expect("the inserts wrote a snapshot");
    for (location, _) in &snapshot.segments {
        FuseCaches::instance().segments.evict(location);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_missing_segment_is_reported_with_the_table() -> Result<()> {
    let _serial = SERIAL.lock().await;
    let (fixture, prefix) = setup().await?;
    let db = fixture.default_db_name();
    let name = fixture.default_table_name();
    let table = fixture.latest_default_table().await?;
    evict_segments(FuseTable::try_from_table(table.as_ref())?).await?;
    let sql = format!("SELECT sum(id) FROM {db}.{name} WHERE id > 0");
    let err = run_with_missing_files(&fixture, &prefix, "_sg", &sql).await;
    assert_eq!(err.code(), ErrorCode::STORAGE_NOT_FOUND, "{err}");
    let expected = format!(
        "Segment file of table '{db}'.'{name}' is missing. A concurrent VACUUM or \
         `DROP TABLE ... ALL` may have purged the file during this read."
    );
    assert!(err.message().contains(&expected), "{err}");
    assert!(!err.message().contains("TRANSIENT"), "{err}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_missing_segment_of_transient_table_names_the_cause() -> Result<()> {
    let _serial = SERIAL.lock().await;
    // Two segments, so that both compactions have segments to merge.
    let (fixture, db, prefix) = setup_transient(2).await?;
    let table = transient_table(&fixture, &db).await?;
    for sql in [
        format!("SELECT sum(id) FROM {db}.t_transient WHERE id > 0"),
        format!("REPLACE INTO {db}.t_transient ON (id) VALUES (1)"),
        format!("OPTIMIZE TABLE {db}.t_transient COMPACT SEGMENT"),
        format!("OPTIMIZE TABLE {db}.t_transient COMPACT"),
    ] {
        evict_segments(&table).await?;
        let err = run_with_missing_files(&fixture, &prefix, "_sg", &sql).await;
        assert_names_transient_table(&err, "Segment file", &db, &prefix);
    }
    Ok(())
}

/// Plans and builds `sql`, then runs its pipeline with reads under this table's `_sg` returning
/// NotFound: the segments the plan pruned are gone once the pipeline reads them again.
async fn run_pipeline_with_missing_segments(
    fixture: &TestFixture,
    table: &FuseTable,
    prefix: &str,
    sql: &str,
) -> Result<ErrorCode> {
    let ctx = fixture.new_query_ctx().await?;
    let (plan, _) = Planner::new(ctx.clone()).plan_sql(sql).await?;
    let build_res = InterpreterFactory::get(ctx.clone(), &plan)
        .await?
        .execute2()
        .await?;
    evict_segments(table).await?;
    let fault = FaultInjection::install(
        FaultRule::new(FaultOp::Read, format!("{prefix}/_sg/"), FaultKind::NotFound)
            .in_root(fixture.storage_root()),
    );
    let err = execute_pipeline(ctx, build_res)
        .await
        .expect_err("the statement must fail");
    assert!(fault.hits() >= 1, "the fault was never exercised: {err}");
    fault.remove();
    Ok(err)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_missing_segment_after_pruning_of_transient_table_names_the_cause() -> Result<()> {
    let _serial = SERIAL.lock().await;
    let (fixture, db, prefix) = setup_transient(2).await?;
    let table = transient_table(&fixture, &db).await?;
    // Pruning reads the segments while the pipeline is built; MERGE and DELETE read them
    // again while the pipeline runs, before the commit.
    for sql in [
        format!(
            "MERGE INTO {db}.t_transient AS t USING (SELECT 1 AS id) AS s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET t.id = s.id"
        ),
        format!("DELETE FROM {db}.t_transient WHERE id = 1"),
    ] {
        let err = run_pipeline_with_missing_segments(&fixture, &table, &prefix, &sql).await?;
        assert_names_transient_table(&err, "Segment file", &db, &prefix);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_temporary_read_failure_is_retried() -> Result<()> {
    let _serial = SERIAL.lock().await;
    let (fixture, prefix) = setup().await?;

    // One transient failure on a block read: the retry layer must absorb it and the query
    // must succeed with the right result.
    let fault = FaultInjection::install(
        FaultRule::new(FaultOp::Read, format!("{prefix}/_b/"), FaultKind::Temporary)
            .times(1)
            .in_root(fixture.storage_root()),
    );
    assert_eq!(count(&fixture).await?, 2);
    assert_eq!(fault.hits(), 1, "the fault was never exercised");
    fault.remove();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_compact_segment_write_failure_cleans_concurrent_output() -> Result<()> {
    let _serial = SERIAL.lock().await;
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    fixture
        .execute_command("CREATE TABLE default.t_compact_fault (id INT) block_per_segment=10")
        .await?;
    for i in 0..3 {
        fixture
            .execute_command(&format!("INSERT INTO default.t_compact_fault VALUES ({i})"))
            .await?;
    }
    fixture
        .execute_command("ANALYZE TABLE default.t_compact_fault")
        .await?;
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_catalog("default").await?;
    let table = catalog
        .get_table(&ctx.get_tenant(), "default", "t_compact_fault")
        .await?;
    let fuse = FuseTable::try_from_table(table.as_ref())?;
    let before_snapshot = fuse.read_table_snapshot().await?.unwrap();
    assert!(before_snapshot.segments.len() >= 2);
    let prefix = fuse.meta_location_generator().prefix().to_owned();
    let dal = ctx.get_application_level_data_operator()?.operator();
    let list = |dir: &'static str| {
        let dal = dal.clone();
        let path = format!("{prefix}/{dir}/");
        async move {
            let mut paths = dal
                .list(&path)
                .await?
                .iter()
                .map(|entry| entry.path().to_string())
                .collect::<Vec<_>>();
            paths.sort();
            Ok::<_, ErrorCode>(paths)
        }
    };
    let before_segments = list("_sg").await?;
    let before_stats = list("_hs").await?;
    assert!(
        !before_stats.is_empty(),
        "this test requires source stats files"
    );

    // Both outputs start together. Fail either PUT and check the successful
    // sibling cannot survive as an unreferenced file.
    for output in ["_sg", "_hs"] {
        let fault = FaultInjection::install(
            FaultRule::new(
                FaultOp::Write,
                format!("{prefix}/{output}/"),
                FaultKind::Permanent,
            )
            .in_root(fixture.storage_root()),
        );
        let err = fixture
            .execute_command("OPTIMIZE TABLE default.t_compact_fault COMPACT SEGMENT")
            .await
            .expect_err("one compact output write should fail");
        assert_ne!(err.code(), ErrorCode::UNWIND_ERROR);
        assert!(
            fault.hits() >= 1,
            "the {output} write fault was not exercised"
        );
        fault.remove();
        assert_eq!(before_segments, list("_sg").await?);
        assert_eq!(before_stats, list("_hs").await?);
        let table = catalog
            .get_table(&ctx.get_tenant(), "default", "t_compact_fault")
            .await?;
        let fuse = FuseTable::try_from_table(table.as_ref())?;
        assert_eq!(
            fuse.read_table_snapshot().await?.unwrap().segments,
            before_snapshot.segments
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_failed_segment_write_fails_the_statement_and_leaves_the_table_intact() -> Result<()> {
    let _serial = SERIAL.lock().await;
    let (fixture, prefix) = setup().await?;

    let fault = FaultInjection::install(
        FaultRule::new(
            FaultOp::Write,
            format!("{prefix}/_sg/"),
            FaultKind::Permanent,
        )
        .in_root(fixture.storage_root()),
    );
    let insert = format!(
        "INSERT INTO {}.{} VALUES (3, (3, 3))",
        fixture.default_db_name(),
        fixture.default_table_name()
    );
    let err = fixture.execute_command(&insert).await.unwrap_err();
    assert_ne!(
        err.code(),
        ErrorCode::UNWIND_ERROR,
        "storage failure must not panic: {err}"
    );
    assert!(fault.hits() >= 1, "the fault was never exercised");
    fault.remove();

    assert_eq!(
        count(&fixture).await?,
        2,
        "a failed commit must not change the table"
    );
    Ok(())
}
