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

use databend_common_catalog::table::Table;
use databend_common_expression::DataBlock;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::number::NumberScalar;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_query::sessions::TableContextProgress;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::*;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use futures_util::TryStreamExt;

#[derive(Debug)]
struct SummaryRow {
    database: String,
    object: String,
    kind: String,
    components: String,
    refreshed_blocks: u64,
    read_bytes: u64,
    written_bytes: u64,
    status: String,
    error: Option<String>,
}

fn decode_summary_rows(blocks: &[DataBlock]) -> Vec<SummaryRow> {
    let mut rows = Vec::new();
    for block in blocks {
        if block.num_rows() == 0 {
            continue;
        }
        assert_eq!(block.num_columns(), 10);
        for r in 0..block.num_rows() {
            let get_str = |c: usize| -> String {
                let val = block.get_by_offset(c).value();
                match unsafe { val.index_unchecked(r) } {
                    ScalarRef::String(s) => s.to_string(),
                    other => panic!("expected String at col {c}, got {other:?}"),
                }
            };
            let get_opt_str = |c: usize| -> Option<String> {
                let val = block.get_by_offset(c).value();
                match unsafe { val.index_unchecked(r) } {
                    ScalarRef::Null => None,
                    ScalarRef::String(s) => Some(s.to_string()),
                    other => panic!("expected Nullable(String) at col {c}, got {other:?}"),
                }
            };
            let get_u64 = |c: usize| -> u64 {
                let val = block.get_by_offset(c).value();
                match unsafe { val.index_unchecked(r) } {
                    ScalarRef::Number(NumberScalar::UInt64(n)) => n,
                    other => panic!("expected UInt64 at col {c}, got {other:?}"),
                }
            };
            rows.push(SummaryRow {
                database: get_str(0),
                object: get_str(1),
                kind: get_str(2),
                components: get_str(3),
                refreshed_blocks: get_u64(4),
                read_bytes: get_u64(5),
                written_bytes: get_u64(6),
                status: get_str(7),
                error: get_opt_str(9),
            });
        }
    }
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unified_refresh_summary_write_progress_and_zero_s3_clean_ledger() -> anyhow::Result<()>
{
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    fixture
        .execute_command("SET enable_compact_after_write = 0")
        .await?;
    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.t_obs (
                id INT,
                body STRING,
                payload VARIANT
            ) ENABLE_VIRTUAL_COLUMN = TRUE"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.t_obs VALUES (1, 'hello unified refresh metrics', '{{\"k\": 42}}')"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "CREATE ASYNC INVERTED INDEX idx_body ON {db}.t_obs(body)"
        ))
        .await?;

    // 1. First REFRESH TABLE fuses Inverted Index + Virtual Column in 1 commit and records real write bytes.
    let ctx1 = fixture.new_query_ctx().await?;
    let blocks1 = TestFixture::execute_query_with_ctx(ctx1.clone(), &format!("REFRESH {db}.t_obs"))
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let rows1 = decode_summary_rows(&blocks1);
    assert_eq!(rows1.len(), 1);
    assert_eq!(rows1[0].database, db);
    assert_eq!(rows1[0].object, "t_obs");
    assert_eq!(rows1[0].kind, "TABLE");
    assert_eq!(rows1[0].components, "index+virtual");
    assert_eq!(rows1[0].refreshed_blocks, 1);
    assert!(rows1[0].read_bytes > 0);
    assert!(rows1[0].written_bytes > 0);
    assert_eq!(rows1[0].status, "REFRESHED");
    assert!(rows1[0].error.is_none());
    assert!(ctx1.get_write_progress().get_values().bytes > 0);

    // 2. Subsequent REFRESH ALL hits RefreshCleanLedger with ZERO storage read bytes!
    let ctx2 = fixture.new_query_ctx().await?;
    let blocks2 = TestFixture::execute_query_with_ctx(ctx2.clone(), "REFRESH ALL")
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let rows2 = decode_summary_rows(&blocks2);
    assert!(rows2.is_empty(), "expected 0 dirty objects, got {rows2:?}");
    assert_eq!(
        ctx2.get_io_stats().read_bytes,
        0,
        "clean REFRESH ALL must bypass storage I/O via RefreshCleanLedger"
    );

    // 3. Direct REFRESH TABLE on already-converged table reports 1 CLEAN summary row.
    let ctx3 = fixture.new_query_ctx().await?;
    let blocks3 =
        TestFixture::execute_query_with_ctx(ctx3.clone(), &format!("REFRESH TABLE {db}.t_obs"))
            .await?
            .try_collect::<Vec<_>>()
            .await?;
    let rows3 = decode_summary_rows(&blocks3);
    assert_eq!(rows3.len(), 1);
    assert_eq!(rows3[0].status, "CLEAN");
    assert_eq!(rows3[0].refreshed_blocks, 0);
    assert_eq!(rows3[0].components, "-");

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_all_isolates_corrupted_table_and_converges_healthy_siblings()
-> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    for name in ["t_broken", "t_healthy"] {
        fixture
            .execute_command(&format!("CREATE TABLE {db}.{name} (id INT, body STRING)"))
            .await?;
        fixture
            .execute_command(&format!(
                "INSERT INTO {db}.{name} VALUES (1, 'resilient refresh scheduler')"
            ))
            .await?;
        fixture
            .execute_command(&format!(
                "CREATE ASYNC INVERTED INDEX idx_{name} ON {db}.{name}(body)"
            ))
            .await?;
    }

    // Corrupt `t_broken` by deleting its underlying Parquet block file directly from storage.
    let ctx = fixture.new_query_ctx().await?;
    let broken_tbl = ctx
        .get_table(&fixture.default_catalog_name(), &db, "t_broken")
        .await?;
    let broken_fuse = FuseTable::try_from_table(broken_tbl.as_ref())?;
    let snap = broken_fuse.read_table_snapshot().await?.unwrap();
    let seg_reader = SegmentInfoReader::new(broken_fuse.get_operator(), broken_fuse.schema());
    let seg = seg_reader
        .read(&snap.segments[0], &CachePolicy::BYPASS)
        .await?;
    let blk_path = seg.block_metas()?[0].location.0.clone();
    broken_fuse.get_operator().delete(&blk_path).await?;

    // REFRESH DATABASE must isolate `t_broken` as FAILED while converging `t_healthy` as REFRESHED!
    let refresh_ctx = fixture.new_query_ctx().await?;
    let blocks =
        TestFixture::execute_query_with_ctx(refresh_ctx, &format!("REFRESH DATABASE {db}"))
            .await?
            .try_collect::<Vec<_>>()
            .await?;
    let rows = decode_summary_rows(&blocks);
    assert_eq!(rows.len(), 2, "expected 2 summary rows, got {rows:?}");

    let broken_row = rows.iter().find(|r| r.object == "t_broken").unwrap();
    assert_eq!(broken_row.status, "FAILED");
    assert!(broken_row.error.is_some());

    let healthy_row = rows.iter().find(|r| r.object == "t_healthy").unwrap();
    assert_eq!(healthy_row.status, "REFRESHED");
    assert_eq!(healthy_row.refreshed_blocks, 1);
    assert!(healthy_row.written_bytes > 0);
    assert!(healthy_row.error.is_none());

    Ok(())
}
