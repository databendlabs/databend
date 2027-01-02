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

use databend_common_catalog::table::Table;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_common_version::BUILD_INFO;
use databend_query::sessions::QueryContext;
use databend_query::sessions::Session;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::execute_command;
use databend_query::test_kits::execute_query;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use futures_util::TryStreamExt;

#[derive(Debug)]
pub(super) struct OptimizeRow {
    pub table: String,
    pub action: String,
    pub status: String,
    pub blocks_before: u64,
    pub blocks_after: u64,
    pub refreshed_blocks: u64,
    pub components: String,
    pub read_bytes: u64,
    pub written_bytes: u64,
    pub error: Option<String>,
}

pub(super) async fn setup_fixture() -> anyhow::Result<(TestFixture, String)> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture.execute_command(&format!("USE {db}")).await?;
    fixture
        .execute_command("SET enable_compact_after_write = 0")
        .await?;
    fixture
        .execute_command("SET inverted_index_build_threshold = 0")
        .await?;
    Ok((fixture, db))
}

pub(super) async fn fuse_table(
    fixture: &TestFixture,
    db: &str,
    name: &str,
) -> anyhow::Result<(Arc<QueryContext>, FuseTable)> {
    let ctx = fixture.new_query_ctx().await?;
    let table = ctx.get_table("default", db, name).await?;
    let fuse = FuseTable::try_from_table(table.as_ref())?.clone();
    Ok((ctx, fuse))
}

pub(super) async fn snapshot_segments(table: &FuseTable) -> anyhow::Result<Vec<Location>> {
    Ok(table.read_table_snapshot().await?.unwrap().segments.clone())
}

pub(super) async fn segment_blocks(
    table: &FuseTable,
    segment: &Location,
) -> anyhow::Result<Vec<Arc<BlockMeta>>> {
    let reader = SegmentInfoReader::new(table.get_operator(), table.schema());
    Ok(reader
        .read(segment, &CachePolicy::BYPASS)
        .await?
        .block_metas()?)
}

pub(super) async fn optimize_rows(
    fixture: &TestFixture,
    sql: &str,
) -> anyhow::Result<Vec<OptimizeRow>> {
    let blocks: Vec<_> = fixture.execute_query(sql).await?.try_collect().await?;
    let mut rows = Vec::new();
    for block in &blocks {
        for r in 0..block.num_rows() {
            let cell = |col: usize| block.get_by_offset(col).index(r).unwrap();
            let text = |col: usize| cell(col).into_string().unwrap().to_string();
            let num = |col: usize| cell(col).to_string().parse::<u64>().unwrap();
            rows.push(OptimizeRow {
                table: text(1),
                action: text(2),
                status: text(3),
                blocks_before: num(4),
                blocks_after: num(5),
                refreshed_blocks: num(6),
                components: text(7),
                read_bytes: num(8),
                written_bytes: num(9),
                error: cell(11).into_string().ok().map(str::to_string),
            });
        }
    }
    Ok(rows)
}

pub(super) async fn exec_on(
    session: &Arc<Session>,
    sql: &str,
) -> databend_common_exception::Result<()> {
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    execute_command(ctx, sql).await
}

pub(super) async fn query_i64s_on(
    session: &Arc<Session>,
    sql: &str,
) -> databend_common_exception::Result<Vec<i64>> {
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let blocks: Vec<_> = execute_query(ctx, sql).await?.try_collect().await?;
    let mut out = Vec::new();
    for block in &blocks {
        for r in 0..block.num_rows() {
            out.push(
                block
                    .get_by_offset(0)
                    .index(r)
                    .unwrap()
                    .to_string()
                    .parse::<i64>()
                    .unwrap(),
            );
        }
    }
    Ok(out)
}

pub(super) async fn query_u64_row_on(
    session: &Arc<Session>,
    sql: &str,
    cols: usize,
) -> anyhow::Result<Vec<u64>> {
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let blocks: Vec<_> = execute_query(ctx, sql).await?.try_collect().await?;
    let mut out = Vec::with_capacity(cols);
    for col in 0..cols {
        out.push(
            blocks[0]
                .get_by_offset(col)
                .index(0)
                .unwrap()
                .to_string()
                .parse::<u64>()?,
        );
    }
    Ok(out)
}
