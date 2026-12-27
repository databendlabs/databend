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

use std::collections::HashMap;

use databend_common_base::base::tokio;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::types::MutableBitmap;
use databend_common_sql::Planner;
use databend_common_sql::plans::Plan;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::operations::read::condition_cache;
use databend_common_storages_fuse::operations::read::condition_cache::ConditionKeys;
use databend_query::interpreters::SelectInterpreter;
use databend_query::physical_plans::FuseBlockRead;
use databend_query::physical_plans::PhysicalPlan;
use databend_query::physical_plans::TableScan;
use databend_query::sessions::TableContextSettings;
use databend_query::test_kits::MockS3;
use databend_query::test_kits::TestFixture;
use databend_storages_common_table_meta::meta::Compression;
use futures::TryStreamExt;

/// An entry at the location of a block of an external table is not used: the user writes the
/// storage of the table, and can list the location of a block of another table, so the entry may
/// be of other data. A standard table uses it, which shows the entry is the one a scan looks up.
#[tokio::test(flavor = "multi_thread")]
async fn test_condition_cache_only_for_standard_tables() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    let db = fixture.default_db_name();
    let location = MockS3::instance().location_sql(&MockS3::unique_root());
    for sql in [
        format!("create database {db}"),
        format!("create table {db}.standard(id int, s string)"),
        format!("create table {db}.external(id int, s string) {location}"),
        format!("insert into {db}.standard values (1, 'a'), (2, 'b'), (3, 'c')"),
        format!("insert into {db}.external values (1, 'a'), (2, 'b'), (3, 'c')"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    for (table, expected) in [("standard", ["3", "6"]), ("external", ["1", "1"])] {
        let filter = format!("from {db}.{table} where s = 'a'");
        // A forged entry: `s = 'a'` selects every row of each block.
        let keys = condition_keys(&fixture, &format!("select id {filter}")).await?;
        for part in parts(&fixture, &db, table).await? {
            let part = FuseBlockPartInfo::from_part(&part)?;
            let rows = MutableBitmap::from_len_set(part.nums_rows).into();
            condition_cache::insert(keys.whole, part, &rows);
        }

        let sql =
            format!("settings (enable_condition_cache = 1) select count(*), sum(id) {filter}");
        assert_eq!(first_row(&fixture, &sql).await?, expected, "{table}");
    }
    Ok(())
}

/// The condition cache keys of the prewhere filter of the scan of `sql`.
async fn condition_keys(fixture: &TestFixture, sql: &str) -> Result<ConditionKeys> {
    let ctx = fixture.new_query_ctx().await?;
    let (plan, _) = Planner::new(ctx.clone()).plan_sql(sql).await?;
    let Plan::Query {
        s_expr,
        metadata,
        bind_context,
        formatted_ast,
        ignore_result,
        ..
    } = plan
    else {
        unreachable!("{sql} is a query");
    };
    let interpreter = SelectInterpreter::try_create(
        ctx.clone(),
        *bind_context,
        s_expr.planned()?.clone(),
        metadata,
        formatted_ast,
        ignore_result,
    )?;
    let physical_plan = interpreter.build_physical_plan().await?;
    let source = scan_source(&physical_plan).expect("a table scan");
    let prewhere = source
        .push_downs
        .as_ref()
        .and_then(|push_downs| push_downs.prewhere.as_ref())
        .expect("a prewhere filter");
    let schema = source.source_info.schema();
    Ok(condition_cache::condition_keys(prewhere, &schema, &ctx.get_function_context()?).unwrap())
}

fn scan_source(plan: &PhysicalPlan) -> Option<&DataSourcePlan> {
    if let Some(scan) = plan.as_any().downcast_ref::<TableScan>() {
        return Some(&scan.source);
    }
    if let Some(scan) = plan.as_any().downcast_ref::<FuseBlockRead>() {
        return Some(&scan.source);
    }
    plan.children().find_map(scan_source)
}

/// The parts of the blocks of the table, as a scan reads them.
async fn parts(fixture: &TestFixture, db: &str, table: &str) -> Result<Vec<PartInfoPtr>> {
    let blocks = query(
        fixture,
        &format!("select block_location, row_count from fuse_block('{db}', '{table}')"),
    )
    .await?;
    let mut parts = Vec::new();
    for block in blocks {
        for row in 0..block.num_rows() {
            let location = block.get_by_offset(0).index(row).unwrap().to_string();
            let rows = block.get_by_offset(1).index(row).unwrap().to_string();
            parts.push(FuseBlockPartInfo::create(
                location.trim_matches('\'').to_string(),
                None,
                0,
                None,
                rows.parse().unwrap(),
                HashMap::new(),
                None,
                Compression::Lz4Raw,
                None,
                None,
                None,
                vec![],
            ));
        }
    }
    assert!(!parts.is_empty(), "{db}.{table} has blocks");
    Ok(parts)
}

async fn query(fixture: &TestFixture, sql: &str) -> Result<Vec<DataBlock>> {
    fixture.execute_query(sql).await?.try_collect().await
}

async fn first_row(fixture: &TestFixture, sql: &str) -> Result<Vec<String>> {
    let blocks = query(fixture, sql).await?;
    let block = blocks.iter().find(|block| block.num_rows() > 0).unwrap();
    Ok((0..block.num_columns())
        .map(|i| block.get_by_offset(i).index(0).unwrap().to_string())
        .collect())
}
