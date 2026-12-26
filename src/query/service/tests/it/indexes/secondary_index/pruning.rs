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

use databend_common_catalog::plan::PartInfoType;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_exception::Result;
use databend_common_pipeline::core::Pipeline;
use databend_common_sql::executor::table_read_plan::ToReadDataSourcePlan;
use databend_common_sql::parse_to_filters;
use databend_common_storages_fuse::FuseTable;
use databend_query::pipelines::executor::ExecutorSettings;
use databend_query::pipelines::executor::QueryPipelineExecutor;
use databend_query::sessions::TableContextSettings;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;

/// The number of blocks a scan of `default.t` with `filter` reads with and without
/// distributed pruning enabled. Selective indexed scans are planned eagerly in either mode.
async fn scanned_blocks(fixture: &TestFixture, filter: &str, indexed: bool) -> Result<usize> {
    let mut counts = Vec::new();
    for distributed in ["0", "1"] {
        let ctx = fixture.new_query_ctx().await?;
        let settings = ctx.get_settings();
        settings.set_setting("enable_prune_cache".to_string(), "0".to_string())?;
        settings.set_setting(
            "enable_distributed_pruning".to_string(),
            distributed.to_string(),
        )?;
        let table = ctx.get_table("default", "default", "t").await?;
        let push_downs = Some(PushDownInfo {
            filters: Some(parse_to_filters(ctx.clone(), table.clone(), filter)?),
            ..Default::default()
        });
        let plan = table
            .read_plan(ctx.clone(), push_downs, None, false, false)
            .await?;
        let lazy = matches!(plan.parts.partitions_type(), PartInfoType::LazyLevel);
        assert_eq!(
            lazy,
            distributed == "1" && !indexed,
            "unexpected scan path for {filter}"
        );
        if !lazy {
            counts.push(plan.parts.len());
            continue;
        }
        let mut source = Pipeline::create();
        let Some(prune) = table.build_prune_pipeline(ctx.clone(), &plan, &mut source, 0)? else {
            counts.push(0);
            continue;
        };
        let rx = FuseTable::try_from_table(table.as_ref())?
            .pruned_result_receiver
            .lock()
            .clone()
            .unwrap();
        QueryPipelineExecutor::create(prune, ExecutorSettings::try_create(ctx)?)?.execute()?;
        let mut parts = 0;
        while let Ok(part) = rx.recv().await {
            part?;
            parts += 1;
        }
        counts.push(parts);
    }
    assert_eq!(counts[0], counts[1], "pruning of `{filter}` in both modes");
    Ok(counts[0])
}

/// Every block holds 0 and 1000, so neither its range nor a Bloom filter, which the table
/// has none of, tells them apart: only the SECONDARY index prunes them.
#[tokio::test(flavor = "multi_thread")]
async fn test_secondary_index_prunes_blocks() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    fixture
        .execute_command("CREATE TABLE default.t (a INT, b INT NOT NULL) bloom_index_columns = ''")
        .await?;
    for k in 1..=3 {
        fixture
            .execute_command(&format!(
                "INSERT INTO default.t VALUES ({k}, 0), ({k}, {}), ({k}, 1000)",
                k * 10
            ))
            .await?;
    }
    fixture
        .execute_command("CREATE INDEX idx_b ON default.t (b)")
        .await?;
    assert_eq!(scanned_blocks(&fixture, "b = 20", false).await?, 3);

    fixture
        .execute_command("REFRESH INDEX idx_b ON default.t")
        .await?;
    assert_eq!(scanned_blocks(&fixture, "b = 20", true).await?, 1);
    assert_eq!(scanned_blocks(&fixture, "b = 20 OR b = 30", true).await?, 2);
    assert_eq!(scanned_blocks(&fixture, "b = 5", true).await?, 0);
    assert_eq!(scanned_blocks(&fixture, "b = 0", true).await?, 3);
    // Only conjuncts on the column alone are implied.
    assert_eq!(scanned_blocks(&fixture, "b = 20 OR a = 1", false).await?, 3);
    assert_eq!(scanned_blocks(&fixture, "b = 20 AND a > 0", true).await?, 1);

    // A block written after the refresh is not covered, and kept.
    fixture
        .execute_command("INSERT INTO default.t VALUES (4, 0), (4, 5), (4, 1000)")
        .await?;
    assert_eq!(scanned_blocks(&fixture, "b = 20", true).await?, 2);
    assert_eq!(scanned_blocks(&fixture, "b = 5", true).await?, 1);
    Ok(())
}
