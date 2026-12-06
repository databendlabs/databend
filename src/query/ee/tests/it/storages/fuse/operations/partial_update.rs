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

use databend_common_expression::DataBlock;
use databend_common_expression::block_debug::pretty_format_blocks;
use databend_enterprise_query::test_kits::context::EESetup;
use databend_query::test_kits::TestFixture;
use futures::TryStreamExt;

async fn query(fixture: &TestFixture, sql: &str) -> anyhow::Result<String> {
    let blocks: Vec<DataBlock> = fixture.execute_query(sql).await?.try_collect().await?;
    Ok(pretty_format_blocks(&blocks)?)
}

/// A table with a computed column or a table index rewrites whole blocks on UPDATE: a partial
/// UPDATE maintains neither. Each case runs the same statements on `t`, which sets
/// `enable_partial_update`, and on `t_ref`, which does not, and compares the results.
#[tokio::test(flavor = "multi_thread")]
async fn test_partial_update_falls_back_for_computed_columns_and_indexes() -> anyhow::Result<()> {
    for (columns, index) in [
        (
            "id int not null, a int, s string, c bigint as (a + 1) stored",
            None,
        ),
        (
            "id int not null, a int, s string, c bigint as (a + 1) virtual",
            None,
        ),
        (
            "id int not null, a int, s string",
            Some("create inverted index idx on {t}(s)"),
        ),
        (
            "id int not null, a int, s string",
            Some("create ngram index idx on {t}(s)"),
        ),
    ] {
        let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
        for (table, options) in [("t", "enable_partial_update = true"), ("t_ref", "")] {
            let mut statements = vec![format!(
                "create table {table} ({columns}) row_per_block = 4 {options}"
            )];
            statements.extend(index.map(|index| index.replace("{t}", table)));
            statements.extend([
                format!(
                    "insert into {table} (id, a, s) \
                     select number, number, concat('s', number::string) from numbers(12)"
                ),
                format!("update {table} set a = a + 100, s = 'new' where id % 3 = 0"),
            ]);
            for sql in statements {
                fixture.execute_command(&sql).await?;
            }
        }

        // `fuse_column` reports each column in the file that stores it.
        let split = query(
            &fixture,
            "select count(distinct block_location) > \
             (select count(*) from fuse_block('default', 't')) from fuse_column('default', 't')",
        )
        .await?;
        assert!(split.contains("false"), "{columns} {index:?}: {split}");

        for sql in [
            "select * from {t} order by id",
            "select id from {t} where a = 103 order by id",
            "select id from {t} where s = 'new' order by id",
        ] {
            assert_eq!(
                query(&fixture, &sql.replace("{t}", "t")).await?,
                query(&fixture, &sql.replace("{t}", "t_ref")).await?,
                "{columns} {index:?}: {sql}"
            );
        }
    }
    Ok(())
}
