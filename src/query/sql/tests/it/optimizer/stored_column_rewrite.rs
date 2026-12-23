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

use std::io::Write;

use databend_common_exception::Result;
use databend_common_sql::plans::Plan;

use crate::framework::golden::SqlTestCase;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::setup_context;
use crate::framework::golden::write_case_header;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_stored_column_rewrite_plans() -> Result<()> {
    let setup: &[&str] = &[
        "CREATE TABLE items(
            id STRING NOT NULL,
            data VARIANT NOT NULL,
            has_item_id BOOLEAN AS (data['item']['id'] IS NOT NULL) STORED,
            item_id_str STRING AS (data['item']['id']::STRING) STORED,
            title_nullable STRING AS (data['item']['title']::STRING) STORED,
            title_coalesce STRING AS (COALESCE(data['item']['sub']::STRING, '')) STORED,
            id_lower_widened STRING AS (LOWER(id)) STORED,
            v_str STRING AS (data['item']['title']::STRING) VIRTUAL,
            v_vec VECTOR(3) AS ([1.0, 2.0, 3.0]::VECTOR(3)) VIRTUAL,
            v_geo GEOMETRY AS (to_geometry('POINT(1 2)')) VIRTUAL,
            updated_ts TIMESTAMP AS (TRY_TO_TIMESTAMP(data['updated_at']::STRING, '%Y-%m-%dT%H:%M:%S%.f%z')) STORED,
            created_day DATE AS (TRY_TO_DATE(data['created_day']::STRING, '%Y-%m-%d')) STORED,
            unsafe_ts TIMESTAMP AS (TRY_TO_TIMESTAMP(data['local_ts']::STRING, '%Y-%m-%dT%H:%M:%S%.f-04:00')) STORED,
            v_bool BOOLEAN AS (data['item']['id'] IS NOT NULL) VIRTUAL
        ) ENGINE = FUSE",
        "CREATE INVERTED INDEX idx_title_nullable ON items(title_nullable)",
        "CREATE INVERTED INDEX idx_title_coalesce ON items(title_coalesce)",
        "CREATE INVERTED INDEX idx_id_lower_widened ON items(id_lower_widened)",
    ];

    let cases = [
        SqlTestCase {
            name: "nullable_widened_boolean_and_explicit_tz_timestamp_rewrite",
            description: "Nullable-widened BOOLEAN STORED columns (`IS NOT NULL`) and explicit-offset `%z` / `%Y-%m-%d` STORED columns prune the raw `data` VARIANT scan to zero columns.",
            setup_sqls: setup,
            sql: "SELECT id, data['item']['id']::STRING, TRY_TO_TIMESTAMP(data['updated_at']::STRING, '%Y-%m-%dT%H:%M:%S%.f%z'), TRY_TO_DATE(data['created_day']::STRING, '%Y-%m-%d') FROM items WHERE data['item']['id'] IS NOT NULL",
        },
        SqlTestCase {
            name: "literal_offset_without_percent_z_is_not_rewritten",
            description: "Format strings with literal `-04:00` instead of `%z` depend on session `tz` and must retain the authoritative `data` column.",
            setup_sqls: setup,
            sql: "SELECT id, TRY_TO_TIMESTAMP(data['local_ts']::STRING, '%Y-%m-%dT%H:%M:%S%.f-04:00') FROM items",
        },
        SqlTestCase {
            name: "match_transparently_rewrites_to_nullable_stored_inverted_index",
            description: "MATCH(expr, '...') transparently rewrites raw JSON extraction to the indexed Nullable STORED column and pushes down InvertedIndexInfo.",
            setup_sqls: setup,
            sql: "SELECT id, SCORE() FROM items WHERE MATCH(data['item']['title']::STRING, 'wireless')",
        },
        SqlTestCase {
            name: "match_rewrites_coalesce_expression_to_stored_inverted_index",
            description: "MATCH(COALESCE(...), '...') transparently rewrites to the indexed STORED column.",
            setup_sqls: setup,
            sql: "SELECT id FROM items WHERE MATCH(COALESCE(data['item']['sub']::STRING, ''), 'pro')",
        },
        SqlTestCase {
            name: "match_unwraps_nullability_cast_for_widened_nullable_stored_inverted_index",
            description: "MATCH(expr, '...') unwraps the synthesized nullability cast when a NOT NULL expression matches a nullable-widened STORED column.",
            setup_sqls: setup,
            sql: "SELECT id FROM items WHERE MATCH(LOWER(id), 'sku_1')",
        },
    ];

    let mut file = open_golden_file("optimizer", "stored_column_rewrite.txt")?;
    for case in &cases {
        let ctx = setup_context(case).await?;
        let raw = ctx.bind_sql(case.sql).await?;
        let planned = ctx.optimize_plan(raw).await?;
        let Plan::Query {
            s_expr, metadata, ..
        } = &planned
        else {
            unreachable!()
        };
        let expr = s_expr.planned()?.expr();
        expr.validate_types(metadata)?;
        expr.validate_column_scope(metadata)?;
        let rewritten: Vec<String> = {
            let md = metadata.read();
            let mut cols: Vec<String> = md
                .rewritten_stored_columns(0)
                .into_iter()
                .flatten()
                .map(|sym| md.column(*sym).name())
                .collect();
            cols.sort();
            cols
        };
        write_case_header(&mut file, case)?;
        writeln!(file, "Rewritten stored columns: {:?}", rewritten)?;
        writeln!(
            file,
            "Physical Plan:\n{}\n",
            planned.format_indent(Default::default(), &ctx.stat_context()?)?
        )?;
    }

    // Verify all 4 table index types reject VIRTUAL computed columns during DDL binding.
    let ctx = setup_context(&cases[0]).await?;
    for bad_ddl in [
        "CREATE INVERTED INDEX idx_v_inv ON items(v_str)",
        "CREATE NGRAM INDEX idx_v_ng ON items(v_str)",
        "CREATE VECTOR INDEX idx_v_vec ON items(v_vec) distance='cosine'",
        "CREATE SPATIAL INDEX idx_v_geo ON items(v_geo)",
    ] {
        let err = ctx.bind_sql(bad_ddl).await.unwrap_err();
        assert!(
            err.message()
                .contains("does not support virtual computed column"),
            "expected VIRTUAL rejection for `{bad_ddl}`, got: {err}"
        );
    }

    // Named projection and wildcard (`SELECT *`) expansion must widen nullable VIRTUAL columns identically.
    let named_plan = ctx.bind_sql("SELECT v_bool FROM items").await?;
    let star_plan = ctx
        .bind_sql("SELECT v_bool FROM (SELECT * FROM items)")
        .await?;
    assert_eq!(named_plan.schema(), star_plan.schema());
    assert!(named_plan.schema().field(0).data_type().is_nullable());
    Ok(())
}
