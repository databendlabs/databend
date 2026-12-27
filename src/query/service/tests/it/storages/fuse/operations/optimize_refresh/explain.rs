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

use super::Env;
use super::Result;

/// Pins logical and physical `EXPLAIN` plan shapes for `OPTIMIZE TABLE`, `COMPACT`,
/// `COMPACT SEGMENT`, `RECLUSTER`, `REFRESH`, and `OPTIMIZE TABLES`, and proves `EXPLAIN`
/// (including `COMPACT SEGMENT`) never writes segment or stats files to storage.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_explain_plan_shapes() -> Result {
    let env = Env::setup().await?;
    env.run(&["SET max_threads = 4"]).await?;
    env.seed_all_index_table("t_plain", "plain").await?;

    assert_eq!(
        env.explain("EXPLAIN (LOGICAL) OPTIMIZE TABLE t_plain")
            .await?,
        "\
OptimizeTable: default.<db>.t_plain
├── Stage 1/2: OptimizeCompactBlock: default.<db>.t_plain
└── Stage 2/2: Refresh: default.<db>.t_plain (components=ALL)"
    );

    assert_eq!(
        env.explain("EXPLAIN OPTIMIZE TABLE t_plain").await?,
        "\
OptimizeTable: <db>.t_plain
├── Stage 1/2: COMPACT
│   └── CommitSink
│       └── CompactSource
│           ├── table: <db>.t_plain
│           ├── mode: eager
│           ├── parts: 2, input_blocks: 2, rows: 2
│           ├── touched_segments: 3, stopped_at_limit: false
│           ├── ttl_filter: false
│           └── coordination: segment_claims (max_segments_per_round: 64)
└── Stage 2/2: REFRESH
    └── CommitSink
        └── RefreshSource
            ├── table: <db>.t_plain
            ├── execution: local (nodes: 1)
            ├── round_blocks: 3 (segments: 3, exhausted: true)
            ├── components: [index: 3, virtual: 3]
            ├── indexes: [inv_plain, ng_plain, sp_plain, vec_plain]
            ├── virtual_segments: 3
            └── coordination: segment_claims (max_segments_per_round: 128)"
    );

    env.run(&["SET compact_max_block_selection = 2"]).await?;
    assert_eq!(
        env.explain("EXPLAIN OPTIMIZE TABLE t_plain REFRESH")
            .await?,
        "\
CommitSink
└── RefreshSource
    ├── table: <db>.t_plain
    ├── execution: local (nodes: 1)
    ├── round_blocks: 2 (segments: 2, exhausted: false)
    ├── components: [index: 2, virtual: 2]
    ├── indexes: [inv_plain, ng_plain, sp_plain, vec_plain]
    ├── virtual_segments: 2
    └── coordination: segment_claims (max_segments_per_round: 128)"
    );
    env.run(&["UNSET compact_max_block_selection"]).await?;

    env.run(&["OPTIMIZE TABLE t_plain"]).await?;
    assert_eq!(
        env.explain("EXPLAIN OPTIMIZE TABLE t_plain").await?,
        "\
OptimizeTable: <db>.t_plain
├── Stage 1/2: COMPACT
│   └── CompactBlockNoOp
└── Stage 2/2: REFRESH
    └── RefreshNoOp"
    );

    // COMPACT SEGMENT EXPLAIN must match exact plan shape and write zero files to storage.
    env.append_two_full_segments("t_plain").await?;
    let files_before = env.list_table_files("t_plain").await?;
    assert_eq!(
        env.explain("EXPLAIN OPTIMIZE TABLE t_plain COMPACT SEGMENT")
            .await?,
        "\
CommitSink
└── CompactSegment
    ├── table: <db>.t_plain
    ├── removed_segments: 2, replaced_segments: 1, touched_segments: 3
    ├── stopped_at_limit: false
    └── coordination: segment_claims (max_segments_per_round: 128)"
    );
    let files_after = env.list_table_files("t_plain").await?;
    assert_eq!(
        files_before, files_after,
        "EXPLAIN COMPACT SEGMENT must not write any files to storage"
    );

    env.run(&["OPTIMIZE TABLE t_plain COMPACT SEGMENT"]).await?;
    assert_eq!(
        env.explain("EXPLAIN OPTIMIZE TABLE t_plain COMPACT SEGMENT")
            .await?,
        "CompactSegmentNoOp"
    );

    // Clustered table: 3-stage expansion and canonical reordering.
    env.run(&[
        "CREATE TABLE t_clustered (id INT NOT NULL, body STRING NOT NULL) CLUSTER BY (id) ROW_PER_BLOCK = 2 BLOCK_PER_SEGMENT = 4",
        "INSERT INTO t_clustered VALUES (1, 'one'), (3, 'three')",
        "INSERT INTO t_clustered VALUES (2, 'two')",
        "INSERT INTO t_clustered VALUES (4, 'four')",
        "CREATE ASYNC INVERTED INDEX inv_cl ON t_clustered(body)",
    ])
    .await?;
    assert_eq!(
        env.explain("EXPLAIN (LOGICAL) OPTIMIZE TABLE t_clustered REFRESH INDEX (inv_cl) LIMIT 10, RECLUSTER FINAL LIMIT 5, COMPACT LIMIT 2").await?,
        "\
OptimizeTable: default.<db>.t_clustered
├── Stage 1/3: OptimizeCompactBlock: default.<db>.t_clustered (segment_limit=2)
├── Stage 2/3: ReclusterTable: default.<db>.t_clustered (final=true, limit=5)
└── Stage 3/3: Refresh: default.<db>.t_clustered (components=INDEX (inv_cl), limit=10)"
    );
    assert_eq!(
        env.explain("EXPLAIN OPTIMIZE TABLE t_clustered").await?,
        "\
OptimizeTable: <db>.t_clustered
├── Stage 1/3: COMPACT
│   └── CommitSink
│       └── CompactSource
│           ├── table: <db>.t_clustered
│           ├── mode: eager
│           ├── parts: 2, input_blocks: 2, rows: 2
│           ├── touched_segments: 3, stopped_at_limit: false
│           ├── ttl_filter: false
│           └── coordination: segment_claims (max_segments_per_round: 64)
├── Stage 2/3: RECLUSTER
│   └── CommitSink
│       └── ReclusterRangeSink
│           ├── table: <db>.t_clustered, cluster_key: (id), target_level: 1
│           ├── mode: lineage_single
│           ├── execution: local (nodes: 1)
│           ├── input_blocks: 2, rows: 3, commit: [removed_segments: 2, retained_blocks: 0]
│           ├── pipeline: [KeyScan -> StreamingPageGather -> BlockSerialize]
│           ├── features: [index_merge: false, virtual_column: false, ttl_filter: false]
│           └── ReclusterRangeSource
│               └── phase_a_blocks: 0 (bypassed)
└── Stage 3/3: REFRESH
    └── CommitSink
        └── RefreshSource
            ├── table: <db>.t_clustered
            ├── execution: local (nodes: 1)
            ├── round_blocks: 3 (segments: 3, exhausted: true)
            ├── components: [index: 3]
            ├── indexes: [inv_cl]
            └── coordination: segment_claims (max_segments_per_round: 128)"
    );

    assert_eq!(
        env.explain(&format!(
            "EXPLAIN OPTIMIZE TABLES FROM {} REFRESH LIMIT 50",
            env.database
        ))
        .await?,
        "\
RefreshTables
├── scope: default.<db>
├── limit: 50
└── coordination: segment_claims (max_segments_per_round: 128)"
    );
    assert_eq!(
        env.explain("EXPLAIN (LOGICAL) OPTIMIZE TABLES REFRESH")
            .await?,
        "RefreshTables: default.*"
    );
    Ok(())
}
