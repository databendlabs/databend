//  Copyright 2021 Datafuse Labs.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use std::collections::HashMap;
use std::sync::Arc;
use std::vec;

use databend_common_expression::TableSchema;
use databend_common_meta_app::schema::OPT_KEY_SECONDARY_INDEX_OF;
use databend_common_meta_app::schema::TableInfo;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storages_fuse::operations::ConflictResolveContext;
use databend_common_storages_fuse::operations::MutationGenerator;
use databend_common_storages_fuse::operations::SnapshotChanges;
use databend_common_storages_fuse::operations::SnapshotGenerator;
use databend_query::test_kits::TestFixture;
use databend_storages_common_table_meta::meta::BlockDirectoryMeta;
use databend_storages_common_table_meta::meta::Statistics;

use crate::storages::fuse::utils::new_empty_snapshot;

/// base snapshot contains segments 1, 2, 3,
///
/// a delete operation wants to remove segment 2,
///
/// but it finds that the latest snapshot does not contain segment 2, which means segment 2 has been modified by other operations
///
/// i.e. in this test, segment 2 and 3 are compacted into segment 4
///
/// so the delete operation cannot be applied
#[test]
fn test_unresolvable_delete_conflict() {
    let mut base_snapshot = new_empty_snapshot(TableSchema::default());
    base_snapshot.segments = vec![
        ("1".to_string(), 1),
        ("2".to_string(), 1),
        ("3".to_string(), 1),
    ];

    let mut latest_snapshot = new_empty_snapshot(TableSchema::default());
    latest_snapshot.segments = vec![("1".to_string(), 1), ("4".to_string(), 1)];

    let ctx = ConflictResolveContext::ModifiedSegmentExistsInLatest(SnapshotChanges {
        appended_segments: vec![],
        replaced_segments: HashMap::new(),
        removed_segment_indexes: vec![1],
        removed_statistics: Statistics::default(),
        merged_statistics: Statistics::default(),
        filtered_rows: 0,
    });

    let mut generator = MutationGenerator::new(Some(Arc::new(base_snapshot)), MutationKind::Delete);
    generator.set_conflict_resolve_context(ctx);

    let result = generator.do_generate_new_snapshot(
        &TableInfo::default(),
        None,
        &Some(Arc::new(latest_snapshot)),
        TestFixture::default_table_meta_timestamps(),
        Default::default(),
    );
    assert!(result.is_err());
}

#[test]
/// base snapshot contains segments 1, 2, 3,
///
/// a delete operation wants to remove segment 2, and replace segment 3 with segment 8
///
/// the latest snapshot contains segments 2, 3, 4
///
/// the segments 2, 3 are still in the latest snapshot, so the delete operation can be applied
///
/// the delete operation is merged into the latest snapshot, by removing segments 2, 3, and adding segment 8 in the latest snapshot
fn test_resolvable_delete_conflict() {
    let mut base_snapshot = new_empty_snapshot(TableSchema::default());
    base_snapshot.segments = vec![
        ("1".to_string(), 1),
        ("2".to_string(), 1),
        ("3".to_string(), 1),
    ];

    base_snapshot.summary = Statistics {
        row_count: 6,
        block_count: 6,
        perfect_block_count: 6,
        uncompressed_byte_size: 6,
        compressed_byte_size: 6,
        index_size: 6,
        bloom_index_size: Some(6),
        ngram_index_size: Default::default(),
        inverted_index_size: Default::default(),
        vector_index_size: Default::default(),
        spatial_index_size: Default::default(),
        virtual_column_size: Default::default(),
        col_stats: HashMap::new(),
        virtual_col_stats: None,
        spatial_stats: None,
        cluster_stats: None,
        partition_stats: None,
        virtual_block_count: None,
        virtual_segment_schema: None,
        additional_stats_meta: None,
    };

    let mut latest_snapshot = new_empty_snapshot(TableSchema::default());
    latest_snapshot.segments = vec![
        ("2".to_string(), 1),
        ("3".to_string(), 1),
        ("4".to_string(), 1),
    ];

    latest_snapshot.summary = Statistics {
        row_count: 9,
        block_count: 9,
        perfect_block_count: 9,
        uncompressed_byte_size: 9,
        compressed_byte_size: 9,
        index_size: 9,
        bloom_index_size: Some(9),
        ngram_index_size: Default::default(),
        inverted_index_size: Default::default(),
        vector_index_size: Default::default(),
        spatial_index_size: Default::default(),
        virtual_column_size: Default::default(),
        col_stats: HashMap::new(),
        virtual_col_stats: None,
        spatial_stats: None,
        cluster_stats: None,
        partition_stats: None,
        virtual_block_count: None,
        virtual_segment_schema: None,
        additional_stats_meta: None,
    };

    let removed_statistics = Statistics {
        row_count: 5,
        block_count: 5,
        perfect_block_count: 5,
        uncompressed_byte_size: 5,
        compressed_byte_size: 5,
        index_size: 5,
        bloom_index_size: Some(5),
        ngram_index_size: Default::default(),
        inverted_index_size: Default::default(),
        vector_index_size: Default::default(),
        spatial_index_size: Default::default(),
        virtual_column_size: Default::default(),
        col_stats: HashMap::new(),
        virtual_col_stats: None,
        spatial_stats: None,
        cluster_stats: None,
        partition_stats: None,
        virtual_block_count: None,
        virtual_segment_schema: None,
        additional_stats_meta: None,
    };

    let merged_statistics = Statistics {
        row_count: 8,
        block_count: 8,
        perfect_block_count: 8,
        uncompressed_byte_size: 8,
        compressed_byte_size: 8,
        index_size: 8,
        bloom_index_size: Some(8),
        ngram_index_size: Default::default(),
        inverted_index_size: Default::default(),
        vector_index_size: Default::default(),
        spatial_index_size: Default::default(),
        virtual_column_size: Default::default(),
        col_stats: HashMap::new(),
        virtual_col_stats: None,
        spatial_stats: None,
        cluster_stats: None,
        partition_stats: None,
        virtual_block_count: None,
        virtual_segment_schema: None,
        additional_stats_meta: None,
    };

    let ctx = ConflictResolveContext::ModifiedSegmentExistsInLatest(SnapshotChanges {
        appended_segments: vec![],
        replaced_segments: HashMap::from([(2, ("8".to_string(), 1))]),
        removed_segment_indexes: vec![1],
        removed_statistics,
        merged_statistics,
        filtered_rows: 0,
    });

    let mut generator = MutationGenerator::new(Some(Arc::new(base_snapshot)), MutationKind::Delete);
    generator.set_conflict_resolve_context(ctx);

    let result = generator.do_generate_new_snapshot(
        &TableInfo::default(),
        None,
        &Some(Arc::new(latest_snapshot)),
        TestFixture::default_table_meta_timestamps(),
        Default::default(),
    );
    let snapshot = result.unwrap();
    let expected = vec![("8".to_string(), 1), ("4".to_string(), 1)];
    assert_eq!(snapshot.segments, expected);

    let actual = snapshot.summary;
    let expected = Statistics {
        row_count: 12,
        block_count: 12,
        perfect_block_count: 12,
        uncompressed_byte_size: 12,
        compressed_byte_size: 12,
        index_size: 12,
        bloom_index_size: Some(12),
        ngram_index_size: Default::default(),
        inverted_index_size: Default::default(),
        vector_index_size: Default::default(),
        spatial_index_size: Default::default(),
        virtual_column_size: Default::default(),
        col_stats: HashMap::new(),
        virtual_col_stats: None,
        spatial_stats: None,
        cluster_stats: None,
        partition_stats: None,
        virtual_block_count: None,
        virtual_segment_schema: None,
        additional_stats_meta: None,
    };
    assert_eq!(actual, expected);
}

#[test]
/// base snapshot contains segments 1, 2, 3,
///
/// a replace operation wants to remove segment 2, and replace segment 3 with segment 5, and append segment 6
///
/// the latest snapshot contains segments 2, 3, 4
///
/// the segments 2, 3 are still in the latest snapshot, so the replace operation can be applied
///
/// the replace operation is merged into the latest snapshot, by removing segments 2, 3, and adding segment 6,5 in the latest snapshot
fn test_resolvable_replace_conflict() {
    let mut base_snapshot = new_empty_snapshot(TableSchema::default());
    base_snapshot.segments = vec![
        ("1".to_string(), 1),
        ("2".to_string(), 1),
        ("3".to_string(), 1),
    ];

    base_snapshot.summary = Statistics {
        row_count: 6,
        block_count: 6,
        perfect_block_count: 6,
        uncompressed_byte_size: 6,
        compressed_byte_size: 6,
        index_size: 6,
        bloom_index_size: Some(6),
        ngram_index_size: Default::default(),
        inverted_index_size: Default::default(),
        vector_index_size: Default::default(),
        spatial_index_size: Default::default(),
        virtual_column_size: Default::default(),
        col_stats: HashMap::new(),
        virtual_col_stats: None,
        spatial_stats: None,
        cluster_stats: None,
        partition_stats: None,
        virtual_block_count: None,
        virtual_segment_schema: None,
        additional_stats_meta: None,
    };

    let mut latest_snapshot = new_empty_snapshot(TableSchema::default());
    latest_snapshot.segments = vec![
        ("2".to_string(), 1),
        ("3".to_string(), 1),
        ("4".to_string(), 1),
    ];

    latest_snapshot.summary = Statistics {
        row_count: 9,
        block_count: 9,
        perfect_block_count: 9,
        uncompressed_byte_size: 9,
        compressed_byte_size: 9,
        index_size: 9,
        bloom_index_size: Some(9),
        ngram_index_size: Default::default(),
        inverted_index_size: Default::default(),
        vector_index_size: Default::default(),
        spatial_index_size: Default::default(),
        virtual_column_size: Default::default(),
        col_stats: HashMap::new(),
        virtual_col_stats: None,
        spatial_stats: None,
        cluster_stats: None,
        partition_stats: None,
        virtual_block_count: None,
        virtual_segment_schema: None,
        additional_stats_meta: None,
    };

    let removed_statistics = Statistics {
        row_count: 5,
        block_count: 5,
        perfect_block_count: 5,
        uncompressed_byte_size: 5,
        compressed_byte_size: 5,
        index_size: 5,
        bloom_index_size: Some(5),
        ngram_index_size: Default::default(),
        inverted_index_size: Default::default(),
        vector_index_size: Default::default(),
        spatial_index_size: Default::default(),
        virtual_column_size: Default::default(),
        col_stats: HashMap::new(),
        virtual_col_stats: None,
        spatial_stats: None,
        cluster_stats: None,
        partition_stats: None,
        virtual_block_count: None,
        virtual_segment_schema: None,
        additional_stats_meta: None,
    };

    let merged_statistics = Statistics {
        row_count: 8,
        block_count: 8,
        perfect_block_count: 8,
        uncompressed_byte_size: 8,
        compressed_byte_size: 8,
        index_size: 8,
        bloom_index_size: Some(8),
        ngram_index_size: Default::default(),
        inverted_index_size: Default::default(),
        vector_index_size: Default::default(),
        spatial_index_size: Default::default(),
        virtual_column_size: Default::default(),
        col_stats: HashMap::new(),
        virtual_col_stats: None,
        spatial_stats: None,
        cluster_stats: None,
        partition_stats: None,
        virtual_block_count: None,
        virtual_segment_schema: None,
        additional_stats_meta: None,
    };

    let ctx = ConflictResolveContext::ModifiedSegmentExistsInLatest(SnapshotChanges {
        appended_segments: vec![("6".to_string(), 1)],
        replaced_segments: HashMap::from([(2, ("5".to_string(), 1))]),
        removed_segment_indexes: vec![1],
        removed_statistics,
        merged_statistics,
        filtered_rows: 0,
    });

    let mut generator =
        MutationGenerator::new(Some(Arc::new(base_snapshot)), MutationKind::Replace);
    generator.set_conflict_resolve_context(ctx);

    let result = generator.do_generate_new_snapshot(
        &TableInfo::default(),
        None,
        &Some(Arc::new(latest_snapshot)),
        TestFixture::default_table_meta_timestamps(),
        Default::default(),
    );
    let snapshot = result.unwrap();
    let expected = vec![
        ("6".to_string(), 1),
        ("5".to_string(), 1),
        ("4".to_string(), 1),
    ];
    assert_eq!(snapshot.segments, expected);

    let actual = snapshot.summary;
    let expected = Statistics {
        row_count: 12,
        block_count: 12,
        perfect_block_count: 12,
        uncompressed_byte_size: 12,
        compressed_byte_size: 12,
        index_size: 12,
        bloom_index_size: Some(12),
        ngram_index_size: Default::default(),
        inverted_index_size: Default::default(),
        vector_index_size: Default::default(),
        spatial_index_size: Default::default(),
        virtual_column_size: Default::default(),
        col_stats: HashMap::new(),
        virtual_col_stats: None,
        spatial_stats: None,
        cluster_stats: None,
        partition_stats: None,
        virtual_block_count: None,
        virtual_segment_schema: None,
        additional_stats_meta: None,
    };
    assert_eq!(actual, expected);
}

/// A concurrent refresh can update just the directory or append a new segment too.
/// The rewrite of X and Y must keep both changes and remove exactly two stale rows.
#[test]
fn test_index_table_compaction_rebases_on_refresh() {
    let directory = |name: &str| BlockDirectoryMeta {
        segments_location: (format!("{name}_segments"), BlockDirectoryMeta::VERSION),
        blocks_location: (format!("{name}_blocks"), BlockDirectoryMeta::VERSION),
        blocks_footer_offset: 0,
    };
    let rows = |row_count| Statistics {
        row_count,
        ..Default::default()
    };
    let segment = |name: &str| (name.to_string(), 1);
    let mut base_snapshot = new_empty_snapshot(TableSchema::default());
    base_snapshot.segments = vec![segment("x"), segment("y"), segment("z")];
    base_snapshot.summary = rows(8);
    base_snapshot.block_directory = Some(directory("old"));
    let ctx = ConflictResolveContext::ModifiedSegmentExistsInLatest(SnapshotChanges {
        appended_segments: vec![],
        replaced_segments: HashMap::from([(0, segment("xy"))]),
        removed_segment_indexes: vec![1],
        removed_statistics: rows(7),
        merged_statistics: rows(5),
        filtered_rows: 2,
    });
    let mut generator =
        MutationGenerator::new(Some(Arc::new(base_snapshot.clone())), MutationKind::Compact);
    generator.set_conflict_resolve_context(ctx);

    let mut table_info = TableInfo::default();
    table_info
        .meta
        .options
        .insert(OPT_KEY_SECONDARY_INDEX_OF.to_string(), "42".to_string());
    generator.validate_commit(&table_info).unwrap();
    for append in [false, true] {
        let mut latest = new_empty_snapshot(TableSchema::default());
        latest.segments = base_snapshot.segments.clone();
        latest.block_directory = Some(directory("new"));
        let mut expected = vec![segment("xy"), segment("z")];
        if append {
            latest.segments.insert(0, segment("f"));
            expected.insert(0, segment("f"));
        }
        let latest_rows = if append { 9 } else { 8 };
        latest.summary = rows(latest_rows);
        let snapshot = generator
            .do_generate_new_snapshot(
                &table_info,
                None,
                &Some(Arc::new(latest)),
                TestFixture::default_table_meta_timestamps(),
                Default::default(),
            )
            .unwrap();
        assert_eq!(snapshot.segments, expected);
        assert_eq!(snapshot.summary.row_count, latest_rows - 2);
        assert_eq!(snapshot.block_directory, Some(directory("new")));
    }

    // DROP INDEX dropped the hidden table meanwhile.
    table_info.meta.drop_on = Some(chrono::Utc::now());
    assert!(generator.validate_commit(&table_info).is_err());
}
