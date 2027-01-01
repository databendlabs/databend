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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_storages_common_table_meta::meta::DraftVirtualColumnPathStatistics;
use jsonb::keypath::KeyPath;

use super::path_trie::JsonbPathTrie;
use super::path_trie::visit_raw_jsonb_object_paths_bounded;
use super::variant_column::clamp_policy_limit;
use super::variant_column::extract_variant_fields;
use super::variant_column::fast_variant_column;
use crate::MAX_VIRTUAL_COLUMN_PATH_STATISTICS;
use crate::io::VirtualColumnLayoutPolicy;

/// Collects block-local JSON path frequencies independently from virtual-column
/// materialization. Used by insert/update/delete writers that do not generate
/// virtual columns. Recluster/compact/refresh reuse the statistics already
/// collected by [`super::VirtualColumnBuilder`].
#[derive(Clone)]
pub struct JsonPathStatisticsBuilder {
    variant_fields: Vec<TableField>,
    variant_offsets: Vec<usize>,
    source_tries: Vec<JsonbPathTrie>,
    source_counts: Vec<Vec<u64>>,
    source_paths_complete: Vec<bool>,
    max_path_statistics: usize,
}

impl JsonPathStatisticsBuilder {
    pub fn try_create(schema: TableSchemaRef, policy: VirtualColumnLayoutPolicy) -> Result<Self> {
        let (variant_fields, variant_offsets) = extract_variant_fields(&schema);
        if variant_fields.is_empty() {
            return Err(ErrorCode::VirtualColumnError(
                "No variant columns in table schema",
            ));
        }
        let max_path_statistics = clamp_policy_limit(
            policy.max_path_statistics,
            MAX_VIRTUAL_COLUMN_PATH_STATISTICS,
        );
        let n = variant_fields.len();
        let cap = max_path_statistics.min(64);
        Ok(Self {
            variant_fields,
            variant_offsets,
            source_tries: (0..n).map(|_| JsonbPathTrie::with_capacity(cap)).collect(),
            source_counts: (0..n).map(|_| Vec::with_capacity(cap)).collect(),
            source_paths_complete: vec![true; n],
            max_path_statistics,
        })
    }

    pub fn observe_path(&mut self, source_column_id: ColumnId, key_paths: &[KeyPath<'_>]) {
        if key_paths.is_empty() {
            return;
        }
        let Some(idx) = self
            .variant_fields
            .iter()
            .position(|f| f.column_id == source_column_id)
        else {
            return;
        };
        if let Some(pid) = self.source_tries[idx].find_key_paths(key_paths) {
            self.source_counts[idx][pid as usize] += 1;
        } else if self.source_counts[idx].len() >= self.max_path_statistics {
            self.source_paths_complete[idx] = false;
        } else if let Some(pid) = self.source_tries[idx].ensure_key_paths(key_paths) {
            debug_assert_eq!(pid as usize, self.source_counts[idx].len());
            self.source_counts[idx].push(1);
        }
    }

    pub fn add_block(&mut self, block: &DataBlock) -> Result<()> {
        let num_rows = block.num_rows();
        if num_rows == 0 {
            return Ok(());
        }
        for i in 0..self.variant_offsets.len() {
            let entry = block.get_by_offset(self.variant_offsets[i]);
            let trie = &mut self.source_tries[i];
            let counts = &mut self.source_counts[i];
            let complete = &mut self.source_paths_complete[i];
            let max_paths = self.max_path_statistics;

            if let Some((bin, validity)) = fast_variant_column(entry) {
                let data = bin.data().as_slice();
                let offsets = bin.offsets().as_slice();
                for row in 0..num_rows {
                    if validity.is_some_and(|v| !v.get_bit(row)) {
                        continue;
                    }
                    let slice = &data[offsets[row] as usize..offsets[row + 1] as usize];
                    let _ = visit_raw_jsonb_object_paths_bounded(
                        slice, trie, counts, complete, max_paths, 1,
                    );
                }
            } else if let BlockEntry::Const(scalar, _, len) = entry {
                if *len > 0
                    && let ScalarRef::Variant(bytes) = scalar.as_ref()
                {
                    let _ = visit_raw_jsonb_object_paths_bounded(
                        bytes,
                        trie,
                        counts,
                        complete,
                        max_paths,
                        *len as u64,
                    );
                }
            } else {
                for row in 0..num_rows {
                    if let Some(ScalarRef::Variant(bytes)) = entry.index(row) {
                        let _ = visit_raw_jsonb_object_paths_bounded(
                            bytes, trie, counts, complete, max_paths, 1,
                        );
                    }
                }
            }
        }
        Ok(())
    }

    pub fn finalize(&mut self) -> HashMap<ColumnId, DraftVirtualColumnPathStatistics> {
        let mut statistics = HashMap::new();
        for i in 0..self.variant_fields.len() {
            let source_column_id = self.variant_fields[i].column_id;
            let complete = std::mem::replace(&mut self.source_paths_complete[i], true);
            let counts = std::mem::take(&mut self.source_counts[i]);
            let trie = &mut self.source_tries[i];

            if counts.is_empty() && complete {
                trie.clear();
                continue;
            }
            let mut path_counts: Vec<(String, u32)> = counts
                .into_iter()
                .enumerate()
                .filter(|(_, c)| *c > 0)
                .map(|(pid, c)| {
                    (
                        trie.canonical_path(pid as u32),
                        c.min(u32::MAX as u64) as u32,
                    )
                })
                .collect();
            trie.clear();
            path_counts.sort_by(|l, r| l.0.cmp(&r.0));
            statistics.insert(source_column_id, DraftVirtualColumnPathStatistics {
                path_statistics_complete: complete,
                path_counts,
            });
        }
        statistics
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::sync::Arc;

    use databend_common_expression::FromData;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::VariantType;

    use super::*;

    #[test]
    fn test_clone_rebuilds_path_indices() {
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Variant,
        )]));
        let source_column_id = schema.fields[0].column_id;
        let mut builder =
            JsonPathStatisticsBuilder::try_create(schema, VirtualColumnLayoutPolicy {
                max_path_statistics: 1,
                ..Default::default()
            })
            .unwrap();
        let retained_path = [KeyPath::Name(Cow::Borrowed("a"))];
        let discarded_path = [KeyPath::Name(Cow::Borrowed("b"))];
        builder.observe_path(source_column_id, &retained_path);
        builder.observe_path(source_column_id, &discarded_path);

        let mut cloned = builder.clone();
        assert_eq!(cloned.max_path_statistics, builder.max_path_statistics);
        assert_eq!(cloned.source_paths_complete, builder.source_paths_complete);
        cloned.observe_path(source_column_id, &retained_path);

        let original_statistics = builder.finalize();
        let original = &original_statistics[&source_column_id];
        assert!(!original.path_statistics_complete);
        assert_eq!(original.path_counts, vec![("a".to_string(), 1)]);

        let cloned_statistics = cloned.finalize();
        let cloned = &cloned_statistics[&source_column_id];
        assert!(!cloned.path_statistics_complete);
        assert_eq!(cloned.path_counts, vec![("a".to_string(), 2)]);
    }

    #[test]
    fn test_add_block_skips_invalid_jsonb() {
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Variant,
        )]));
        let source_column_id = schema.fields[0].column_id;
        let mut builder =
            JsonPathStatisticsBuilder::try_create(schema, VirtualColumnLayoutPolicy::default())
                .unwrap();
        let valid = r#"{"a":1}"#.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let block =
            DataBlock::new_from_columns(vec![VariantType::from_data(vec![Vec::new(), valid])]);
        builder.add_block(&block).unwrap();

        let statistics = builder.finalize();
        let source = &statistics[&source_column_id];
        assert!(source.path_statistics_complete);
        assert_eq!(source.path_counts, vec![("a".to_string(), 1)]);
    }

    #[test]
    fn test_multi_block_nullable_const_and_cap_saturation() {
        use databend_common_expression::BlockEntry;
        use databend_common_expression::Scalar;
        use databend_common_expression::types::DataType;

        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Nullable(Box::new(TableDataType::Variant)),
        )]));
        let source_column_id = schema.fields[0].column_id;
        let mut builder =
            JsonPathStatisticsBuilder::try_create(schema, VirtualColumnLayoutPolicy {
                max_path_statistics: 2,
                ..Default::default()
            })
            .unwrap();
        let jb = |s: &str| s.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();

        // Block 1: registers `a` and `b` (hits cap=2), overflows on `c`, skips SQL NULL & non-objects.
        let b1 = DataBlock::new_from_columns(vec![VariantType::from_opt_data(vec![
            Some(jb(r#"{"a":1,"b":2,"c":3}"#)),
            None,
            Some(jb("[1,2,3]")),
        ])]);
        builder.add_block(&b1).unwrap();

        // Block 2: Const(Variant) repeating 3 rows — existing `a` must still increment (+3 -> 4),
        // while unseen `d` stays excluded due to cap=2.
        let b2 = DataBlock::new(
            vec![BlockEntry::Const(
                Scalar::Variant(jb(r#"{"a":9,"d":10}"#)),
                DataType::Nullable(Box::new(DataType::Variant)),
                3,
            )],
            3,
        );
        builder.add_block(&b2).unwrap();

        let stats = builder.finalize();
        let src = &stats[&source_column_id];
        assert!(!src.path_statistics_complete);
        assert_eq!(src.path_counts, vec![
            ("a".to_string(), 4),
            ("b".to_string(), 1),
        ]);
    }
}
