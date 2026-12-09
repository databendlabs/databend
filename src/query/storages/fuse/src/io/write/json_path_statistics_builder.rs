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
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_storages_common_table_meta::meta::DraftVirtualColumnPathStatistics;
use jsonb::keypath::KeyPath;

use crate::MAX_VIRTUAL_COLUMN_PATH_STATISTICS;
use crate::io::VirtualColumnLayoutPolicy;
use crate::io::write::jsonb_path_trie::JsonbPathTrie;
use crate::io::write::jsonb_path_trie::visit_raw_jsonb_object_paths_bounded;

/// Collects block-local JSON path frequencies independently from virtual-column
/// materialization. Used by insert/update/delete writers that do not generate
/// virtual columns. Recluster/compact/refresh reuse the statistics already
/// collected by `VirtualColumnBuilder`.
#[derive(Clone)]
pub struct JsonPathStatisticsBuilder {
    variant_fields: Vec<TableField>,
    variant_offsets: Vec<usize>,
    source_tries: Vec<JsonbPathTrie>,
    source_counts: Vec<Vec<u64>>,
    /// False when a new path was discarded after reaching the per-source limit.
    source_paths_complete: Vec<bool>,
    max_path_statistics: usize,
}

impl JsonPathStatisticsBuilder {
    pub fn try_create(schema: TableSchemaRef, policy: VirtualColumnLayoutPolicy) -> Result<Self> {
        let mut variant_fields = Vec::new();
        let mut variant_offsets = Vec::new();
        for (offset, field) in schema.fields().iter().enumerate() {
            if field.data_type().remove_nullable() == TableDataType::Variant {
                variant_fields.push(field.clone());
                variant_offsets.push(offset);
            }
        }
        if variant_fields.is_empty() {
            return Err(ErrorCode::VirtualColumnError(
                "No variant columns in table schema",
            ));
        }

        let max_path_statistics = if policy.max_path_statistics == 0 {
            MAX_VIRTUAL_COLUMN_PATH_STATISTICS
        } else {
            policy
                .max_path_statistics
                .min(MAX_VIRTUAL_COLUMN_PATH_STATISTICS)
        };
        let source_count = variant_fields.len();
        let initial_cap = max_path_statistics.min(64);
        Ok(Self {
            variant_fields,
            variant_offsets,
            source_tries: (0..source_count)
                .map(|_| JsonbPathTrie::with_capacity(initial_cap))
                .collect(),
            source_counts: (0..source_count)
                .map(|_| Vec::with_capacity(initial_cap))
                .collect(),
            source_paths_complete: vec![true; source_count],
            max_path_statistics,
        })
    }

    pub fn observe_path(&mut self, source_column_id: ColumnId, key_paths: &[KeyPath<'_>]) {
        if key_paths.is_empty() {
            return;
        }
        let Some(source_index) = self
            .variant_fields
            .iter()
            .position(|field| field.column_id == source_column_id)
        else {
            return;
        };

        if let Some(pid) = self.source_tries[source_index].find_key_paths(key_paths) {
            self.source_counts[source_index][pid as usize] += 1;
            return;
        }
        if self.source_counts[source_index].len() >= self.max_path_statistics {
            self.source_paths_complete[source_index] = false;
            return;
        }
        if let Some(pid) = self.source_tries[source_index].ensure_key_paths(key_paths) {
            debug_assert_eq!(pid as usize, self.source_counts[source_index].len());
            self.source_counts[source_index].push(1);
        }
    }

    pub fn add_block(&mut self, block: &DataBlock) -> Result<()> {
        let num_rows = block.num_rows();
        if num_rows == 0 {
            return Ok(());
        }
        for source_index in 0..self.variant_offsets.len() {
            let offset = self.variant_offsets[source_index];
            let entry = block.get_by_offset(offset);
            let trie = &mut self.source_tries[source_index];
            let counts = &mut self.source_counts[source_index];
            let complete = &mut self.source_paths_complete[source_index];
            let max_paths = self.max_path_statistics;

            match entry {
                BlockEntry::Column(col) => {
                    let (bin_col, validity) = match col {
                        Column::Variant(bin) => (Some(bin), None),
                        Column::Nullable(inner) => match inner.column() {
                            Column::Variant(bin) => (Some(bin), Some(inner.validity())),
                            _ => (None, None),
                        },
                        _ => (None, None),
                    };
                    if let Some(bin) = bin_col {
                        let data = bin.data().as_slice();
                        let offsets = bin.offsets().as_slice();
                        for row in 0..num_rows {
                            if let Some(v) = validity
                                && !v.get_bit(row)
                            {
                                continue;
                            }
                            let start = offsets[row] as usize;
                            let end = offsets[row + 1] as usize;
                            let _ = visit_raw_jsonb_object_paths_bounded(
                                &data[start..end],
                                trie,
                                counts,
                                complete,
                                max_paths,
                            );
                        }
                    } else {
                        for row in 0..num_rows {
                            let ScalarRef::Variant(jsonb_bytes) =
                                (unsafe { entry.index_unchecked(row) })
                            else {
                                continue;
                            };
                            let _ = visit_raw_jsonb_object_paths_bounded(
                                jsonb_bytes,
                                trie,
                                counts,
                                complete,
                                max_paths,
                            );
                        }
                    }
                }
                BlockEntry::Const(scalar, _, len) => {
                    if let ScalarRef::Variant(jsonb_bytes) = scalar.as_ref() {
                        for _ in 0..*len {
                            let _ = visit_raw_jsonb_object_paths_bounded(
                                jsonb_bytes,
                                trie,
                                counts,
                                complete,
                                max_paths,
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub fn finalize(&mut self) -> HashMap<ColumnId, DraftVirtualColumnPathStatistics> {
        let mut statistics = HashMap::new();
        for source_index in 0..self.variant_fields.len() {
            let source_column_id = self.variant_fields[source_index].column_id;
            let complete = std::mem::replace(&mut self.source_paths_complete[source_index], true);
            let counts = std::mem::take(&mut self.source_counts[source_index]);
            let trie = &mut self.source_tries[source_index];

            if counts.is_empty() && complete {
                trie.clear();
                continue;
            }
            let mut path_counts = Vec::with_capacity(counts.len());
            for (pid, value_count) in counts.into_iter().enumerate() {
                if value_count == 0 {
                    continue;
                }
                let canonical = trie.canonical_path(pid as u32);
                path_counts.push((canonical, value_count.min(u32::MAX as u64) as u32));
            }
            trie.clear();
            path_counts.sort_by(|left, right| left.0.cmp(&right.0));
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
        // `disable_variant_check` stores what it fails to parse, e.g. empty bytes.
        let valid = r#"{"a":1}"#.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let block =
            DataBlock::new_from_columns(vec![VariantType::from_data(vec![Vec::new(), valid])]);
        builder.add_block(&block).unwrap();

        let statistics = builder.finalize();
        let source = &statistics[&source_column_id];
        assert!(source.path_statistics_complete);
        assert_eq!(source.path_counts, vec![("a".to_string(), 1)]);
    }
}
