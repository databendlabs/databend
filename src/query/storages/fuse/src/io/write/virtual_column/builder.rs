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

//! Block-level virtual column sidecar (`_vb_v2`) builder orchestrating zero-copy
//! JSONB path extraction, direct/shared layout classification, native column
//! statistics computation, and Parquet serialization.

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::plan::VirtualColumnPath;
use databend_common_column::buffer::Buffer;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_storages_common_table_meta::meta::DraftVirtualBlockMeta;
use databend_storages_common_table_meta::meta::DraftVirtualColumnBlockMeta;
use databend_storages_common_table_meta::meta::DraftVirtualColumnPathStatistics;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use log::debug;
use log::info;

use super::columnar_tape::PathTape;
use super::columnar_tape::TapeCell;
use super::parquet_sink::write_streaming_virtual_sidecar;
use super::path_trie::JsonbPathTrie;
use super::path_trie::RawJsonbSlice;
use super::path_trie::canonicalize_noncanonical_jsonb;
use super::path_trie::visit_raw_jsonb_object_leaves;
use super::variant_column::clamp_policy_limit;
use super::variant_column::extract_variant_fields;
use super::variant_column::fast_variant_column;
use crate::MAX_VIRTUAL_COLUMN_DIRECT_COLUMNS;
use crate::MAX_VIRTUAL_COLUMN_PATH_STATISTICS;
use crate::io::TableMetaLocationGenerator;
use crate::io::VirtualColumnLayoutPolicy;
use crate::io::write::WriteSettings;

const DEFAULT_VIRTUAL_COLUMN_NUMBER: usize = 32;

#[derive(Debug, Clone)]
pub struct VirtualColumnState {
    pub data: opendal::Buffer,
    pub draft_virtual_block_meta: DraftVirtualBlockMeta,
}

#[derive(Clone, Default)]
pub enum VirtualColumnBuildMode {
    /// Classify paths from the data collected for each output block.
    #[default]
    Auto,
    /// Reproduce a prescribed layout, for example during repair/refresh.
    Exact(Arc<VirtualColumnLayout>),
    /// Use a layout selected from multiple input blocks during compaction/recluster.
    Adaptive(Arc<VirtualColumnLayout>),
}

impl VirtualColumnBuildMode {
    fn layout(&self) -> Option<&VirtualColumnLayout> {
        match self {
            Self::Auto => None,
            Self::Exact(layout) | Self::Adaptive(layout) => Some(layout),
        }
    }
}

#[derive(Clone)]
pub struct VirtualColumnBuilder {
    variant_fields: Vec<TableField>,
    variant_offsets: Vec<usize>,
    source_tries: Vec<JsonbPathTrie>,
    source_tapes: Vec<Vec<PathTape>>,
    /// Reference-counted raw `BinaryColumn` buffers pinned across `add_block`
    /// calls (`O(1)` `Arc` increment, zero byte copy).
    source_buffers: Vec<Buffer<u8>>,
    total_rows: usize,
    mode: VirtualColumnBuildMode,
    max_path_statistics: usize,
    max_direct_columns: usize,
}

impl VirtualColumnBuilder {
    pub fn try_create(
        schema: TableSchemaRef,
        policy: VirtualColumnLayoutPolicy,
    ) -> Result<VirtualColumnBuilder> {
        let (variant_fields, variant_offsets) = extract_variant_fields(&schema);
        if variant_fields.is_empty() {
            return Err(ErrorCode::VirtualColumnError(
                "Virtual column only support variant type, but this table don't have variant type fields",
            ));
        }
        let n = variant_fields.len();
        Ok(VirtualColumnBuilder {
            variant_offsets,
            variant_fields,
            source_tries: (0..n)
                .map(|_| JsonbPathTrie::with_capacity(DEFAULT_VIRTUAL_COLUMN_NUMBER))
                .collect(),
            source_tapes: (0..n)
                .map(|_| Vec::with_capacity(DEFAULT_VIRTUAL_COLUMN_NUMBER))
                .collect(),
            source_buffers: Vec::new(),
            total_rows: 0,
            mode: VirtualColumnBuildMode::Auto,
            max_path_statistics: clamp_policy_limit(
                policy.max_path_statistics,
                MAX_VIRTUAL_COLUMN_PATH_STATISTICS,
            ),
            max_direct_columns: clamp_policy_limit(
                policy.max_direct_columns,
                MAX_VIRTUAL_COLUMN_DIRECT_COLUMNS,
            ),
        })
    }

    pub fn with_exact_layout(mut self, layout: Arc<VirtualColumnLayout>) -> Self {
        self.mode = VirtualColumnBuildMode::Exact(layout);
        self
    }

    pub fn with_adaptive_layout(mut self, layout: Arc<VirtualColumnLayout>) -> Self {
        self.mode = VirtualColumnBuildMode::Adaptive(layout);
        self
    }

    pub fn add_block(&mut self, block: &DataBlock) -> Result<()> {
        let num_rows = block.num_rows();
        if num_rows == 0 {
            return Ok(());
        }

        let mut row_leaves: Vec<(u32, RawJsonbSlice)> = Vec::with_capacity(64);

        for source_idx in 0..self.variant_offsets.len() {
            let entry = block.get_by_offset(self.variant_offsets[source_idx]);

            if let Some((bin, validity)) = fast_variant_column(entry) {
                let buf_idx = self.source_buffers.len() as u32;
                self.source_buffers.push(bin.data().clone());
                let data = bin.data().as_slice();
                let offsets = bin.offsets().as_slice();

                for row in 0..num_rows {
                    if validity.is_some_and(|v| !v.get_bit(row)) {
                        continue;
                    }
                    let start = offsets[row] as usize;
                    let end = offsets[row + 1] as usize;
                    self.extract_one_row(
                        source_idx,
                        (self.total_rows + row) as u32,
                        buf_idx,
                        start,
                        &data[start..end],
                        &mut row_leaves,
                    );
                }
            } else if let BlockEntry::Const(scalar, _, _) = entry {
                if let Scalar::Variant(bytes) = scalar {
                    self.extract_const_rows(source_idx, num_rows, bytes, &mut row_leaves);
                }
            } else {
                // Fallback for other encoded columns: stage non-null rows into one Buffer.
                let mut staged = Vec::new();
                let mut ranges = Vec::with_capacity(num_rows);
                for row in 0..num_rows {
                    if let Some(ScalarRef::Variant(bytes)) = entry.index(row) {
                        let start = staged.len();
                        staged.extend_from_slice(bytes);
                        ranges.push((row, start, staged.len()));
                    }
                }
                if !ranges.is_empty() {
                    let staged_buf = Buffer::from(staged);
                    let buf_idx = self.source_buffers.len() as u32;
                    self.source_buffers.push(staged_buf.clone());
                    let data = staged_buf.as_slice();
                    for (row, start, end) in ranges {
                        self.extract_one_row(
                            source_idx,
                            (self.total_rows + row) as u32,
                            buf_idx,
                            start,
                            &data[start..end],
                            &mut row_leaves,
                        );
                    }
                }
            }
        }

        self.total_rows += num_rows;
        Ok(())
    }

    #[inline]
    fn extract_one_row(
        &mut self,
        source_idx: usize,
        abs_row: u32,
        buf_idx: u32,
        row_base_offset: usize,
        row_bytes: &[u8],
        row_leaves: &mut Vec<(u32, RawJsonbSlice)>,
    ) {
        row_leaves.clear();
        let trie = &mut self.source_tries[source_idx];
        let ok = visit_raw_jsonb_object_leaves(row_bytes, trie, |pid, leaf| {
            row_leaves.push((pid, leaf));
        })
        .is_ok();

        let num_paths = trie.num_paths();
        let tapes = &mut self.source_tapes[source_idx];
        if tapes.len() < num_paths {
            tapes.resize_with(num_paths, PathTape::default);
        }
        if !ok {
            row_leaves.clear();
            // Fast canonical validation rejected `row_bytes`. Distinguish readable
            // non-canonical JSONB (unsorted/duplicate keys) from corrupt input.
            let Some(canonical) = canonicalize_noncanonical_jsonb(row_bytes) else {
                return;
            };
            let retry_ok = visit_raw_jsonb_object_leaves(&canonical, trie, |pid, leaf| {
                row_leaves.push((pid, leaf));
            })
            .is_ok();
            let num_paths = trie.num_paths();
            if tapes.len() < num_paths {
                tapes.resize_with(num_paths, PathTape::default);
            }
            if !retry_ok || row_leaves.is_empty() {
                row_leaves.clear();
                return;
            }
            let canon_buf_idx = self.source_buffers.len() as u32;
            let canon_buf = Buffer::from(canonical);
            let canon_slice = canon_buf.as_slice();
            for (pid, leaf) in row_leaves.drain(..) {
                let cell = TapeCell {
                    row: abs_row,
                    buf_idx: canon_buf_idx,
                    jentry_tag: leaf.jentry_tag,
                    offset: leaf.rel_offset,
                    len: leaf.len as u32,
                };
                let payload = &canon_slice[leaf.rel_offset..leaf.rel_offset + leaf.len];
                tapes[pid as usize].push(cell, payload);
            }
            self.source_buffers.push(canon_buf);
            return;
        }

        for (pid, leaf) in row_leaves.drain(..) {
            let cell = TapeCell {
                row: abs_row,
                buf_idx,
                jentry_tag: leaf.jentry_tag,
                offset: row_base_offset + leaf.rel_offset,
                len: leaf.len as u32,
            };
            let payload = &row_bytes[leaf.rel_offset..leaf.rel_offset + leaf.len];
            tapes[pid as usize].push(cell, payload);
        }
    }

    fn extract_const_rows(
        &mut self,
        source_idx: usize,
        num_rows: usize,
        row_bytes: &[u8],
        row_leaves: &mut Vec<(u32, RawJsonbSlice)>,
    ) {
        row_leaves.clear();
        let trie = &mut self.source_tries[source_idx];
        let ok = visit_raw_jsonb_object_leaves(row_bytes, trie, |pid, leaf| {
            row_leaves.push((pid, leaf));
        })
        .is_ok();

        let num_paths = trie.num_paths();
        let tapes = &mut self.source_tapes[source_idx];
        if tapes.len() < num_paths {
            tapes.resize_with(num_paths, PathTape::default);
        }
        let mut canon_holder: Option<Vec<u8>> = None;
        if !ok {
            row_leaves.clear();
            if let Some(canonical) = canonicalize_noncanonical_jsonb(row_bytes) {
                let retry_ok = visit_raw_jsonb_object_leaves(&canonical, trie, |pid, leaf| {
                    row_leaves.push((pid, leaf));
                })
                .is_ok();
                let num_paths = trie.num_paths();
                if tapes.len() < num_paths {
                    tapes.resize_with(num_paths, PathTape::default);
                }
                if !retry_ok {
                    row_leaves.clear();
                } else {
                    canon_holder = Some(canonical);
                }
            }
        }
        if row_leaves.is_empty() {
            return;
        }

        let effective_bytes = canon_holder.as_deref().unwrap_or(row_bytes);
        let buf_idx = self.source_buffers.len() as u32;
        self.source_buffers
            .push(Buffer::from(effective_bytes.to_vec()));
        let base_row = self.total_rows as u32;
        for (pid, leaf) in row_leaves.drain(..) {
            let payload = &effective_bytes[leaf.rel_offset..leaf.rel_offset + leaf.len];
            tapes[pid as usize].push_repeated(
                base_row,
                num_rows,
                buf_idx,
                leaf.jentry_tag,
                leaf.rel_offset,
                leaf.len as u32,
                payload,
            );
        }
    }

    fn build_path_statistics(
        variant_fields: &[TableField],
        source_tries: &[JsonbPathTrie],
        source_tapes: &[Vec<PathTape>],
        direct_paths: &HashSet<(ColumnId, String)>,
        max_path_statistics: usize,
    ) -> HashMap<ColumnId, DraftVirtualColumnPathStatistics> {
        let mut statistics = HashMap::new();
        for (source_idx, field) in variant_fields.iter().enumerate() {
            let trie = &source_tries[source_idx];
            let mut path_counts: Vec<(String, u32)> = source_tapes[source_idx]
                .iter()
                .enumerate()
                .filter(|(_, tape)| !tape.is_empty())
                .filter_map(|(pid, tape)| {
                    let path = trie.canonical_path(pid as u32);
                    (!direct_paths.contains(&(field.column_id, path.clone())))
                        .then_some((path, tape.len().min(u32::MAX as usize) as u32))
                })
                .collect();
            if path_counts.is_empty() {
                continue;
            }
            let complete = path_counts.len() <= max_path_statistics;
            path_counts.sort_by(|l, r| r.1.cmp(&l.1).then_with(|| l.0.cmp(&r.0)));
            path_counts.truncate(max_path_statistics);
            path_counts.sort_by(|l, r| l.0.cmp(&r.0));
            statistics.insert(field.column_id, DraftVirtualColumnPathStatistics {
                path_statistics_complete: complete,
                path_counts,
            });
        }
        statistics
    }

    fn build_block_local_layout(
        variant_fields: &[TableField],
        source_tries: &[JsonbPathTrie],
        source_tapes: &[Vec<PathTape>],
        max_direct_columns: usize,
    ) -> VirtualColumnLayout {
        let mut direct_paths = Vec::new();
        for (source_idx, field) in variant_fields.iter().enumerate() {
            let trie = &source_tries[source_idx];
            let mut candidates: Vec<(usize, String)> = source_tapes[source_idx]
                .iter()
                .enumerate()
                .filter(|(_, tape)| !tape.is_empty())
                .map(|(pid, tape)| (tape.len(), trie.canonical_path(pid as u32)))
                .collect();
            candidates.sort_by(|l, r| r.0.cmp(&l.0).then_with(|| l.1.cmp(&r.1)));
            direct_paths.extend(candidates.into_iter().take(max_direct_columns).map(
                |(_, path)| VirtualColumnPath {
                    source_column_id: field.column_id,
                    path,
                },
            ));
        }
        direct_paths.sort();
        VirtualColumnLayout { direct_paths }
    }

    #[async_backtrace::framed]
    pub fn finalize(
        &mut self,
        write_settings: &WriteSettings,
        location: &Location,
    ) -> Result<VirtualColumnState> {
        self.finalize_inner(write_settings, location, None, None)
    }

    #[async_backtrace::framed]
    pub fn finalize_for_table(
        &mut self,
        write_settings: &WriteSettings,
        location: &Location,
        location_generator: &TableMetaLocationGenerator,
        table_meta_timestamps: Option<TableMetaTimestamps>,
    ) -> Result<VirtualColumnState> {
        self.finalize_inner(
            write_settings,
            location,
            Some(location_generator),
            table_meta_timestamps,
        )
    }

    #[async_backtrace::framed]
    fn finalize_inner(
        &mut self,
        write_settings: &WriteSettings,
        location: &Location,
        location_generator: Option<&TableMetaLocationGenerator>,
        table_meta_timestamps: Option<TableMetaTimestamps>,
    ) -> Result<VirtualColumnState> {
        let source_count = self.variant_fields.len();
        let source_tapes = std::mem::replace(
            &mut self.source_tapes,
            (0..source_count)
                .map(|_| Vec::with_capacity(DEFAULT_VIRTUAL_COLUMN_NUMBER))
                .collect(),
        );
        let source_buffers = std::mem::take(&mut self.source_buffers);
        let total_rows = std::mem::replace(&mut self.total_rows, 0);

        let extracted_path_count: usize =
            self.source_tries.iter().map(JsonbPathTrie::num_paths).sum();
        let extracted_value_count: usize = source_tapes
            .iter()
            .flat_map(|tapes| tapes.iter().map(PathTape::len))
            .sum();

        if total_rows == 0 || extracted_value_count == 0 {
            debug!(
                "No virtual column data generated for block {}: rows={}, variant_fields={}, extracted_paths={}",
                location.0,
                total_rows,
                self.variant_fields.len(),
                extracted_path_count
            );
            let path_statistics = Self::build_path_statistics(
                &self.variant_fields,
                &self.source_tries,
                &source_tapes,
                &HashSet::new(),
                self.max_path_statistics,
            );
            self.source_tries.iter_mut().for_each(JsonbPathTrie::clear);
            return Ok(VirtualColumnState {
                data: opendal::Buffer::new(),
                draft_virtual_block_meta: DraftVirtualBlockMeta {
                    virtual_columns: None,
                    path_statistics: Some(path_statistics),
                },
            });
        }

        let effective_layout = match self.mode.layout() {
            Some(layout) => Cow::Borrowed(layout),
            None => Cow::Owned(Self::build_block_local_layout(
                &self.variant_fields,
                &self.source_tries,
                &source_tapes,
                self.max_direct_columns,
            )),
        };

        let direct_paths: HashSet<_> = effective_layout
            .direct_paths
            .iter()
            .map(|p| (p.source_column_id, p.path.clone()))
            .collect();
        let path_statistics = Self::build_path_statistics(
            &self.variant_fields,
            &self.source_tries,
            &source_tapes,
            &direct_paths,
            self.max_path_statistics,
        );

        let written = write_streaming_virtual_sidecar(
            &self.variant_fields,
            &mut self.source_tries,
            source_tapes,
            source_buffers,
            total_rows,
            effective_layout.as_ref(),
            write_settings,
        )?;
        let data_size = written.data.len() as u64;
        let virtual_column_location = match location_generator {
            Some(generator) => generator.gen_table_virtual_block_location(table_meta_timestamps),
            None => TableMetaLocationGenerator::gen_virtual_block_location(&location.0),
        };

        info!(
            "Generated virtual column data for block {}: virtual_columns={}, extracted_paths={}, rows={}, bytes={}",
            location.0, written.num_fields, extracted_path_count, total_rows, data_size
        );
        Ok(VirtualColumnState {
            data: written.data,
            draft_virtual_block_meta: DraftVirtualBlockMeta {
                virtual_columns: Some(DraftVirtualColumnBlockMeta {
                    virtual_column_metas: written.metas,
                    virtual_columns_complete: !written.has_shared_paths,
                    virtual_column_size: data_size,
                    virtual_location: (virtual_column_location, 0),
                }),
                path_statistics: (!path_statistics.is_empty()).then_some(path_statistics),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::VariantType;
    use databend_storages_common_table_meta::meta::VirtualColumnPhysicalType;

    use super::VirtualColumnBuilder;
    use crate::io::VirtualColumnLayoutPolicy;
    use crate::io::write::WriteSettings;

    #[test]
    fn invalid_jsonb_rows_are_rolled_back() {
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Variant,
        )]));
        let source_column_id = schema.fields[0].column_id;
        let mut builder =
            VirtualColumnBuilder::try_create(schema, VirtualColumnLayoutPolicy::default()).unwrap();
        let jsonb = |json: &str| json.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        // Cut inside the value of `b`: `a` is visited before the error.
        let mut truncated = jsonb(r#"{"a":"bad_type_from_corrupt_row","b":"xyz"}"#);
        truncated.pop();
        let block = DataBlock::new_from_columns(vec![VariantType::from_data(vec![
            truncated.clone(),
            Vec::new(),
            jsonb(r#"{"a":2,"b":"x"}"#),
            truncated,
        ])]);
        builder.add_block(&block).unwrap();
        assert_eq!(builder.total_rows, 4);

        let rows_and_type = |path: &str| {
            let trie = &builder.source_tries[0];
            let pid = (0..trie.num_paths())
                .find(|&pid| trie.canonical_path(pid as u32) == path)
                .unwrap();
            let tape = &builder.source_tapes[0][pid];
            let rows: Vec<u32> = tape.cells.iter().map(|c| c.row).collect();
            (rows, tape.type_state.physical_type(tape.has_json_null))
        };
        assert_eq!(
            rows_and_type("a"),
            (
                vec![2],
                VirtualColumnPhysicalType::Number(NumberDataType::UInt64)
            )
        );
        assert_eq!(
            rows_and_type("b"),
            (vec![2], VirtualColumnPhysicalType::String)
        );

        let statistics = VirtualColumnBuilder::build_path_statistics(
            &builder.variant_fields,
            &builder.source_tries,
            &builder.source_tapes,
            &HashSet::new(),
            builder.max_path_statistics,
        );
        let source = &statistics[&source_column_id];
        assert!(source.path_statistics_complete);
        assert_eq!(source.path_counts, vec![
            ("a".to_string(), 1),
            ("b".to_string(), 1)
        ]);
    }

    #[test]
    fn finalize_builds_direct_and_shared_parquet_sidecar() {
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Variant,
        )]));
        let policy = VirtualColumnLayoutPolicy {
            max_direct_columns: 1,
            max_path_statistics: 16,
        };
        let mut builder = VirtualColumnBuilder::try_create(schema, policy).unwrap();
        let jsonb = |json: &str| json.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let block = DataBlock::new_from_columns(vec![VariantType::from_data(vec![
            jsonb(r#"{"hot":10,"cold_s":"x","cold_arr":[1,2]}"#),
            jsonb(r#"{"hot":20,"cold_s":"y"}"#),
            jsonb(r#"{"hot":30}"#),
        ])]);
        builder.add_block(&block).unwrap();

        let state = builder
            .finalize(&WriteSettings::default(), &("1/b/block.parquet".into(), 0))
            .unwrap();
        assert!(!state.data.is_empty());
        let vc = state.draft_virtual_block_meta.virtual_columns.unwrap();
        assert!(!vc.virtual_columns_complete);
        assert_eq!(vc.virtual_column_metas.len(), 1);
        assert_eq!(vc.virtual_column_metas[0].name, "hot");
        assert!(vc.virtual_column_metas[0].column_meta.column_stat.is_some());
        let stats = state.draft_virtual_block_meta.path_statistics.unwrap();
        assert_eq!(stats.values().next().unwrap().path_counts, vec![
            ("cold_arr".to_string(), 1),
            ("cold_s".to_string(), 2),
        ]);
    }

    #[test]
    fn multi_block_nullable_const_and_multi_variant_footer_roundtrip() {
        use databend_common_catalog::plan::VirtualColumnLayout;
        use databend_common_catalog::plan::VirtualColumnPath;
        use databend_common_expression::BlockEntry;
        use databend_common_expression::Scalar;
        use databend_common_expression::types::DataType;
        use databend_common_expression::types::Int32Type;
        use databend_storages_common_index::VirtualColumnFileMeta;
        use databend_storages_common_index::VirtualColumnSharedDataType;
        use parquet::file::reader::FileReader;
        use parquet::file::reader::SerializedFileReader;

        let schema = Arc::new(TableSchema::new(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::Int32)),
            TableField::new("v1", TableDataType::Variant),
            TableField::new(
                "v2",
                TableDataType::Nullable(Box::new(TableDataType::Variant)),
            ),
        ]));
        let v1_id = schema.fields[1].column_id;
        let v2_id = schema.fields[2].column_id;
        let policy = VirtualColumnLayoutPolicy {
            max_direct_columns: 1,
            max_path_statistics: 16,
        };
        let mut builder = VirtualColumnBuilder::try_create(schema, policy).unwrap();
        let jb = |s: &str| s.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();

        // Block 1: empty block (must be a no-op).
        let empty_block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(Vec::<i32>::new()),
            VariantType::from_data(Vec::<Vec<u8>>::new()),
            VariantType::from_opt_data(Vec::<Option<Vec<u8>>>::new()),
        ]);
        builder.add_block(&empty_block).unwrap();
        assert_eq!(builder.total_rows, 0);

        // Block 2: regular Variant + Nullable(Variant) with SQL NULL and nested paths.
        let b1 = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 2]),
            VariantType::from_data(vec![
                jb(r#"{"k":10,"nested":{"s":"alpha"},"a.b":true}"#),
                jb(r#"{"k":20,"nested":{"s":"beta"}}"#),
            ]),
            VariantType::from_opt_data(vec![Some(jb(r#"{"tag":"x","cnt":1}"#)), None]),
        ]);
        builder.add_block(&b1).unwrap();

        // Block 3: Const(Variant) + Const(Null) exercising non-fast-column fallback path.
        let b2 = DataBlock::new(
            vec![
                BlockEntry::Column(Int32Type::from_data(vec![3, 4])),
                BlockEntry::Const(Scalar::Variant(jb(r#"{"k":30}"#)), DataType::Variant, 2),
                BlockEntry::Const(
                    Scalar::Null,
                    DataType::Nullable(Box::new(DataType::Variant)),
                    2,
                ),
            ],
            2,
        );
        builder.add_block(&b2).unwrap();
        assert_eq!(builder.total_rows, 4);

        let state = builder
            .finalize(&WriteSettings::default(), &("1/b/multi.parquet".into(), 0))
            .unwrap();
        let raw_parquet = bytes::Bytes::from(state.data.to_vec());
        let reader = SerializedFileReader::new(raw_parquet).unwrap();
        let file_meta = VirtualColumnFileMeta::try_from(reader.metadata().clone()).unwrap();

        // Both source Variant column IDs must have decoded node tries and shared column mappings.
        assert!(file_meta.virtual_column_nodes.contains_key(&v1_id));
        assert!(file_meta.virtual_column_nodes.contains_key(&v2_id));
        assert!(
            file_meta.typed_shared_column_metas[&v1_id]
                .contains_key(&VirtualColumnSharedDataType::String)
        );
        assert!(
            file_meta.typed_shared_column_metas[&v1_id]
                .contains_key(&VirtualColumnSharedDataType::Boolean)
        );

        // Direct column stats on v1.k (4 rows: 10, 20, 30, 30 -> min=10, max=30, null_count=0).
        let vc = state.draft_virtual_block_meta.virtual_columns.unwrap();
        assert!(!vc.virtual_columns_complete);
        let v1_k = vc
            .virtual_column_metas
            .iter()
            .find(|m| m.source_column_id == v1_id && m.name == "k")
            .unwrap();
        let stat = v1_k.column_meta.column_stat.as_ref().unwrap();
        assert_eq!(stat.null_count, 0);
        assert!(stat.distinct_of_values.unwrap() >= 3);

        // Adaptive layout mode: when layout covers every discovered path, virtual_columns_complete=true
        // and no shared columns or residual path_statistics are emitted.
        let single_schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Variant,
        )]));
        let v_id = single_schema.fields[0].column_id;
        let layout = Arc::new(VirtualColumnLayout {
            direct_paths: vec![
                VirtualColumnPath {
                    source_column_id: v_id,
                    path: "a".to_string(),
                },
                VirtualColumnPath {
                    source_column_id: v_id,
                    path: "missing_in_block".to_string(),
                },
            ],
        });
        let mut adaptive = VirtualColumnBuilder::try_create(single_schema.clone(), policy)
            .unwrap()
            .with_adaptive_layout(layout);
        adaptive
            .add_block(&DataBlock::new_from_columns(vec![VariantType::from_data(
                vec![jb(r#"{"a":1}"#), jb(r#"{"a":2}"#)],
            )]))
            .unwrap();
        let adaptive_state = adaptive
            .finalize(&WriteSettings::default(), &("1/b/adapt.parquet".into(), 0))
            .unwrap();
        let adaptive_vc = adaptive_state
            .draft_virtual_block_meta
            .virtual_columns
            .unwrap();
        assert!(adaptive_vc.virtual_columns_complete);
        assert!(
            adaptive_state
                .draft_virtual_block_meta
                .path_statistics
                .is_none()
        );

        // Non-object / scalar-only Variant block yields empty buffer and virtual_columns = None.
        let mut scalar_only = VirtualColumnBuilder::try_create(single_schema, policy).unwrap();
        scalar_only
            .add_block(&DataBlock::new_from_columns(vec![VariantType::from_data(
                vec![jb("[1,2,3]"), jb("\"just_a_string\""), jb("{}")],
            )]))
            .unwrap();
        let empty_state = scalar_only
            .finalize(&WriteSettings::default(), &("1/b/scalar.parquet".into(), 0))
            .unwrap();
        assert!(empty_state.data.is_empty());
        assert!(
            empty_state
                .draft_virtual_block_meta
                .virtual_columns
                .is_none()
        );
    }

    #[test]
    fn const_variant_root_array_pins_zero_buffers_and_const_object_pins_once() {
        use bytes::Bytes;
        use databend_common_expression::BlockEntry;
        use databend_common_expression::Scalar;
        use databend_common_expression::types::DataType;
        use parquet::file::reader::FileReader;
        use parquet::file::reader::SerializedFileReader;

        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Nullable(Box::new(TableDataType::Variant)),
        )]));
        let policy = VirtualColumnLayoutPolicy {
            max_direct_columns: 1,
            max_path_statistics: 16,
        };

        let jb = |s: &str| s.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();

        // 1. Constant large root array across 2048 rows: zero buffers pinned, no sidecar produced.
        let large_array_json = format!("[{}]", vec!["1234567890"; 4096].join(","));
        let large_array_bytes = jb(&large_array_json);
        assert!(large_array_bytes.len() > 16 * 1024);

        let mut arr_builder = VirtualColumnBuilder::try_create(schema.clone(), policy).unwrap();
        let arr_block = DataBlock::new(
            vec![BlockEntry::Const(
                Scalar::Variant(large_array_bytes),
                DataType::Variant,
                2048,
            )],
            2048,
        );
        arr_builder.add_block(&arr_block).unwrap();
        assert_eq!(arr_builder.source_buffers.len(), 0);
        let arr_state = arr_builder
            .finalize(
                &WriteSettings::default(),
                &("1/b/const_arr.parquet".into(), 0),
            )
            .unwrap();
        assert!(arr_state.data.is_empty());
        assert!(arr_state.draft_virtual_block_meta.virtual_columns.is_none());

        // 2. Constant JSONB object across 512 rows + 100 constant NULL rows:
        //    payload pinned once (not 512x), sidecar has 612 rows with null_count = 100.
        let obj_bytes = jb(r#"{"k": 42, "s": "hello"}"#);
        let obj_len = obj_bytes.len();
        let mut obj_builder = VirtualColumnBuilder::try_create(schema, policy).unwrap();
        obj_builder
            .add_block(&DataBlock::new(
                vec![BlockEntry::Const(
                    Scalar::Variant(obj_bytes),
                    DataType::Nullable(Box::new(DataType::Variant)),
                    512,
                )],
                512,
            ))
            .unwrap();
        assert_eq!(obj_builder.source_buffers.len(), 1);
        assert_eq!(obj_builder.source_buffers[0].len(), obj_len);

        obj_builder
            .add_block(&DataBlock::new(
                vec![BlockEntry::Const(
                    Scalar::Null,
                    DataType::Nullable(Box::new(DataType::Variant)),
                    100,
                )],
                100,
            ))
            .unwrap();
        assert_eq!(obj_builder.source_buffers.len(), 1);

        let obj_state = obj_builder
            .finalize(
                &WriteSettings::default(),
                &("1/b/const_obj.parquet".into(), 0),
            )
            .unwrap();
        assert!(!obj_state.data.is_empty());
        let reader = SerializedFileReader::new(Bytes::from(obj_state.data.to_vec())).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 612);

        let vc = obj_state.draft_virtual_block_meta.virtual_columns.unwrap();
        assert_eq!(vc.virtual_column_metas.len(), 1);
        assert_eq!(vc.virtual_column_metas[0].name, "k");
        let stat = vc.virtual_column_metas[0]
            .column_meta
            .column_stat
            .as_ref()
            .unwrap();
        assert_eq!(stat.null_count, 100);

        let residual_stats = obj_state.draft_virtual_block_meta.path_statistics.unwrap();
        assert_eq!(residual_stats.values().next().unwrap().path_counts, vec![(
            "s".to_string(),
            512
        )]);
    }

    #[test]
    fn streaming_wide_sidecar_preserves_utf8_all_types_stats_and_ndv_dictionary_gating() {
        use bytes::Bytes;
        use databend_common_catalog::plan::VirtualColumnLayout;
        use databend_common_catalog::plan::VirtualColumnPath;
        use databend_common_expression::DataSchema;
        use databend_storages_common_index::VirtualColumnFileMeta;
        use databend_storages_common_index::VirtualColumnSharedDataType;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use parquet::file::reader::FileReader;
        use parquet::file::reader::SerializedFileReader;

        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Variant,
        )]));
        let v_id = schema.fields[0].column_id;
        let policy = VirtualColumnLayoutPolicy {
            max_direct_columns: 8,
            max_path_statistics: 64,
        };
        let layout = Arc::new(VirtualColumnLayout {
            direct_paths: [
                "d_bool",
                "d_f64",
                "d_high_utf8",
                "d_i64",
                "d_jsonb",
                "d_low_utf8",
                "d_u64",
            ]
            .into_iter()
            .map(|p| VirtualColumnPath {
                source_column_id: v_id,
                path: p.to_string(),
            })
            .collect(),
        });
        let mut builder = VirtualColumnBuilder::try_create(schema, policy)
            .unwrap()
            .with_adaptive_layout(layout);

        let jb = |s: &str| s.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let num_rows = 120usize;
        for batch in 0..3usize {
            let mut rows = Vec::with_capacity(40);
            for r in 0..40usize {
                let i = batch * 40 + r;
                // Multi-byte UTF-8 (Chinese + Greek + Emoji) exercises `TapeCell::as_str` across
                // both direct and shared-map columns; 120 distinct strings exceed the 0.5 NDV
                // ratio threshold while 3 distinct strings stay dictionary-encoded.
                let json = format!(
                    r#"{{"d_high_utf8":"追踪链路-{i:04}-αβγ-🚀","d_low_utf8":"状态-{}","d_u64":{},"d_i64":{},"d_f64":{:.2},"d_bool":{},"d_jsonb":[{i},"{i}"],"s_high_str":"共享唯一-{i:04}-Ω","s_u64_{}":{},"s_i64":{},"s_f64":{:.3},"s_bool":{},"s_arr":[1,2]}}"#,
                    i % 3,
                    i * 10,
                    -(i as i64) - 1,
                    (i as f64) * 0.25,
                    i % 2 == 0,
                    i % 16,
                    i + 100,
                    -(i as i64) * 3,
                    (i as f64) * 1.5,
                    i % 3 == 0,
                );
                rows.push(jb(&json));
            }
            builder
                .add_block(&DataBlock::new_from_columns(vec![VariantType::from_data(
                    rows,
                )]))
                .unwrap();
        }

        let ws = WriteSettings {
            enable_parquet_dictionary: true,
            ..WriteSettings::default()
        };
        let state = builder
            .finalize(&ws, &("1/b/wide_vc.parquet".into(), 0))
            .unwrap();
        let raw = Bytes::from(state.data.to_vec());
        let pq_reader = SerializedFileReader::new(raw.clone()).unwrap();
        assert_eq!(pq_reader.metadata().num_row_groups(), 1);
        assert_eq!(
            pq_reader.metadata().file_metadata().num_rows(),
            num_rows as i64
        );

        let rg_meta = pq_reader.metadata().row_group(0);
        let vc_block = state.draft_virtual_block_meta.virtual_columns.unwrap();
        assert!(!vc_block.virtual_columns_complete);
        assert_eq!(vc_block.virtual_column_metas.len(), 7);

        // Check NDV dictionary gating on direct columns:
        // sorted direct path order: d_bool(0), d_f64(1), d_high_utf8(2), d_i64(3), d_jsonb(4),
        // d_low_utf8(5), d_u64(6).
        assert!(
            rg_meta.column(2).dictionary_page_offset().is_none(),
            "high-NDV UTF-8 direct string column must disable dictionary encoding"
        );
        assert!(
            rg_meta.column(4).dictionary_page_offset().is_none(),
            "Variant/Jsonb direct column must disable dictionary encoding"
        );
        assert!(
            rg_meta.column(5).dictionary_page_offset().is_some(),
            "low-NDV UTF-8 direct string column must keep dictionary encoding"
        );

        // Check NDV dictionary gating on shared String map value leaf (`s_high_str` is 100% unique).
        let file_meta = VirtualColumnFileMeta::try_from(pq_reader.metadata().clone()).unwrap();
        let (_, shared_str_val_meta) =
            &file_meta.typed_shared_column_metas[&v_id][&VirtualColumnSharedDataType::String];
        let shared_str_val_idx = (0..rg_meta.num_columns())
            .find(|&idx| {
                rg_meta.column(idx).byte_range()
                    == (
                        shared_str_val_meta.meta.offset,
                        shared_str_val_meta.meta.len,
                    )
            })
            .expect("must locate shared string value leaf chunk");
        assert!(
            rg_meta
                .column(shared_str_val_idx)
                .dictionary_page_offset()
                .is_none(),
            "high-NDV shared-map string value leaf must disable dictionary encoding"
        );

        // Verify direct column statistics and full Arrow round-trip decoding.
        let high_stat = vc_block
            .virtual_column_metas
            .iter()
            .find(|m| m.name == "d_high_utf8")
            .unwrap()
            .column_meta
            .column_stat
            .as_ref()
            .unwrap();
        assert_eq!(high_stat.null_count, 0);
        assert!(high_stat.distinct_of_values.unwrap() >= 100);

        let mut arrow_reader = ParquetRecordBatchReaderBuilder::try_new(raw)
            .unwrap()
            .with_batch_size(usize::MAX)
            .build()
            .unwrap();
        let batch = arrow_reader.next().unwrap().unwrap();
        assert!(arrow_reader.next().is_none());
        let recovered_table_schema: TableSchema = batch.schema().as_ref().try_into().unwrap();
        let decoded =
            DataBlock::from_record_batch(&DataSchema::from(&recovered_table_schema), &batch)
                .unwrap();
        assert_eq!(decoded.num_rows(), num_rows);
        assert_eq!(
            decoded.get_by_offset(2).to_column().index(119).unwrap(),
            databend_common_expression::ScalarRef::String("追踪链路-0119-αβγ-🚀")
        );
        assert_eq!(
            decoded.get_by_offset(5).to_column().index(4).unwrap(),
            databend_common_expression::ScalarRef::String("状态-1")
        );
    }

    #[test]
    fn noncanonical_nested_array_and_duplicate_keys_agree_with_raw_jsonb() {
        use std::borrow::Cow;

        use arrow_array::Array;
        use arrow_array::BinaryArray;
        use arrow_array::BinaryViewArray;
        use arrow_array::LargeBinaryArray;
        use arrow_array::UInt64Array;
        use bytes::Bytes;
        use databend_common_expression::types::jsonb_codec;
        use jsonb::keypath::KeyPath;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let w = |ws: &[u32], t: &[u8]| {
            let mut v: Vec<u8> = ws.iter().flat_map(|x| x.to_be_bytes()).collect();
            v.extend_from_slice(t);
            v
        };

        // Build `{"b": 1, "a": 2}` with unsorted keys ("b" before "a").
        let val_1 = "1".parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let val_2 = "2".parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let unsorted_inner_obj = {
            let j1 = u32::from_be_bytes(val_1[4..8].try_into().unwrap());
            let j2 = u32::from_be_bytes(val_2[4..8].try_into().unwrap());
            let mut p = b"ba".to_vec();
            p.extend_from_slice(&val_1[8..]);
            p.extend_from_slice(&val_2[8..]);
            w(
                &[
                    jsonb_codec::OBJECT_CONTAINER_TAG | 2,
                    jsonb_codec::STRING_TAG | 1,
                    jsonb_codec::STRING_TAG | 1,
                    j1,
                    j2,
                ],
                &p,
            )
        };
        assert!(jsonb_codec::validate_container(&unsorted_inner_obj, 0).is_none());
        assert!(jsonb::from_slice(&unsorted_inner_obj).is_ok());

        let noncanon_arr = w(
            &[
                jsonb_codec::ARRAY_CONTAINER_TAG | 1,
                jsonb_codec::CONTAINER_TAG | (unsorted_inner_obj.len() as u32),
            ],
            &unsorted_inner_obj,
        );

        // Row 0: `{"arr": [<unsorted_inner_obj>], "k": 77}` (canonical outer keys, noncanonical array leaf).
        let val_77 = "77".parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let j77 = u32::from_be_bytes(val_77[4..8].try_into().unwrap());
        let row0 = {
            let mut p = b"arrk".to_vec();
            p.extend_from_slice(&noncanon_arr);
            p.extend_from_slice(&val_77[8..]);
            w(
                &[
                    jsonb_codec::OBJECT_CONTAINER_TAG | 2,
                    jsonb_codec::STRING_TAG | 3,
                    jsonb_codec::STRING_TAG | 1,
                    jsonb_codec::CONTAINER_TAG | (noncanon_arr.len() as u32),
                    j77,
                ],
                &p,
            )
        };
        // Row 1: canonical `{"arr": [{"a": 20, "b": 10}], "k": 88}` so both `k` and `arr` become direct columns.
        let row1 = r#"{"arr": [{"a": 20, "b": 10}], "k": 88}"#
            .parse::<jsonb::OwnedJsonb>()
            .unwrap()
            .to_vec();

        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Variant,
        )]));
        let policy = VirtualColumnLayoutPolicy {
            max_direct_columns: 4,
            max_path_statistics: 16,
        };
        let mut builder = VirtualColumnBuilder::try_create(schema, policy).unwrap();
        builder
            .add_block(&DataBlock::new_from_columns(vec![VariantType::from_data(
                vec![row0.clone(), row1.clone()],
            )]))
            .unwrap();
        let state = builder
            .finalize(
                &WriteSettings::default(),
                &("1/b/noncanon.parquet".into(), 0),
            )
            .unwrap();

        let vc = state.draft_virtual_block_meta.virtual_columns.unwrap();
        assert_eq!(vc.virtual_column_metas.len(), 2);
        assert_eq!(vc.virtual_column_metas[0].name, "arr");
        assert_eq!(vc.virtual_column_metas[1].name, "k");
        assert_eq!(
            vc.virtual_column_metas[1]
                .column_meta
                .column_stat
                .as_ref()
                .unwrap()
                .null_count,
            0,
            "unrelated scalar `k` must not lose row 0 to SQL NULL"
        );

        // Compare decoded Parquet sidecar projections against raw `jsonb` evaluation for both rows.
        let batches: Vec<_> =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(state.data.to_vec()))
                .unwrap()
                .build()
                .unwrap()
                .map(std::result::Result::unwrap)
                .collect();
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];

        let raw_extract = |row: &[u8], field: &str| {
            let parsed = jsonb::from_slice(row).unwrap();
            let raw_canon = parsed.to_vec().unwrap();
            jsonb::RawJsonb::new(&raw_canon)
                .get_by_keypath([KeyPath::Name(Cow::Borrowed(field))].iter())
                .unwrap()
                .unwrap()
        };

        // Column order in `virtual_column_metas` is sorted by path name: `arr` (col 0), `k` (col 1).
        let arr_any = batch.column(0);
        let k_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(arr_any.null_count(), 0);
        assert_eq!(k_col.null_count(), 0);

        let arr_bytes = |idx: usize| -> &[u8] {
            if let Some(a) = arr_any.as_any().downcast_ref::<LargeBinaryArray>() {
                a.value(idx)
            } else if let Some(a) = arr_any.as_any().downcast_ref::<BinaryArray>() {
                a.value(idx)
            } else if let Some(a) = arr_any.as_any().downcast_ref::<BinaryViewArray>() {
                a.value(idx)
            } else {
                panic!("unexpected arrow array type: {:?}", arr_any.data_type())
            }
        };

        for (r_idx, raw_row) in [&row0, &row1].into_iter().enumerate() {
            let expected_k = raw_extract(raw_row, "k")
                .as_raw()
                .as_u64()
                .unwrap()
                .unwrap();
            assert_eq!(k_col.value(r_idx), expected_k);

            let expected_arr = raw_extract(raw_row, "arr").to_string();
            let actual_arr = jsonb::RawJsonb::new(arr_bytes(r_idx)).to_string();
            assert_eq!(actual_arr, expected_arr);
        }
    }
}
