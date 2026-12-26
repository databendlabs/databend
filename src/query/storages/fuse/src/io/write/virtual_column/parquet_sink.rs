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

//! Two-pass metadata planning and column-by-column streaming `_vb_v2` Parquet serialization.
//!
//! Pass A inspects [`PathTape`] metadata to build the virtual block schema, node trie, compact
//! string table, and footer key-values without materializing any `Column`.
//! Pass B streams through [`ColumnarParquetWriter`] one top-level column at a time: each column
//! is built from its tape(s), its tape(s) are dropped immediately, its stats/NDV are computed,
//! and the column is compressed into Parquet `Bytes` before the next column is materialized.

use std::collections::BTreeMap;
use std::collections::HashMap;

use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_column::buffer::Buffer;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::infer_schema_type;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_storages_common_blocks::ColumnarParquetOptions;
use databend_storages_common_blocks::ColumnarParquetWriter;
use databend_storages_common_blocks::LeafPageLayout;
use databend_storages_common_blocks::SerializedParquet;
use databend_storages_common_index::Index;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_index::VirtualColumnNameIndex;
use databend_storages_common_index::VirtualColumnNode;
use databend_storages_common_index::VirtualColumnSharedColumnIdMap;
use databend_storages_common_index::VirtualColumnSharedDataType;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::DraftVirtualColumnMeta;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::VirtualColumnMeta;
use databend_storages_common_table_meta::meta::VirtualColumnPhysicalType;
use jsonb::keypath::OwnedKeyPath;
use jsonb::keypath::OwnedKeyPaths;
use parquet::file::metadata::KeyValue;
use parquet::file::metadata::ParquetMetaData;

use super::columnar_tape::PathTape;
use super::columnar_tape::build_direct_column;
use super::columnar_tape::build_shared_map_column;
use super::columnar_tape::direct_column_table_type;
use super::columnar_tape::shared_data_type_from_variant_type;
use super::columnar_tape::shared_value_data_type;
use super::path_trie::JsonbPathTrie;
use crate::index::VIRTUAL_COLUMN_NODES_KEY;
use crate::index::VIRTUAL_COLUMN_SHARED_COLUMN_IDS_KEY;
use crate::index::encode_compact_virtual_column_nodes;
use crate::index::encode_compact_virtual_column_shared_ids;
use crate::index::encode_compact_virtual_column_string_table;
use crate::io::write::WriteSettings;
use crate::io::write::stream::ColumnNDVEstimatorOps;
use crate::io::write::stream::ColumnStatsOps;
use crate::io::write::stream::create_column_ndv_estimator;
use crate::io::write::stream::create_column_stats_builder;

type DirectColumnMapping = Option<(ColumnId, String, VirtualColumnPhysicalType)>;

enum PlannedCol {
    Direct {
        source_idx: usize,
        pid: usize,
        physical_type: VirtualColumnPhysicalType,
    },
    SharedMap {
        source_idx: usize,
        shared_dt: VirtualColumnSharedDataType,
        pids: Vec<usize>,
    },
}

pub(super) struct WrittenVirtualSidecar {
    pub(super) data: opendal::Buffer,
    pub(super) metas: Vec<DraftVirtualColumnMeta>,
    pub(super) num_fields: usize,
    pub(super) has_shared_paths: bool,
    /// With granule rows, the page layout of each leaf and the start of its column chunk.
    pub(super) granule_pages: Option<(Vec<LeafPageLayout>, Vec<u64>)>,
}

struct VirtualSidecarPlan {
    schema: TableSchemaRef,
    columns: Vec<PlannedCol>,
    mappings: Vec<DirectColumnMapping>,
    footer_metadata: Vec<KeyValue>,
    has_shared_paths: bool,
}

pub(super) fn write_streaming_virtual_sidecar(
    variant_fields: &[TableField],
    source_tries: &mut [JsonbPathTrie],
    mut source_tapes: Vec<Vec<PathTape>>,
    source_buffers: Vec<Buffer<u8>>,
    total_rows: usize,
    effective_layout: &VirtualColumnLayout,
    write_settings: &WriteSettings,
    granule_rows: Option<usize>,
) -> Result<WrittenVirtualSidecar> {
    let plan = VirtualSidecarPlan::build(
        variant_fields,
        source_tries,
        &source_tapes,
        effective_layout,
    )?;
    source_tries.iter_mut().for_each(JsonbPathTrie::clear);

    let mut writer =
        ColumnarParquetWriter::try_new(plan.schema.as_ref(), ColumnarParquetOptions {
            num_rows: total_rows,
            compression: write_settings.table_compression,
            // A granule read decodes pages alone, without a dictionary page.
            enable_dictionary: write_settings.enable_parquet_dictionary && granule_rows.is_none(),
            metadata: Some(plan.footer_metadata),
            data_page_rows: write_settings.data_page_rows,
            data_page_bytes: write_settings.data_page_bytes,
            string_dictionary_page_size: write_settings.string_dictionary_page_size,
            page_rows: granule_rows,
        })?;

    let mut columns_statistics = StatisticsOfColumns::new();
    let mut single_field_stats = StatisticsOfColumns::new();

    for (field, planned) in plan.schema.fields().iter().zip(plan.columns) {
        single_field_stats.clear();
        let leaf_id = field.column_id();
        let column = match planned {
            PlannedCol::Direct {
                source_idx,
                pid,
                physical_type,
            } => {
                let tape = std::mem::take(&mut source_tapes[source_idx][pid]);
                let (col, _) =
                    build_direct_column(total_rows, &tape, &physical_type, &source_buffers)?;
                drop(tape);
                let field_dt = DataType::from(field.data_type());
                if RangeIndex::supported_type(&field_dt) {
                    let col_stat = compute_direct_column_stat(&col, &field_dt);
                    single_field_stats.insert(leaf_id, col_stat.clone());
                    columns_statistics.insert(leaf_id, col_stat);
                }
                col
            }
            PlannedCol::SharedMap {
                source_idx,
                shared_dt,
                pids,
            } => {
                let col = build_shared_map_column(
                    shared_dt,
                    &pids,
                    &source_tapes[source_idx],
                    total_rows,
                    &source_buffers,
                );
                for pid in pids {
                    let _ = std::mem::take(&mut source_tapes[source_idx][pid]);
                }
                let val_dt = shared_value_data_type(shared_dt);
                if write_settings.enable_parquet_dictionary && RangeIndex::supported_type(&val_dt) {
                    let underlying = col.as_map().unwrap().underlying_column();
                    let val_col = &underlying.as_tuple().unwrap()[1];
                    let mut ndv = create_column_ndv_estimator(&val_dt);
                    ndv.update_column(val_col);
                    single_field_stats.insert(
                        leaf_id + 1,
                        ColumnStatistics::new(
                            Scalar::Null,
                            Scalar::Null,
                            0,
                            0,
                            Some(ndv.finalize() as u64),
                        ),
                    );
                }
                col
            }
        };

        writer.write_next_field(
            BlockEntry::Column(column),
            (!single_field_stats.is_empty()).then_some(&single_field_stats),
        )?;
    }

    drop(source_tapes);
    drop(source_buffers);

    let SerializedParquet {
        payload,
        metadata: file_meta,
        page_layout,
    } = writer.finish()?;
    let granule_pages = page_layout.map(|layout| {
        let chunk_starts = file_meta
            .row_group(0)
            .columns()
            .iter()
            .map(|meta| meta.byte_range().0)
            .collect();
        (layout, chunk_starts)
    });
    Ok(WrittenVirtualSidecar {
        data: opendal::Buffer::from(payload),
        metas: file_meta_to_virtual_column_metas(file_meta, plan.mappings, columns_statistics)?,
        num_fields: plan.schema.num_fields(),
        has_shared_paths: plan.has_shared_paths,
        granule_pages,
    })
}

impl VirtualSidecarPlan {
    fn build(
        variant_fields: &[TableField],
        source_tries: &[JsonbPathTrie],
        source_tapes: &[Vec<PathTape>],
        effective_layout: &VirtualColumnLayout,
    ) -> Result<Self> {
        let (mut mappings, mut virtual_fields, mut columns) = (Vec::new(), Vec::new(), Vec::new());
        let (mut string_table, mut string_table_index) = (Vec::new(), HashMap::new());
        let mut virtual_column_nodes = HashMap::new();
        let mut typed_shared_column_ids: VirtualColumnSharedColumnIdMap = HashMap::new();
        let (mut has_shared_paths, mut leaf_index) = (false, 0u32);

        for (source_idx, (source_field, tapes)) in
            variant_fields.iter().zip(source_tapes.iter()).enumerate()
        {
            let trie = &source_tries[source_idx];
            let mut sorted_paths: Vec<(OwnedKeyPaths, usize)> = tapes
                .iter()
                .enumerate()
                .filter(|(_, tape)| !tape.is_empty())
                .map(|(pid, _)| (trie.owned_key_paths(pid as u32), pid))
                .collect();
            sorted_paths.sort_by(|a, b| a.0.cmp(&b.0));

            let mut shared_by_type: BTreeMap<
                VirtualColumnSharedDataType,
                Vec<(OwnedKeyPaths, usize)>,
            > = BTreeMap::new();
            let node = virtual_column_nodes
                .entry(source_field.column_id)
                .or_insert_with(|| VirtualColumnNode {
                    children: HashMap::new(),
                    leaf: None,
                });

            for (path, pid) in sorted_paths {
                let tape = &tapes[pid];
                let canonical = path.to_canonical_path();
                let physical_type = tape.type_state.physical_type(tape.has_json_null);

                if effective_layout.contains(source_field.column_id, &canonical) {
                    let physical_name = format!(
                        "{}_{}.{}",
                        source_field.column_id, source_field.name, canonical
                    );
                    virtual_fields.push(TableField::new_from_column_id(
                        &physical_name,
                        direct_column_table_type(&physical_type)?,
                        leaf_index,
                    ));
                    columns.push(PlannedCol::Direct {
                        source_idx,
                        pid,
                        physical_type: physical_type.clone(),
                    });
                    mappings.push(Some((source_field.column_id, canonical, physical_type)));
                    insert_virtual_column_node(
                        node,
                        &path,
                        VirtualColumnNameIndex::Column(leaf_index),
                        &mut string_table,
                        &mut string_table_index,
                    );
                    leaf_index += 1;
                } else {
                    shared_by_type
                        .entry(shared_data_type_from_variant_type(&physical_type))
                        .or_default()
                        .push((path, pid));
                }
            }

            for (shared_dt, shared_values) in shared_by_type {
                if shared_values.is_empty() {
                    continue;
                }
                has_shared_paths = true;
                let val_dt = shared_value_data_type(shared_dt);
                let map_type = TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: vec!["key".to_string(), "value".to_string()],
                    fields_type: vec![
                        TableDataType::Number(NumberDataType::UInt32),
                        infer_schema_type(&val_dt)?,
                    ],
                }));
                let physical_name = shared_column_name(
                    source_field.column_id,
                    &source_field.name,
                    shared_dt,
                    leaf_index,
                );
                virtual_fields.push(TableField::new_from_column_id(
                    &physical_name,
                    map_type,
                    leaf_index,
                ));
                let pids: Vec<usize> = shared_values.iter().map(|(_, pid)| *pid).collect();
                columns.push(PlannedCol::SharedMap {
                    source_idx,
                    shared_dt,
                    pids,
                });
                typed_shared_column_ids
                    .entry(source_field.column_id)
                    .or_default()
                    .insert(shared_dt, (leaf_index, leaf_index + 1));
                mappings.extend([None, None]);

                for (shared_index, (shared_path, _)) in shared_values.into_iter().enumerate() {
                    let leaf = if matches!(shared_dt, VirtualColumnSharedDataType::Jsonb) {
                        VirtualColumnNameIndex::Shared(shared_index as u32)
                    } else {
                        VirtualColumnNameIndex::TypedShared {
                            data_type: shared_dt,
                            index: shared_index as u32,
                        }
                    };
                    insert_virtual_column_node(
                        node,
                        &shared_path,
                        leaf,
                        &mut string_table,
                        &mut string_table_index,
                    );
                }
                leaf_index += 2;
            }
        }

        let schema = TableSchemaRefExt::create(virtual_fields);
        debug_assert_eq!(mappings.len(), schema.leaf_fields().len());

        let (string_table_key, string_table_json) =
            encode_compact_virtual_column_string_table(&string_table)?;
        let mut footer_metadata = vec![
            KeyValue {
                key: string_table_key,
                value: Some(string_table_json),
            },
            KeyValue {
                key: VIRTUAL_COLUMN_NODES_KEY.to_string(),
                value: Some(encode_compact_virtual_column_nodes(&virtual_column_nodes)?),
            },
        ];
        if !typed_shared_column_ids.is_empty() {
            footer_metadata.push(KeyValue {
                key: VIRTUAL_COLUMN_SHARED_COLUMN_IDS_KEY.to_string(),
                value: Some(encode_compact_virtual_column_shared_ids(
                    &typed_shared_column_ids,
                )?),
            });
        }

        Ok(Self {
            schema,
            columns,
            mappings,
            footer_metadata,
            has_shared_paths,
        })
    }
}

fn compute_direct_column_stat(col: &Column, field_dt: &DataType) -> ColumnStatistics {
    let mut stat_builder = create_column_stats_builder(field_dt, None);
    stat_builder.update_column(col);
    let mut col_stat = stat_builder.finalize();

    let mut ndv = create_column_ndv_estimator(field_dt);
    ndv.update_column(col);
    col_stat.distinct_of_values = Some(ndv.finalize() as u64);
    col_stat
}

fn insert_virtual_column_node(
    root: &mut VirtualColumnNode,
    path: &OwnedKeyPaths,
    leaf: VirtualColumnNameIndex,
    string_table: &mut Vec<String>,
    string_table_index: &mut HashMap<String, u32>,
) {
    let mut current = root;
    for segment in &path.paths {
        let OwnedKeyPath::Name(name) = segment else {
            unreachable!("arrays are leaves, so paths have no Index segments");
        };
        let segment_id = match string_table_index.get(name.as_str()) {
            Some(&id) => id,
            None => {
                let id = string_table.len() as u32;
                string_table.push(name.clone());
                string_table_index.insert(name.clone(), id);
                id
            }
        };
        current = current
            .children
            .entry(segment_id)
            .or_insert_with(|| VirtualColumnNode {
                children: HashMap::new(),
                leaf: None,
            });
    }
    current.leaf = Some(leaf);
}

fn shared_column_name(
    source_column_id: ColumnId,
    source_name: &str,
    data_type: VirtualColumnSharedDataType,
    parquet_column_id: u32,
) -> String {
    let tag = match data_type {
        VirtualColumnSharedDataType::Boolean => "bool",
        VirtualColumnSharedDataType::UInt64 => "uint64",
        VirtualColumnSharedDataType::Int64 => "int64",
        VirtualColumnSharedDataType::Float64 => "float64",
        VirtualColumnSharedDataType::String => "string",
        VirtualColumnSharedDataType::Jsonb => "jsonb",
    };
    format!("{source_column_id}_{source_name}__shared_{tag}_{parquet_column_id}__")
}

fn file_meta_to_virtual_column_metas(
    file_meta: ParquetMetaData,
    virtual_column_mappings: Vec<DirectColumnMapping>,
    mut columns_statistics: StatisticsOfColumns,
) -> Result<Vec<DraftVirtualColumnMeta>> {
    if file_meta.row_groups().len() != 1 {
        return Err(ErrorCode::ParquetFileInvalid(format!(
            "invalid parquet file, expects only one row group, but got {}",
            file_meta.row_groups().len()
        )));
    }
    let row_group = &file_meta.row_groups()[0];
    if virtual_column_mappings.len() != row_group.columns().len() {
        return Err(ErrorCode::ParquetFileInvalid(format!(
            "virtual column mapping count {} does not match parquet column count {}",
            virtual_column_mappings.len(),
            row_group.columns().len()
        )));
    }

    let mut metas = Vec::new();
    for (i, (chunk_meta, mapping)) in row_group
        .columns()
        .iter()
        .zip(virtual_column_mappings)
        .enumerate()
    {
        let Some((source_column_id, name, physical_type)) = mapping else {
            continue;
        };
        let (offset, len) = chunk_meta.byte_range();
        let (data_type, extended_physical_type) = physical_type.encode();
        metas.push(DraftVirtualColumnMeta {
            source_column_id,
            name,
            data_type: physical_type,
            column_meta: VirtualColumnMeta {
                offset,
                len,
                num_values: chunk_meta.num_values() as u64,
                data_type,
                extended_physical_type,
                column_stat: columns_statistics.remove(&(i as u32)),
            },
        });
    }
    Ok(metas)
}
