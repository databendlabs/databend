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

//! Native Apache Iceberg `OPTIMIZE TABLE <ctl>.<db>.<tbl> [COMPACT]` planner, lineage-preserving
//! scan/write pipeline builders, and atomic `Operation::Replace` commit sink.
//!
//! Capabilities:
//! - Partition-aware candidate selection: compacts any partition that has migrated from an older
//!   `partition_spec_id`, carries active v2/v3 delete files (`.puffin` Deletion Vectors, Parquet
//!   position deletes, or equality deletes), or has `>= 2` undersized data files
//!   (`< 75%` of `write.target-file-size-bytes`), leaving already-optimal single-file delete-free
//!   partitions untouched (idempotent `MaintenanceStatus::Clean` on re-run).
//! - Physically eliminates `.puffin` Deletion Vectors and covered v2 delete files while writing
//!   ZSTD/codec-configured, SBBF Bloom-indexed, Variant-shredded Parquet files clustered by the
//!   table's Iceberg `SortOrder`.
//! - Preserves 100% of Iceberg Format Version 3 row lineage (`_row_id` `2147483540`,
//!   `_last_updated_sequence_number` `2147483539`, and `TableMetadata.next_row_id`).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::InternalColumn;
use databend_common_catalog::plan::InternalColumnMeta;
use databend_common_catalog::plan::InternalColumnType;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::ICEBERG_ROW_ID_COL_NAME;
use databend_common_expression::LAST_UPDATED_SEQ_NUM_COL_NAME;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sinks::AsyncSink;
use databend_common_pipeline::sinks::AsyncSinker;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::processors::Transform;
use databend_common_storages_parquet::DeleteTask;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
use iceberg::spec::DataContentType;
use iceberg::spec::DataFileFormat;
use iceberg::spec::FormatVersion;
use iceberg::spec::ManifestContentType;
use iceberg::spec::Struct;

use super::commit::deserialize_data_files;
use super::deletion_vector_writer::SupersededDvKey;
use super::occ_rebase::run_occ_rebased_commit;
use super::rolling_writer::IcebergDataFileMeta;
use super::rolling_writer::IcebergDataFileWriter;
use super::rolling_writer::parse_target_file_size_bytes;
use super::route::IcebergPartitionExchange;
use super::snapshot_commit::commit_compaction_replace;
use crate::IcebergTable;
use crate::catalog::commit_client::CatalogInfoCommitBackend;
use crate::io::IcebergFileIO;
use crate::meta::cache::evict_table_cache_cluster;
use crate::meta::lineage::IcebergLineageWriteMode;
use crate::meta::lineage::append_iceberg_full_lineage_write_fields;
use crate::meta::lineage::resolve_manifest_entries_lineage;
use crate::meta::manifest_io::load_manifest_cached;
use crate::meta::manifest_io::load_manifest_list_with_io;
use crate::read::delete_index::SnapshotDeleteIndex;
use crate::read::delete_index::delete_entry_applies_to_data_file;
use crate::read::delete_index::is_unpartitioned_delete_spec;
use crate::read::pipeline::build_read_pipeline;
use crate::read::pipeline::is_orc_table;
use crate::read::plan::append_parquet_file_parts;
use crate::read::plan::spec_identity_source_ids;

const MANIFEST_SCAN_CONCURRENCY: usize = 32;

/// Planned compaction round for an [`IcebergTable`].
#[derive(Clone, Debug)]
pub struct IcebergCompactionPlan {
    pub base_snapshot_id: i64,
    pub partitions: Partitions,
    pub replaced_data_files: Vec<String>,
    pub retired_delete_files: Vec<SupersededDvKey>,
    pub input_data_files: usize,
    pub input_delete_files: usize,
    pub input_rows: usize,
    pub input_bytes: usize,
    pub stopped_at_limit: bool,
}

#[derive(Clone, Debug)]
struct LiveDataEntry {
    path: String,
    file_size_in_bytes: u64,
    record_count: u64,
    spec_id: i32,
    partition: Struct,
    sort_order_id: Option<i32>,
    first_row_id: Option<i64>,
    data_sequence_number: i64,
    deletes: Vec<DeleteTask>,
}

#[derive(Clone, Debug)]
struct LiveDeleteEntry {
    content: DataContentType,
    path: String,
    content_offset: Option<i64>,
    referenced_data_file: Option<String>,
    spec_id: i32,
    partition: Struct,
    is_unpartitioned_spec: bool,
    sequence_number: i64,
}

enum PathTarget<'a> {
    Single(&'a LiveDataEntry),
    Multiple(Vec<&'a LiveDataEntry>),
}

fn select_retired_deletes(
    live_data: &[LiveDataEntry],
    live_deletes: &[LiveDeleteEntry],
    replaced_set: &HashSet<String>,
) -> Vec<SupersededDvKey> {
    let mut data_by_path: HashMap<&str, PathTarget<'_>> = HashMap::with_capacity(live_data.len());
    for d in live_data {
        data_by_path
            .entry(d.path.as_str())
            .and_modify(|slot| match slot {
                PathTarget::Single(prev) => *slot = PathTarget::Multiple(vec![*prev, d]),
                PathTarget::Multiple(list) => list.push(d),
            })
            .or_insert(PathTarget::Single(d));
    }

    let is_covered = |del: &LiveDeleteEntry, d: &LiveDataEntry| {
        !delete_entry_applies_to_data_file(
            del.content,
            del.referenced_data_file.as_deref(),
            del.spec_id,
            &del.partition,
            del.is_unpartitioned_spec,
            del.sequence_number,
            &d.path,
            d.spec_id,
            &d.partition,
            d.data_sequence_number,
        ) || replaced_set.contains(&d.path)
    };

    let mut retired_delete_set: HashSet<SupersededDvKey> = HashSet::new();
    for del in live_deletes {
        let all_covered = match (del.content, del.referenced_data_file.as_deref()) {
            (DataContentType::PositionDeletes, Some(ref_path)) => {
                match data_by_path.get(ref_path) {
                    Some(PathTarget::Single(d)) => is_covered(del, d),
                    Some(PathTarget::Multiple(ds)) => ds.iter().all(|d| is_covered(del, d)),
                    None => true,
                }
            }
            _ => live_data.iter().all(|d| is_covered(del, d)),
        };
        if all_covered {
            retired_delete_set.insert((del.path.clone(), del.content_offset));
        }
    }
    let mut retired: Vec<SupersededDvKey> = retired_delete_set.into_iter().collect();
    retired.sort_unstable();
    retired
}

fn undersized_threshold_bytes(target_file_size_bytes: usize) -> u64 {
    ((target_file_size_bytes as u64).saturating_mul(3) / 4).max(1)
}

fn select_compaction_candidates(
    live_data: &[LiveDataEntry],
    small_cutoff: u64,
    default_spec_id: i32,
    default_sort_order_id: Option<i32>,
    max_input_files: Option<usize>,
) -> (Vec<usize>, bool) {
    let mut group_indices: HashMap<(i32, Struct), usize> = HashMap::new();
    let mut groups: Vec<(i32, Struct, Vec<usize>)> = Vec::new();
    for (idx, item) in live_data.iter().enumerate() {
        let key = (item.spec_id, item.partition.clone());
        if let Some(&g_idx) = group_indices.get(&key) {
            groups[g_idx].2.push(idx);
        } else {
            let g_idx = groups.len();
            group_indices.insert(key.clone(), g_idx);
            groups.push((key.0, key.1, vec![idx]));
        }
    }

    let mut selected_indices: Vec<usize> = Vec::new();
    let mut stopped_at_limit = false;

    for (spec_id, _part, member_indices) in &groups {
        let migrated_spec = *spec_id != default_spec_id;
        let has_deletes = member_indices
            .iter()
            .any(|&i| !live_data[i].deletes.is_empty());
        let has_unsorted = default_sort_order_id.is_some_and(|oid| {
            member_indices
                .iter()
                .any(|&i| live_data[i].sort_order_id != Some(oid))
        });
        if default_sort_order_id.is_some() && !migrated_spec && !has_deletes && !has_unsorted {
            continue;
        }
        let candidate_members: Vec<usize> = if migrated_spec {
            member_indices.clone()
        } else {
            member_indices
                .iter()
                .copied()
                .filter(|&i| {
                    !live_data[i].deletes.is_empty()
                        || live_data[i].file_size_in_bytes < small_cutoff
                        || default_sort_order_id
                            .is_some_and(|oid| live_data[i].sort_order_id != Some(oid))
                })
                .collect()
        };

        let needs_compaction =
            migrated_spec || has_deletes || has_unsorted || candidate_members.len() >= 2;
        if !needs_compaction || candidate_members.is_empty() {
            continue;
        }

        if let Some(limit) = max_input_files
            && !selected_indices.is_empty()
            && selected_indices.len() + candidate_members.len() > limit
        {
            stopped_at_limit = true;
            break;
        }
        selected_indices.extend(candidate_members);
        if let Some(limit) = max_input_files
            && selected_indices.len() >= limit
        {
            stopped_at_limit = true;
            break;
        }
    }

    selected_indices.sort_unstable();
    (selected_indices, stopped_at_limit)
}

fn map_nanos_timestamps_to_i64(dt: &TableDataType, ice_ty: &iceberg::spec::Type) -> TableDataType {
    match dt {
        TableDataType::Nullable(inner) => TableDataType::Nullable(Box::new(
            map_nanos_timestamps_to_i64(inner.as_ref(), ice_ty),
        )),
        TableDataType::Timestamp
            if matches!(
                ice_ty,
                iceberg::spec::Type::Primitive(
                    iceberg::spec::PrimitiveType::TimestampNs
                        | iceberg::spec::PrimitiveType::TimestamptzNs
                )
            ) =>
        {
            TableDataType::Number(NumberDataType::Int64)
        }
        TableDataType::Tuple {
            fields_name,
            fields_type,
        } => {
            if let iceberg::spec::Type::Struct(st) = ice_ty
                && st.fields().len() == fields_type.len()
            {
                let mapped = fields_type
                    .iter()
                    .zip(st.fields().iter())
                    .map(|(f_dt, ice_f)| {
                        map_nanos_timestamps_to_i64(f_dt, ice_f.field_type.as_ref())
                    })
                    .collect();
                TableDataType::Tuple {
                    fields_name: fields_name.clone(),
                    fields_type: mapped,
                }
            } else {
                dt.clone()
            }
        }
        TableDataType::Array(elem_dt) => {
            if let iceberg::spec::Type::List(list) = ice_ty {
                TableDataType::Array(Box::new(map_nanos_timestamps_to_i64(
                    elem_dt.as_ref(),
                    list.element_field.field_type.as_ref(),
                )))
            } else {
                dt.clone()
            }
        }
        TableDataType::Map(entry_dt) => {
            if let (
                TableDataType::Tuple {
                    fields_name,
                    fields_type,
                },
                iceberg::spec::Type::Map(map),
            ) = (entry_dt.as_ref(), ice_ty)
                && fields_type.len() == 2
            {
                let k =
                    map_nanos_timestamps_to_i64(&fields_type[0], map.key_field.field_type.as_ref());
                let v = map_nanos_timestamps_to_i64(
                    &fields_type[1],
                    map.value_field.field_type.as_ref(),
                );
                TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: fields_name.clone(),
                    fields_type: vec![k, v],
                }))
            } else {
                dt.clone()
            }
        }
        _ => dt.clone(),
    }
}

fn to_compaction_base_schema(
    table_schema: &TableSchema,
    iceberg_schema: &iceberg::spec::Schema,
) -> TableSchema {
    let fields = table_schema
        .fields()
        .iter()
        .map(|field| {
            let Some(ice_field) = i32::try_from(field.column_id)
                .ok()
                .and_then(|id| iceberg_schema.field_by_id(id))
            else {
                return field.clone();
            };
            let mapped_dt =
                map_nanos_timestamps_to_i64(&field.data_type, ice_field.field_type.as_ref());
            if mapped_dt == field.data_type {
                field.clone()
            } else {
                let mut cloned = field.clone();
                cloned.data_type = mapped_dt;
                cloned
            }
        })
        .collect();
    TableSchema {
        fields,
        metadata: table_schema.metadata.clone(),
        next_column_id: table_schema.next_column_id,
    }
}

impl IcebergTable {
    /// Returns the base `TableSchema` used during compaction scans, representing Iceberg v3
    /// `timestamp_ns` / `timestamptz_ns` fields as 64-bit `Int64` epoch nanoseconds so compaction
    /// rewrites preserve sub-microsecond precision losslessly.
    pub fn compaction_base_schema(&self) -> TableSchema {
        to_compaction_base_schema(
            self.schema().as_ref(),
            self.table.metadata().current_schema().as_ref(),
        )
    }

    /// Returns the write `TableSchema` emitted by compaction scans (appending trailing
    /// `_iceberg_row_id` and `_last_updated_sequence_number` `Int64` columns on Format Version 3).
    pub fn compaction_write_schema(&self) -> TableSchema {
        let base = self.compaction_base_schema();
        if self.table.metadata().format_version() >= FormatVersion::V3 {
            append_iceberg_full_lineage_write_fields(&base)
        } else {
            base
        }
    }

    /// Inspects the current snapshot's live manifests and plans a partition-aware compaction round,
    /// returning `Ok(None)` when the table is already compacted and delete-free.
    pub async fn plan_compaction(
        &self,
        rowgroup_hint_bytes: u64,
        max_input_files: Option<usize>,
    ) -> Result<Option<IcebergCompactionPlan>> {
        if self.snapshot_id.is_some() {
            return Err(ErrorCode::TableEngineNotSupported(
                "OPTIMIZE TABLE is not supported on a time-travel Iceberg table snapshot"
                    .to_string(),
            ));
        }
        if is_orc_table(&self.table) {
            return Err(ErrorCode::TableEngineNotSupported(
                "OPTIMIZE TABLE COMPACT is only supported on Parquet Iceberg tables".to_string(),
            ));
        }
        if max_input_files == Some(0) {
            return Ok(None);
        }

        let table = self.table.clone();
        let rowgroup_hint_bytes = rowgroup_hint_bytes.max(1);

        GlobalQueryRuntime::run("IcebergTable::plan_compaction", async move {
            let metadata = table.metadata();
            let Some(snapshot) = metadata.current_snapshot() else {
                return Ok(None);
            };
            let base_snapshot_id = snapshot.snapshot_id();

            let ice_file_io = Arc::new(IcebergFileIO::new(
                table.file_io().clone(),
                metadata.location(),
            ));
            let manifest_list =
                load_manifest_list_with_io(&table, snapshot, ice_file_io.as_ref()).await?;
            let manifest_files = manifest_list.entries().to_vec();
            if manifest_files.is_empty() {
                return Ok(None);
            }

            let concurrency = MANIFEST_SCAN_CONCURRENCY.min(manifest_files.len()).max(1);
            let fallback_io = table.file_io().clone();
            let mut stream = stream::iter(manifest_files)
                .map(|mf| {
                    let ice_file_io = ice_file_io.clone();
                    let fallback_io = fallback_io.clone();
                    async move {
                        let decoded =
                            load_manifest_cached(ice_file_io.as_ref(), &fallback_io, &mf).await?;
                        Ok::<_, ErrorCode>((mf, decoded))
                    }
                })
                .buffer_unordered(concurrency);

            let mut delete_index = SnapshotDeleteIndex::default();
            let mut live_data: Vec<LiveDataEntry> = Vec::new();
            let mut live_deletes: Vec<LiveDeleteEntry> = Vec::new();

            while let Some((mf, manifest)) = stream.try_next().await? {
                let spec_id = mf.partition_spec_id;
                let lineage = resolve_manifest_entries_lineage(&mf, manifest.entries());
                for (entry, resolved) in manifest.entries().iter().zip(lineage) {
                    let Some((first_row_id, data_seq)) = resolved else {
                        continue;
                    };
                    let df = entry.data_file();
                    if mf.content == ManifestContentType::Deletes
                        || df.content_type() != DataContentType::Data
                    {
                        delete_index.insert_delete_file(metadata, spec_id, data_seq, df)?;
                        let is_unpartitioned_spec =
                            is_unpartitioned_delete_spec(metadata, spec_id, df.partition());
                        live_deletes.push(LiveDeleteEntry {
                            content: df.content_type(),
                            path: df.file_path().to_string(),
                            content_offset: df.content_offset(),
                            referenced_data_file: df.referenced_data_file(),
                            spec_id,
                            partition: df.partition().clone(),
                            is_unpartitioned_spec,
                            sequence_number: data_seq,
                        });
                        continue;
                    }
                    if df.file_format() != DataFileFormat::Parquet {
                        return Err(ErrorCode::TableEngineNotSupported(format!(
                            "OPTIMIZE TABLE COMPACT encountered non-Parquet data file '{}'",
                            df.file_path()
                        )));
                    }
                    live_data.push(LiveDataEntry {
                        path: df.file_path().to_string(),
                        file_size_in_bytes: df.file_size_in_bytes(),
                        record_count: df.record_count(),
                        spec_id,
                        partition: df.partition().clone(),
                        sort_order_id: df.sort_order_id(),
                        first_row_id,
                        data_sequence_number: data_seq,
                        deletes: Vec::new(),
                    });
                }
            }

            if live_data.is_empty() {
                return Ok(None);
            }

            if !delete_index.is_empty() {
                for d in &mut live_data {
                    d.deletes = delete_index.resolve_for_data_file(
                        &d.path,
                        d.spec_id,
                        &d.partition,
                        d.data_sequence_number,
                    );
                }
            }

            // Deterministic ordering by file path before grouping by `(spec_id, partition)`.
            live_data.sort_unstable_by(|a, b| a.path.cmp(&b.path));

            let target_file_size = parse_target_file_size_bytes(metadata.properties());
            let small_cutoff = undersized_threshold_bytes(target_file_size);
            let default_spec_id = metadata.default_partition_spec_id();
            let default_sort_order_id = Some(metadata.default_sort_order())
                .filter(|o| !o.is_unsorted())
                .and_then(|o| i32::try_from(o.order_id).ok());

            let (selected_indices, stopped_at_limit) = select_compaction_candidates(
                &live_data,
                small_cutoff,
                default_spec_id,
                default_sort_order_id,
                max_input_files,
            );

            if selected_indices.is_empty() {
                return Ok(None);
            }

            let replaced_set: HashSet<String> = selected_indices
                .iter()
                .map(|&i| live_data[i].path.clone())
                .collect();

            // Retire any delete entry whose entire scope of applicable live data files is replaced.
            let retired_delete_files =
                select_retired_deletes(&live_data, &live_deletes, &replaced_set);

            let spec_ids_map: HashMap<i32, Vec<i32>> = metadata
                .partition_specs_iter()
                .map(|spec| (spec.spec_id(), spec_identity_source_ids(spec)))
                .collect();
            let default_identity_ids = spec_identity_source_ids(metadata.default_partition_spec());

            let mut parts: Vec<PartInfoPtr> = Vec::with_capacity(selected_indices.len());
            let mut input_rows = 0usize;
            let mut input_bytes = 0usize;
            for &idx in &selected_indices {
                let item = &live_data[idx];
                input_rows += item.record_count as usize;
                input_bytes += item.file_size_in_bytes as usize;
                let non_null_fill_ids = spec_ids_map
                    .get(&item.spec_id)
                    .cloned()
                    .unwrap_or_else(|| default_identity_ids.clone());
                append_parquet_file_parts(
                    &item.path,
                    item.file_size_in_bytes,
                    rowgroup_hint_bytes,
                    non_null_fill_ids,
                    None,
                    item.deletes.clone(),
                    None,
                    item.first_row_id,
                    Some(item.data_sequence_number),
                    &mut parts,
                );
            }

            let mut replaced_data_files: Vec<String> = replaced_set.into_iter().collect();
            replaced_data_files.sort_unstable();

            Ok(Some(IcebergCompactionPlan {
                base_snapshot_id,
                partitions: Partitions::create(PartitionsShuffleKind::Mod, parts),
                input_data_files: replaced_data_files.len(),
                input_delete_files: retired_delete_files.len(),
                replaced_data_files,
                retired_delete_files,
                input_rows,
                input_bytes,
                stopped_at_limit,
            }))
        })
        .await
    }

    /// Builds the scan half of an Iceberg compaction pipeline over the pre-selected `partitions`,
    /// materializing trailing `_iceberg_row_id` and `_last_updated_sequence_number` columns on
    /// Iceberg Format Version 3 tables.
    pub fn build_compaction_scan_pipeline(
        &self,
        ctx: Arc<dyn TableContext>,
        partitions: &Partitions,
        pipeline: &mut Pipeline,
    ) -> Result<()> {
        ctx.set_partitions(partitions.clone())?;
        let is_v3 = self.table.metadata().format_version() >= FormatVersion::V3;
        let base_col_count = self.schema().num_fields();
        let internal_columns = is_v3.then(|| {
            BTreeMap::from([
                (
                    base_col_count,
                    InternalColumn::new(ICEBERG_ROW_ID_COL_NAME, InternalColumnType::IcebergRowId),
                ),
                (
                    base_col_count + 1,
                    InternalColumn::new(
                        LAST_UPDATED_SEQ_NUM_COL_NAME,
                        InternalColumnType::LastUpdatedSequenceNumber,
                    ),
                ),
            ])
        });
        let base_schema = Arc::new(self.compaction_base_schema());
        let source_plan = DataSourcePlan {
            source_info: DataSourceInfo::TableSource(self.get_table_info().clone()),
            output_schema: base_schema.clone(),
            parts: partitions.clone(),
            statistics: PartStatistics::default(),
            description: format!("IcebergCompactScan({})", self.name()),
            tbl_args: None,
            push_downs: None,
            internal_columns,
            base_block_ids: None,
            block_meta_options: Default::default(),
            table_index: 0,
            scan_id: 0,
        };

        build_read_pipeline(
            &self.table,
            self.catalog().clone(),
            base_schema,
            ctx,
            &source_plan,
            pipeline,
        )?;
        if is_v3 {
            pipeline.add_transformer(TransformMaterializeCompactionLineage::create);
        }
        Ok(())
    }

    /// Appends the local partition exchange + sort-aware `IcebergDataFileWriter` to `pipeline`.
    pub fn append_compaction_data(
        &self,
        ctx: Arc<dyn TableContext>,
        pipeline: &mut Pipeline,
    ) -> Result<()> {
        if self.is_partitioned() {
            let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
            let lanes = pipeline.output_len().max(1).min(max_threads);
            if lanes > 1 {
                pipeline.exchange(
                    lanes,
                    Arc::new(IcebergPartitionExchange::try_create_for_compaction(
                        &self.table,
                    )?),
                )?;
            }
        } else {
            pipeline.try_resize(1)?;
        }
        let lineage_mode = if self.table.metadata().format_version() >= FormatVersion::V3 {
            IcebergLineageWriteMode::FullLineage
        } else {
            IcebergLineageWriteMode::None
        };
        let table = self.clone();
        pipeline.add_transform(|input, output| {
            IcebergDataFileWriter::try_create_for_compaction(
                ctx.clone(),
                &table,
                input,
                output,
                lineage_mode,
            )
        })
    }
}

/// Appends `InternalColumnMeta.{iceberg_row_ids, last_updated_sequence_numbers}` onto each scanned
/// `DataBlock` as trailing nullable `Int64` columns for Iceberg v3 compaction writes.
struct TransformMaterializeCompactionLineage;

impl TransformMaterializeCompactionLineage {
    fn create() -> Self {
        Self
    }
}

impl Transform for TransformMaterializeCompactionLineage {
    const NAME: &'static str = "TransformMaterializeCompactionLineage";

    fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        let num_rows = block.num_rows();
        let (row_ids, seq_nums) = match block
            .get_meta()
            .and_then(InternalColumnMeta::downcast_ref_from)
        {
            Some(meta) => (
                meta.iceberg_row_ids
                    .clone()
                    .unwrap_or_else(|| vec![None; num_rows]),
                meta.last_updated_sequence_numbers
                    .clone()
                    .unwrap_or_else(|| vec![None; num_rows]),
            ),
            None => (vec![None; num_rows], vec![None; num_rows]),
        };
        let mut stripped = DataBlock::new(block.columns().to_vec(), num_rows);
        stripped.add_column(Int64Type::from_opt_data(row_ids));
        stripped.add_column(Int64Type::from_opt_data(seq_nums));
        Ok(stripped)
    }
}

/// Coordinator sink committing an atomic `Operation::Replace` snapshot for `OPTIMIZE TABLE`.
pub struct IcebergCompactionCommitSink {
    catalog_info: Arc<CatalogInfo>,
    iceberg_table: iceberg::table::Table,
    catalog: Arc<dyn iceberg::Catalog>,
    base_snapshot_id: i64,
    replaced_data_files: HashSet<String>,
    retired_delete_files: HashSet<SupersededDvKey>,
    data_files_json: Vec<String>,
}

impl IcebergCompactionCommitSink {
    pub fn try_create(
        input: Arc<InputPort>,
        table: &IcebergTable,
        base_snapshot_id: i64,
        replaced_data_files: Vec<String>,
        retired_delete_files: Vec<SupersededDvKey>,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(AsyncSinker::create(input, Self {
            catalog_info: table.get_table_info().catalog_info.clone(),
            iceberg_table: table.iceberg_table().clone(),
            catalog: table.catalog().clone(),
            base_snapshot_id,
            replaced_data_files: replaced_data_files.into_iter().collect(),
            retired_delete_files: retired_delete_files.into_iter().collect(),
            data_files_json: Vec::new(),
        })))
    }
}

#[async_trait]
impl AsyncSink for IcebergCompactionCommitSink {
    const NAME: &'static str = "IcebergCompactionCommitSink";
    const CALL_ON_FINISH_ON_ERROR: bool = false;

    #[async_backtrace::framed]
    async fn consume(&mut self, data_block: DataBlock) -> Result<bool> {
        if let Some(meta) = data_block.get_meta()
            && let Some(iceberg_meta) = IcebergDataFileMeta::downcast_ref_from(meta)
        {
            self.data_files_json
                .extend(iceberg_meta.data_files_json.iter().cloned());
        }
        Ok(false)
    }

    async fn on_finish(&mut self) -> Result<()> {
        let data_files_json = std::mem::take(&mut self.data_files_json);
        let replaced_data_files = std::mem::take(&mut self.replaced_data_files);
        let retired_delete_files = std::mem::take(&mut self.retired_delete_files);
        if replaced_data_files.is_empty()
            && retired_delete_files.is_empty()
            && data_files_json.is_empty()
        {
            return Ok(());
        }

        let bound_table = self.iceberg_table.clone();
        let catalog = self.catalog.clone();
        let catalog_info = self.catalog_info.clone();
        let base_snapshot_id = self.base_snapshot_id;
        let db_name = bound_table.identifier().namespace().to_url_string();
        let table_name = bound_table.identifier().name().to_string();

        GlobalQueryRuntime::run("IcebergCompactionCommitSink", async move {
            let added_data_files = deserialize_data_files(&bound_table, &data_files_json)?;
            let committer = CatalogInfoCommitBackend(catalog_info.clone());
            run_occ_rebased_commit(
                &bound_table,
                Some(base_snapshot_id),
                &replaced_data_files,
                true,
                || {
                    let ctl = catalog.clone();
                    let db = db_name.clone();
                    let tbl = table_name.clone();
                    async move { IcebergTable::load_iceberg_table(ctl, &db, &tbl).await }
                },
                |latest_table| {
                    let added_data = added_data_files.clone();
                    let replaced = &replaced_data_files;
                    let retired = &retired_delete_files;
                    let committer = &committer;
                    async move {
                        let current_snap_id = latest_table
                            .metadata()
                            .current_snapshot_id()
                            .unwrap_or(base_snapshot_id);
                        commit_compaction_replace(
                            latest_table,
                            committer,
                            current_snap_id,
                            replaced,
                            retired,
                            added_data,
                        )
                        .await
                    }
                },
            )
            .await?;
            evict_table_cache_cluster(&catalog_info, &db_name, &table_name).await;
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use databend_common_storages_parquet::DeleteType;
    use iceberg::spec::Literal;

    use super::*;

    fn entry(
        path: &str,
        size: u64,
        spec_id: i32,
        part: Option<&str>,
        sort_order_id: Option<i32>,
        with_delete: bool,
    ) -> LiveDataEntry {
        LiveDataEntry {
            path: path.to_string(),
            file_size_in_bytes: size,
            record_count: 100,
            spec_id,
            partition: match part {
                Some(p) => Struct::from_iter([Some(Literal::string(p))]),
                None => Struct::empty(),
            },
            sort_order_id,
            first_row_id: Some(0),
            data_sequence_number: 1,
            deletes: if with_delete {
                vec![DeleteTask {
                    path: "s3://b/dv.puffin".to_string(),
                    ty: DeleteType::DeletionVector {
                        content_offset: 4,
                        content_size_in_bytes: 32,
                    },
                    equality_ids: vec![],
                }]
            } else {
                vec![]
            },
        }
    }

    #[test]
    fn test_select_compaction_candidates_idempotency_deletes_sort_order_and_limits() {
        let cutoff = 384 << 20;

        // 1. Already sort-compacted delete-free multi-file partition is skipped idempotently.
        let sorted_clean = vec![
            entry("f1.pq", 64 << 20, 1, Some("US"), Some(2), false),
            entry("f2.pq", 64 << 20, 1, Some("US"), Some(2), false),
        ];
        assert_eq!(
            select_compaction_candidates(&sorted_clean, cutoff, 1, Some(2), None),
            (vec![], false)
        );

        // 2. Unsorted table: single undersized clean file is skipped; delete-bearing large file is
        //    selected while clean large sibling in same partition stays untouched!
        let mixed = vec![
            entry("p1_single_small.pq", 10 << 20, 1, Some("EU"), None, false),
            entry("p2_large_clean.pq", 512 << 20, 1, Some("US"), None, false),
            entry("p2_large_with_dv.pq", 512 << 20, 1, Some("US"), None, true),
            entry("p3_migrated_spec.pq", 512 << 20, 0, None, None, false),
        ];
        assert_eq!(
            select_compaction_candidates(&mixed, cutoff, 1, None, None),
            (vec![2, 3], false)
        );
        // `max_input_files = 1` stops cleanly at partition boundary (`stopped_at_limit = true`).
        assert_eq!(
            select_compaction_candidates(&mixed, cutoff, 1, None, Some(1)),
            (vec![2], true)
        );
    }

    #[test]
    fn test_select_retired_deletes_preserves_evolved_void_spec_equality_delete_on_partial_compact()
    {
        use iceberg::spec::NestedField;
        use iceberg::spec::PartitionSpec;
        use iceberg::spec::PrimitiveType;
        use iceberg::spec::Schema;
        use iceberg::spec::SortOrder;
        use iceberg::spec::TableMetadataBuilder;
        use iceberg::spec::Transform;
        use iceberg::spec::Type;

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "region", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let spec_v1 = PartitionSpec::builder(schema.clone())
            .with_spec_id(1)
            .add_partition_field("region", "region", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let spec_v2_void = PartitionSpec::builder(schema.clone())
            .with_spec_id(2)
            .add_partition_field("region", "region_void", Transform::Void)
            .unwrap()
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema,
            spec_v1,
            SortOrder::unsorted_order(),
            "s3://b/wh/t".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .add_partition_spec(spec_v2_void.into())
        .unwrap()
        .set_default_partition_spec(-1)
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let void_spec_id = metadata.default_partition_spec_id();
        let void_part = Struct::from_iter([None]);
        assert!(is_unpartitioned_delete_spec(
            &metadata,
            void_spec_id,
            &void_part
        ));

        let mut d_us = entry("s3://b/f_us.pq", 64 << 20, 1, Some("US"), None, false);
        d_us.data_sequence_number = 1;
        let mut d_eu = entry("s3://b/f_eu.pq", 64 << 20, 1, Some("EU"), None, false);
        d_eu.data_sequence_number = 2;
        let mut d_same_seq = entry("s3://b/f_new.pq", 64 << 20, void_spec_id, None, None, false);
        d_same_seq.partition = void_part.clone();
        d_same_seq.data_sequence_number = 5;

        let live_data = vec![d_us, d_eu, d_same_seq];
        let live_deletes = vec![
            LiveDeleteEntry {
                content: DataContentType::EqualityDeletes,
                path: "s3://b/eq_void.pq".to_string(),
                content_offset: None,
                referenced_data_file: None,
                spec_id: void_spec_id,
                partition: void_part,
                is_unpartitioned_spec: true,
                sequence_number: 5,
            },
            LiveDeleteEntry {
                content: DataContentType::PositionDeletes,
                path: "s3://b/dv_us.puffin".to_string(),
                content_offset: Some(4),
                referenced_data_file: Some("s3://b/f_us.pq".to_string()),
                spec_id: 1,
                partition: Struct::from_iter([Some(Literal::string("US"))]),
                is_unpartitioned_spec: false,
                sequence_number: 3,
            },
        ];

        // Partial compaction replacing only `f_us.pq` retires its file-scoped Puffin DV in O(1),
        // while keeping `eq_void.pq` active because `f_eu.pq` (seq 2 < 5) remains uncompacted.
        let partial_replaced = HashSet::from(["s3://b/f_us.pq".to_string()]);
        assert_eq!(
            select_retired_deletes(&live_data, &live_deletes, &partial_replaced),
            vec![("s3://b/dv_us.puffin".to_string(), Some(4))],
            "global all-Void equality delete must stay active while f_eu.pq remains uncompacted"
        );

        // Once both older files (`f_us.pq` and `f_eu.pq`) are replaced, `eq_void.pq` IS retired
        // even though `f_new.pq` (seq 5 == delete_seq 5, where equality delete does not apply)
        // remains untouched.
        let full_replaced =
            HashSet::from(["s3://b/f_us.pq".to_string(), "s3://b/f_eu.pq".to_string()]);
        assert_eq!(
            select_retired_deletes(&live_data, &live_deletes, &full_replaced),
            vec![
                ("s3://b/dv_us.puffin".to_string(), Some(4)),
                ("s3://b/eq_void.pq".to_string(), None),
            ]
        );
    }

    #[test]
    fn test_to_compaction_base_schema_maps_only_nanosecond_timestamps_to_int64() {
        use iceberg::spec::MapType;
        use iceberg::spec::NestedField;
        use iceberg::spec::PrimitiveType;
        use iceberg::spec::Schema;
        use iceberg::spec::Type;

        use crate::meta::schema::iceberg_schema_to_databend_fields;

        let ice_schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "ts_us", Type::Primitive(PrimitiveType::Timestamp)).into(),
                NestedField::optional(2, "ts_ns", Type::Primitive(PrimitiveType::TimestampNs))
                    .into(),
                NestedField::optional(
                    3,
                    "m_ns",
                    Type::Map(MapType::new(
                        NestedField::required(4, "key", Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::optional(
                            5,
                            "value",
                            Type::Primitive(PrimitiveType::TimestamptzNs),
                        )
                        .into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let sql_schema = TableSchema::new_from_column_ids(
            iceberg_schema_to_databend_fields(&ice_schema).unwrap(),
            BTreeMap::new(),
            6,
        );
        let compact_schema = to_compaction_base_schema(&sql_schema, &ice_schema);

        // Microsecond `timestamp` stays `TableDataType::Timestamp`, while top-level and nested
        // v3 nanosecond timestamps become lossless `Int64`.
        assert_eq!(
            compact_schema.fields()[0].data_type,
            TableDataType::Timestamp
        );
        assert_eq!(
            compact_schema.fields()[1].data_type,
            TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64)))
        );
        assert_eq!(
            compact_schema.fields()[2].data_type,
            TableDataType::Nullable(Box::new(TableDataType::Map(Box::new(
                TableDataType::Tuple {
                    fields_name: vec!["key".to_string(), "value".to_string()],
                    fields_type: vec![
                        TableDataType::String,
                        TableDataType::Nullable(Box::new(TableDataType::Number(
                            NumberDataType::Int64
                        ))),
                    ],
                }
            ))))
        );
    }
}
