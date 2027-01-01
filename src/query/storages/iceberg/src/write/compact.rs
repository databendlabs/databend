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
use databend_common_expression::TableSchema;
use databend_common_expression::types::Int64Type;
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
use super::commit::verify_compatible_write_metadata;
use super::deletion_vector_writer::SupersededDvKey;
use super::rolling_writer::IcebergDataFileMeta;
use super::rolling_writer::IcebergDataFileWriter;
use super::rolling_writer::parse_target_file_size_bytes;
use super::route::IcebergPartitionExchange;
use super::snapshot_commit::commit_compaction_replace;
use crate::IcebergTable;
use crate::catalog::commit_client::CatalogInfoCommitBackend;
use crate::io::IcebergFileIO;
use crate::meta::cache::evict_table_cache;
use crate::meta::manifest_io::load_manifest_cached;
use crate::meta::manifest_io::load_manifest_list_with_io;
use crate::meta::v3::IcebergLineageWriteMode;
use crate::meta::v3::append_iceberg_full_lineage_write_fields;
use crate::meta::v3::resolve_manifest_entries_lineage;
use crate::read::delete_index::SnapshotDeleteIndex;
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
    path: String,
    content_offset: Option<i64>,
    referenced_data_file: Option<String>,
    spec_id: i32,
    partition: Struct,
    is_unpartitioned_spec: bool,
    sequence_number: i64,
}

fn undersized_threshold_bytes(target_file_size_bytes: usize) -> u64 {
    ((target_file_size_bytes as u64).saturating_mul(3) / 4).max(1)
}

impl IcebergTable {
    /// Returns the write `TableSchema` emitted by compaction scans (appending trailing
    /// `_iceberg_row_id` and `_last_updated_sequence_number` `Int64` columns on Format Version 3).
    pub fn compaction_write_schema(&self) -> TableSchema {
        if self.table.metadata().format_version() >= FormatVersion::V3 {
            append_iceberg_full_lineage_write_fields(self.schema().as_ref())
        } else {
            self.schema().as_ref().clone()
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
                let is_unpartitioned_spec = metadata
                    .partition_spec_by_id(spec_id)
                    .is_some_and(|s| s.fields().is_empty());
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
                        live_deletes.push(LiveDeleteEntry {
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
                if default_sort_order_id.is_some()
                    && !migrated_spec
                    && !has_deletes
                    && !has_unsorted
                {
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

            if selected_indices.is_empty() {
                return Ok(None);
            }
            selected_indices.sort_unstable();

            let replaced_set: HashSet<String> = selected_indices
                .iter()
                .map(|&i| live_data[i].path.clone())
                .collect();

            // Retire any delete entry whose entire scope of applicable live data files is replaced.
            let mut retired_delete_set: HashSet<SupersededDvKey> = HashSet::new();
            for del in &live_deletes {
                let all_covered = match del.referenced_data_file.as_deref() {
                    Some(ref_path) => {
                        replaced_set.contains(ref_path)
                            || !live_data.iter().any(|d| d.path == ref_path)
                    }
                    None => live_data
                        .iter()
                        .filter(|d| {
                            d.data_sequence_number <= del.sequence_number
                                && (del.is_unpartitioned_spec
                                    || (d.spec_id == del.spec_id && d.partition == del.partition))
                        })
                        .all(|d| replaced_set.contains(&d.path)),
                };
                if all_covered {
                    retired_delete_set.insert((del.path.clone(), del.content_offset));
                }
            }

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
            let mut retired_delete_files: Vec<SupersededDvKey> =
                retired_delete_set.into_iter().collect();
            retired_delete_files.sort_unstable();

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
        let source_plan = DataSourcePlan {
            source_info: DataSourceInfo::TableSource(self.get_table_info().clone()),
            output_schema: self.schema(),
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
            self.get_table_info().schema(),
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
            let latest_table =
                IcebergTable::load_iceberg_table(catalog, &db_name, &table_name).await?;
            verify_compatible_write_metadata(&bound_table, &latest_table)?;
            let committer = CatalogInfoCommitBackend(catalog_info.clone());
            commit_compaction_replace(
                latest_table,
                &committer,
                base_snapshot_id,
                &replaced_data_files,
                &retired_delete_files,
                added_data_files,
            )
            .await?;
            evict_table_cache(&catalog_info, &db_name, &table_name);
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use iceberg::TableIdent;
    use iceberg::TableRequirement;
    use iceberg::TableUpdate;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::DataFileBuilder;
    use iceberg::spec::NestedField;
    use iceberg::spec::Operation;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::SortOrder;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type;

    use super::*;
    use crate::catalog::commit_client::IcebergCommitBackend;
    use crate::catalog::commit_client::apply_table_updates;
    use crate::write::commit::commit_fast_append;
    use crate::write::snapshot_commit::commit_row_delta;

    struct InMemoryCommitBackend;

    #[async_trait]
    impl IcebergCommitBackend for InMemoryCommitBackend {
        async fn commit_updates(
            &self,
            table: &iceberg::table::Table,
            requirements: Vec<TableRequirement>,
            updates: Vec<TableUpdate>,
        ) -> Result<iceberg::table::Table> {
            apply_table_updates(table, &requirements, updates)
        }
    }

    fn dummy_data_file(path: &str, rows: u64, size: u64) -> iceberg::spec::DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(size)
            .record_count(rows)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap()
    }

    fn dummy_puffin_dv(
        puffin_path: &str,
        ref_data: &str,
        offset: i64,
        deleted_rows: u64,
    ) -> iceberg::spec::DataFile {
        DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path(puffin_path.to_string())
            .file_format(DataFileFormat::Puffin)
            .file_size_in_bytes(128)
            .record_count(deleted_rows)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .referenced_data_file(Some(ref_data.to_string()))
            .content_offset(Some(offset))
            .content_size_in_bytes(Some(32))
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_v3_compaction_replace_retires_puffin_dvs_and_preserves_next_row_id_and_sibling_lineage()
     {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///wh/db/t".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .metadata(Arc::new(metadata))
            .file_io(FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap();
        let backend = InMemoryCommitBackend;

        // Append 2 files in one v3 manifest: f1 (100 rows -> first_row_id=0) and f2 (50 rows -> first_row_id=100).
        // next_row_id becomes 150.
        let (_, table) = commit_fast_append(table, &backend, vec![
            dummy_data_file("memory:///wh/db/t/data/f1.parquet", 100, 1024),
            dummy_data_file("memory:///wh/db/t/data/f2_large.parquet", 50, 512 << 20),
        ])
        .await
        .unwrap();
        assert_eq!(table.metadata().next_row_id(), 150);

        // Attach a v3 Puffin DV deleting 10 rows from f1.
        let snap1 = table.metadata().current_snapshot_id();
        let table = commit_row_delta(
            table,
            &backend,
            snap1,
            None,
            Vec::new(),
            vec![(
                0,
                dummy_puffin_dv(
                    "memory:///wh/db/t/data/dv1.puffin",
                    "memory:///wh/db/t/data/f1.parquet",
                    4,
                    10,
                ),
            )],
            HashSet::new(),
        )
        .await
        .unwrap();
        assert_eq!(table.metadata().next_row_id(), 150);

        // Compact ONLY f1 (90 surviving rows) while leaving sibling f2_large untouched in the same manifest!
        let base_snap = table.metadata().current_snapshot_id().unwrap();
        let compacted_table = commit_compaction_replace(
            table,
            &backend,
            base_snap,
            &HashSet::from(["memory:///wh/db/t/data/f1.parquet".to_string()]),
            &HashSet::from([("memory:///wh/db/t/data/dv1.puffin".to_string(), Some(4))]),
            vec![dummy_data_file(
                "memory:///wh/db/t/data/f1_compacted.parquet",
                90,
                900,
            )],
        )
        .await
        .unwrap();

        // 1. `Operation::Replace` MUST NOT advance `next_row_id` (stays 150, added_rows == 0)!
        assert_eq!(compacted_table.metadata().next_row_id(), 150);
        let snap = compacted_table.metadata().current_snapshot().unwrap();
        assert_eq!(snap.summary().operation, Operation::Replace);
        assert_eq!(
            snap.summary()
                .additional_properties
                .get("total-delete-files")
                .map(String::as_str),
            Some("0")
        );
        assert_eq!(
            snap.summary()
                .additional_properties
                .get("total-data-files")
                .map(String::as_str),
            Some("2")
        );

        // 2. Untouched sibling `f2_large.parquet` MUST retain its exact original `first_row_id == Some(100)`!
        let ml = snap
            .load_manifest_list(compacted_table.file_io(), compacted_table.metadata())
            .await
            .unwrap();
        let mut live_files: HashMap<String, Option<i64>> = HashMap::new();
        for mf in ml.entries() {
            let m = mf.load_manifest(compacted_table.file_io()).await.unwrap();
            let lineage = resolve_manifest_entries_lineage(mf, m.entries());
            for (e, resolved) in m.entries().iter().zip(lineage) {
                if let Some((first_rid, _)) = resolved {
                    assert_eq!(mf.content, ManifestContentType::Data);
                    live_files.insert(e.file_path().to_string(), first_rid);
                }
            }
        }
        assert_eq!(live_files.len(), 2);
        assert_eq!(
            live_files.get("memory:///wh/db/t/data/f2_large.parquet"),
            Some(&Some(100))
        );
        assert!(live_files.contains_key("memory:///wh/db/t/data/f1_compacted.parquet"));
    }
}
