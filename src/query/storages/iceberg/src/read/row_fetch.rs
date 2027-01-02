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

//! Native Iceberg Parquet `RowFetch` late-materialization execution (`IcebergRowsFetcher`).
//!
//! Used by both `SELECT ... ORDER BY ... LIMIT` (`TopN` lazy materialization) and distributed
//! `MERGE INTO` / `UPDATE` target & source `RowFetch`:
//! - Resolves canonical snapshot-wide `file_id`s from scan `Partitions` or [`SnapshotManifestIndex`];
//! - Fetches Parquet footers (`read_metadata_and_inline_bytes_cached`) and row-selected projected
//!   column chunks/pages (`InMemoryRowGroup::fetch` via `DiskCachedStorage` / `ParquetChunkCache`)
//!   exclusively on `Event::Async` (`GlobalIORuntime`) bounded by [`RowFetchSemaphores`];
//! - Decodes ONLY the exact `RowSelection` rows per touched row group via
//!   `IcebergParquetSchemaResolver` + `BatchReadPlan` across [`RowFetchSemaphores::decode_parallel`]
//!   on `Event::Sync` (`QueryWorkerPool`).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;

use bytes::Bytes;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_base::runtime::spawn;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::split_prefix;
use databend_common_catalog::plan::split_row_id;
use databend_common_catalog::row_fetch::BlockThreshold;
use databend_common_catalog::row_fetch::RowFetchSemaphores;
use databend_common_catalog::row_fetch::RowFetcher;
use databend_common_catalog::row_fetch::RowsFetchMetadata;
use databend_common_catalog::row_fetch::RowsFetcher;
use databend_common_catalog::row_fetch::TransformRowsFetcher;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_storage::OperatorRegistry;
use databend_common_storages_parquet::BatchReadPlan;
use databend_common_storages_parquet::InMemoryRowGroup;
use databend_common_storages_parquet::ParquetFilePart;
use databend_common_storages_parquet::ParquetPart;
use databend_common_storages_parquet::ParquetSchemaResolver;
use databend_common_storages_parquet::ReadSettings;
use databend_common_storages_parquet::compute_output_read_plan;
use databend_common_storages_parquet::read_metadata_and_inline_bytes_cached;
use databend_common_storages_parquet::transform_record_batch;
use databend_storages_common_table_meta::meta::NUM_BLOCK_ID_BITS;
use futures::FutureExt;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream::FuturesUnordered;
use parking_lot::RwLock;
use parquet::arrow::FieldLevels;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::arrow::arrow_reader::RowSelector;
use parquet::arrow::parquet_to_arrow_field_levels;
use parquet::arrow::parquet_to_arrow_schema;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use tokio::sync::OwnedSemaphorePermit;
use tokio::task::JoinHandle;

use super::pipeline::is_orc_table;
use super::plan::load_snapshot_sorted_parquet_files;
use super::plan::spec_identity_source_ids;
use super::schema_resolver::IcebergParquetSchemaResolver;
use super::schema_resolver::NAME_MAPPING_PROPERTY;
use crate::IcebergTable;
use crate::catalog::credential::build_iceberg_file_io;
use crate::io::IcebergFileIO;
use crate::meta::cache::load_snapshot_statistics;
use crate::meta::cache::peek_snapshot_manifest_index;
use crate::meta::defaults::collect_initial_default_arrays;
use crate::meta::manifest_index::SnapshotManifestIndex;
use crate::meta::schema::iceberg_schema_to_parquet_arrow_schema;

#[derive(Clone, Debug)]
struct IcebergRowFetchFileEntry {
    path: String,
    compressed_size: u64,
    non_null_fill_ids: Vec<i32>,
}

enum SnapshotFileLookup {
    Parts(Arc<HashMap<u32, IcebergRowFetchFileEntry>>),
    ManifestIndex {
        index: Arc<SnapshotManifestIndex>,
        spec_ids_map: HashMap<i32, Vec<i32>>,
        default_identity_ids: Vec<i32>,
    },
    SortedFiles(Vec<(String, u64, Vec<i32>)>),
}

impl SnapshotFileLookup {
    fn resolve(&self, file_id: u32) -> Result<IcebergRowFetchFileEntry> {
        match self {
            Self::Parts(map) => map.get(&file_id).cloned().ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "Iceberg RowFetch file_id {file_id} not found in scan partitions (len={})",
                    map.len()
                ))
            }),
            Self::ManifestIndex {
                index,
                spec_ids_map,
                default_identity_ids,
            } => {
                let entry = index.entries().get(file_id as usize).ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "Iceberg RowFetch file_id {file_id} out of range for snapshot manifest index (len={})",
                        index.entries().len()
                    ))
                })?;
                let non_null_fill_ids = spec_ids_map
                    .get(&entry.meta.partition_spec_id)
                    .cloned()
                    .unwrap_or_else(|| default_identity_ids.clone());
                Ok(IcebergRowFetchFileEntry {
                    path: index.full_path(entry).into_owned(),
                    compressed_size: entry.file_size_in_bytes,
                    non_null_fill_ids,
                })
            }
            Self::SortedFiles(files) => {
                let (path, size, ids) = files.get(file_id as usize).ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "Iceberg RowFetch file_id {file_id} out of range for snapshot files (len={})",
                        files.len()
                    ))
                })?;
                Ok(IcebergRowFetchFileEntry {
                    path: path.clone(),
                    compressed_size: *size,
                    non_null_fill_ids: ids.clone(),
                })
            }
        }
    }
}

pub struct IcebergFileFetchMeta {
    path: String,
    parquet_meta: Arc<ParquetMetaData>,
    inline_bytes: Option<Bytes>,
    projection_mask: ProjectionMask,
    field_levels: Arc<FieldLevels>,
    read_plan: Arc<Option<BatchReadPlan>>,
    rg_row_starts: Vec<u64>,
    total_rows: u64,
    row_bytes: usize,
}

impl RowsFetchMetadata for IcebergFileFetchMeta {
    fn row_bytes(&self) -> usize {
        self.row_bytes
    }
}

pub struct RawIcebergMetaItem {
    prefix: u64,
    cached: Option<Arc<IcebergFileFetchMeta>>,
    loaded: Option<(
        IcebergRowFetchFileEntry,
        Arc<ParquetMetaData>,
        Option<Bytes>,
    )>,
}

struct AbortOnDropTasks<T>(FuturesUnordered<JoinHandle<T>>);

impl<T> AbortOnDropTasks<T> {
    fn new() -> Self {
        Self(FuturesUnordered::new())
    }
}

impl<T> Drop for AbortOnDropTasks<T> {
    fn drop(&mut self) {
        for task in self.0.iter() {
            task.abort();
        }
    }
}

struct PendingRgFetchTask {
    task_index: u32,
    meta: Arc<IcebergFileFetchMeta>,
    rg_idx: usize,
    selection: RowSelection,
    unique_row_count: usize,
}

struct FetchedRgTask {
    task_index: u32,
    meta: Arc<IcebergFileFetchMeta>,
    row_group: InMemoryRowGroup,
    selection: RowSelection,
    unique_row_count: usize,
    _in_flight_permit: OwnedSemaphorePermit,
}

pub struct IcebergFetchState {
    pending: VecDeque<PendingRgFetchTask>,
    in_flight: AbortOnDropTasks<Result<FetchedRgTask>>,
    ready: Vec<FetchedRgTask>,
    final_blocks: Vec<Option<DataBlock>>,
    final_indices: Vec<(u32, u32)>,
    identity_single_task: bool,
    prepare_err: Option<ErrorCode>,
}

pub struct IcebergRowsFetcher {
    table: iceberg::table::Table,
    snapshot_id: Option<i64>,
    op: Arc<IcebergFileIO>,
    table_schema: TableSchemaRef,
    projected_table_schema: TableSchemaRef,
    projected_data_schema: DataSchemaRef,
    projection: Projection,
    inner_projection: bool,
    schema_resolver: Arc<IcebergParquetSchemaResolver>,
    read_settings: ReadSettings,
    max_io_requests: usize,
    semaphores: RowFetchSemaphores,
    initial_parts: Arc<HashMap<u32, IcebergRowFetchFileEntry>>,
    shared_meta_cache: Arc<RwLock<HashMap<u64, Arc<IcebergFileFetchMeta>>>>,
    file_lookup: Option<SnapshotFileLookup>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn create_iceberg_row_fetcher(
    iceberg_table: &IcebergTable,
    ctx: Arc<dyn TableContext>,
    row_id_col_offset: usize,
    source: &DataSourcePlan,
    projection: Projection,
    need_wrap_nullable: bool,
    semaphores: RowFetchSemaphores,
) -> Result<RowFetcher> {
    if is_orc_table(&iceberg_table.table) {
        return Err(ErrorCode::Unimplemented(
            "RowFetch is not supported on ORC Iceberg tables",
        ));
    }

    let op = Arc::new(build_iceberg_file_io(
        iceberg_table.catalog().clone(),
        &iceberg_table.table,
    ));
    let arrow_schema = iceberg_schema_to_parquet_arrow_schema(
        iceberg_table.table.metadata().current_schema().as_ref(),
    )?;
    let (default_values, unmaterializable_default_ids) =
        collect_initial_default_arrays(iceberg_table.table.metadata());
    let schema_resolver = Arc::new(
        IcebergParquetSchemaResolver::with_defaults_and_non_null_fill_ids(
            arrow_schema,
            iceberg_table
                .table
                .metadata()
                .properties()
                .get(NAME_MAPPING_PROPERTY)
                .map(String::as_str),
            default_values,
            unmaterializable_default_ids,
        )?,
    );

    let table_schema = source.source_info.schema();
    let projected_table_schema = Arc::new(projection.project_schema(table_schema.as_ref()));
    let projected_data_schema = Arc::new(DataSchema::from(projected_table_schema.as_ref()));
    let fetched_data_types: Vec<DataType> = projected_table_schema
        .fields()
        .iter()
        .map(|f| DataType::from(f.data_type()))
        .collect();
    let inner_projection = matches!(projection, Projection::InnerColumns(_));

    let settings = ctx.get_settings();
    let read_settings = ReadSettings::from_settings(&settings)?.with_enable_cache(true);
    let max_io_requests = (settings.get_max_storage_io_requests()? as usize).max(1);
    let block_threshold = BlockThreshold::new(
        settings.get_max_block_size()? as usize,
        settings.get_max_block_bytes()? as usize,
    );

    let initial_parts = Arc::new(extract_parts_file_entries(&source.parts.partitions));
    let shared_meta_cache = Arc::new(RwLock::new(HashMap::new()));
    let table = iceberg_table.table.clone();
    let snapshot_id = iceberg_table.snapshot_id;

    Ok(Box::new(move |input, output| {
        let fetcher = IcebergRowsFetcher {
            table: table.clone(),
            snapshot_id,
            op: op.clone(),
            table_schema: table_schema.clone(),
            projected_table_schema: projected_table_schema.clone(),
            projected_data_schema: projected_data_schema.clone(),
            projection: projection.clone(),
            inner_projection,
            schema_resolver: schema_resolver.clone(),
            read_settings,
            max_io_requests,
            semaphores: semaphores.clone(),
            initial_parts: initial_parts.clone(),
            shared_meta_cache: shared_meta_cache.clone(),
            file_lookup: None,
        };
        Ok(TransformRowsFetcher::create(
            input,
            output,
            row_id_col_offset,
            fetcher,
            need_wrap_nullable,
            fetched_data_types.clone(),
            block_threshold,
        ))
    }))
}

fn extract_parts_file_entries(parts: &[PartInfoPtr]) -> HashMap<u32, IcebergRowFetchFileEntry> {
    let mut map = HashMap::new();
    let mut record = |fp: &ParquetFilePart| {
        if let Some(id) = fp.row_id_file_index {
            map.entry(id).or_insert_with(|| IcebergRowFetchFileEntry {
                path: fp.file.clone(),
                compressed_size: fp.compressed_size,
                non_null_fill_ids: fp.non_null_fill_ids.clone(),
            });
        }
    };
    for part_ptr in parts {
        let Some(pq_part) = part_ptr.as_any().downcast_ref::<ParquetPart>() else {
            continue;
        };
        match pq_part {
            ParquetPart::File(fp) | ParquetPart::FileWithDeletes { inner: fp, .. } => record(fp),
            ParquetPart::SmallFiles(files) => {
                for fp in files {
                    record(fp);
                }
            }
            ParquetPart::RowGroup(_) => {}
        }
    }
    map
}

#[inline]
fn prefix_to_file_id(prefix: u64) -> u32 {
    let (seg_id, blk_id) = split_prefix(prefix);
    ((seg_id << NUM_BLOCK_ID_BITS) | blk_id) as u32
}

pub(crate) fn build_row_selection(
    rg_num_rows: usize,
    sorted_unique_rows: &[usize],
) -> RowSelection {
    let mut selectors = Vec::with_capacity(sorted_unique_rows.len() * 2 + 1);
    let mut cursor = 0usize;
    let mut i = 0usize;
    while i < sorted_unique_rows.len() {
        let start = sorted_unique_rows[i];
        if start > cursor {
            selectors.push(RowSelector::skip(start - cursor));
        }
        let mut end = start + 1;
        while i + 1 < sorted_unique_rows.len() && sorted_unique_rows[i + 1] == end {
            i += 1;
            end += 1;
        }
        selectors.push(RowSelector::select(end - start));
        cursor = end;
        i += 1;
    }
    if cursor < rg_num_rows {
        selectors.push(RowSelector::skip(rg_num_rows - cursor));
    }
    RowSelection::from(selectors)
}

impl IcebergRowsFetcher {
    fn compile_file_fetch_meta(
        &self,
        entry: IcebergRowFetchFileEntry,
        parquet_meta: Arc<ParquetMetaData>,
        inline_bytes: Option<Bytes>,
    ) -> Result<Arc<IcebergFileFetchMeta>> {
        let resolved_schema = Arc::new(
            self.schema_resolver
                .resolve(parquet_meta.file_metadata().schema_descr())?,
        );
        let base_read_schema = self.schema_resolver.read_schema();
        let file_read_schema = if entry.non_null_fill_ids.is_empty() {
            base_read_schema
        } else {
            base_read_schema.with_extra_non_null_fill_ids(&entry.non_null_fill_ids)
        };
        let (projection_mask, leaves) = file_read_schema.project(
            &self.projection,
            self.table_schema.as_ref(),
            &resolved_schema,
        )?;
        let file_arrow_schema = parquet_to_arrow_schema(&resolved_schema, None)?;
        let field_levels = Arc::new(parquet_to_arrow_field_levels(
            &resolved_schema,
            projection_mask.clone(),
            Some(&file_arrow_schema.fields),
        )?);
        let read_plan = Arc::new(compute_output_read_plan(
            &resolved_schema,
            &projection_mask,
            self.projected_table_schema.as_ref(),
            self.inner_projection,
            Some(file_read_schema.as_ref()),
            Some(&file_arrow_schema),
        )?);

        let rgs = parquet_meta.row_groups();
        let mut rg_row_starts = Vec::with_capacity(rgs.len());
        let mut cum_rows = 0u64;
        let mut total_uncompressed_bytes = 0u64;
        for rg in rgs {
            rg_row_starts.push(cum_rows);
            let rg_rows = rg.num_rows().max(0) as u64;
            cum_rows += rg_rows;
            for &leaf in &leaves {
                total_uncompressed_bytes = total_uncompressed_bytes
                    .saturating_add(rg.column(leaf).uncompressed_size().max(0) as u64);
            }
        }
        let row_bytes = total_uncompressed_bytes
            .checked_div(cum_rows)
            .map_or(8, |b| (b as usize).max(8));

        Ok(Arc::new(IcebergFileFetchMeta {
            path: entry.path,
            parquet_meta,
            inline_bytes,
            projection_mask,
            field_levels,
            read_plan,
            rg_row_starts,
            total_rows: cum_rows,
            row_bytes,
        }))
    }
}

#[async_trait::async_trait]
impl RowsFetcher for IcebergRowsFetcher {
    type Metadata = Arc<IcebergFileFetchMeta>;
    type RawMetaBatch = Vec<RawIcebergMetaItem>;
    type FetchState = IcebergFetchState;

    fn max_meta_segments(&self) -> usize {
        self.max_io_requests
    }

    async fn initialize(&mut self) -> Result<()> {
        if self.file_lookup.is_some() {
            return Ok(());
        }
        if !self.initial_parts.is_empty() {
            self.file_lookup = Some(SnapshotFileLookup::Parts(self.initial_parts.clone()));
            return Ok(());
        }

        let cached_idx = match peek_snapshot_manifest_index(&self.table, self.snapshot_id) {
            Some(idx) => Some(idx),
            None => {
                let table = self.table.clone();
                let snapshot_id = self.snapshot_id;
                let _ = GlobalQueryRuntime::run("IcebergRowsFetcher::load_stats", async move {
                    load_snapshot_statistics(&table, snapshot_id).await
                })
                .await?;
                peek_snapshot_manifest_index(&self.table, self.snapshot_id)
            }
        };

        if let Some(index) = cached_idx {
            let metadata = self.table.metadata();
            let spec_ids_map: HashMap<i32, Vec<i32>> = metadata
                .partition_specs_iter()
                .map(|spec| (spec.spec_id(), spec_identity_source_ids(spec)))
                .collect();
            let default_identity_ids = spec_identity_source_ids(metadata.default_partition_spec());
            self.file_lookup = Some(SnapshotFileLookup::ManifestIndex {
                index,
                spec_ids_map,
                default_identity_ids,
            });
        } else {
            let table = self.table.clone();
            let snapshot_id = self.snapshot_id;
            let sorted_files =
                GlobalQueryRuntime::run("IcebergRowsFetcher::load_files", async move {
                    load_snapshot_sorted_parquet_files(&table, snapshot_id).await
                })
                .await?;
            self.file_lookup = Some(SnapshotFileLookup::SortedFiles(sorted_files));
        }
        Ok(())
    }

    async fn fetch_raw_metadata_batch(&self, block_ids: &[u64]) -> Result<Self::RawMetaBatch> {
        let lookup = self
            .file_lookup
            .as_ref()
            .ok_or_else(|| ErrorCode::Internal("IcebergRowsFetcher was not initialized"))?;

        let mut to_fetch = Vec::with_capacity(block_ids.len());
        for &prefix in block_ids {
            if let Some(hit) = self.shared_meta_cache.read().get(&prefix).cloned() {
                to_fetch.push((prefix, Some(hit), None));
            } else {
                let entry = lookup.resolve(prefix_to_file_id(prefix))?;
                to_fetch.push((prefix, None, Some(entry)));
            }
        }

        futures::stream::iter(to_fetch)
            .map(|(prefix, cached, entry_opt)| {
                let op_registry = self.op.clone();
                let io_sem = self.semaphores.io.clone();
                async move {
                    if let Some(hit) = cached {
                        return Ok::<_, ErrorCode>(RawIcebergMetaItem {
                            prefix,
                            cached: Some(hit),
                            loaded: None,
                        });
                    }
                    let entry = entry_opt.expect("entry present when uncached");
                    let (op, rel_path) = op_registry.get_operator_path(&entry.path)?;
                    let dedup_key = format!("{}_{}", entry.path, entry.compressed_size);
                    let _permit = io_sem
                        .acquire()
                        .await
                        .expect("row-fetch io semaphore never closed");
                    let (parquet_meta, inline_bytes) = read_metadata_and_inline_bytes_cached(
                        rel_path,
                        &op,
                        (entry.compressed_size > 0).then_some(entry.compressed_size),
                        &dedup_key,
                        true,
                    )
                    .await?;
                    Ok(RawIcebergMetaItem {
                        prefix,
                        cached: None,
                        loaded: Some((entry, parquet_meta, inline_bytes)),
                    })
                }
            })
            .buffer_unordered(self.max_io_requests)
            .try_collect()
            .await
    }

    fn decode_metadata_batch(&self, raw: Self::RawMetaBatch) -> Result<Vec<(u64, Self::Metadata)>> {
        let mut out = Vec::with_capacity(raw.len());
        for item in raw {
            if let Some(hit) = item.cached {
                out.push((item.prefix, hit));
                continue;
            }
            if let Some(hit) = self.shared_meta_cache.read().get(&item.prefix).cloned() {
                out.push((item.prefix, hit));
                continue;
            }
            let (entry, parquet_meta, inline_bytes) = item.loaded.expect("loaded meta item");
            let compiled = self.compile_file_fetch_meta(entry, parquet_meta, inline_bytes)?;
            self.shared_meta_cache
                .write()
                .insert(item.prefix, compiled.clone());
            out.push((item.prefix, compiled));
        }
        Ok(out)
    }

    fn prepare_fetch(
        &self,
        row_ids: &[u64],
        metadata: &HashMap<u64, Self::Metadata>,
    ) -> Self::FetchState {
        let mut grouped: BTreeMap<(u64, usize), Vec<(usize, u32)>> = BTreeMap::new();
        for (out_idx, &row_id) in row_ids.iter().enumerate() {
            let (prefix, row_pos_in_file) = split_row_id(row_id);
            let meta = &metadata[&prefix];
            if row_pos_in_file >= meta.total_rows || meta.rg_row_starts.is_empty() {
                return IcebergFetchState {
                    pending: VecDeque::new(),
                    in_flight: AbortOnDropTasks::new(),
                    ready: Vec::new(),
                    final_blocks: Vec::new(),
                    final_indices: Vec::new(),
                    identity_single_task: false,
                    prepare_err: Some(ErrorCode::Internal(format!(
                        "Iceberg RowFetch row position {row_pos_in_file} exceeds file '{}' row count {}",
                        meta.path, meta.total_rows
                    ))),
                };
            }
            let rg_idx = meta
                .rg_row_starts
                .partition_point(|&start| start <= row_pos_in_file)
                .saturating_sub(1);
            let row_in_rg = (row_pos_in_file - meta.rg_row_starts[rg_idx]) as usize;
            grouped
                .entry((prefix, rg_idx))
                .or_default()
                .push((row_in_rg, out_idx as u32));
        }

        let num_tasks = grouped.len();
        let mut pending = VecDeque::with_capacity(num_tasks);
        let mut final_indices = vec![(0u32, 0u32); row_ids.len()];
        let mut identity_single_task = num_tasks == 1;

        for (task_idx, ((prefix, rg_idx), mut pairs)) in grouped.into_iter().enumerate() {
            let task_u32 = task_idx as u32;
            let meta = metadata[&prefix].clone();
            let rg_num_rows = meta.parquet_meta.row_group(rg_idx).num_rows().max(0) as usize;

            pairs.sort_unstable_by_key(|&(row_in_rg, _)| row_in_rg);
            let mut unique_rows: Vec<usize> = Vec::with_capacity(pairs.len());
            for &(row_in_rg, out_idx) in &pairs {
                let decoded_pos = match unique_rows.last().copied() {
                    Some(prev) if prev == row_in_rg => (unique_rows.len() - 1) as u32,
                    _ => {
                        let pos = unique_rows.len() as u32;
                        unique_rows.push(row_in_rg);
                        pos
                    }
                };
                if out_idx != decoded_pos {
                    identity_single_task = false;
                }
                final_indices[out_idx as usize] = (task_u32, decoded_pos);
            }
            if unique_rows.len() != row_ids.len() {
                identity_single_task = false;
            }

            let selection = build_row_selection(rg_num_rows, &unique_rows);
            pending.push_back(PendingRgFetchTask {
                task_index: task_u32,
                meta,
                rg_idx,
                selection,
                unique_row_count: unique_rows.len(),
            });
        }

        IcebergFetchState {
            pending,
            in_flight: AbortOnDropTasks::new(),
            ready: Vec::new(),
            final_blocks: vec![None; num_tasks],
            final_indices,
            identity_single_task,
            prepare_err: None,
        }
    }

    async fn poll_fetch_io(&self, state: &mut Self::FetchState) -> Result<()> {
        if let Some(err) = state.prepare_err.take() {
            return Err(err);
        }

        while !state.pending.is_empty() {
            let permit = if state.in_flight.0.is_empty() && state.ready.is_empty() {
                self.semaphores
                    .in_flight
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("row-fetch in_flight semaphore never closed")
            } else {
                match self.semaphores.in_flight.clone().try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => break,
                }
            };

            let task = state.pending.pop_front().expect("checked non-empty");
            let op_registry = self.op.clone();
            let read_settings = self.read_settings;
            let io_sem = self.semaphores.io.clone();

            state.in_flight.0.push(spawn(async move {
                let (op, rel_path) = op_registry.get_operator_path(&task.meta.path)?;
                let rg_meta = task.meta.parquet_meta.row_group(task.rg_idx).clone();
                let page_locations: Option<Vec<Vec<PageLocation>>> = task
                    .meta
                    .parquet_meta
                    .offset_index()
                    .and_then(|idx| idx.get(task.rg_idx))
                    .map(|cols| cols.iter().map(|c| c.page_locations().to_vec()).collect());
                let mut row_group =
                    InMemoryRowGroup::new(rel_path, op, rg_meta, page_locations, read_settings)
                        .with_inline_bytes(task.meta.inline_bytes.clone());

                let io_permit = io_sem
                    .acquire_owned()
                    .await
                    .expect("row-fetch io semaphore never closed");
                row_group
                    .fetch(&task.meta.projection_mask, Some(&task.selection))
                    .await?;
                drop(io_permit);

                Ok(FetchedRgTask {
                    task_index: task.task_index,
                    meta: task.meta,
                    row_group,
                    selection: task.selection,
                    unique_row_count: task.unique_row_count,
                    _in_flight_permit: permit,
                })
            }));
        }

        if let Some(result) = state.in_flight.0.next().await {
            state
                .ready
                .push(result.expect("iceberg row-fetch task panicked")?);
            if !state.in_flight.0.is_empty() {
                tokio::task::yield_now().await;
            }
            while let Some(Some(more)) = state.in_flight.0.next().now_or_never() {
                state
                    .ready
                    .push(more.expect("iceberg row-fetch task panicked")?);
            }
        }
        Ok(())
    }

    fn decode_ready_or_finish(&self, state: &mut Self::FetchState) -> Result<Option<DataBlock>> {
        if let Some(err) = state.prepare_err.take() {
            return Err(err);
        }

        let ready = std::mem::take(&mut state.ready);
        if !ready.is_empty() {
            let projected_data_schema = self.projected_data_schema.as_ref();
            let decoded = self.semaphores.decode_parallel(ready, |task| {
                let FetchedRgTask {
                    task_index,
                    meta,
                    row_group,
                    selection,
                    unique_row_count,
                    _in_flight_permit,
                } = task;
                let reader = ParquetRecordBatchReader::try_new_with_row_groups(
                    meta.field_levels.as_ref(),
                    &row_group,
                    unique_row_count.max(1),
                    Some(selection),
                )?;
                let mut blocks = Vec::with_capacity(1);
                for batch in reader {
                    let batch = batch?;
                    blocks.push(transform_record_batch(
                        projected_data_schema,
                        &batch,
                        meta.read_plan.as_ref(),
                    )?);
                }
                let block = match blocks.len() {
                    0 => DataBlock::empty_with_schema(projected_data_schema),
                    1 => blocks.pop().unwrap(),
                    _ => DataBlock::concat(&blocks)?,
                };
                if block.num_rows() != unique_row_count {
                    return Err(ErrorCode::ParquetFileInvalid(format!(
                        "Iceberg RowFetch decoded {} rows for '{}', expected {unique_row_count}",
                        block.num_rows(),
                        meta.path
                    )));
                }
                drop(_in_flight_permit);
                Ok((task_index, block))
            })?;
            for (task_index, block) in decoded {
                state.final_blocks[task_index as usize] = Some(block);
            }
        }

        if !state.pending.is_empty() || !state.in_flight.0.is_empty() {
            return Ok(None);
        }

        if state.identity_single_task && state.final_blocks.len() == 1 {
            return Ok(Some(
                state.final_blocks[0]
                    .take()
                    .expect("single row-fetch block decoded"),
            ));
        }

        let final_blocks: Vec<DataBlock> = state
            .final_blocks
            .drain(..)
            .map(|b| b.expect("all iceberg row-fetch blocks should be decoded"))
            .collect();
        Ok(Some(DataBlock::take_blocks(
            &final_blocks,
            &state.final_indices,
        )))
    }
}

#[cfg(test)]
mod tests {
    use parquet::arrow::arrow_reader::RowSelector;

    use super::*;

    #[test]
    fn test_build_row_selection_coalesces_adjacent_rows_and_covers_full_row_group() {
        let sel = build_row_selection(100, &[0, 1, 5, 10, 11, 12, 99]);
        let selectors: Vec<RowSelector> = sel.into();
        assert_eq!(selectors, vec![
            RowSelector::select(2),
            RowSelector::skip(3),
            RowSelector::select(1),
            RowSelector::skip(4),
            RowSelector::select(3),
            RowSelector::skip(86),
            RowSelector::select(1),
        ]);
        let total: usize = selectors.iter().map(|s| s.row_count).sum();
        assert_eq!(total, 100);
    }
}
