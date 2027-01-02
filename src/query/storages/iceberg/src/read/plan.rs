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
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::plan::PartInfo;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableSchema;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_storages_parquet::DeleteTask;
use databend_common_storages_parquet::DeleteType;
use databend_common_storages_parquet::ParquetFilePart;
use databend_common_storages_parquet::ParquetFileStats;
use databend_common_storages_parquet::ParquetPart;
use databend_storages_common_stage::SingleFilePartition;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
use iceberg::spec::DataContentType;
use iceberg::spec::DataFileFormat;
use iceberg::spec::FormatVersion;
use iceberg::spec::Literal;
use iceberg::spec::ManifestContentType;
use iceberg::spec::PartitionSpec;
use iceberg::spec::Struct;
use iceberg::spec::TableMetadata;
use iceberg::spec::Transform;
use iceberg::spec::Type;

use super::delete_index::SnapshotDeleteIndex;
use super::file_stats::IcebergDataFileMeta;
use super::predicate::PredicateBuilder;
use crate::io::IcebergFileIO;
use crate::meta::cache::load_snapshot_statistics;
use crate::meta::cache::peek_snapshot_manifest_index;
use crate::meta::lineage::resolve_manifest_entries_lineage;
use crate::meta::manifest_index::SnapshotManifestIndex;
use crate::meta::manifest_io::load_manifest_cached;
use crate::meta::manifest_io::load_manifest_list_with_io;
use crate::meta::manifest_io::normalize_avro_compat_partition_struct_type;
use crate::meta::partition_pruner::IcebergPartitionPruner;

#[fastrace::trace]
#[async_backtrace::framed]
pub(crate) async fn plan_read_partitions(
    table: &iceberg::table::Table,
    snapshot_id: Option<i64>,
    table_schema: &TableSchema,
    ctx: Arc<dyn TableContext>,
    push_downs: Option<PushDownInfo>,
) -> Result<(PartStatistics, Partitions)> {
    let rowgroup_hint_bytes = ctx.get_settings().get_parquet_rowgroup_hint_bytes()?.max(1);

    // iceberg-rust binds select/filter against the snapshot's schema, which can lag behind the
    // current schema (rename-only transactions, time travel). Databend plans with current names,
    // so translate them through field IDs; anything the snapshot cannot bind stays unpushed.
    let metadata = table.metadata();
    let snapshot = if let Some(id) = snapshot_id {
        metadata.snapshot_by_id(id)
    } else {
        metadata.current_snapshot()
    };
    let current_schema = metadata.current_schema();
    let snapshot_schema = snapshot
        .map(|snapshot| snapshot.schema(metadata))
        .transpose()
        .map_err(|error| {
            ErrorCode::TableSchemaMismatch(format!("Iceberg snapshot schema: {error}"))
        })?
        .unwrap_or_else(|| current_schema.clone());

    if snapshot.is_none() && snapshot_id.is_none() {
        return Ok((
            PartStatistics::new_exact(0, 0, 0, 0),
            Partitions::create(PartitionsShuffleKind::Mod, Vec::new()),
        ));
    }

    let has_effective_filters = push_downs
        .as_ref()
        .and_then(|p| p.effective_filters(&BUILTIN_FUNCTIONS))
        .is_some();

    if snapshot_schema.schema_id() == current_schema.schema_id() {
        let cached_index = match peek_snapshot_manifest_index(table, snapshot_id) {
            Some(idx) => Some(idx),
            None => {
                // Ensure the 32-way concurrent single-flight snapshot statistics & manifest index
                // loader has populated the cache once instead of re-downloading Avro manifests via
                // uncached `table.scan().plan_files()`.
                let _ = load_snapshot_statistics(table, snapshot_id).await;
                peek_snapshot_manifest_index(table, snapshot_id)
            }
        };
        if let Some(manifest_index) = cached_index
            && manifest_index.can_direct_plan(has_effective_filters)
        {
            return manifest_index.plan_partitions(
                metadata,
                table_schema,
                ctx.get_function_context()?,
                push_downs.as_ref(),
                rowgroup_hint_bytes,
            );
        }
    }

    let mut select_fields_opt = None;
    let mut filter_predicate_opt = None;
    let fallback_partition_pruner = push_downs
        .as_ref()
        .and_then(|p| p.effective_filters(&BUILTIN_FUNCTIONS))
        .and_then(|filter| {
            IcebergPartitionPruner::try_create(metadata, table_schema, &filter.filter)
        });
    if let Some(push_downs) = &push_downs {
        if let Some(projection) = &push_downs.projection {
            let select_fields = projection_to_iceberg_select_fields(projection, table_schema)?
                .into_iter()
                .filter_map(|name| {
                    let id = current_schema.field_id_by_name(&name)?;
                    snapshot_schema.name_by_field_id(id).map(str::to_owned)
                })
                .collect::<Vec<_>>();
            select_fields_opt = Some(select_fields);
        }
        if let Some(filter) = push_downs.effective_filters(&BUILTIN_FUNCTIONS) {
            let (_, predicate) = PredicateBuilder::new(table_schema)
                .bind_to_snapshot(current_schema, &snapshot_schema)
                .build(&filter.filter);
            if predicate != iceberg::expr::Predicate::AlwaysTrue {
                filter_predicate_opt = Some(predicate);
            }
        }
    }

    let table = table.clone();
    let snapshot_schema_for_fallback = snapshot_schema.clone();
    let plan_fut = async move {
        let has_nanos_part = table_has_nanos_partition_spec(table.metadata());
        let mut preloaded_v3_ctx = if has_nanos_part {
            let ctx = load_fallback_v3_file_context(
                &table,
                snapshot_id,
                fallback_partition_pruner.as_ref(),
                None,
            )
            .await?;
            ctx.0
                .values()
                .all(|m| m.file_format == DataFileFormat::Parquet)
                .then_some(ctx)
        } else {
            None
        };

        let tasks: Vec<iceberg::scan::FileScanTask> = if let Some((file_map, _)) = &preloaded_v3_ctx
        {
            let mut paths: Vec<&String> = file_map.keys().collect();
            paths.sort_unstable();
            paths
                .into_iter()
                .filter_map(|path| {
                    let meta = &file_map[path];
                    if let Some(pruner) = &fallback_partition_pruner
                        && !pruner.should_keep(meta.partition_spec_id, &meta.partition)
                    {
                        return None;
                    }
                    Some(iceberg::scan::FileScanTask {
                        start: 0,
                        length: meta.file_size_in_bytes,
                        record_count: Some(meta.record_count),
                        data_file_path: path.clone(),
                        data_file_format: meta.file_format,
                        schema: snapshot_schema_for_fallback.clone(),
                        project_field_ids: Vec::new(),
                        predicate: None,
                        deletes: Vec::new(),
                        partition: Some(meta.partition.clone()),
                        partition_spec: table
                            .metadata()
                            .partition_spec_by_id(meta.partition_spec_id)
                            .cloned(),
                        name_mapping: None,
                        case_sensitive: true,
                    })
                })
                .collect()
        } else {
            let mut scan = if let Some(snapshot_id) = snapshot_id {
                table.scan().snapshot_id(snapshot_id)
            } else {
                table.scan()
            };
            if let Some(select_fields) = select_fields_opt {
                scan = scan.select(select_fields);
            }
            if let Some(predicate) = filter_predicate_opt {
                scan = scan.with_filter(predicate);
            }
            scan.build()
                .map_err(|err| ErrorCode::Internal(format!("iceberg table scan build: {err:?}")))?
                .plan_files()
                .await
                .map_err(|err| ErrorCode::Internal(format!("iceberg table scan plan: {err:?}")))?
                .try_collect()
                .await
                .map_err(|err| {
                    ErrorCode::Internal(format!("iceberg table scan collect: {err:?}"))
                })?
        };

        let mut read_rows = 0usize;
        let mut read_bytes = 0usize;
        let total_files = tasks.len();
        let manifest_index = match peek_snapshot_manifest_index(&table, snapshot_id) {
            Some(idx) => Some(idx),
            None => {
                let _ = load_snapshot_statistics(&table, snapshot_id).await;
                peek_snapshot_manifest_index(&table, snapshot_id)
            }
        };
        let fallback_sorted_files = if total_files > 0 && manifest_index.is_none() {
            Some(load_snapshot_sorted_parquet_files(&table, snapshot_id).await?)
        } else {
            None
        };
        let fallback_v3_ctx = if total_files == 0 {
            None
        } else if let Some(ctx) = preloaded_v3_ctx.take() {
            Some(ctx)
        } else if table.metadata().format_version() >= FormatVersion::V3 {
            let surviving_paths: HashSet<&str> =
                tasks.iter().map(|t| t.data_file_path.as_str()).collect();
            Some(
                load_fallback_v3_file_context(
                    &table,
                    snapshot_id,
                    fallback_partition_pruner.as_ref(),
                    Some(&surviving_paths),
                )
                .await?,
            )
        } else {
            None
        };
        let per_task_identity_ids = resolve_tasks_identity_source_ids(
            &table,
            snapshot_id,
            &tasks,
            manifest_index.as_deref(),
        )
        .await?;
        let mut parts: Vec<PartInfoPtr> = Vec::with_capacity(total_files);
        for (task_idx, (task, non_null_fill_ids)) in
            tasks.into_iter().zip(per_task_identity_ids).enumerate()
        {
            read_rows += task.record_count.unwrap_or_default() as usize;
            read_bytes += task.length as usize;
            let file_stats = manifest_index
                .as_ref()
                .and_then(|idx| idx.get_meta(&task.data_file_path))
                .and_then(IcebergDataFileMeta::to_parquet_file_stats);
            let canonical_file_id = manifest_index
                .as_ref()
                .and_then(|idx| idx.file_id_by_path(&task.data_file_path))
                .or_else(|| {
                    fallback_sorted_files.as_ref().and_then(|files| {
                        files
                            .binary_search_by(|(p, _, _)| p.as_str().cmp(&task.data_file_path))
                            .ok()
                            .and_then(|i| u32::try_from(i).ok())
                    })
                })
                .or_else(|| u32::try_from(task_idx).ok());
            let (resolved_v3_deletes, first_row_id, data_sequence_number) = match &fallback_v3_ctx {
                Some((file_map, del_idx)) => {
                    if let Some(ctx) = file_map.get(&task.data_file_path) {
                        let dvs = del_idx.resolve_for_data_file(
                            &task.data_file_path,
                            ctx.partition_spec_id,
                            &ctx.partition,
                            ctx.data_sequence_number,
                        );
                        (Some(dvs), ctx.first_row_id, Some(ctx.data_sequence_number))
                    } else {
                        (None, None, None)
                    }
                }
                None => (None, None, None),
            };
            convert_file_scan_task_with_v3(
                task,
                rowgroup_hint_bytes,
                non_null_fill_ids,
                file_stats,
                resolved_v3_deletes,
                canonical_file_id,
                first_row_id,
                data_sequence_number,
                &mut parts,
            );
        }

        let total_parts = parts.len().max(total_files);
        Ok((
            PartStatistics::new_exact(read_rows, read_bytes, parts.len(), total_parts),
            Partitions::create(PartitionsShuffleKind::Mod, parts),
        ))
    };

    GlobalQueryRuntime::run("IcebergTable::plan_read_partitions", plan_fut).await
}

pub(crate) fn spec_identity_source_ids(spec: &PartitionSpec) -> Vec<i32> {
    let mut ids: Vec<i32> = spec
        .fields()
        .iter()
        .filter(|field| matches!(field.transform, Transform::Identity))
        .map(|field| field.source_id)
        .collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

fn spec_matches_partition_tuple(
    metadata: &TableMetadata,
    spec: &PartitionSpec,
    partition: &Struct,
) -> bool {
    if spec.fields().len() != partition.fields().len() {
        return false;
    }
    for (field, value_opt) in spec.fields().iter().zip(partition.fields().iter()) {
        if matches!(field.transform, Transform::Void) {
            if value_opt.is_some() {
                return false;
            }
            continue;
        }
        let Some(value) = value_opt else {
            continue;
        };
        let Literal::Primitive(prim_lit) = value else {
            return false;
        };
        let mut found_source = false;
        let mut any_compatible = false;
        for schema in metadata.schemas_iter() {
            if let Some(source_field) = schema.field_by_id(field.source_id) {
                found_source = true;
                if let Ok(Type::Primitive(expected)) =
                    field.transform.result_type(&source_field.field_type)
                    && expected.compatible(prim_lit)
                {
                    any_compatible = true;
                    break;
                }
            }
        }
        if found_source && !any_compatible {
            return false;
        }
    }
    true
}

/// Resolves each `FileScanTask`'s own identity-partition source field IDs so files written under
/// an earlier partition spec (before `ADD COLUMN col; ADD PARTITION FIELD col`) still NULL-fill
/// `col`, while files whose own spec has `identity(col)` fail closed if `col` is physically absent.
fn infer_task_identity_source_ids(
    metadata: &TableMetadata,
    spec_ids_map: &HashMap<i32, Vec<i32>>,
    task: &iceberg::scan::FileScanTask,
) -> Option<Vec<i32>> {
    if let Some(spec) = task.partition_spec.as_deref() {
        return Some(spec_identity_source_ids(spec));
    }
    let partition = task.partition.as_ref()?;
    let mut matched: Option<&Vec<i32>> = None;
    for spec in metadata.partition_specs_iter() {
        if !spec_matches_partition_tuple(metadata, spec, partition) {
            continue;
        }
        let candidate = spec_ids_map.get(&spec.spec_id())?;
        match matched {
            None => matched = Some(candidate),
            Some(prev) if prev == candidate => {}
            Some(_) => return None,
        }
    }
    matched.cloned()
}

async fn resolve_tasks_identity_source_ids(
    table: &iceberg::table::Table,
    snapshot_id: Option<i64>,
    tasks: &[iceberg::scan::FileScanTask],
    manifest_index: Option<&SnapshotManifestIndex>,
) -> Result<Vec<Vec<i32>>> {
    if tasks.is_empty() {
        return Ok(Vec::new());
    }
    let metadata = table.metadata();
    let spec_ids_map: HashMap<i32, Vec<i32>> = metadata
        .partition_specs_iter()
        .map(|spec| (spec.spec_id(), spec_identity_source_ids(spec)))
        .collect();

    let mut distinct_sets = spec_ids_map.values();
    if let Some(first) = distinct_sets.next()
        && distinct_sets.all(|other| other == first)
    {
        return Ok(vec![first.clone(); tasks.len()]);
    }

    let mut resolved: Vec<Option<Vec<i32>>> = tasks
        .iter()
        .map(|task| {
            manifest_index
                .and_then(|idx| idx.get_meta(&task.data_file_path))
                .and_then(|meta| spec_ids_map.get(&meta.partition_spec_id).cloned())
                .or_else(|| infer_task_identity_source_ids(metadata, &spec_ids_map, task))
        })
        .collect();

    if resolved.iter().any(Option::is_none) {
        let snapshot = if let Some(id) = snapshot_id {
            metadata.snapshot_by_id(id)
        } else {
            metadata.current_snapshot()
        };
        let mut file_spec_ids: HashMap<String, i32> = HashMap::new();
        if let Some(snapshot) = snapshot {
            let ice_file_io = Arc::new(IcebergFileIO::new(
                table.file_io().clone(),
                table.metadata().location(),
            ));
            let manifest_list =
                load_manifest_list_with_io(table, snapshot, ice_file_io.as_ref()).await?;
            let data_manifests: Vec<_> = manifest_list
                .entries()
                .iter()
                .filter(|mf| mf.content == ManifestContentType::Data)
                .cloned()
                .collect();
            if !data_manifests.is_empty() {
                let needed_paths: HashSet<&str> = resolved
                    .iter()
                    .zip(tasks.iter())
                    .filter_map(|(slot, t)| slot.is_none().then_some(t.data_file_path.as_str()))
                    .collect();
                let concurrency = 32usize.min(data_manifests.len()).max(1);
                let file_io = table.file_io().clone();
                let mut stream = stream::iter(data_manifests)
                    .map(|manifest_file| {
                        let ice_file_io = ice_file_io.clone();
                        let file_io = file_io.clone();
                        async move {
                            let manifest = load_manifest_cached(
                                ice_file_io.as_ref(),
                                &file_io,
                                &manifest_file,
                            )
                            .await?;
                            Ok::<_, ErrorCode>((manifest_file.partition_spec_id, manifest))
                        }
                    })
                    .buffer_unordered(concurrency);
                while let Some((spec_id, manifest)) = stream.try_next().await? {
                    for entry in manifest.entries() {
                        if entry.is_alive() && needed_paths.contains(entry.file_path()) {
                            file_spec_ids.insert(entry.file_path().to_string(), spec_id);
                        }
                    }
                }
            }
        }
        let default_ids = spec_identity_source_ids(metadata.default_partition_spec());
        for (slot, task) in resolved.iter_mut().zip(tasks.iter()) {
            if slot.is_none() {
                let ids = file_spec_ids
                    .get(&task.data_file_path)
                    .and_then(|spec_id| spec_ids_map.get(spec_id))
                    .cloned()
                    .unwrap_or_else(|| default_ids.clone());
                *slot = Some(ids);
            }
        }
    }

    Ok(resolved
        .into_iter()
        .map(Option::unwrap_or_default)
        .collect())
}

fn table_has_nanos_partition_spec(metadata: &TableMetadata) -> bool {
    metadata.partition_specs_iter().any(|spec| {
        metadata.schemas_iter().any(|schema| {
            spec.partition_type(schema).is_ok_and(|pt| {
                let (_, has_nanos, has_uuid) = normalize_avro_compat_partition_struct_type(&pt);
                has_nanos || has_uuid
            })
        })
    })
}

struct FallbackV3FileMeta {
    file_format: DataFileFormat,
    record_count: u64,
    file_size_in_bytes: u64,
    partition_spec_id: i32,
    partition: Struct,
    first_row_id: Option<i64>,
    data_sequence_number: i64,
}

async fn load_fallback_v3_file_context(
    table: &iceberg::table::Table,
    snapshot_id: Option<i64>,
    partition_pruner: Option<&IcebergPartitionPruner>,
    surviving_paths: Option<&HashSet<&str>>,
) -> Result<(HashMap<String, FallbackV3FileMeta>, SnapshotDeleteIndex)> {
    const FALLBACK_MANIFEST_CONCURRENCY: usize = 32;

    let metadata = table.metadata();
    let snapshot = match snapshot_id {
        Some(id) => metadata.snapshot_by_id(id),
        None => metadata.current_snapshot(),
    };
    let Some(snapshot) = snapshot else {
        return Ok((HashMap::new(), SnapshotDeleteIndex::default()));
    };
    let ice_file_io = Arc::new(IcebergFileIO::new(
        table.file_io().clone(),
        table.metadata().location(),
    ));
    let manifest_list = load_manifest_list_with_io(table, snapshot, ice_file_io.as_ref()).await?;
    let selected_manifests: Vec<_> = manifest_list
        .entries()
        .iter()
        .filter(|mf| {
            mf.content == ManifestContentType::Deletes
                || partition_pruner.is_none_or(|p| p.should_keep_manifest(mf))
        })
        .cloned()
        .collect();
    if selected_manifests.is_empty() {
        return Ok((HashMap::new(), SnapshotDeleteIndex::default()));
    }

    let mut file_map = HashMap::with_capacity(surviving_paths.map_or(0, HashSet::len));
    let mut delete_index = SnapshotDeleteIndex::default();
    let concurrency = FALLBACK_MANIFEST_CONCURRENCY
        .min(selected_manifests.len())
        .max(1);
    let file_io = table.file_io().clone();
    let mut stream = stream::iter(selected_manifests)
        .map(|mf| {
            let ice_file_io = ice_file_io.clone();
            let file_io = file_io.clone();
            async move {
                let manifest = load_manifest_cached(ice_file_io.as_ref(), &file_io, &mf).await?;
                Ok::<_, ErrorCode>((mf, manifest))
            }
        })
        .buffer_unordered(concurrency);

    while let Some((mf, manifest)) = stream.try_next().await? {
        let lineage = resolve_manifest_entries_lineage(&mf, manifest.entries());
        for (entry, resolved) in manifest.entries().iter().zip(lineage) {
            let Some((first_row_id, data_seq)) = resolved else {
                continue;
            };
            if mf.content == ManifestContentType::Deletes
                || entry.content_type() != DataContentType::Data
            {
                delete_index.insert_delete_file(
                    metadata,
                    mf.partition_spec_id,
                    data_seq,
                    entry.data_file(),
                )?;
            } else if surviving_paths.is_none_or(|paths| paths.contains(entry.file_path())) {
                file_map.insert(entry.file_path().to_string(), FallbackV3FileMeta {
                    file_format: entry.data_file().file_format(),
                    record_count: entry.data_file().record_count(),
                    file_size_in_bytes: entry.data_file().file_size_in_bytes(),
                    partition_spec_id: mf.partition_spec_id,
                    partition: entry.data_file().partition().clone(),
                    first_row_id,
                    data_sequence_number: data_seq,
                });
            }
        }
    }
    Ok((file_map, delete_index))
}

pub(crate) async fn load_snapshot_sorted_parquet_files(
    table: &iceberg::table::Table,
    snapshot_id: Option<i64>,
) -> Result<Vec<(String, u64, Vec<i32>)>> {
    const FALLBACK_MANIFEST_CONCURRENCY: usize = 32;

    let metadata = table.metadata();
    let snapshot = match snapshot_id {
        Some(id) => metadata.snapshot_by_id(id),
        None => metadata.current_snapshot(),
    };
    let Some(snapshot) = snapshot else {
        return Ok(Vec::new());
    };
    let spec_ids_map: HashMap<i32, Vec<i32>> = metadata
        .partition_specs_iter()
        .map(|spec| (spec.spec_id(), spec_identity_source_ids(spec)))
        .collect();
    let default_identity_ids = spec_identity_source_ids(metadata.default_partition_spec());
    let ice_file_io = Arc::new(IcebergFileIO::new(
        table.file_io().clone(),
        table.metadata().location(),
    ));
    let manifest_list = load_manifest_list_with_io(table, snapshot, ice_file_io.as_ref()).await?;
    let data_manifests: Vec<_> = manifest_list
        .entries()
        .iter()
        .filter(|mf| mf.content == ManifestContentType::Data)
        .cloned()
        .collect();
    if data_manifests.is_empty() {
        return Ok(Vec::new());
    }

    let concurrency = FALLBACK_MANIFEST_CONCURRENCY
        .min(data_manifests.len())
        .max(1);
    let file_io = table.file_io().clone();
    let mut stream = stream::iter(data_manifests)
        .map(|mf| {
            let ice_file_io = ice_file_io.clone();
            let file_io = file_io.clone();
            async move {
                let manifest = load_manifest_cached(ice_file_io.as_ref(), &file_io, &mf).await?;
                Ok::<_, ErrorCode>((mf.partition_spec_id, manifest))
            }
        })
        .buffer_unordered(concurrency);

    let mut files = Vec::new();
    while let Some((spec_id, manifest)) = stream.try_next().await? {
        let non_null_ids = spec_ids_map
            .get(&spec_id)
            .cloned()
            .unwrap_or_else(|| default_identity_ids.clone());
        for entry in manifest.entries() {
            if entry.is_alive()
                && entry.content_type() == DataContentType::Data
                && entry.data_file().file_format() == DataFileFormat::Parquet
            {
                files.push((
                    entry.file_path().to_string(),
                    entry.data_file().file_size_in_bytes(),
                    non_null_ids.clone(),
                ));
            }
        }
    }
    files.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    files.dedup_by(|a, b| a.0 == b.0);
    Ok(files)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn append_parquet_file_parts(
    path: &str,
    length: u64,
    rowgroup_hint_bytes: u64,
    non_null_fill_ids: Vec<i32>,
    file_stats: Option<ParquetFileStats>,
    deletes: Vec<DeleteTask>,
    row_id_file_index: Option<u32>,
    first_row_id: Option<i64>,
    data_sequence_number: Option<i64>,
    out: &mut Vec<PartInfoPtr>,
) {
    let bucket_num = if length > rowgroup_hint_bytes {
        length.div_ceil(rowgroup_hint_bytes) as usize
    } else {
        1
    };
    let dedup_key = format!("{path}_{length}");

    for bucket in 0..bucket_num {
        let bucket_option = (bucket_num > 1).then_some((bucket, bucket_num));
        let file_part = ParquetFilePart {
            file: path.to_string(),
            compressed_size: length,
            estimated_uncompressed_size: length.saturating_mul(5),
            dedup_key: dedup_key.clone(),
            bucket_option,
            meta: Default::default(),
            non_null_fill_ids: non_null_fill_ids.clone(),
            file_stats: file_stats.clone(),
            row_id_file_index,
            first_row_id,
            data_sequence_number,
        };
        let part: Box<dyn PartInfo> = if deletes.is_empty() {
            Box::new(ParquetPart::File(file_part))
        } else {
            Box::new(ParquetPart::FileWithDeletes {
                inner: file_part,
                deletes: deletes.clone(),
            })
        };
        out.push(Arc::new(part));
    }
}

#[allow(clippy::too_many_arguments)]
fn convert_file_scan_task_with_v3(
    task: iceberg::scan::FileScanTask,
    rowgroup_hint_bytes: u64,
    non_null_fill_ids: Vec<i32>,
    file_stats: Option<ParquetFileStats>,
    resolved_v3_deletes: Option<Vec<DeleteTask>>,
    row_id_file_index: Option<u32>,
    first_row_id: Option<i64>,
    data_sequence_number: Option<i64>,
    out: &mut Vec<PartInfoPtr>,
) {
    match task.data_file_path.as_str() {
        _ if task.data_file_format == DataFileFormat::Orc => {
            let part = SingleFilePartition {
                path: task.data_file_path,
                size: task.length as usize,
                content_key: None,
                last_modified: None,
            };
            out.push(Arc::new(Box::new(part) as Box<dyn PartInfo>));
        }
        _ if task.data_file_format == DataFileFormat::Parquet => {
            let deletes: Vec<DeleteTask> = match resolved_v3_deletes {
                Some(authoritative_deletes) => authoritative_deletes,
                None => task
                    .deletes
                    .iter()
                    .filter_map(|file| {
                        let ty = match file.file_type {
                            DataContentType::Data => return None,
                            DataContentType::PositionDeletes => {
                                if file.file_path.ends_with(".puffin") {
                                    return None;
                                }
                                DeleteType::Position
                            }
                            DataContentType::EqualityDeletes => DeleteType::Equality,
                        };
                        Some(DeleteTask {
                            path: file.file_path.clone(),
                            ty,
                            equality_ids: file.equality_ids.clone().unwrap_or_default(),
                        })
                    })
                    .collect(),
            };
            append_parquet_file_parts(
                &task.data_file_path,
                task.length,
                rowgroup_hint_bytes,
                non_null_fill_ids,
                file_stats,
                deletes,
                row_id_file_index,
                first_row_id,
                data_sequence_number,
                out,
            );
        }
        _ => unimplemented!(
            "Unsupported Iceberg data file format: {:?}",
            task.data_file_format
        ),
    }
}

fn projection_to_iceberg_select_fields(
    projection: &Projection,
    schema: &TableSchema,
) -> Result<Vec<String>> {
    match projection {
        Projection::Columns(_) => Ok(projection
            .project_schema(schema)
            .fields
            .iter()
            .map(|v| v.name.clone())
            .collect()),
        Projection::InnerColumns(path_indices) => {
            // Iceberg scan.select() only accepts direct children of the table schema.
            // Keep nested projection pruning in Databend's read path and only push down
            // the required top-level columns to the Iceberg scan planner.
            let mut top_level_indices = Vec::with_capacity(path_indices.len());
            for path in path_indices.values() {
                let index = *path.first().ok_or_else(|| {
                    ErrorCode::BadArguments("Inner column path should not be empty".to_string())
                })?;
                top_level_indices.push(index);
            }
            top_level_indices.sort_unstable();
            top_level_indices.dedup();
            top_level_indices
                .into_iter()
                .map(|index| {
                    schema
                        .fields()
                        .get(index)
                        .map(|field| field.name().clone())
                        .ok_or_else(|| {
                            ErrorCode::BadArguments(format!(
                                "Inner column projection root {index} is out of range"
                            ))
                        })
                })
                .collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use iceberg::scan::FileScanTask;
    use iceberg::scan::FileScanTaskDeleteFile;
    use iceberg::spec::Schema;

    use super::*;

    fn parquet_task(length: u64, with_delete: bool) -> FileScanTask {
        FileScanTask {
            start: 0,
            length,
            record_count: Some(1000),
            data_file_path: "s3://bucket/data-0.parquet".to_string(),
            data_file_format: DataFileFormat::Parquet,
            schema: Arc::new(Schema::builder().build().unwrap()),
            project_field_ids: vec![1],
            predicate: None,
            deletes: if with_delete {
                vec![FileScanTaskDeleteFile {
                    file_path: "s3://bucket/pos-del.parquet".to_string(),
                    file_type: DataContentType::PositionDeletes,
                    partition_spec_id: 0,
                    equality_ids: None,
                }]
            } else {
                vec![]
            },
            partition: None,
            partition_spec: None,
            name_mapping: None,
            case_sensitive: true,
        }
    }

    #[test]
    fn test_convert_file_scan_task_splits_large_parquet_files_into_distinct_hash_buckets() {
        let hint = 128u64 << 20;

        let mut small_parts = Vec::new();
        convert_file_scan_task_with_v3(
            parquet_task(64 << 20, false),
            hint,
            vec![],
            None,
            None,
            None,
            None,
            None,
            &mut small_parts,
        );
        assert_eq!(small_parts.len(), 1);
        let p0 = ParquetPart::from_part(&small_parts[0]).unwrap();
        assert!(matches!(p0, ParquetPart::File(f) if f.bucket_option.is_none()));

        let mut large_parts = Vec::new();
        convert_file_scan_task_with_v3(
            parquet_task(400 << 20, true),
            hint,
            vec![2],
            None,
            None,
            None,
            None,
            None,
            &mut large_parts,
        );
        assert_eq!(large_parts.len(), 4);
        let hashes: std::collections::HashSet<u64> = large_parts.iter().map(|p| p.hash()).collect();
        assert_eq!(hashes.len(), 4, "multi-bucket splits must hash distinctly");
        for (idx, part) in large_parts.iter().enumerate() {
            match ParquetPart::from_part(part).unwrap() {
                ParquetPart::FileWithDeletes { inner, deletes } => {
                    assert_eq!(inner.bucket_option, Some((idx, 4)));
                    assert_eq!(inner.non_null_fill_ids, vec![2]);
                    assert_eq!(deletes.len(), 1);
                }
                other => panic!("expected FileWithDeletes, got {other:?}"),
            }
        }
    }

    #[test]
    fn test_infer_task_identity_source_ids_respects_partition_spec_evolution() {
        use iceberg::spec::FormatVersion;
        use iceberg::spec::NestedField;
        use iceberg::spec::PrimitiveType;
        use iceberg::spec::TableMetadataBuilder;
        use iceberg::spec::UnboundPartitionSpec;

        let evolved_schema = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "region", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            evolved_schema,
            UnboundPartitionSpec::builder().build(),
            iceberg::spec::SortOrder::unsorted_order(),
            "s3://bucket/t_evolved".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .add_partition_spec(
            UnboundPartitionSpec::builder()
                .add_partition_field(2, "region".to_string(), Transform::Identity)
                .unwrap()
                .build(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let spec_ids_map: HashMap<i32, Vec<i32>> = metadata
            .partition_specs_iter()
            .map(|spec| (spec.spec_id(), spec_identity_source_ids(spec)))
            .collect();

        let mut old_task = parquet_task(1024, false);
        old_task.partition = Some(Struct::empty());
        assert_eq!(
            infer_task_identity_source_ids(&metadata, &spec_ids_map, &old_task),
            Some(vec![])
        );

        let mut new_task = parquet_task(1024, false);
        new_task.partition = Some(Struct::from_iter([Some(Literal::string("BR"))]));
        assert_eq!(
            infer_task_identity_source_ids(&metadata, &spec_ids_map, &new_task),
            Some(vec![2])
        );

        let mut new_null_part_task = parquet_task(1024, false);
        new_null_part_task.partition = Some(Struct::from_iter([None]));
        assert_eq!(
            infer_task_identity_source_ids(&metadata, &spec_ids_map, &new_null_part_task),
            Some(vec![2])
        );
    }

    #[test]
    fn test_convert_file_scan_task_with_v3_replaces_puffin_placeholder_with_authoritative_dv() {
        let mut task = parquet_task(1024, true);
        task.deletes.push(FileScanTaskDeleteFile {
            file_path: "s3://bucket/dv-1.puffin".to_string(),
            file_type: DataContentType::PositionDeletes,
            partition_spec_id: 0,
            equality_ids: None,
        });

        let authoritative = vec![
            DeleteTask {
                path: "s3://bucket/pos-del.parquet".to_string(),
                ty: DeleteType::Position,
                equality_ids: vec![],
            },
            DeleteTask {
                path: "s3://bucket/dv-1.puffin".to_string(),
                ty: DeleteType::DeletionVector {
                    content_offset: 4,
                    content_size_in_bytes: 36,
                },
                equality_ids: vec![],
            },
        ];

        let mut parts = Vec::new();
        convert_file_scan_task_with_v3(
            task,
            128 << 20,
            vec![],
            None,
            Some(authoritative.clone()),
            None,
            Some(100),
            Some(3),
            &mut parts,
        );
        assert_eq!(parts.len(), 1);
        match ParquetPart::from_part(&parts[0]).unwrap() {
            ParquetPart::FileWithDeletes { inner, deletes } => {
                assert_eq!(inner.first_row_id, Some(100));
                assert_eq!(inner.data_sequence_number, Some(3));
                assert_eq!(deletes, &authoritative);
            }
            other => panic!("expected FileWithDeletes, got {other:?}"),
        }
    }
}
