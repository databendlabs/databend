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
use databend_common_storages_parquet::ParquetPart;
use databend_storages_common_stage::SingleFilePartition;
use futures::TryStreamExt;
use iceberg::spec::DataContentType;
use iceberg::spec::DataFileFormat;

use super::predicate::PredicateBuilder;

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

    let mut select_fields_opt = None;
    let mut filter_predicate_opt = None;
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
    let plan_fut = async move {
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

        let tasks: Vec<iceberg::scan::FileScanTask> = scan
            .build()
            .map_err(|err| ErrorCode::Internal(format!("iceberg table scan build: {err:?}")))?
            .plan_files()
            .await
            .map_err(|err| ErrorCode::Internal(format!("iceberg table scan plan: {err:?}")))?
            .try_collect()
            .await
            .map_err(|err| ErrorCode::Internal(format!("iceberg table scan collect: {err:?}")))?;

        let mut read_rows = 0usize;
        let mut read_bytes = 0usize;
        let total_files = tasks.len();
        let mut parts: Vec<PartInfoPtr> = Vec::with_capacity(total_files);
        for task in tasks {
            read_rows += task.record_count.unwrap_or_default() as usize;
            read_bytes += task.length as usize;
            convert_file_scan_task(task, rowgroup_hint_bytes, &mut parts);
        }

        let total_parts = parts.len().max(total_files);
        Ok((
            PartStatistics::new_exact(read_rows, read_bytes, parts.len(), total_parts),
            Partitions::create(PartitionsShuffleKind::Mod, parts),
        ))
    };

    GlobalQueryRuntime::run("IcebergTable::plan_read_partitions", plan_fut).await
}

pub(crate) fn convert_file_scan_task(
    task: iceberg::scan::FileScanTask,
    rowgroup_hint_bytes: u64,
    out: &mut Vec<PartInfoPtr>,
) {
    match task.data_file_format {
        DataFileFormat::Orc => {
            let part = SingleFilePartition {
                path: task.data_file_path,
                size: task.length as usize,
                content_key: None,
                last_modified: None,
            };
            out.push(Arc::new(Box::new(part) as Box<dyn PartInfo>));
        }
        DataFileFormat::Parquet => {
            let bucket_num = if task.length > rowgroup_hint_bytes {
                task.length.div_ceil(rowgroup_hint_bytes) as usize
            } else {
                1
            };
            let dedup_key = format!("{}_{}", task.data_file_path, task.length);
            let deletes: Vec<DeleteTask> = task
                .deletes
                .iter()
                .filter_map(|file| {
                    let ty = match file.file_type {
                        DataContentType::Data => return None,
                        DataContentType::PositionDeletes => DeleteType::Position,
                        DataContentType::EqualityDeletes => DeleteType::Equality,
                    };
                    Some(DeleteTask {
                        path: file.file_path.clone(),
                        ty,
                        equality_ids: file.equality_ids.clone().unwrap_or_default(),
                    })
                })
                .collect();

            for bucket in 0..bucket_num {
                let bucket_option = (bucket_num > 1).then_some((bucket, bucket_num));
                let file_part = ParquetFilePart {
                    file: task.data_file_path.clone(),
                    compressed_size: task.length,
                    estimated_uncompressed_size: task.length.saturating_mul(5),
                    dedup_key: dedup_key.clone(),
                    bucket_option,
                    meta: Default::default(),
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
        other => unimplemented!("Unsupported Iceberg data file format: {other:?}"),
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
        convert_file_scan_task(parquet_task(64 << 20, false), hint, &mut small_parts);
        assert_eq!(small_parts.len(), 1);
        let p0 = ParquetPart::from_part(&small_parts[0]).unwrap();
        assert!(matches!(p0, ParquetPart::File(f) if f.bucket_option.is_none()));

        let mut large_parts = Vec::new();
        convert_file_scan_task(parquet_task(400 << 20, true), hint, &mut large_parts);
        assert_eq!(large_parts.len(), 4);
        let hashes: std::collections::HashSet<u64> = large_parts.iter().map(|p| p.hash()).collect();
        assert_eq!(hashes.len(), 4, "multi-bucket splits must hash distinctly");
        for (idx, part) in large_parts.iter().enumerate() {
            match ParquetPart::from_part(part).unwrap() {
                ParquetPart::FileWithDeletes { inner, deletes } => {
                    assert_eq!(inner.bucket_option, Some((idx, 4)));
                    assert_eq!(deletes.len(), 1);
                }
                other => panic!("expected FileWithDeletes, got {other:?}"),
            }
        }
    }
}
