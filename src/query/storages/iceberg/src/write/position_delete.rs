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

//! Apache Iceberg v2 Position Delete Parquet writer (`DataContentType::PositionDeletes`).
//!
//! Resolves each target data file's `(partition_spec_id, partition: Struct)` from the base
//! snapshot's live data manifests, groups deleted row offsets by `(spec_id, partition)`, sorts
//! strictly by `(file_path ASC, pos ASC)` per the Iceberg v2 spec, and streams ZSTD-compressed
//! Parquet delete files with reserved field IDs `2147483546` (`file_path`) and `2147483545` (`pos`).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_schema::Schema as ArrowSchema;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::DataContentType;
use iceberg::spec::DataFile;
use iceberg::spec::DataFileFormat;
use iceberg::spec::ManifestContentType;
use iceberg::spec::NestedField;
use iceberg::spec::PartitionKey;
use iceberg::spec::PrimitiveType;
use iceberg::spec::Schema as IcebergSchema;
use iceberg::spec::Struct as IcebergStruct;
use iceberg::spec::Type;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::DefaultFileNameGenerator;
use iceberg::writer::file_writer::location_generator::DefaultLocationGenerator;
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use roaring::RoaringTreemap;
use uuid::Uuid;

use super::rolling_writer::build_parquet_writer_properties;
use super::rolling_writer::parse_target_file_size_bytes;
use super::snapshot_commit::schema_for_partition_spec;

pub(crate) const POS_DELETE_FILE_PATH_FIELD_ID: i32 = 2147483546;
pub(crate) const POS_DELETE_POS_FIELD_ID: i32 = 2147483545;
const DELETE_BATCH_ROWS: usize = 65_536;

fn build_position_delete_schemas() -> Result<(Arc<IcebergSchema>, Arc<ArrowSchema>)> {
    let ice_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(
                POS_DELETE_FILE_PATH_FIELD_ID,
                "file_path",
                Type::Primitive(PrimitiveType::String),
            )
            .into(),
            NestedField::required(
                POS_DELETE_POS_FIELD_ID,
                "pos",
                Type::Primitive(PrimitiveType::Long),
            )
            .into(),
        ])
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build position-delete schema: {e}")))?;
    let arrow_schema = schema_to_arrow_schema(&ice_schema).map_err(|e| {
        ErrorCode::Internal(format!(
            "Failed to convert position-delete schema to Arrow: {e:?}"
        ))
    })?;
    Ok((Arc::new(ice_schema), Arc::new(arrow_schema)))
}

async fn resolve_target_file_partitions(
    table: &iceberg::table::Table,
    base_snapshot_id: Option<i64>,
    needed_paths: &HashSet<&str>,
) -> Result<HashMap<String, (i32, IcebergStruct)>> {
    let Some(snap_id) = base_snapshot_id else {
        return Err(ErrorCode::Internal(
            "Iceberg RowDelta has position deletes without a base snapshot".to_string(),
        ));
    };
    let metadata = table.metadata();
    let Some(snapshot) = metadata.snapshot_by_id(snap_id) else {
        return Err(ErrorCode::Internal(format!(
            "Base snapshot {snap_id} not found in Iceberg metadata"
        )));
    };
    let manifest_list = snapshot
        .load_manifest_list(table.file_io(), metadata)
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to load base manifest list: {e:?}")))?;

    let mut found: HashMap<String, (i32, IcebergStruct)> =
        HashMap::with_capacity(needed_paths.len());
    for mf in manifest_list.entries() {
        if mf.content != ManifestContentType::Data {
            continue;
        }
        let manifest = mf
            .load_manifest(table.file_io())
            .await
            .map_err(|e| ErrorCode::Internal(format!("Failed to load data manifest: {e:?}")))?;
        for entry in manifest.entries() {
            if entry.is_alive() && needed_paths.contains(entry.file_path()) {
                found.insert(
                    entry.file_path().to_string(),
                    (mf.partition_spec_id, entry.data_file().partition().clone()),
                );
            }
        }
    }
    Ok(found)
}

pub(crate) async fn write_position_delete_files(
    table: &iceberg::table::Table,
    base_snapshot_id: Option<i64>,
    target_files: &[String],
    deletes_by_file_id: &BTreeMap<u32, RoaringTreemap>,
) -> Result<Vec<(i32, DataFile)>> {
    let mut non_empty: Vec<(&str, &RoaringTreemap)> = Vec::new();
    for (&file_id, bitmap) in deletes_by_file_id {
        if bitmap.is_empty() {
            continue;
        }
        let path = target_files
            .get(file_id as usize)
            .map(String::as_str)
            .filter(|p| !p.is_empty())
            .ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "Iceberg RowDelta file_id {file_id} out of bounds for {} target files",
                    target_files.len()
                ))
            })?;
        non_empty.push((path, bitmap));
    }
    if non_empty.is_empty() {
        return Ok(Vec::new());
    }

    let needed_paths: HashSet<&str> = non_empty.iter().map(|(p, _)| *p).collect();
    let partition_map =
        resolve_target_file_partitions(table, base_snapshot_id, &needed_paths).await?;

    let mut grouped: HashMap<(i32, IcebergStruct), Vec<(&str, &RoaringTreemap)>> = HashMap::new();
    let mut group_keys: Vec<(i32, IcebergStruct)> = Vec::new();
    for (path, bitmap) in non_empty {
        let Some((spec_id, partition)) = partition_map.get(path) else {
            return Err(ErrorCode::Internal(format!(
                "Target data file '{path}' not found in live base snapshot {base_snapshot_id:?}"
            )));
        };
        let key = (*spec_id, partition.clone());
        let entry = grouped.entry(key.clone());
        if matches!(entry, std::collections::hash_map::Entry::Vacant(_)) {
            group_keys.push(key);
        }
        entry.or_default().push((path, bitmap));
    }

    let metadata = table.metadata();
    let props = metadata.properties();
    let writer_props = build_parquet_writer_properties(props)?;
    let target_file_size = parse_target_file_size_bytes(props);
    let (pos_del_ice_schema, pos_del_arrow_schema) = build_position_delete_schemas()?;

    let mut delete_files: Vec<(i32, DataFile)> = Vec::with_capacity(group_keys.len());
    for key in group_keys {
        let mut files_in_part = grouped.remove(&key).unwrap_or_default();
        // Apache Iceberg v2 spec requires position-delete rows to be sorted by (file_path, pos).
        files_in_part.sort_unstable_by(|a, b| a.0.cmp(b.0));

        let (spec_id, partition) = key;
        let spec = metadata
            .partition_spec_by_id(spec_id)
            .cloned()
            .ok_or_else(|| {
                ErrorCode::Internal(format!("Unknown Iceberg partition spec id {spec_id}"))
            })?;
        let partition_key = (!spec.fields().is_empty()).then(|| {
            let schema_for_spec = schema_for_partition_spec(metadata, &spec);
            PartitionKey::new(spec.as_ref().clone(), schema_for_spec, partition.clone())
        });

        let location_gen = DefaultLocationGenerator::new(metadata.clone()).map_err(|e| {
            ErrorCode::Internal(format!("Failed to create location generator: {e:?}"))
        })?;
        let file_name_gen = DefaultFileNameGenerator::new(
            "pos-del".to_string(),
            Some(Uuid::new_v4().to_string()),
            DataFileFormat::Parquet,
        );
        let pq_builder =
            ParquetWriterBuilder::new(writer_props.clone(), pos_del_ice_schema.clone());
        let mut writer = RollingFileWriterBuilder::new(
            pq_builder,
            target_file_size,
            table.file_io().clone(),
            location_gen,
            file_name_gen,
        )
        .build();

        let mut batch_paths: Vec<&str> = Vec::with_capacity(DELETE_BATCH_ROWS);
        let mut batch_positions: Vec<i64> = Vec::with_capacity(DELETE_BATCH_ROWS);

        for (file_path, bitmap) in files_in_part {
            for pos in bitmap.iter() {
                let pos_i64 = i64::try_from(pos).map_err(|_| {
                    ErrorCode::Internal(format!("Position delete offset {pos} overflows i64"))
                })?;
                batch_paths.push(file_path);
                batch_positions.push(pos_i64);
                if batch_paths.len() >= DELETE_BATCH_ROWS {
                    flush_position_delete_batch(
                        &mut writer,
                        &partition_key,
                        &pos_del_arrow_schema,
                        &mut batch_paths,
                        &mut batch_positions,
                    )
                    .await?;
                }
            }
        }
        if !batch_paths.is_empty() {
            flush_position_delete_batch(
                &mut writer,
                &partition_key,
                &pos_del_arrow_schema,
                &mut batch_paths,
                &mut batch_positions,
            )
            .await?;
        }

        let builders = writer.close().await.map_err(|e| {
            ErrorCode::Internal(format!("Failed to close position-delete writer: {e:?}"))
        })?;
        for mut builder in builders {
            builder.content(DataContentType::PositionDeletes);
            builder.partition(partition.clone());
            builder.partition_spec_id(spec_id);
            let df = builder.build().map_err(|e| {
                ErrorCode::Internal(format!("Failed to build position-delete DataFile: {e}"))
            })?;
            delete_files.push((spec_id, df));
        }
    }

    Ok(delete_files)
}

async fn flush_position_delete_batch<B, L, F>(
    writer: &mut iceberg::writer::file_writer::rolling_writer::RollingFileWriter<B, L, F>,
    partition_key: &Option<PartitionKey>,
    arrow_schema: &Arc<ArrowSchema>,
    paths: &mut Vec<&str>,
    positions: &mut Vec<i64>,
) -> Result<()>
where
    B: iceberg::writer::file_writer::FileWriterBuilder,
    L: iceberg::writer::file_writer::location_generator::LocationGenerator,
    F: iceberg::writer::file_writer::location_generator::FileNameGenerator,
{
    let path_array: ArrayRef = Arc::new(StringArray::from_iter_values(paths.drain(..)));
    let pos_array: ArrayRef = Arc::new(Int64Array::from(std::mem::take(positions)));
    let batch = RecordBatch::try_new(arrow_schema.clone(), vec![path_array, pos_array])
        .map_err(|e| ErrorCode::Internal(format!("Failed to build position-delete batch: {e}")))?;
    writer
        .write(partition_key, &batch)
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to write position-delete batch: {e:?}")))
}

#[cfg(test)]
mod tests {
    use parquet::arrow::arrow_reader::ArrowReaderMetadata;
    use parquet::arrow::arrow_reader::ArrowReaderOptions;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;

    #[test]
    fn test_position_delete_schema_uses_iceberg_v2_reserved_field_ids() {
        let (ice, arrow) = build_position_delete_schemas().unwrap();
        assert_eq!(
            ice.field_by_name("file_path").unwrap().id,
            POS_DELETE_FILE_PATH_FIELD_ID
        );
        assert_eq!(
            ice.field_by_name("pos").unwrap().id,
            POS_DELETE_POS_FIELD_ID
        );
        assert!(!arrow.field(0).is_nullable());
        assert!(!arrow.field(1).is_nullable());
    }

    #[tokio::test]
    async fn test_write_position_delete_files_sorts_by_path_and_pos_with_bounds() {
        use iceberg::TableIdent;
        use iceberg::io::FileIOBuilder;
        use iceberg::spec::DataFileBuilder;
        use iceberg::spec::FormatVersion;
        use iceberg::spec::PartitionSpec;
        use iceberg::spec::SortOrder;
        use iceberg::spec::TableMetadataBuilder;
        use parking_lot::Mutex;

        use crate::catalog::commit_client::InMemoryCommitBackend;
        use crate::write::snapshot_commit::commit_row_delta;

        let schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let meta = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///wh/db/t_pos".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t_pos"]).unwrap())
            .metadata(Arc::new(meta))
            .file_io(FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap();
        let committer = InMemoryCommitBackend(Mutex::new(table.clone()));

        let mk = |p: &str| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(p.to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(128)
                .record_count(50)
                .partition(IcebergStruct::empty())
                .partition_spec_id(0)
                .build()
                .unwrap()
        };
        let p_b = "memory:///wh/db/t_pos/data/b.parquet";
        let p_a = "memory:///wh/db/t_pos/data/a.parquet";
        let table = commit_row_delta(table, &committer, None, vec![mk(p_b), mk(p_a)], vec![])
            .await
            .unwrap();
        let snap_id = table.metadata().current_snapshot_id();

        // Feed file_id 0 = b.parquet, file_id 1 = a.parquet out of lexicographic path order.
        let target_files = vec![p_b.to_string(), p_a.to_string()];
        let mut bm_b = RoaringTreemap::new();
        bm_b.insert(9);
        bm_b.insert(2);
        let mut bm_a = RoaringTreemap::new();
        bm_a.insert(7);
        let mut deletes = BTreeMap::new();
        deletes.insert(0, bm_b);
        deletes.insert(1, bm_a);

        let written = write_position_delete_files(&table, snap_id, &target_files, &deletes)
            .await
            .unwrap();
        assert_eq!(written.len(), 1);
        let (spec_id, df) = &written[0];
        assert_eq!(*spec_id, 0);
        assert_eq!(df.content_type(), DataContentType::PositionDeletes);
        assert_eq!(df.record_count(), 3);
        assert!(
            df.lower_bounds()
                .contains_key(&POS_DELETE_FILE_PATH_FIELD_ID)
        );
        assert!(
            df.upper_bounds()
                .contains_key(&POS_DELETE_FILE_PATH_FIELD_ID)
        );

        let bytes = table
            .file_io()
            .new_input(df.file_path())
            .unwrap()
            .read()
            .await
            .unwrap();
        let pq_meta = ArrowReaderMetadata::load(&bytes, ArrowReaderOptions::default()).unwrap();
        let ids: Vec<i32> = pq_meta
            .parquet_schema()
            .columns()
            .iter()
            .map(|c| c.self_type().get_basic_info().id())
            .collect();
        assert_eq!(ids, vec![
            POS_DELETE_FILE_PATH_FIELD_ID,
            POS_DELETE_POS_FIELD_ID
        ]);

        let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap();
        let batch = reader.next().unwrap().unwrap();
        let col_paths = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let col_pos = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let rows: Vec<(&str, i64)> = (0..batch.num_rows())
            .map(|i| (col_paths.value(i), col_pos.value(i)))
            .collect();
        assert_eq!(rows, vec![(p_a, 7), (p_b, 2), (p_b, 9)]);
    }
}
