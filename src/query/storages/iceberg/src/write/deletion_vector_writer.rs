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

//! Apache Iceberg Format Version 3 Puffin Deletion Vector (`deletion-vector-v1`) writer and
//! existing-DV merger.
//!
//! Enforces the hard Iceberg v3 specification invariant of **at most 1 active Deletion Vector per
//! data file in any snapshot**:
//! 1. Scans the base snapshot's live manifests once to resolve each mutated data file's
//!    `(partition_spec_id, partition_struct)` AND any existing active Puffin Deletion Vector
//!    referencing that data file.
//! 2. Reads and unions (`|=`) any existing active DV bitmap for a mutated data file into the new
//!    `RoaringTreemap`, and records the superseded DV's `(file_path, content_offset)` so
//!    `commit_row_delta` rewrites its delete manifest entry to `ManifestStatus::Deleted`.
//! 3. Writes one uncompressed `.puffin` sidecar file per touched `partition_spec_id` via
//!    `iceberg::puffin::PuffinWriter` (`DELETION_VECTOR_V1`, `CompressionCodec::None`), recording
//!    exact `referenced_data_file`, `content_offset`, `content_size_in_bytes`, and `record_count`
//!    on each resulting `DataFile` manifest entry.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::Int64Array;
use arrow_array::LargeStringArray;
use arrow_array::StringArray;
use arrow_array::StringViewArray;
use bytes::Bytes;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_storages_parquet::decode_deletion_vector_v1_blob;
use databend_common_storages_parquet::encode_deletion_vector_v1_blob;
use futures::StreamExt;
use futures::TryFutureExt;
use futures::TryStreamExt;
use futures::future::BoxFuture;
use futures::stream;
use iceberg::io::FileIO;
use iceberg::io::FileRead;
use iceberg::puffin::Blob;
use iceberg::puffin::CompressionCodec;
use iceberg::puffin::DELETION_VECTOR_V1;
use iceberg::puffin::PuffinWriter;
use iceberg::spec::DataContentType;
use iceberg::spec::DataFile;
use iceberg::spec::DataFileBuilder;
use iceberg::spec::DataFileFormat;
use iceberg::spec::Struct;
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::statistics::Statistics as ParquetColumnStats;
use roaring::RoaringTreemap;
use uuid::Uuid;

use super::position_delete::POS_DELETE_FILE_PATH_FIELD_ID;
use super::position_delete::POS_DELETE_POS_FIELD_ID;
use crate::io::IcebergFileIO;
use crate::meta::lineage::resolve_manifest_entries_lineage;
use crate::meta::manifest_io::load_manifest_cached;
use crate::meta::manifest_io::load_manifest_list_with_io;

const MANIFEST_SCAN_CONCURRENCY: usize = 16;
const LEGACY_POS_DELETE_BATCH_SIZE: usize = 8192;
const PUFFIN_HEADER_MAGIC_LEN: u64 = 4;
const PUFFIN_REFERENCED_DATA_FILE_PROP: &str = "referenced-data-file";
const PUFFIN_CARDINALITY_PROP: &str = "cardinality";

/// Key uniquely identifying a Puffin Deletion Vector entry `(puffin_path, content_offset)`
/// superseded by a merged DV in the new `RowDelta` snapshot.
pub(crate) type SupersededDvKey = (String, Option<i64>);

/// Output of writing Iceberg v3 Puffin Deletion Vectors for a `RowDelta` commit.
#[derive(Debug, Default)]
pub(crate) struct PreparedDeletionVectors {
    pub added_delete_files: Vec<(i32, DataFile)>,
    pub superseded_dvs: HashSet<SupersededDvKey>,
}

#[derive(Clone, Debug)]
struct ExistingPuffinDv {
    puffin_path: String,
    content_offset: u64,
    content_size_in_bytes: u64,
}

#[derive(Clone, Debug)]
struct ExistingParquetPosDelete {
    path: String,
    file_size_in_bytes: u64,
    spec_id: i32,
    partition: Struct,
    seq: i64,
    referenced_data_file: Option<String>,
}

/// One mutated data file's partition tuple and merged 64-bit `RoaringTreemap` of deleted row positions.
pub(crate) struct DeletionVectorEntrySpec {
    pub referenced_data_file: String,
    pub partition_spec_id: i32,
    pub partition: Struct,
    pub deleted_positions: RoaringTreemap,
}

pub(crate) async fn write_deletion_vector_files(
    table: &iceberg::table::Table,
    base_snapshot_id: Option<i64>,
    next_snapshot_id: i64,
    next_sequence_number: i64,
    target_files: &[String],
    deletes_by_file_id: &BTreeMap<u32, RoaringTreemap>,
) -> Result<PreparedDeletionVectors> {
    let mut active_files: Vec<(&str, RoaringTreemap)> = Vec::new();
    for (&file_id, bitmap) in deletes_by_file_id {
        if bitmap.is_empty() {
            continue;
        }
        let path = target_files
            .get(file_id as usize)
            .filter(|p| !p.is_empty())
            .ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "Iceberg RowDelta delete references out-of-range file_id {file_id} (target_files len={})",
                    target_files.len()
                ))
            })?;
        active_files.push((path.as_str(), bitmap.clone()));
    }
    if active_files.is_empty() {
        return Ok(PreparedDeletionVectors::default());
    }

    let needed_paths: HashSet<&str> = active_files.iter().map(|(p, _)| *p).collect();
    let (data_file_map, existing_dvs_by_data_file, mut legacy_pos_by_data_file, retired_pos_dels) =
        scan_partitions_and_existing_dvs(table, base_snapshot_id, &needed_paths).await?;

    let mut superseded_dvs: HashSet<SupersededDvKey> = retired_pos_dels;
    let mut specs_by_id: BTreeMap<i32, Vec<DeletionVectorEntrySpec>> = BTreeMap::new();

    for (data_path, mut new_bitmap) in active_files {
        let (spec_id, partition, _) = data_file_map.get(data_path).cloned().ok_or_else(|| {
            ErrorCode::Internal(format!(
                "Mutated Iceberg data file '{data_path}' not found in base snapshot {base_snapshot_id:?}"
            ))
        })?;

        if let Some(legacy_bm) = legacy_pos_by_data_file.remove(data_path) {
            new_bitmap |= legacy_bm;
        }

        if let Some(prev_dvs) = existing_dvs_by_data_file.get(data_path) {
            for prev in prev_dvs {
                let prev_bitmap = read_existing_dv_bitmap(
                    table.file_io(),
                    &prev.puffin_path,
                    prev.content_offset,
                    prev.content_size_in_bytes,
                )
                .await?;
                new_bitmap |= prev_bitmap;
                superseded_dvs.insert((
                    prev.puffin_path.clone(),
                    i64::try_from(prev.content_offset).ok(),
                ));
            }
        }

        specs_by_id
            .entry(spec_id)
            .or_default()
            .push(DeletionVectorEntrySpec {
                referenced_data_file: data_path.to_string(),
                partition_spec_id: spec_id,
                partition,
                deleted_positions: new_bitmap,
            });
    }

    let added_delete_files = write_grouped_puffin_deletion_vectors(
        table.file_io(),
        table.metadata().location(),
        next_snapshot_id,
        next_sequence_number,
        specs_by_id,
    )
    .await?;

    Ok(PreparedDeletionVectors {
        added_delete_files,
        superseded_dvs,
    })
}

/// Writes one uncompressed `.puffin` sidecar file per `partition_spec_id` and returns the
/// per-data-file `DataContentType::PositionDeletes` (`DataFileFormat::Puffin`) manifest entries.
pub(crate) async fn write_grouped_puffin_deletion_vectors(
    file_io: &FileIO,
    table_location: &str,
    snapshot_id: i64,
    sequence_number: i64,
    mut specs_by_id: BTreeMap<i32, Vec<DeletionVectorEntrySpec>>,
) -> Result<Vec<(i32, DataFile)>> {
    let base_loc = table_location.trim_end_matches('/');
    let batch_uuid = Uuid::new_v4();
    let mut results = Vec::new();

    for (spec_id, mut entries) in std::mem::take(&mut specs_by_id) {
        if entries.is_empty() {
            continue;
        }
        entries.sort_unstable_by(|a, b| a.referenced_data_file.cmp(&b.referenced_data_file));

        let puffin_path = format!("{base_loc}/data/{batch_uuid}-dv-s{spec_id}.puffin");
        let output_file = file_io.new_output(&puffin_path).map_err(|e| {
            ErrorCode::Internal(format!(
                "Failed to open Puffin DV output '{puffin_path}': {e:?}"
            ))
        })?;
        let mut puffin_writer = PuffinWriter::new(&output_file, HashMap::new(), false)
            .await
            .map_err(|e| {
                ErrorCode::Internal(format!(
                    "Failed to initialize PuffinWriter for '{puffin_path}': {e:?}"
                ))
            })?;

        // Puffin header is 4-byte `PFA1` magic; uncompressed blobs follow contiguously.
        let mut running_offset = PUFFIN_HEADER_MAGIC_LEN;
        let mut pending_entries: Vec<(DeletionVectorEntrySpec, i64, i64, u64)> =
            Vec::with_capacity(entries.len());

        for spec in entries {
            let cardinality = spec.deleted_positions.len();
            if cardinality == 0 {
                continue;
            }
            let dv_bytes = encode_deletion_vector_v1_blob(&spec.deleted_positions)?;
            let blob_len = dv_bytes.len() as u64;
            let content_offset = i64::try_from(running_offset).map_err(|_| {
                ErrorCode::Internal("Puffin deletion vector content_offset overflow")
            })?;
            let content_size = i64::try_from(blob_len).map_err(|_| {
                ErrorCode::Internal("Puffin deletion vector content_size_in_bytes overflow")
            })?;
            running_offset = running_offset.checked_add(blob_len).ok_or_else(|| {
                ErrorCode::Internal("Puffin deletion vector running offset overflow")
            })?;

            let props = HashMap::from([
                (
                    PUFFIN_REFERENCED_DATA_FILE_PROP.to_string(),
                    spec.referenced_data_file.clone(),
                ),
                (PUFFIN_CARDINALITY_PROP.to_string(), cardinality.to_string()),
            ]);
            let blob = Blob::builder()
                .r#type(DELETION_VECTOR_V1.to_string())
                .fields(Vec::new())
                .snapshot_id(snapshot_id)
                .sequence_number(sequence_number)
                .data(dv_bytes)
                .properties(props)
                .build();
            puffin_writer
                .add(blob, CompressionCodec::None)
                .await
                .map_err(|e| {
                    ErrorCode::Internal(format!(
                        "Failed to write deletion-vector-v1 blob to '{puffin_path}': {e:?}"
                    ))
                })?;
            pending_entries.push((spec, content_offset, content_size, cardinality));
        }

        puffin_writer.close().await.map_err(|e| {
            ErrorCode::Internal(format!(
                "Failed to finalize Puffin DV file '{puffin_path}': {e:?}"
            ))
        })?;

        let file_size = file_io
            .new_input(&puffin_path)
            .map_err(|e| ErrorCode::Internal(format!("Failed to open '{puffin_path}': {e:?}")))?
            .metadata()
            .await
            .map_err(|e| {
                ErrorCode::Internal(format!(
                    "Failed to stat finalized Puffin DV file '{puffin_path}': {e:?}"
                ))
            })?
            .size;

        for (spec, content_offset, content_size, cardinality) in pending_entries {
            let df = DataFileBuilder::default()
                .content(DataContentType::PositionDeletes)
                .file_path(puffin_path.clone())
                .file_format(DataFileFormat::Puffin)
                .partition(spec.partition)
                .partition_spec_id(spec.partition_spec_id)
                .record_count(cardinality)
                .file_size_in_bytes(file_size)
                .referenced_data_file(Some(spec.referenced_data_file))
                .content_offset(Some(content_offset))
                .content_size_in_bytes(Some(content_size))
                .build()
                .map_err(|e| {
                    ErrorCode::Internal(format!(
                        "Failed to build Puffin deletion vector DataFile entry: {e:?}"
                    ))
                })?;
            results.push((spec_id, df));
        }
    }

    Ok(results)
}

async fn read_existing_dv_bitmap(
    file_io: &FileIO,
    puffin_path: &str,
    content_offset: u64,
    content_size_in_bytes: u64,
) -> Result<RoaringTreemap> {
    let end = content_offset
        .checked_add(content_size_in_bytes)
        .ok_or_else(|| {
            ErrorCode::ParquetFileInvalid(format!(
                "Existing Puffin DV {puffin_path} byte range overflow"
            ))
        })?;
    let input = file_io.new_input(puffin_path).map_err(|e| {
        ErrorCode::StorageOther(format!("Failed to open existing DV {puffin_path}: {e:?}"))
    })?;
    let reader = input.reader().await.map_err(|e| {
        ErrorCode::StorageOther(format!("Failed to create DV reader {puffin_path}: {e:?}"))
    })?;
    let bytes = reader.read(content_offset..end).await.map_err(|e| {
        ErrorCode::StorageOther(format!(
            "Failed to read existing DV {puffin_path} [{content_offset}..{end}): {e:?}"
        ))
    })?;
    decode_deletion_vector_v1_blob(&bytes)
}

type ScannedBaseDvState = (
    HashMap<String, (i32, Struct, i64)>,
    HashMap<String, Vec<ExistingPuffinDv>>,
    HashMap<String, RoaringTreemap>,
    HashSet<SupersededDvKey>,
);

struct IcebergAsyncParquetReader<R> {
    reader: R,
    size: u64,
}

impl<R: FileRead + Send + Unpin> AsyncFileReader for IcebergAsyncParquetReader<R> {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        Box::pin(
            self.reader
                .read(range.start..range.end)
                .map_err(|err| parquet::errors::ParquetError::External(Box::new(err))),
        )
    }

    fn get_metadata(
        &mut self,
        _options: Option<&'_ ArrowReaderOptions>,
    ) -> BoxFuture<'_, parquet::errors::Result<Arc<ParquetMetaData>>> {
        Box::pin(async move {
            let size = self.size;
            let meta = ParquetMetaDataReader::new()
                .load_and_finish(self, size)
                .await?;
            Ok(Arc::new(meta))
        })
    }
}

/// Streams projected `(file_path, pos)` row groups of an Iceberg v2 Parquet position-delete file
/// via bounded byte-range requests (pruning non-overlapping row groups using `file_path` min/max
/// statistics and skipping any optional v2 `row` payload column), merging deleted row positions
/// belonging to `data_file_map` (`del_seq >= data_seq`) into `out_bitmaps` and returning `true`
/// iff every row in the Parquet delete file is superseded by those new DVs.
async fn read_parquet_position_delete_file(
    file_io: &FileIO,
    delete_path: &str,
    known_file_size: u64,
    data_file_map: &HashMap<String, (i32, Struct, i64)>,
    del_seq: i64,
    out_bitmaps: &mut HashMap<String, RoaringTreemap>,
) -> Result<bool> {
    let input = file_io.new_input(delete_path).map_err(|e| {
        ErrorCode::StorageOther(format!(
            "Failed to open v2 position-delete file '{delete_path}': {e:?}"
        ))
    })?;
    let size = if known_file_size > 0 {
        known_file_size
    } else {
        input
            .metadata()
            .await
            .map_err(|e| {
                ErrorCode::StorageOther(format!(
                    "Failed to stat v2 position-delete file '{delete_path}': {e:?}"
                ))
            })?
            .size
    };
    let reader = input.reader().await.map_err(|e| {
        ErrorCode::StorageOther(format!(
            "Failed to open range reader for v2 position-delete file '{delete_path}': {e:?}"
        ))
    })?;
    let builder = ParquetRecordBatchStreamBuilder::new(IcebergAsyncParquetReader { reader, size })
        .await
        .map_err(|e| {
            ErrorCode::ParquetFileInvalid(format!(
                "Invalid v2 position-delete Parquet file '{delete_path}': {e}"
            ))
        })?;

    let parquet_schema = builder.parquet_schema();
    let find_leaf = |target_id: i32, fallback_name: &str| -> Option<usize> {
        parquet_schema
            .columns()
            .iter()
            .position(|col| {
                let info = col.self_type().get_basic_info();
                col.path().parts().len() == 1 && info.has_id() && info.id() == target_id
            })
            .or_else(|| {
                parquet_schema.columns().iter().position(|col| {
                    col.path().parts().len() == 1
                        && col.path().parts()[0].eq_ignore_ascii_case(fallback_name)
                })
            })
    };
    let path_leaf = find_leaf(POS_DELETE_FILE_PATH_FIELD_ID, "file_path").ok_or_else(|| {
        ErrorCode::ParquetFileInvalid(format!(
            "Missing `file_path` column in v2 position-delete file '{delete_path}'"
        ))
    })?;
    let pos_leaf = find_leaf(POS_DELETE_POS_FIELD_ID, "pos").ok_or_else(|| {
        ErrorCode::ParquetFileInvalid(format!(
            "Missing `pos` column in v2 position-delete file '{delete_path}'"
        ))
    })?;

    let mutated_paths: BTreeSet<&[u8]> = data_file_map.keys().map(String::as_bytes).collect();
    let mut all_rows_covered = true;
    let mut selected_rgs = Vec::with_capacity(builder.metadata().num_row_groups());
    for (rg_idx, rg) in builder.metadata().row_groups().iter().enumerate() {
        if rg.num_rows() <= 0 {
            continue;
        }
        if let Some(col_stats) = rg.column(path_leaf).statistics()
            && !col_stats.is_min_max_deprecated()
            && let ParquetColumnStats::ByteArray(stats) = col_stats
            && let (Some(min), Some(max)) = (stats.min_bytes_opt(), stats.max_bytes_opt())
            && (min > max || mutated_paths.range(min..=max).next().is_none())
        {
            if col_stats.null_count_opt() != Some(rg.num_rows() as u64) {
                all_rows_covered = false;
            }
            continue;
        }
        selected_rgs.push(rg_idx);
    }
    if selected_rgs.is_empty() {
        return Ok(all_rows_covered);
    }

    let projection = ProjectionMask::leaves(parquet_schema, [path_leaf, pos_leaf]);
    let (path_idx, pos_idx) = if path_leaf < pos_leaf { (0, 1) } else { (1, 0) };
    let mut stream = builder
        .with_row_groups(selected_rgs)
        .with_projection(projection)
        .with_batch_size(LEGACY_POS_DELETE_BATCH_SIZE)
        .build()
        .map_err(|e| {
            ErrorCode::ParquetFileInvalid(format!(
                "Failed to build stream for v2 position-delete file '{delete_path}': {e}"
            ))
        })?;

    while let Some(batch_res) = stream.next().await {
        let batch = batch_res.map_err(|e| {
            ErrorCode::ParquetFileInvalid(format!(
                "Failed to decode v2 position-delete batch '{delete_path}': {e}"
            ))
        })?;
        let path_col = batch.column(path_idx);
        let pos_col = batch
            .column(pos_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                ErrorCode::ParquetFileInvalid(format!(
                    "Expected Int64 `pos` column in v2 position-delete file '{delete_path}'"
                ))
            })?;

        for row in 0..batch.num_rows() {
            if path_col.is_null(row) || pos_col.is_null(row) {
                continue;
            }
            let fp = if let Some(sa) = path_col.as_any().downcast_ref::<StringArray>() {
                sa.value(row)
            } else if let Some(lsa) = path_col.as_any().downcast_ref::<LargeStringArray>() {
                lsa.value(row)
            } else if let Some(sva) = path_col.as_any().downcast_ref::<StringViewArray>() {
                sva.value(row)
            } else {
                return Err(ErrorCode::ParquetFileInvalid(format!(
                    "Unsupported `file_path` column type {:?} in '{delete_path}'",
                    path_col.data_type()
                )));
            };
            let pos = pos_col.value(row);
            if pos < 0 {
                continue;
            }
            if let Some((_, _, data_seq)) = data_file_map.get(fp) {
                if del_seq >= *data_seq {
                    out_bitmaps
                        .entry(fp.to_string())
                        .or_default()
                        .insert(pos as u64);
                }
            } else {
                all_rows_covered = false;
            }
        }
    }

    Ok(all_rows_covered)
}

async fn scan_partitions_and_existing_dvs(
    table: &iceberg::table::Table,
    base_snapshot_id: Option<i64>,
    needed_paths: &HashSet<&str>,
) -> Result<ScannedBaseDvState> {
    let Some(snap_id) = base_snapshot_id else {
        return Ok((
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            HashSet::new(),
        ));
    };
    let metadata = table.metadata();
    let snapshot = metadata.snapshot_by_id(snap_id).ok_or_else(|| {
        ErrorCode::Internal(format!(
            "Base snapshot {snap_id} missing from Iceberg table '{}'",
            table.identifier()
        ))
    })?;
    let ice_file_io = Arc::new(IcebergFileIO::new(
        table.file_io().clone(),
        metadata.location(),
    ));
    let manifest_list = load_manifest_list_with_io(table, snapshot, ice_file_io.as_ref()).await?;

    let entries: Vec<_> = manifest_list.entries().to_vec();
    let concurrency = MANIFEST_SCAN_CONCURRENCY.min(entries.len()).max(1);
    let file_io = table.file_io().clone();

    let mut manifest_stream = stream::iter(entries)
        .map(|mf| {
            let ice_file_io = ice_file_io.clone();
            let file_io = file_io.clone();
            async move {
                let manifest = load_manifest_cached(ice_file_io.as_ref(), &file_io, &mf).await?;
                Ok::<_, ErrorCode>((mf, manifest))
            }
        })
        .buffer_unordered(concurrency);

    let mut data_file_map: HashMap<String, (i32, Struct, i64)> =
        HashMap::with_capacity(needed_paths.len());
    let mut existing_dvs: HashMap<String, Vec<ExistingPuffinDv>> = HashMap::new();
    let mut candidate_parquet_pos_dels: Vec<ExistingParquetPosDelete> = Vec::new();

    while let Some((mf, manifest)) = manifest_stream.try_next().await? {
        let spec_id = mf.partition_spec_id;
        let lineage = resolve_manifest_entries_lineage(&mf, manifest.entries());
        for (entry, resolved) in manifest.entries().iter().zip(lineage) {
            let Some((_, entry_seq)) = resolved else {
                continue;
            };
            let df = entry.data_file();
            match df.content_type() {
                DataContentType::Data => {
                    if needed_paths.contains(entry.file_path()) {
                        data_file_map.insert(
                            entry.file_path().to_string(),
                            (spec_id, df.partition().clone(), entry_seq),
                        );
                    }
                }
                DataContentType::PositionDeletes if df.file_format() == DataFileFormat::Puffin => {
                    if let Some(referenced) = df.referenced_data_file()
                        && needed_paths.contains(referenced.as_str())
                        && let (Some(off), Some(sz)) = (
                            df.content_offset().and_then(|v| u64::try_from(v).ok()),
                            df.content_size_in_bytes()
                                .and_then(|v| u64::try_from(v).ok())
                                .filter(|&v| v > 0),
                        )
                    {
                        existing_dvs
                            .entry(referenced)
                            .or_default()
                            .push(ExistingPuffinDv {
                                puffin_path: df.file_path().to_string(),
                                content_offset: off,
                                content_size_in_bytes: sz,
                            });
                    }
                }
                DataContentType::PositionDeletes if df.file_format() == DataFileFormat::Parquet => {
                    candidate_parquet_pos_dels.push(ExistingParquetPosDelete {
                        path: df.file_path().to_string(),
                        file_size_in_bytes: df.file_size_in_bytes(),
                        spec_id,
                        partition: df.partition().clone(),
                        seq: entry_seq,
                        referenced_data_file: df.referenced_data_file(),
                    });
                }
                _ => {}
            }
        }
    }

    let mut legacy_pos_by_data_file: HashMap<String, RoaringTreemap> = HashMap::new();
    let mut retired_pos_dels: HashSet<SupersededDvKey> = HashSet::new();

    for pos_del in candidate_parquet_pos_dels {
        let applies_to_needed = match pos_del.referenced_data_file.as_deref() {
            Some(ref_path) => data_file_map
                .get(ref_path)
                .is_some_and(|(_, _, dseq)| pos_del.seq >= *dseq),
            None => data_file_map.values().any(|(sid, part, dseq)| {
                *sid == pos_del.spec_id && *part == pos_del.partition && pos_del.seq >= *dseq
            }),
        };
        if !applies_to_needed {
            continue;
        }
        let all_rows_covered = read_parquet_position_delete_file(
            table.file_io(),
            &pos_del.path,
            pos_del.file_size_in_bytes,
            &data_file_map,
            pos_del.seq,
            &mut legacy_pos_by_data_file,
        )
        .await?;
        if pos_del.referenced_data_file.is_some() || all_rows_covered {
            retired_pos_dels.insert((pos_del.path, None));
        }
    }

    Ok((
        data_file_map,
        existing_dvs,
        legacy_pos_by_data_file,
        retired_pos_dels,
    ))
}

#[cfg(test)]
mod tests {
    use iceberg::io::FileIOBuilder;
    use iceberg::puffin::PuffinReader;
    use iceberg::spec::Literal;

    use super::*;

    #[tokio::test]
    async fn test_write_grouped_puffin_deletion_vectors_packs_exact_offsets_and_valid_puffin_footer()
     {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let mut bm_a = RoaringTreemap::new();
        bm_a.insert(1);
        bm_a.insert(9);
        bm_a.insert(42);
        let mut bm_b = RoaringTreemap::new();
        bm_b.insert_range(100..110);

        let specs = BTreeMap::from([(1, vec![
            DeletionVectorEntrySpec {
                referenced_data_file: "memory:///wh/db/t/data/part=US/f2.parquet".to_string(),
                partition_spec_id: 1,
                partition: Struct::from_iter([Some(Literal::string("US"))]),
                deleted_positions: bm_b.clone(),
            },
            DeletionVectorEntrySpec {
                referenced_data_file: "memory:///wh/db/t/data/part=EU/f1.parquet".to_string(),
                partition_spec_id: 1,
                partition: Struct::from_iter([Some(Literal::string("EU"))]),
                deleted_positions: bm_a.clone(),
            },
        ])]);

        let written =
            write_grouped_puffin_deletion_vectors(&file_io, "memory:///wh/db/t", 777, 3, specs)
                .await
                .unwrap();
        assert_eq!(written.len(), 2);

        // Entries are sorted by referenced_data_file (`EU/f1` first, `US/f2` second) inside one `.puffin`.
        let (_, df1) = &written[0];
        let (_, df2) = &written[1];
        assert_eq!(df1.file_path(), df2.file_path());
        assert_eq!(df1.file_format(), DataFileFormat::Puffin);
        assert_eq!(
            df1.referenced_data_file().as_deref(),
            Some("memory:///wh/db/t/data/part=EU/f1.parquet")
        );
        assert_eq!(df1.record_count(), 3);
        assert_eq!(df2.record_count(), 10);

        // Direct range reads at `[content_offset .. content_offset + content_size_in_bytes)` decode exact bitmaps.
        let decoded_1 = read_existing_dv_bitmap(
            &file_io,
            df1.file_path(),
            df1.content_offset().unwrap() as u64,
            df1.content_size_in_bytes().unwrap() as u64,
        )
        .await
        .unwrap();
        let decoded_2 = read_existing_dv_bitmap(
            &file_io,
            df2.file_path(),
            df2.content_offset().unwrap() as u64,
            df2.content_size_in_bytes().unwrap() as u64,
        )
        .await
        .unwrap();
        assert_eq!(decoded_1, bm_a);
        assert_eq!(decoded_2, bm_b);

        // Standard Iceberg `PuffinReader` also parses the footer and verifies matching offset/length/properties!
        let input = file_io.new_input(df1.file_path()).unwrap();
        let reader = PuffinReader::new(input);
        let footer = reader.file_metadata().await.unwrap();
        assert_eq!(footer.blobs().len(), 2);
        assert_eq!(footer.blobs()[0].blob_type(), DELETION_VECTOR_V1);
        assert_eq!(
            footer.blobs()[0].offset() as i64,
            df1.content_offset().unwrap()
        );
        assert_eq!(
            footer.blobs()[0].length() as i64,
            df1.content_size_in_bytes().unwrap()
        );
        assert_eq!(
            footer.blobs()[0]
                .properties()
                .get(PUFFIN_CARDINALITY_PROP)
                .map(String::as_str),
            Some("3")
        );
    }

    #[tokio::test]
    async fn test_read_parquet_position_delete_file_streams_projected_row_groups_and_detects_coverage()
     {
        use arrow_array::RecordBatch;
        use arrow_schema::DataType as ArrowDataType;
        use arrow_schema::Field as ArrowField;
        use arrow_schema::Schema as ArrowSchema;
        use parquet::arrow::ArrowWriter;
        use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
        use parquet::file::properties::WriterProperties;

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let pos_del_path = "memory:///wh/db/t/data/legacy-v2-pos-del.parquet";
        let f1 = "memory:///wh/db/t/data/f1.parquet";
        let f2 = "memory:///wh/db/t/data/f2.parquet";

        // Multi-row-group legacy v2 position-delete file (max_row_group_size = 2 -> RG0 has `f1`,
        // RG1 has `f2`) plus an extra `row` payload column that projection must skip.
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("file_path", ArrowDataType::Utf8, false).with_metadata(HashMap::from(
                [(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    POS_DELETE_FILE_PATH_FIELD_ID.to_string(),
                )],
            )),
            ArrowField::new("pos", ArrowDataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                POS_DELETE_POS_FIELD_ID.to_string(),
            )])),
            ArrowField::new("row", ArrowDataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(StringArray::from(vec![f1, f1, f2])),
            Arc::new(Int64Array::from(vec![1, 4, 2])),
            Arc::new(StringArray::from(vec![Some("r1"), Some("r4"), Some("r2")])),
        ])
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let file_len = buf.len() as u64;
        file_io
            .new_output(pos_del_path)
            .unwrap()
            .write(buf.into())
            .await
            .unwrap();

        // Only `f1` is being mutated: RG1 (`f2`) is pruned by min/max stats and marks
        // `all_rows_covered = false` without decoding RG1; `f1` gets {1, 4}.
        let partial_map = HashMap::from([(f1.to_string(), (0, Struct::empty(), 1_i64))]);
        let mut partial_out = HashMap::new();
        let partial_covered = read_parquet_position_delete_file(
            &file_io,
            pos_del_path,
            file_len,
            &partial_map,
            2,
            &mut partial_out,
        )
        .await
        .unwrap();
        assert!(!partial_covered);
        assert_eq!(partial_out[f1].iter().collect::<Vec<u64>>(), vec![
            1_u64, 4_u64
        ]);

        // Both `f1` and `f2` are being mutated: `all_rows_covered` is true so the legacy file is retired.
        let full_map = HashMap::from([
            (f1.to_string(), (0, Struct::empty(), 1_i64)),
            (f2.to_string(), (0, Struct::empty(), 1_i64)),
        ]);
        let mut full_out = HashMap::new();
        let full_covered = read_parquet_position_delete_file(
            &file_io,
            pos_del_path,
            0,
            &full_map,
            2,
            &mut full_out,
        )
        .await
        .unwrap();
        assert!(full_covered);
        assert_eq!(full_out[f2].iter().collect::<Vec<u64>>(), vec![2_u64]);
    }
}
