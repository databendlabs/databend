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

use std::any::Any;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use chrono::DateTime;
use chrono::Utc;
use databend_common_catalog::plan::PartInfo;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Scalar;

use crate::partition::ParquetRowGroupPart;

/// File-level metadata carried from a stage listing into a parquet partition,
/// used to populate the metadata$file_content_key / metadata$file_last_modified
/// internal columns. Non-stage callers (iceberg/delta/result-cache) leave these
/// empty, so those columns stay NULL as before.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Debug, Clone, Default)]
pub struct ParquetFileMeta {
    pub content_key: Option<String>,
    pub last_modified: Option<DateTime<Utc>>,
}

/// One file to turn into partition(s): (path, size, dedup_key, file-meta).
pub type CollectFile = (String, u64, String, ParquetFileMeta);

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Debug, Clone)]
pub enum DeleteType {
    Position,
    Equality,
    /// Apache Iceberg v3 Puffin `deletion-vector-v1` blob byte range
    /// `[content_offset .. content_offset + content_size_in_bytes)`.
    DeletionVector {
        content_offset: u64,
        content_size_in_bytes: u64,
    },
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Debug, Clone)]
pub struct DeleteTask {
    pub path: String,
    pub ty: DeleteType,
    /// equality ids for equality deletes (empty for positional deletes)
    pub equality_ids: Vec<i32>,
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug, Clone)]
pub enum ParquetPart {
    File(ParquetFilePart),
    SmallFiles(Vec<ParquetFilePart>),
    RowGroup(ParquetRowGroupPart),
    FileWithDeletes {
        inner: ParquetFilePart,
        deletes: Vec<DeleteTask>,
    },
}

impl ParquetPart {
    pub fn uncompressed_size(&self) -> u64 {
        match self {
            ParquetPart::File(p) => p.uncompressed_size(),
            ParquetPart::SmallFiles(p) => p.iter().map(|p| p.uncompressed_size()).sum(),
            ParquetPart::RowGroup(p) => p.uncompressed_size(),
            ParquetPart::FileWithDeletes { inner, deletes: _ } => inner.uncompressed_size(),
        }
    }

    pub fn compressed_size(&self) -> u64 {
        match self {
            ParquetPart::File(p) => p.compressed_size(),
            ParquetPart::SmallFiles(p) => p.iter().map(|p| p.compressed_size()).sum(),
            ParquetPart::RowGroup(p) => p.compressed_size(),
            ParquetPart::FileWithDeletes { inner, deletes: _ } => inner.compressed_size(),
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Debug, Clone)]
pub struct ParquetFileColumnBounds {
    pub field_id: i32,
    pub min: Scalar,
    pub max: Scalar,
    pub null_count: u64,
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Debug, Clone)]
pub struct ParquetFileStats {
    pub num_rows: u64,
    pub columns: Vec<ParquetFileColumnBounds>,
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Debug, Clone)]
pub struct ParquetFilePart {
    pub file: String,
    pub compressed_size: u64,
    pub estimated_uncompressed_size: u64,
    // used to cache parquet metadata
    pub dedup_key: String,

    // For large parquet files, we will split the file into multiple parts
    // But we don't read metadata during plan stage, so we split them by 128MB into buckets
    // (bucket_idx, bucket_num)
    pub bucket_option: Option<(usize, usize)>,

    // File-level metadata for the metadata$file_content_key /
    // metadata$file_last_modified internal columns. Empty for non-stage reads.
    #[serde(default)]
    pub meta: ParquetFileMeta,

    // Per-file logical field IDs whose physical absence from this Parquet file must not be
    // silently NULL-filled (e.g. identity-partition source columns in this file's partition spec).
    #[serde(default)]
    pub non_null_fill_ids: Vec<i32>,

    // Optional file-level min/max/null bounds (e.g. from Iceberg manifests) enabling range and
    // join runtime-filter pruning before fetching the Parquet footer from object storage.
    #[serde(default)]
    pub file_stats: Option<ParquetFileStats>,

    // Dense 0-based file index within a scan plan used to encode `InternalColumnType::RowId`
    // (`(file_id << 32) | row_pos_in_file`). Multiple bucket splits of the same file share one ID.
    #[serde(default)]
    pub row_id_file_index: Option<u32>,

    // Apache Iceberg v3 first row ID assigned to this data file (after manifest inheritance).
    #[serde(default)]
    pub first_row_id: Option<i64>,

    // Apache Iceberg data sequence number of this data file (after manifest inheritance).
    #[serde(default)]
    pub data_sequence_number: Option<i64>,
}

impl ParquetFilePart {
    pub fn compressed_size(&self) -> u64 {
        match self.bucket_option {
            Some((_, num)) => self.compressed_size / num as u64,
            None => self.compressed_size,
        }
    }
    pub fn uncompressed_size(&self) -> u64 {
        match self.bucket_option {
            Some((_, num)) => self.estimated_uncompressed_size / num as u64,
            None => self.estimated_uncompressed_size,
        }
    }
}

#[typetag::serde(name = "parquet_part")]
impl PartInfo for ParquetPart {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, info: &Box<dyn PartInfo>) -> bool {
        info.as_any()
            .downcast_ref::<ParquetPart>()
            .is_some_and(|other| self == other)
    }

    fn hash(&self) -> u64 {
        let mut s = DefaultHasher::new();
        match self {
            // Single-bucket `File` and `FileWithDeletes` hash the data file path identically so
            // adding row-level delete files preserves node cache affinity, while multi-bucket
            // splits (`bucket_num > 1`) include `(bucket, bucket_num)` to spread across nodes.
            ParquetPart::File(p) | ParquetPart::FileWithDeletes { inner: p, .. } => {
                vec![&p.file].hash(&mut s);
                if let Some((bucket, num)) = p.bucket_option.filter(|&(_, n)| n > 1) {
                    bucket.hash(&mut s);
                    num.hash(&mut s);
                }
            }
            ParquetPart::SmallFiles(p) => {
                for part in p.iter() {
                    part.file.hash(&mut s);
                }
            }
            ParquetPart::RowGroup(p) => {
                vec![&p.location].hash(&mut s);
                p.start_row.hash(&mut s);
            }
        }
        s.finish()
    }
}

impl ParquetPart {
    pub fn from_part(info: &PartInfoPtr) -> Result<&ParquetPart> {
        info.as_any()
            .downcast_ref::<ParquetPart>()
            .ok_or_else(|| ErrorCode::Internal("Cannot downcast from PartInfo to ParquetPart."))
    }
}

/// Assigns dense 0-based `row_id_file_index` IDs to every `ParquetFilePart` in `parts`, grouping
/// multi-bucket splits of the same file path under one shared ID.
pub fn assign_row_id_file_indices(parts: &mut [PartInfoPtr]) -> Result<Vec<String>> {
    let mut paths = Vec::new();
    let mut index_by_path: HashMap<String, u32> = HashMap::new();
    for part_ptr in parts.iter_mut() {
        let Some(pq_part) = part_ptr.as_any().downcast_ref::<ParquetPart>() else {
            continue;
        };
        let mut updated = pq_part.clone();
        let assign = |fp: &mut ParquetFilePart,
                      paths: &mut Vec<String>,
                      map: &mut HashMap<String, u32>|
         -> Result<()> {
            let id = if let Some(&existing) = map.get(&fp.file) {
                existing
            } else {
                let next = u32::try_from(paths.len()).map_err(|_| {
                    ErrorCode::Internal("Parquet scan exceeds u32 row_id file index limit")
                })?;
                paths.push(fp.file.clone());
                map.insert(fp.file.clone(), next);
                next
            };
            fp.row_id_file_index = Some(id);
            Ok(())
        };
        match &mut updated {
            ParquetPart::File(fp) | ParquetPart::FileWithDeletes { inner: fp, .. } => {
                assign(fp, &mut paths, &mut index_by_path)?;
            }
            ParquetPart::SmallFiles(files) => {
                for fp in files {
                    assign(fp, &mut paths, &mut index_by_path)?;
                }
            }
            ParquetPart::RowGroup(_) => continue,
        }
        *part_ptr = Arc::new(Box::new(updated) as Box<dyn PartInfo>);
    }
    Ok(paths)
}

/// Reconstructs the `file_id -> file_path` lookup table from `ParquetFilePart::row_id_file_index`.
pub fn extract_row_id_file_paths(parts: &[PartInfoPtr]) -> Result<Vec<String>> {
    let mut max_id: Option<u32> = None;
    let mut entries: Vec<(u32, &str)> = Vec::with_capacity(parts.len());
    for part_ptr in parts {
        let Some(pq_part) = part_ptr.as_any().downcast_ref::<ParquetPart>() else {
            continue;
        };
        match pq_part {
            ParquetPart::File(fp) | ParquetPart::FileWithDeletes { inner: fp, .. } => {
                if let Some(id) = fp.row_id_file_index {
                    max_id = Some(max_id.map_or(id, |m| m.max(id)));
                    entries.push((id, fp.file.as_str()));
                }
            }
            ParquetPart::SmallFiles(files) => {
                for fp in files {
                    if let Some(id) = fp.row_id_file_index {
                        max_id = Some(max_id.map_or(id, |m| m.max(id)));
                        entries.push((id, fp.file.as_str()));
                    }
                }
            }
            ParquetPart::RowGroup(_) => {}
        }
    }
    let Some(max_id) = max_id else {
        return Ok(Vec::new());
    };
    let len = usize::try_from(max_id)
        .ok()
        .and_then(|m| m.checked_add(1))
        .ok_or_else(|| ErrorCode::Internal("Parquet row_id_file_index overflow"))?;
    let mut paths = vec![String::new(); len];
    for (id, path) in entries {
        let slot = &mut paths[id as usize];
        if slot.is_empty() {
            *slot = path.to_string();
        }
    }
    Ok(paths)
}

/// files smaller than setting fast_read_part_bytes is small file,
/// which is load in one read, without reading its meta in advance.
/// some considerations:
/// 1. to fully utilize the IO, multiple small files are loaded in one part.
/// 2. to avoid OOM, the total size of small files in one part is limited,
///    and we need compression_ratio to estimate the uncompressed size.
fn collect_small_file_parts(
    small_files: Vec<CollectFile>,
    mut max_compression_ratio: f64,
    mut max_compressed_size: u64,
    partitions: &mut Partitions,
    stats: &mut PartStatistics,
) {
    if max_compression_ratio < 1.0 {
        // just incase
        max_compression_ratio = 1.0;
    }
    if max_compressed_size == 0 {
        // there are no large files, so we choose a default value.
        max_compressed_size = 128u64 << 20;
    }
    let num_small_files = small_files.len();
    stats.read_rows += num_small_files;
    let mut small_part = vec![];
    let mut part_size = 0;

    let total_len = small_files.len();
    let max_files = 8;

    for (i, (path, size, dedup_key, meta)) in small_files.into_iter().enumerate() {
        small_part.push((path, size, dedup_key, meta));
        stats.read_bytes += size as usize;
        part_size += size;
        let is_last = i + 1 == total_len;

        if !small_part.is_empty()
            && (part_size > max_compressed_size || small_part.len() >= max_files || is_last)
        {
            let files = small_part
                .iter()
                .cloned()
                .map(|(path, size, dedup_key, meta)| ParquetFilePart {
                    file: path,
                    compressed_size: size,
                    estimated_uncompressed_size: (size as f64 * max_compression_ratio) as u64,
                    dedup_key,
                    bucket_option: None,
                    meta,
                    non_null_fill_ids: Vec::new(),
                    file_stats: None,
                    row_id_file_index: None,
                    first_row_id: None,
                    data_sequence_number: None,
                })
                .collect::<Vec<_>>();

            partitions.partitions.push(Arc::new(
                Box::new(ParquetPart::SmallFiles(files)) as Box<dyn PartInfo>
            ));
            stats.partitions_scanned += 1;
            stats.partitions_total += 1;
            part_size = 0;
            small_part.clear();
        }
    }
}

fn collect_file_parts(
    files: Vec<CollectFile>,
    compress_ratio: f64,
    partitions: &mut Partitions,
    stats: &mut PartStatistics,
    num_columns_to_read: usize,
    total_columns_to_read: usize,
    rowgroup_hint_bytes: u64,
) {
    for (file, size, dedup_key, meta) in files.into_iter() {
        stats.read_bytes += size as usize;
        let estimated_read_rows: f64 = size as f64 / (total_columns_to_read * 8) as f64;
        let read_bytes =
            (size as f64) * (num_columns_to_read as f64) / (total_columns_to_read as f64);

        let estimated_uncompressed_size = read_bytes * compress_ratio;
        let bucket_num = size.div_ceil(rowgroup_hint_bytes) as usize;
        for bucket in 0..bucket_num {
            partitions
                .partitions
                .push(Arc::new(Box::new(ParquetPart::File(ParquetFilePart {
                    file: file.clone(),
                    compressed_size: size,
                    estimated_uncompressed_size: estimated_uncompressed_size as u64,
                    dedup_key: dedup_key.clone(),
                    bucket_option: Some((bucket, bucket_num)),
                    meta: meta.clone(),
                    non_null_fill_ids: Vec::new(),
                    file_stats: None,
                    row_id_file_index: None,
                    first_row_id: None,
                    data_sequence_number: None,
                })) as Box<dyn PartInfo>));

            stats.partitions_scanned += 1;
            stats.partitions_total += 1;
        }

        stats.read_bytes += read_bytes as usize;
        stats.read_rows += estimated_read_rows as usize;
        stats.is_exact = false;
    }
}

/// One `ParquetPart::File` per non-empty file, read row group by row group in file order.
/// The memory estimate is that of the columns read, as for the parts of a split file.
fn collect_whole_file_parts(
    files: Vec<CollectFile>,
    compression_ratio: f64,
    num_columns_to_read: usize,
    total_columns_to_read: usize,
) -> (PartStatistics, Partitions) {
    let mut partitions = Partitions::create(PartitionsShuffleKind::Mod, vec![]);
    let mut stats = PartStatistics::default();
    for (file, size, dedup_key, meta) in files.into_iter() {
        if size == 0 {
            continue;
        }
        stats.read_bytes += size as usize;
        stats.partitions_scanned += 1;
        stats.partitions_total += 1;
        partitions
            .partitions
            .push(Arc::new(Box::new(ParquetPart::File(ParquetFilePart {
                file,
                compressed_size: size,
                estimated_uncompressed_size: (size as f64
                    * compression_ratio
                    * num_columns_to_read as f64
                    / total_columns_to_read as f64)
                    as u64,
                dedup_key,
                bucket_option: None,
                meta,
                non_null_fill_ids: Vec::new(),
                file_stats: None,
                row_id_file_index: None,
                first_row_id: None,
                data_sequence_number: None,
            })) as Box<dyn PartInfo>));
    }
    stats.is_exact = false;
    (stats, partitions)
}

pub(crate) fn collect_parts(
    ctx: Arc<dyn TableContext>,
    files: Vec<CollectFile>,
    compression_ratio: f64,
    num_columns_to_read: usize,
    total_columns_to_read: usize,
) -> Result<(PartStatistics, Partitions)> {
    let mut partitions = Partitions::create(PartitionsShuffleKind::Mod, vec![]);
    let mut stats = PartStatistics::default();

    let fast_read_bytes = ctx.get_settings().get_parquet_fast_read_bytes()?;
    let rowgroup_hint_bytes = ctx.get_settings().get_parquet_rowgroup_hint_bytes()?;
    if ctx.copy_state().get_file_sort_keys().is_some() {
        // COPY with SORTED_BY_CLUSTER_KEY: one part per file, so that one source reads the whole
        // file in order and its blocks are contiguous ranges of the file.
        return Ok(collect_whole_file_parts(
            files,
            compression_ratio,
            num_columns_to_read,
            total_columns_to_read,
        ));
    }

    let mut large_files = vec![];
    let mut small_files = vec![];
    for (location, size, dedup_key, meta) in files.into_iter() {
        if size > fast_read_bytes {
            large_files.push((location, size, dedup_key, meta));
        } else if size > 0 {
            small_files.push((location, size, dedup_key, meta));
        }
    }

    collect_file_parts(
        large_files,
        compression_ratio,
        &mut partitions,
        &mut stats,
        num_columns_to_read,
        total_columns_to_read,
        rowgroup_hint_bytes,
    );

    if !small_files.is_empty() {
        let mut max_compressed_size = 0u64;
        for part in partitions.partitions.iter() {
            let p = part.as_any().downcast_ref::<ParquetPart>().unwrap();
            max_compressed_size = max_compressed_size.max(p.compressed_size());
        }

        collect_small_file_parts(
            small_files,
            compression_ratio,
            max_compressed_size,
            &mut partitions,
            &mut stats,
        );
    }

    Ok((stats, partitions))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file_part(file: &str, bucket_option: Option<(usize, usize)>) -> ParquetFilePart {
        ParquetFilePart {
            file: file.to_string(),
            compressed_size: 256 << 20,
            estimated_uncompressed_size: 1024 << 20,
            dedup_key: file.to_string(),
            bucket_option,
            meta: ParquetFileMeta::default(),
            non_null_fill_ids: Vec::new(),
            file_stats: None,
            row_id_file_index: None,
            first_row_id: None,
            data_sequence_number: None,
        }
    }

    #[test]
    fn test_assign_and_extract_row_id_file_indices_groups_bucket_splits() {
        let mut parts: Vec<PartInfoPtr> = vec![
            Arc::new(Box::new(ParquetPart::File(file_part(
                "s3://b/f0.parquet",
                Some((0, 2)),
            )))),
            Arc::new(Box::new(ParquetPart::File(file_part(
                "s3://b/f0.parquet",
                Some((1, 2)),
            )))),
            Arc::new(Box::new(ParquetPart::FileWithDeletes {
                inner: file_part("s3://b/f1.parquet", None),
                deletes: vec![],
            })),
        ];
        let assigned = assign_row_id_file_indices(&mut parts).unwrap();
        assert_eq!(assigned, vec!["s3://b/f0.parquet", "s3://b/f1.parquet"]);
        let extracted = extract_row_id_file_paths(&parts).unwrap();
        assert_eq!(extracted, assigned);
        let pruned_extract = extract_row_id_file_paths(&parts[2..]).unwrap();
        assert_eq!(pruned_extract, vec!["", "s3://b/f1.parquet"]);
    }

    #[test]
    fn test_parquet_part_hash_preserves_cache_affinity_and_spreads_buckets() {
        let plain = ParquetPart::File(file_part("s3://b/data-0.parquet", None));
        let single_bucket = ParquetPart::File(file_part("s3://b/data-0.parquet", Some((0, 1))));
        let with_deletes = ParquetPart::FileWithDeletes {
            inner: file_part("s3://b/data-0.parquet", None),
            deletes: vec![DeleteTask {
                path: "s3://b/pos-del-1.parquet".to_string(),
                ty: DeleteType::Position,
                equality_ids: vec![],
            }],
        };
        assert_eq!(plain.hash(), single_bucket.hash());
        assert_eq!(plain.hash(), with_deletes.hash());

        let bucket_0 = ParquetPart::FileWithDeletes {
            inner: file_part("s3://b/data-0.parquet", Some((0, 4))),
            deletes: vec![DeleteTask {
                path: "s3://b/pos-del-1.parquet".to_string(),
                ty: DeleteType::Position,
                equality_ids: vec![],
            }],
        };
        let bucket_1 = ParquetPart::FileWithDeletes {
            inner: file_part("s3://b/data-0.parquet", Some((1, 4))),
            deletes: vec![DeleteTask {
                path: "s3://b/pos-del-1.parquet".to_string(),
                ty: DeleteType::Position,
                equality_ids: vec![],
            }],
        };
        assert_ne!(bucket_0.hash(), bucket_1.hash());
    }
}
