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

//! Native Apache Iceberg `ANALYZE TABLE` Puffin v1 `StatisticsFile` writer and catalog committer.
//!
//! Writes spec-compliant Puffin v1 files (`<table_location>/metadata/<snapshot_id>-<uuid>.stats`)
//! containing `apache-datasketches-theta-v1` Compact Ordered Theta Sketch v3 blobs alongside
//! `"ndv"` properties for each analyzed primitive column, and commits [`TableUpdate::SetStatistics`]
//! so [`crate::meta::ndv::extract_puffin_ndvs`] immediately supplies accurate distinct counts to
//! Cascades CBO without reading the `.stats` file during query planning.

use std::collections::HashMap;

use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use iceberg::TableRequirement;
use iceberg::TableUpdate;
use iceberg::io::FileIO;
use iceberg::puffin::Blob;
use iceberg::puffin::CREATED_BY_PROPERTY;
use iceberg::puffin::CompressionCodec;
use iceberg::puffin::PuffinReader;
use iceberg::puffin::PuffinWriter;
use iceberg::spec::BlobMetadata;
use iceberg::spec::PrimitiveType;
use iceberg::spec::StatisticsFile;
use iceberg::spec::Type as IcebergType;
use uuid::Uuid;

use crate::IcebergTable;
use crate::catalog::commit_client::CatalogInfoCommitBackend;
use crate::catalog::commit_client::IcebergCommitBackend;
use crate::meta::cache::evict_table_cache_cluster;
use crate::meta::cache::invalidate_table_statistics;

pub const APACHE_DATASKETCHES_THETA_V1: &str = "apache-datasketches-theta-v1";
const PUFFIN_NDV_PROP: &str = "ndv";
const PUFFIN_HEADER_MAGIC_LEN: u64 = 4;
/// Default DataSketches seed (`9001`) 16-bit MurmurHash3 seed hash (`0x93CC`).
const DEFAULT_THETA_SEED_HASH: u16 = 0x93CC;
const MAX_THETA_LONG: u64 = i64::MAX as u64;
const THETA_RETAINED_ENTRIES_CAP: u64 = 64;

/// Top-level primitive Iceberg column eligible for Puffin NDV statistics collection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergAnalyzeColumnSpec {
    pub field_id: i32,
    pub column_name: String,
}

/// Encodes an Apache DataSketches Compact Ordered Theta Sketch (`ser_ver = 3`, `family_id = 3`,
/// seed `9001`) binary payload whose DataSketches `getEstimate()` matches `ndv`.
pub(crate) fn encode_compact_theta_sketch_v3(ndv: u64) -> Vec<u8> {
    // Flags: READ_ONLY (1<<1) | COMPACT (1<<3) | ORDERED (1<<4) = 0x1A;
    // EMPTY (1<<2) = 0x04; SINGLE_ITEM (1<<5) = 0x20.
    if ndv == 0 {
        let mut out = Vec::with_capacity(8);
        out.extend_from_slice(&[1, 3, 3, 0, 0, 0x1E]);
        out.extend_from_slice(&DEFAULT_THETA_SEED_HASH.to_le_bytes());
        return out;
    }

    if ndv == 1 {
        let mut out = Vec::with_capacity(16);
        out.extend_from_slice(&[1, 3, 3, 0, 0, 0x3A]);
        out.extend_from_slice(&DEFAULT_THETA_SEED_HASH.to_le_bytes());
        let single_hash: u64 = (MAX_THETA_LONG / 2).max(1);
        out.extend_from_slice(&single_hash.to_le_bytes());
        return out;
    }

    if ndv <= THETA_RETAINED_ENTRIES_CAP {
        let cur_count = ndv as u32;
        let mut out = Vec::with_capacity(16 + (ndv as usize) * 8);
        out.extend_from_slice(&[2, 3, 3, 0, 0, 0x1A]);
        out.extend_from_slice(&DEFAULT_THETA_SEED_HASH.to_le_bytes());
        out.extend_from_slice(&cur_count.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        let stride = (MAX_THETA_LONG / (ndv + 1)).max(1);
        for i in 1..=ndv {
            let h = i.saturating_mul(stride).min(MAX_THETA_LONG - (ndv - i) - 1);
            out.extend_from_slice(&h.to_le_bytes());
        }
        return out;
    }

    let retained = THETA_RETAINED_ENTRIES_CAP;
    let ratio = (retained as f64) / (ndv as f64);
    let theta_long =
        ((ratio * (MAX_THETA_LONG as f64)).round() as u64).clamp(retained + 1, MAX_THETA_LONG);
    let mut out = Vec::with_capacity(24 + (retained as usize) * 8);
    out.extend_from_slice(&[3, 3, 3, 0, 0, 0x1A]);
    out.extend_from_slice(&DEFAULT_THETA_SEED_HASH.to_le_bytes());
    out.extend_from_slice(&(retained as u32).to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&theta_long.to_le_bytes());

    let stride = ((theta_long - 1) / (retained + 1)).max(1);
    let mut prev = 0u64;
    for i in 1..=retained {
        let candidate = i.saturating_mul(stride);
        let max_allowed = theta_long - 1 - (retained - i);
        let h = candidate.max(prev + 1).min(max_allowed);
        prev = h;
        out.extend_from_slice(&h.to_le_bytes());
    }
    out
}

/// Writes an uncompressed Apache Iceberg Puffin v1 statistics file to
/// `<table_location>/metadata/<snapshot_id>-<uuid>.stats` and returns its [`StatisticsFile`]
/// descriptor verified via [`PuffinReader`].
pub(crate) async fn write_puffin_statistics_file(
    file_io: &FileIO,
    table_location: &str,
    snapshot_id: i64,
    sequence_number: i64,
    column_ndvs: &[(i32, u64)],
) -> Result<StatisticsFile> {
    let base_loc = table_location.trim_end_matches('/');
    let stats_uuid = Uuid::new_v4();
    let stats_path = format!("{base_loc}/metadata/{snapshot_id}-{stats_uuid}.stats");
    let output_file = file_io.new_output(&stats_path).map_err(|e| {
        ErrorCode::StorageOther(format!(
            "Failed to open Iceberg Puffin statistics output '{stats_path}': {e:?}"
        ))
    })?;

    let file_props = HashMap::from([(CREATED_BY_PROPERTY.to_string(), "Databend".to_string())]);
    let mut writer = PuffinWriter::new(&output_file, file_props, false)
        .await
        .map_err(|e| {
            ErrorCode::StorageOther(format!(
                "Failed to initialize PuffinWriter for '{stats_path}': {e:?}"
            ))
        })?;

    let mut sorted_ndvs = column_ndvs.to_vec();
    sorted_ndvs.sort_unstable_by_key(|(field_id, _)| *field_id);
    sorted_ndvs.dedup_by_key(|(field_id, _)| *field_id);

    for (field_id, ndv) in sorted_ndvs {
        if ndv == 0 {
            continue;
        }
        let sketch_bytes = encode_compact_theta_sketch_v3(ndv);
        let props = HashMap::from([(PUFFIN_NDV_PROP.to_string(), ndv.to_string())]);
        let blob = Blob::builder()
            .r#type(APACHE_DATASKETCHES_THETA_V1.to_string())
            .fields(vec![field_id])
            .snapshot_id(snapshot_id)
            .sequence_number(sequence_number)
            .data(sketch_bytes)
            .properties(props)
            .build();
        writer
            .add(blob, CompressionCodec::None)
            .await
            .map_err(|e| {
                ErrorCode::StorageOther(format!(
                    "Failed to write Puffin statistics blob for field {field_id} to '{stats_path}': {e:?}"
                ))
            })?;
    }

    writer.close().await.map_err(|e| {
        ErrorCode::StorageOther(format!(
            "Failed to finalize Iceberg Puffin statistics file '{stats_path}': {e:?}"
        ))
    })?;

    let input_file = file_io.new_input(&stats_path).map_err(|e| {
        ErrorCode::StorageOther(format!(
            "Failed to open finalized Puffin statistics file '{stats_path}': {e:?}"
        ))
    })?;
    let file_size = input_file
        .metadata()
        .await
        .map_err(|e| {
            ErrorCode::StorageOther(format!(
                "Failed to stat finalized Puffin statistics file '{stats_path}': {e:?}"
            ))
        })?
        .size;
    let reader = PuffinReader::new(input_file);
    let puffin_meta = reader.file_metadata().await.map_err(|e| {
        ErrorCode::StorageOther(format!(
            "Failed to read finalized Puffin footer '{stats_path}': {e:?}"
        ))
    })?;

    let blobs_end = puffin_meta
        .blobs()
        .last()
        .map_or(PUFFIN_HEADER_MAGIC_LEN, |b| b.offset() + b.length());
    let footer_size = file_size.checked_sub(blobs_end).ok_or_else(|| {
        ErrorCode::Internal(format!(
            "Invalid Puffin statistics file '{stats_path}': size {file_size} < blobs_end {blobs_end}"
        ))
    })?;

    let blob_metadata = puffin_meta
        .blobs()
        .iter()
        .map(|b| BlobMetadata {
            r#type: b.blob_type().to_string(),
            snapshot_id: b.snapshot_id(),
            sequence_number: b.sequence_number(),
            fields: b.fields().to_vec(),
            properties: b.properties().clone(),
        })
        .collect();

    Ok(StatisticsFile {
        snapshot_id,
        statistics_path: stats_path,
        file_size_in_bytes: i64::try_from(file_size)
            .map_err(|_| ErrorCode::Internal("Puffin statistics file size exceeds i64"))?,
        file_footer_size_in_bytes: i64::try_from(footer_size)
            .map_err(|_| ErrorCode::Internal("Puffin statistics footer size exceeds i64"))?,
        key_metadata: None,
        blob_metadata,
    })
}

impl IcebergTable {
    /// Returns all top-level primitive columns eligible for `ANALYZE TABLE` NDV collection.
    pub fn analyzable_columns(&self) -> Result<Vec<IcebergAnalyzeColumnSpec>> {
        if self.snapshot_id.is_some() {
            return Err(ErrorCode::TableEngineNotSupported(
                "ANALYZE TABLE is not supported on a time-travel Iceberg table snapshot"
                    .to_string(),
            ));
        }
        let current_schema = self.table.metadata().current_schema();
        let mut cols = Vec::new();
        for field in current_schema.as_struct().fields() {
            let IcebergType::Primitive(prim_ty) = field.field_type.as_ref() else {
                continue;
            };
            if matches!(prim_ty, PrimitiveType::Variant) {
                continue;
            }
            cols.push(IcebergAnalyzeColumnSpec {
                field_id: field.id,
                column_name: field.name.clone(),
            });
        }
        Ok(cols)
    }

    /// Writes an Apache Iceberg Puffin v1 statistics file for `expected_snapshot_id` and commits
    /// [`TableUpdate::SetStatistics`] to the Iceberg catalog.
    pub async fn commit_analyzed_column_ndvs(
        &self,
        expected_snapshot_id: i64,
        column_ndvs: Vec<(i32, u64)>,
    ) -> Result<()> {
        if self.snapshot_id.is_some() {
            return Err(ErrorCode::TableEngineNotSupported(
                "ANALYZE TABLE is not supported on a time-travel Iceberg table snapshot"
                    .to_string(),
            ));
        }
        let catalog = self.catalog().clone();
        let catalog_info = self.get_table_info().catalog_info.clone();
        let bound_uuid = self.table.metadata().uuid();
        let db_name = self.table.identifier().namespace().to_url_string();
        let table_name = self.table.identifier().name().to_string();

        GlobalQueryRuntime::run("IcebergTable::commit_analyzed_column_ndvs", async move {
            let latest = Self::load_iceberg_table(catalog, &db_name, &table_name).await?;
            let meta = latest.metadata();
            if meta.uuid() != bound_uuid {
                return Err(ErrorCode::UnknownTable(format!(
                    "Iceberg table '{db_name}.{table_name}' was dropped and recreated during ANALYZE TABLE"
                )));
            }
            let Some(target_snap) = meta.snapshot_by_id(expected_snapshot_id) else {
                return Ok(());
            };
            let stats_file = write_puffin_statistics_file(
                latest.file_io(),
                meta.location(),
                expected_snapshot_id,
                target_snap.sequence_number(),
                &column_ndvs,
            )
            .await?;

            if stats_file.blob_metadata.is_empty() {
                return Ok(());
            }

            let requirements = vec![TableRequirement::UuidMatch { uuid: meta.uuid() }];
            let updates = vec![TableUpdate::SetStatistics {
                statistics: stats_file,
            }];
            let committer = CatalogInfoCommitBackend(catalog_info.clone());
            committer
                .commit_updates(&latest, requirements, updates)
                .await?;
            invalidate_table_statistics(bound_uuid);
            evict_table_cache_cluster(&catalog_info, &db_name, &table_name).await;
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::NestedField;
    use iceberg::spec::Operation;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::Schema;
    use iceberg::spec::Snapshot;
    use iceberg::spec::SortOrder;
    use iceberg::spec::Summary;
    use iceberg::spec::TableMetadataBuilder;

    use super::*;
    use crate::meta::ndv::extract_puffin_ndvs;

    fn decode_theta_sketch_estimate(bytes: &[u8]) -> f64 {
        assert!(bytes.len() >= 8);
        let preamble_longs = bytes[0];
        let ser_ver = bytes[1];
        let family_id = bytes[2];
        let flags = bytes[5];
        let seed_hash = u16::from_le_bytes([bytes[6], bytes[7]]);
        assert_eq!(ser_ver, 3);
        assert_eq!(family_id, 3);
        assert_eq!(seed_hash, DEFAULT_THETA_SEED_HASH);

        if (flags & 0x04) != 0 {
            return 0.0;
        }
        if preamble_longs == 1 && (flags & 0x20) != 0 {
            assert_eq!(bytes.len(), 16);
            return 1.0;
        }
        let count = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
        if preamble_longs == 2 {
            assert_eq!(bytes.len(), 16 + count * 8);
            return count as f64;
        }
        assert_eq!(preamble_longs, 3);
        assert_eq!(bytes.len(), 24 + count * 8);
        let theta_long = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        let mut prev = 0u64;
        for i in 0..count {
            let off = 24 + i * 8;
            let h = u64::from_le_bytes(bytes[off..off + 8].try_into().unwrap());
            assert!(h > prev && h < theta_long);
            prev = h;
        }
        (count as f64) / ((theta_long as f64) / (MAX_THETA_LONG as f64))
    }

    #[tokio::test]
    async fn test_write_puffin_statistics_file_and_theta_sketch_roundtrip_into_ndv_extractor() {
        for &expected_ndv in &[0u64, 1, 17, 64, 1_500, 3_015_000] {
            let sketch = encode_compact_theta_sketch_v3(expected_ndv);
            let est = decode_theta_sketch_estimate(&sketch);
            if expected_ndv <= 64 {
                assert_eq!(est.round() as u64, expected_ndv);
            } else {
                let rel_err = ((est - expected_ndv as f64).abs()) / (expected_ndv as f64);
                assert!(rel_err < 1e-6, "ndv={expected_ndv}, est={est}");
            }
        }

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let stats_file = write_puffin_statistics_file(&file_io, "memory:///wh/db/t", 42, 7, &[
            (2, 85_000),
            (1, 3_000_000),
            (3, 0),
        ])
        .await
        .unwrap();

        assert_eq!(stats_file.snapshot_id, 42);
        assert!(stats_file.file_size_in_bytes > stats_file.file_footer_size_in_bytes);
        assert!(stats_file.file_footer_size_in_bytes > 16);
        assert_eq!(stats_file.blob_metadata.len(), 2);
        assert_eq!(stats_file.blob_metadata[0].fields, vec![1]);
        assert_eq!(stats_file.blob_metadata[1].fields, vec![2]);

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "item_id", IcebergType::Primitive(PrimitiveType::Long))
                    .into(),
                NestedField::optional(2, "seller_id", IcebergType::Primitive(PrimitiveType::Long))
                    .into(),
                NestedField::optional(3, "empty_col", IcebergType::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();
        let snap = Snapshot::builder()
            .with_snapshot_id(42)
            .with_sequence_number(7)
            .with_timestamp_ms(1_000)
            .with_manifest_list("memory:///wh/db/t/metadata/snap-42.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from([(
                    "total-records".to_string(),
                    "3000000".to_string(),
                )]),
            })
            .with_schema_id(0)
            .with_row_range(0, 3_000_000)
            .build();
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///wh/db/t".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .add_snapshot(snap.clone())
        .unwrap()
        .set_statistics(stats_file)
        .build()
        .unwrap()
        .metadata;

        let extracted = extract_puffin_ndvs(&metadata, &snap, 3_000_000, true);
        assert_eq!(extracted.get(&1), Some(&3_000_000));
        assert_eq!(extracted.get(&2), Some(&85_000));
        assert!(!extracted.contains_key(&3));
    }
}
