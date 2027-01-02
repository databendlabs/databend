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

//! Iceberg column NDV derivation from Puffin `TableMetadata` statistics (`apache-datasketches-theta-v1`)
//! and manifest discrete-domain / compressed-entropy bounds.

use std::collections::HashMap;
use std::collections::HashSet;

use databend_common_statistics::NdvEstimate;
use iceberg::spec::Snapshot;
use iceberg::spec::StatisticsFile;
use iceberg::spec::TableMetadata;

const PUFFIN_NDV_PROP: &str = "ndv";
/// Maximum domain-to-row ratio for treating a finite discrete integer/date domain with non-trivial
/// compressed byte density as a bounded-stride key domain (e.g. stride-4 surrogate keys or sequence
/// IDs with gaps) rather than dropping to an unquantified `upper_bound` cliff at `domain == rows + 1`.
const MAX_DISCRETE_STRIDE_RATIO: f64 = 16.0;
/// Minimum compressed Parquet bytes per non-NULL row required to rule out low-entropy RLE / constant
/// columns carrying two distant outlier values.
const MIN_COMPRESSED_BYTES_PER_ROW: f64 = 0.25;
/// Distinct-to-row prior for strided discrete keys (`upper < domain <= 16 * non_null_rows`) without
/// Puffin sketches. Avoids both the `upper_only` cliff (`L * R / 5`) and falsely asserting `100%`
/// primary-key uniqueness on `1:N` foreign-key fact columns.
const STRIDED_KEY_DISTINCT_RATIO: f64 = 1.0 / 3.0;

fn parse_snapshot_total_records(snapshot: &Snapshot) -> Option<u64> {
    snapshot
        .summary()
        .additional_properties
        .get("total-records")
        .and_then(|v| v.parse::<u64>().ok())
}

fn collect_ndvs_from_stats_file(stats_file: &StatisticsFile) -> HashMap<i32, u64> {
    let mut out = HashMap::new();
    for blob in &stats_file.blob_metadata {
        if blob.fields.len() != 1 {
            continue;
        }
        if let Some(ndv) = blob
            .properties
            .get(PUFFIN_NDV_PROP)
            .and_then(|raw| raw.parse::<u64>().ok())
            .filter(|&v| v > 0)
        {
            let field_id = blob.fields[0];
            out.entry(field_id)
                .and_modify(|prev: &mut u64| *prev = (*prev).max(ndv))
                .or_insert(ndv);
        }
    }
    out
}

/// Extracts per-column Puffin NDV estimates from `TableMetadata` for `target_snapshot` (or its
/// nearest ancestor snapshot with registered Puffin statistics, linearly scaled when the table grew
/// without row-level deletes).
pub(crate) fn extract_puffin_ndvs(
    metadata: &TableMetadata,
    target_snapshot: &Snapshot,
    current_record_count: u64,
    has_delete_files: bool,
) -> HashMap<i32, u64> {
    if let Some(stats_file) = metadata.statistics_for_snapshot(target_snapshot.snapshot_id()) {
        let ndvs = collect_ndvs_from_stats_file(stats_file);
        if !ndvs.is_empty() {
            return ndvs;
        }
    }

    if has_delete_files {
        return HashMap::new();
    }

    let mut visited = HashSet::new();
    let mut cursor = target_snapshot.parent_snapshot_id();
    while let Some(parent_id) = cursor {
        if !visited.insert(parent_id) {
            break;
        }
        let Some(parent_snap) = metadata.snapshot_by_id(parent_id) else {
            break;
        };
        if let Some(stats_file) = metadata.statistics_for_snapshot(parent_id) {
            let mut ndvs = collect_ndvs_from_stats_file(stats_file);
            if !ndvs.is_empty() {
                if let Some(base_rows) =
                    parse_snapshot_total_records(parent_snap).filter(|&r| r > 0)
                    && current_record_count > base_rows
                {
                    let scale = current_record_count as f64 / base_rows as f64;
                    for val in ndvs.values_mut() {
                        *val = ((*val as f64) * scale).round() as u64;
                    }
                }
                return ndvs;
            }
        }
        cursor = parent_snap.parent_snapshot_id();
    }

    HashMap::new()
}

/// Derives [`NdvEstimate`] for an Iceberg primitive column while respecting all
/// `BasicColumnStatistics` structural invariants (`0 <= expected <= upper <= min(non_null, domain)`).
pub(crate) fn derive_column_ndv(
    domain: f64,
    upper: f64,
    non_null_rows: u64,
    compressed_bytes: u64,
    explicit_point: Option<f64>,
) -> NdvEstimate {
    if upper <= 0.0 {
        return NdvEstimate::exact(0.0);
    }
    if let Some(point) = explicit_point.filter(|p| p.is_finite() && *p > 0.0) {
        return NdvEstimate::new(point.clamp(1.0, upper), upper);
    }
    if domain <= upper {
        return NdvEstimate::exact(domain);
    }
    if domain.is_finite()
        && non_null_rows > 0
        && domain <= MAX_DISCRETE_STRIDE_RATIO * (non_null_rows as f64)
        && (compressed_bytes as f64) >= MIN_COMPRESSED_BYTES_PER_ROW * (non_null_rows as f64)
    {
        let point = (upper * STRIDED_KEY_DISTINCT_RATIO).clamp(1.0, upper);
        return NdvEstimate::new(point, upper);
    }
    NdvEstimate::upper_bound(upper).bound(upper)
}

#[cfg(test)]
mod tests {
    use iceberg::spec::BlobMetadata;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::NestedField;
    use iceberg::spec::Operation;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::Snapshot;
    use iceberg::spec::SortOrder;
    use iceberg::spec::Summary;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type;
    use iceberg::spec::UnboundPartitionSpec;

    use super::*;

    #[test]
    fn test_derive_column_ndv_handles_puffin_stride_and_low_entropy() {
        // Dense discrete domain: exact(domain).
        assert_eq!(
            derive_column_ndv(50.0, 50.0, 100, 0, None),
            NdvEstimate::exact(50.0)
        );
        // Puffin point NDV clamped within structural upper bound.
        assert_eq!(
            derive_column_ndv(1_000_000.0, 1_000.0, 1_000, 4_000, Some(420.0)),
            NdvEstimate::new(420.0, 1_000.0)
        );
        // Stride-4 surrogate key (e.g. 4.5M rows spanning 1..18M, ~4 B/row): avoids both the
        // `upper_only` cliff and falsely asserting 100% PK uniqueness on 1:N child FK columns.
        assert_eq!(
            derive_column_ndv(18_000_000.0, 4_500_000.0, 4_500_000, 18_000_000, None),
            NdvEstimate::new(1_500_000.0, 4_500_000.0)
        );
        // Low-entropy RLE / unknown-size column (0 B/row or < 0.25 B/row) stays upper_only.
        assert_eq!(
            derive_column_ndv(400.0, 100.0, 100, 0, None),
            NdvEstimate::upper_bound(100.0)
        );
        assert_eq!(
            derive_column_ndv(40_000.0, 10_000.0, 10_000, 128, None),
            NdvEstimate::upper_bound(10_000.0)
        );
        // Unbounded string / wide random ID domain (> 16x rows) stays upper_only.
        assert_eq!(
            derive_column_ndv(f64::MAX, 1_000.0, 1_000, 8_000, None),
            NdvEstimate::upper_bound(1_000.0)
        );
        assert_eq!(
            derive_column_ndv(1_000_000.0, 1_000.0, 1_000, 8_000, None),
            NdvEstimate::upper_bound(1_000.0)
        );
    }

    #[test]
    fn test_extract_puffin_ndvs_reads_current_and_ancestor_snapshots() {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "k", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "s", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();

        let snap1 = Snapshot::builder()
            .with_snapshot_id(10)
            .with_sequence_number(1)
            .with_timestamp_ms(1_000)
            .with_manifest_list("s3://b/snap-10.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from([(
                    "total-records".to_string(),
                    "1000".to_string(),
                )]),
            })
            .with_schema_id(0)
            .build();

        let snap2 = Snapshot::builder()
            .with_snapshot_id(20)
            .with_parent_snapshot_id(Some(10))
            .with_sequence_number(2)
            .with_timestamp_ms(2_000)
            .with_manifest_list("s3://b/snap-20.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from([(
                    "total-records".to_string(),
                    "2000".to_string(),
                )]),
            })
            .with_schema_id(0)
            .build();

        let stats_file = StatisticsFile {
            snapshot_id: 10,
            statistics_path: "s3://b/stats-10.puffin".to_string(),
            file_size_in_bytes: 512,
            file_footer_size_in_bytes: 64,
            key_metadata: None,
            blob_metadata: vec![BlobMetadata {
                r#type: "apache-datasketches-theta-v1".to_string(),
                snapshot_id: 10,
                sequence_number: 1,
                fields: vec![1],
                properties: HashMap::from([("ndv".to_string(), "250".to_string())]),
            }],
        };

        let metadata = TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::builder().build(),
            SortOrder::unsorted_order(),
            "s3://b/tbl".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .add_snapshot(snap1.clone())
        .unwrap()
        .add_snapshot(snap2.clone())
        .unwrap()
        .set_statistics(stats_file)
        .build()
        .unwrap()
        .metadata;

        let exact = extract_puffin_ndvs(&metadata, &snap1, 1000, false);
        assert_eq!(exact.get(&1), Some(&250));

        // Ancestor extrapolation scales 250 * (2000 / 1000) = 500 when no deletes exist.
        let extrapolated = extract_puffin_ndvs(&metadata, &snap2, 2000, false);
        assert_eq!(extrapolated.get(&1), Some(&500));

        // Intervening delete files disable ancestor Puffin extrapolation.
        let with_deletes = extract_puffin_ndvs(&metadata, &snap2, 2000, true);
        assert!(with_deletes.is_empty());
    }
}
