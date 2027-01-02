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

//! Cross-node (`TransformIcebergWriteRoute`) and intra-node (`IcebergPartitionExchange`)
//! partition-aware write routing with adaptive concurrent hot-partition fanout.
//!
//! Small and normal partitions (`< fanout_ramp_bytes`) deterministically route to a single
//! writer node and lane across the MPP cluster (eliminating `N_nodes × N_threads` small files),
//! while hot partitions (`>= fanout_ramp_bytes`) exponentially widen their concurrent fanout
//! (`1 -> 2 -> 4 -> 8 -> 16 -> 32`) across available lanes and nodes so skewed single-partition
//! bulk loads utilize full cluster CPU & S3 upload parallelism immediately.

use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::basic::Exchange;
use databend_common_pipeline_transforms::HotPartitionTracker;
use databend_common_pipeline_transforms::append_salted_route_key_column;
use databend_common_pipeline_transforms::processors::Transform;
use databend_common_pipeline_transforms::scatter_by_partition_hashes;
use iceberg::spec::Struct as IcebergStruct;

use super::partition_batch::BoundPartitionField;
use super::partition_batch::bind_partition_fields;
use super::partition_batch::extract_partition_value;
use super::partition_batch::instantiate_partition_sources;
use super::rolling_writer::parse_target_file_size_bytes;
use crate::meta::schema::iceberg_schema_to_parquet_arrow_schema;

fn bind_table_partition_fields(table: &iceberg::table::Table) -> Result<Vec<BoundPartitionField>> {
    let metadata = table.metadata();
    let iceberg_schema = metadata.current_schema();
    let partition_spec = metadata.default_partition_spec();
    let arrow_schema = iceberg_schema_to_parquet_arrow_schema(iceberg_schema.as_ref())?;
    bind_partition_fields(
        partition_spec.as_ref(),
        iceberg_schema.as_ref(),
        &arrow_schema,
    )
}

fn hash_partition_struct(value: &IcebergStruct) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

fn compute_block_partition_hashes(
    block: &DataBlock,
    specs: &[BoundPartitionField],
) -> Result<Vec<u64>> {
    let sources = instantiate_partition_sources(specs)?;
    let num_rows = block.num_rows();
    let mut hashes = Vec::with_capacity(num_rows);
    for row_idx in 0..num_rows {
        let part_val = extract_partition_value(block, row_idx, &sources)?;
        hashes.push(hash_partition_struct(&part_val));
    }
    Ok(hashes)
}

/// Intra-node pipeline `Exchange` that routes rows of the same Iceberg partition to one local
/// `IcebergDataFileWriter` lane while salting oversized hot partitions across all lanes.
pub(crate) struct IcebergPartitionExchange {
    specs: Vec<BoundPartitionField>,
    tracker: HotPartitionTracker,
}

impl IcebergPartitionExchange {
    pub fn try_create(table: &iceberg::table::Table) -> Result<Self> {
        let specs = bind_table_partition_fields(table)?;
        let target_file_size = parse_target_file_size_bytes(table.metadata().properties());
        Ok(Self {
            specs,
            tracker: HotPartitionTracker::new(target_file_size),
        })
    }

    pub fn try_create_for_compaction(table: &iceberg::table::Table) -> Result<Self> {
        let specs = bind_table_partition_fields(table)?;
        let target_file_size = parse_target_file_size_bytes(table.metadata().properties());
        Ok(Self {
            specs,
            tracker: HotPartitionTracker::new_for_compaction(target_file_size),
        })
    }
}

impl Exchange for IcebergPartitionExchange {
    const NAME: &'static str = "IcebergPartitionExchange";

    fn partition(&self, data_block: DataBlock, n: usize) -> Result<Vec<DataBlock>> {
        if n <= 1 || data_block.is_empty() {
            let mut out = vec![DataBlock::empty(); n.max(1)];
            out[0] = data_block;
            return Ok(out);
        }
        let hashes = compute_block_partition_hashes(&data_block, &self.specs)?;
        scatter_by_partition_hashes(data_block, &hashes, &self.tracker, n)
    }
}

/// Appends an 8-byte Binary route-key column derived from the row's Iceberg `PartitionKey`
/// for cross-node `GlobalShuffle` `Exchange` in distributed `INSERT SELECT` / `CTAS`.
#[derive(Clone)]
pub struct TransformIcebergWriteRoute {
    specs: Arc<[BoundPartitionField]>,
    tracker: Arc<HotPartitionTracker>,
}

impl TransformIcebergWriteRoute {
    pub fn try_create(table: &iceberg::table::Table) -> Result<Self> {
        let specs = bind_table_partition_fields(table)?;
        let target_file_size = parse_target_file_size_bytes(table.metadata().properties());
        Ok(Self {
            specs: specs.into(),
            tracker: Arc::new(HotPartitionTracker::new(target_file_size)),
        })
    }

    pub fn try_create_for_compaction(table: &iceberg::table::Table) -> Result<Self> {
        let specs = bind_table_partition_fields(table)?;
        let target_file_size = parse_target_file_size_bytes(table.metadata().properties());
        Ok(Self {
            specs: specs.into(),
            tracker: Arc::new(HotPartitionTracker::new_for_compaction(target_file_size)),
        })
    }
}

impl Transform for TransformIcebergWriteRoute {
    const NAME: &'static str = "TransformIcebergWriteRoute";

    fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        if block.is_empty() {
            return Ok(append_salted_route_key_column(block, &[], &self.tracker));
        }
        let hashes = compute_block_partition_hashes(&block, &self.specs)?;
        Ok(append_salted_route_key_column(
            block,
            &hashes,
            &self.tracker,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_expression::FromData;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::StringType;
    use iceberg::TableCreation;
    use iceberg::TableIdent;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::NestedField;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Transform as IcebergTransform;
    use iceberg::spec::Type;
    use iceberg::spec::UnboundPartitionField;

    use super::*;

    fn test_partitioned_table(target_size: usize) -> iceberg::table::Table {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "region", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(1)
            .add_unbound_fields(vec![UnboundPartitionField {
                source_id: 2,
                field_id: None,
                name: "region".to_string(),
                transform: IcebergTransform::Identity,
            }])
            .unwrap()
            .build()
            .unwrap();
        let creation = TableCreation::builder()
            .name("t".to_string())
            .location("memory:///t".to_string())
            .schema(schema)
            .partition_spec(spec)
            .properties(HashMap::from([(
                "write.target-file-size-bytes".to_string(),
                target_size.to_string(),
            )]))
            .build();
        let metadata = TableMetadataBuilder::from_table_creation(creation)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .metadata(metadata)
            .file_io(FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap()
    }

    #[test]
    fn test_partition_exchange_groups_distinct_partitions_and_salts_hot_partitions() {
        let table = test_partitioned_table(16 << 20);
        let exchange = IcebergPartitionExchange::try_create(&table).unwrap();

        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![1, 2, 3, 4]),
            StringType::from_data(vec!["BR", "AR", "BR", "AR"]),
        ]);
        let lanes = exchange.partition(block, 4).unwrap();
        let non_empty: Vec<&DataBlock> = lanes.iter().filter(|b| !b.is_empty()).collect();
        // All "BR" rows stay together and all "AR" rows stay together.
        assert!(non_empty.len() <= 2);
        let total_rows: usize = lanes.iter().map(DataBlock::num_rows).sum();
        assert_eq!(total_rows, 4);

        // Small partitions (< 8 MiB ramp for 16 MiB target) stay pinned to 1 deterministic lane,
        // while hot partitions widen concurrent fanout (2 -> 4) across consecutive blocks.
        let tracker = HotPartitionTracker::new(16 << 20);
        let base = tracker.select_lane(7, 4 << 20, 4);
        let still_base = tracker.select_lane(7, 4 << 20, 4);
        assert_eq!(base, still_base);
        // Now total_bytes == 8 MiB (`fanout = 2`): consecutive blocks spray across 2 lanes concurrently.
        let slot0 = tracker.select_lane(7, 4 << 20, 4);
        let slot1 = tracker.select_lane(7, 16 << 20, 4);
        assert_eq!(slot0, base);
        assert_eq!(slot1, (base + 1) % 4);
        // Now total_bytes >= 24 MiB (`fanout = 4`): consecutive blocks spray across all 4 lanes.
        let seen: std::collections::HashSet<usize> =
            (0..4).map(|_| tracker.select_lane(7, 1 << 20, 4)).collect();
        assert_eq!(seen.len(), 4);
    }
}
