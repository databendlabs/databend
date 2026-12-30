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
//! partition-aware write routing with hot-partition stripe salting.
//!
//! Small and normal partitions (`< target_file_size`) deterministically route to a single
//! writer node and lane across the MPP cluster (eliminating `N_nodes × N_threads` small files),
//! while hot partitions exceeding `target_file_size` automatically rotate in `target_file_size / 4`
//! stripes across all available lanes/nodes so skewed bulk loads utilize full cluster parallelism.

use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::BinaryType;
use databend_common_pipeline::basic::Exchange;
use databend_common_pipeline_transforms::processors::Transform;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::PrimitiveType;
use iceberg::spec::Struct as IcebergStruct;
use iceberg::spec::Transform as IcebergTransform;
use iceberg::transform::create_transform_function;
use parking_lot::RwLock;

use super::partition_batch::PartitionSource;
use super::partition_batch::extract_partition_value;
use super::rolling_writer::parse_target_file_size_bytes;

const MAX_TRACKED_PARTITIONS: usize = 4096;
const MIN_SALT_STRIPE_BYTES: u64 = 16 << 20;

#[derive(Clone)]
enum PartitionFieldSpec {
    Void,
    Column {
        column_index: usize,
        transform: IcebergTransform,
        source_type: PrimitiveType,
    },
}

impl PartitionFieldSpec {
    fn to_source(&self) -> Result<PartitionSource> {
        match self {
            PartitionFieldSpec::Void => Ok(PartitionSource::Void),
            PartitionFieldSpec::Column {
                column_index,
                transform,
                source_type,
            } => {
                let func = create_transform_function(transform).map_err(|err| {
                    ErrorCode::TableEngineNotSupported(format!(
                        "Iceberg partition transform '{transform}' is not supported: {err}"
                    ))
                })?;
                Ok(PartitionSource::Column {
                    column_index: *column_index,
                    transform: func,
                    source_type: source_type.clone(),
                })
            }
        }
    }
}

fn bind_partition_field_specs(table: &iceberg::table::Table) -> Result<Vec<PartitionFieldSpec>> {
    let metadata = table.metadata();
    let iceberg_schema = metadata.current_schema();
    let partition_spec = metadata.default_partition_spec();
    let arrow_schema = schema_to_arrow_schema(iceberg_schema.as_ref()).map_err(|err| {
        ErrorCode::Internal(format!(
            "Failed to convert iceberg schema to arrow: {err:?}"
        ))
    })?;

    let mut specs = Vec::with_capacity(partition_spec.fields().len());
    for field in partition_spec.fields() {
        if matches!(field.transform, IcebergTransform::Void) {
            specs.push(PartitionFieldSpec::Void);
            continue;
        }
        let schema_field = iceberg_schema.field_by_id(field.source_id).ok_or_else(|| {
            ErrorCode::Internal(format!(
                "Partition source field {} not found in schema",
                field.source_id
            ))
        })?;
        let field_name = &schema_field.name;
        let col_idx = arrow_schema
            .fields()
            .iter()
            .position(|f| f.name() == field_name)
            .ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "Partition column {field_name} not found in arrow schema"
                ))
            })?;
        let source_type = match schema_field.field_type.as_ref() {
            iceberg::spec::Type::Primitive(primitive) => primitive.clone(),
            _ => {
                return Err(ErrorCode::TableEngineNotSupported(format!(
                    "Iceberg partition source column '{field_name}' is not a primitive type"
                )));
            }
        };
        let _ = create_transform_function(&field.transform).map_err(|err| {
            ErrorCode::TableEngineNotSupported(format!(
                "Iceberg partition transform '{}' on column '{field_name}' is not supported: {err}",
                field.transform
            ))
        })?;
        specs.push(PartitionFieldSpec::Column {
            column_index: col_idx,
            transform: field.transform,
            source_type,
        });
    }
    Ok(specs)
}

fn hash_partition_struct(value: &IcebergStruct) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

fn compute_block_partition_hashes(
    block: &DataBlock,
    specs: &[PartitionFieldSpec],
) -> Result<Vec<u64>> {
    let sources: Vec<PartitionSource> = specs
        .iter()
        .map(PartitionFieldSpec::to_source)
        .collect::<Result<_>>()?;
    let num_rows = block.num_rows();
    let mut hashes = Vec::with_capacity(num_rows);
    for row_idx in 0..num_rows {
        let part_val = extract_partition_value(block, row_idx, &sources)?;
        hashes.push(hash_partition_struct(&part_val));
    }
    Ok(hashes)
}

#[derive(Default)]
struct PartitionSaltState {
    total_bytes: AtomicU64,
    stripe_bytes: AtomicU64,
    step: AtomicU64,
}

struct HotPartitionTracker {
    partitions: RwLock<HashMap<u64, PartitionSaltState>>,
    salt_threshold_bytes: u64,
    salt_stripe_bytes: u64,
}

impl HotPartitionTracker {
    fn new(target_file_size_bytes: usize) -> Self {
        let threshold = (target_file_size_bytes as u64).max(MIN_SALT_STRIPE_BYTES);
        let stripe = (threshold / 4).max(MIN_SALT_STRIPE_BYTES);
        Self {
            partitions: RwLock::new(HashMap::new()),
            salt_threshold_bytes: threshold,
            salt_stripe_bytes: stripe,
        }
    }

    fn step_for(&self, hash: u64, bytes: u64) -> u64 {
        let advance = |state: &PartitionSaltState| -> u64 {
            let prev = state.total_bytes.fetch_add(bytes, Ordering::Relaxed);
            let salt_start = self
                .salt_threshold_bytes
                .saturating_add(self.salt_stripe_bytes);
            if prev < salt_start {
                return 0;
            }
            if bytes >= self.salt_stripe_bytes {
                state.step.fetch_add(1, Ordering::Relaxed) + 1
            } else {
                let prev_stripe = state.stripe_bytes.fetch_add(bytes, Ordering::Relaxed);
                let next_stripe = prev_stripe.saturating_add(bytes);
                if next_stripe >= self.salt_stripe_bytes {
                    let _ = state.stripe_bytes.compare_exchange(
                        next_stripe,
                        next_stripe % self.salt_stripe_bytes,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    );
                    state.step.fetch_add(1, Ordering::Relaxed) + 1
                } else {
                    state.step.load(Ordering::Relaxed)
                }
            }
        };

        if let Some(state) = self.partitions.read().get(&hash) {
            return advance(state);
        }

        let mut map = self.partitions.write();
        if map.len() >= MAX_TRACKED_PARTITIONS && !map.contains_key(&hash) {
            let cutoff = self.salt_threshold_bytes / 2;
            map.retain(|_, st| st.total_bytes.load(Ordering::Relaxed) >= cutoff);
            if map.len() >= MAX_TRACKED_PARTITIONS {
                map.clear();
            }
        }
        let state = map.entry(hash).or_default();
        advance(state)
    }

    fn select_lane(&self, hash: u64, bytes: u64, n: usize) -> usize {
        let base_lane = (hash % n as u64) as usize;
        if n <= 1 {
            return base_lane;
        }
        let step = self.step_for(hash, bytes);
        ((base_lane as u64).wrapping_add(step) % (n as u64)) as usize
    }

    fn salted_hash(&self, hash: u64, bytes: u64) -> u64 {
        let step = self.step_for(hash, bytes);
        if step == 0 {
            hash
        } else {
            hash ^ step.wrapping_mul(0x9E37_79B9_7F4A_7C15)
        }
    }
}

/// Intra-node pipeline `Exchange` that routes rows of the same Iceberg partition to one local
/// `IcebergDataFileWriter` lane while salting oversized hot partitions across all lanes.
pub(crate) struct IcebergPartitionExchange {
    specs: Vec<PartitionFieldSpec>,
    tracker: HotPartitionTracker,
}

impl IcebergPartitionExchange {
    pub fn try_create(table: &iceberg::table::Table) -> Result<Self> {
        let specs = bind_partition_field_specs(table)?;
        let target_file_size = parse_target_file_size_bytes(table.metadata().properties());
        Ok(Self {
            specs,
            tracker: HotPartitionTracker::new(target_file_size),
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
        let first_hash = hashes[0];
        let block_bytes = data_block.memory_size() as u64;
        if hashes.iter().all(|&h| h == first_hash) {
            let lane = self.tracker.select_lane(first_hash, block_bytes, n);
            let mut out = vec![DataBlock::empty(); n];
            out[lane] = data_block;
            return Ok(out);
        }

        let num_rows = hashes.len() as u64;
        let mut counts: HashMap<u64, u64> = HashMap::new();
        for &h in &hashes {
            *counts.entry(h).or_insert(0) += 1;
        }
        let mut lane_by_hash: HashMap<u64, u64> = HashMap::with_capacity(counts.len());
        for (h, count) in counts {
            let part_bytes = ((block_bytes as u128 * count as u128) / num_rows as u128) as u64;
            let lane = self.tracker.select_lane(h, part_bytes.max(1), n) as u64;
            lane_by_hash.insert(h, lane);
        }
        let indices: Vec<u64> = hashes.into_iter().map(|h| lane_by_hash[&h]).collect();
        DataBlock::scatter(&data_block, &indices, n)
    }
}

/// Appends an 8-byte Binary route-key column derived from the row's Iceberg `PartitionKey`
/// for cross-node `GlobalShuffle` `Exchange` in distributed `INSERT SELECT` / `CTAS`.
pub struct TransformIcebergWriteRoute {
    specs: Vec<PartitionFieldSpec>,
    tracker: Arc<HotPartitionTracker>,
}

impl TransformIcebergWriteRoute {
    pub fn try_create(table: &iceberg::table::Table) -> Result<Self> {
        let specs = bind_partition_field_specs(table)?;
        let target_file_size = parse_target_file_size_bytes(table.metadata().properties());
        Ok(Self {
            specs,
            tracker: Arc::new(HotPartitionTracker::new(target_file_size)),
        })
    }
}

impl Transform for TransformIcebergWriteRoute {
    const NAME: &'static str = "TransformIcebergWriteRoute";

    fn transform(&mut self, mut block: DataBlock) -> Result<DataBlock> {
        if block.is_empty() {
            block.add_column(BinaryType::from_data(Vec::<Vec<u8>>::new()));
            return Ok(block);
        }

        let hashes = compute_block_partition_hashes(&block, &self.specs)?;
        let num_rows = hashes.len() as u64;
        let block_bytes = block.memory_size() as u64;

        let mut counts: HashMap<u64, u64> = HashMap::new();
        for &h in &hashes {
            *counts.entry(h).or_insert(0) += 1;
        }
        let mut key_by_hash: HashMap<u64, [u8; 8]> = HashMap::with_capacity(counts.len());
        for (h, count) in counts {
            let part_bytes = ((block_bytes as u128 * count as u128) / num_rows as u128) as u64;
            let salted = self.tracker.salted_hash(h, part_bytes.max(1));
            key_by_hash.insert(h, salted.to_le_bytes());
        }

        let keys: Vec<Vec<u8>> = hashes
            .into_iter()
            .map(|h| key_by_hash[&h].to_vec())
            .collect();
        block.add_column(BinaryType::from_data(keys));
        Ok(block)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::StringType;
    use iceberg::TableCreation;
    use iceberg::TableIdent;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::NestedField;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::Schema;
    use iceberg::spec::TableMetadataBuilder;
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

        // Hot-partition tracker rotates lanes once threshold + stripe is exceeded.
        let tracker = HotPartitionTracker::new(16 << 20);
        let base = tracker.select_lane(7, 16 << 20, 4);
        let still_base = tracker.select_lane(7, 16 << 20, 4);
        assert_eq!(base, still_base);
        let rotated = tracker.select_lane(7, 16 << 20, 4);
        assert_eq!(rotated, (base + 1) % 4);
    }
}
