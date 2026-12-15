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
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::StringType;
use databend_common_expression::types::UInt8Type;
use databend_common_expression::types::UInt64Type;

use super::AbstractSegment;
use super::schema::segment_schema;
use super::segment::ColumnOrientedSegment;
use crate::meta::AdditionalStatsMeta;
use crate::meta::BlockMeta;
use crate::meta::ClusterKeyInfo;
use crate::meta::ClusterStatistics;
use crate::meta::ColumnStatistics;
use crate::meta::DraftVirtualBlockMeta;
use crate::meta::Location;
use crate::meta::MetaEncoding;
use crate::meta::PartitionStatistics;
use crate::meta::Statistics;
use crate::meta::VirtualBlockMeta;
use crate::meta::VirtualSegmentSchema;
use crate::meta::format::encode;
use crate::meta::merge_column_statistics;
use crate::meta::reduce_cluster_statistics;
use crate::meta::supported_stat_type;
use crate::meta::validate_segment_partition_statistics;

/// Describes how one block contributes virtual-column metadata when building a
/// new segment. The input stays aligned with its `BlockMeta` until final
/// segment-local path indexes and direct column ids are assigned.
#[derive(Clone, Debug)]
pub enum VirtualBlockInput {
    /// The block has no virtual metadata to register.
    None,
    /// A newly written block whose canonical paths have not received
    /// segment-local indexes or direct column ids yet.
    Draft(DraftVirtualBlockMeta),
    /// A surviving block from an existing segment. Its persisted path indexes
    /// and direct column ids must be interpreted through the original schema.
    Existing {
        /// `None` represents legacy or unavailable segment schema metadata.
        schema: Option<Arc<VirtualSegmentSchema>>,
    },
}

pub trait SegmentBuilder: Send + Sync + 'static {
    type Segment: AbstractSegment;
    fn block_count(&self) -> usize;
    fn add_block(&mut self, block_meta: BlockMeta, virtual_input: VirtualBlockInput) -> Result<()>;
    fn build(
        &mut self,
        thresholds: BlockThresholds,
        cluster_key_info: Option<&ClusterKeyInfo>,
        additional_stats_meta: Option<AdditionalStatsMeta>,
    ) -> Result<Self::Segment>;
    fn new(table_schema: TableSchemaRef, block_per_segment: usize) -> Self;
}

pub struct ColumnOrientedSegmentBuilder {
    row_count: Vec<u64>,
    block_size: Vec<u64>,
    file_size: Vec<u64>,
    cluster_stats: Vec<Option<ClusterStatistics>>,
    partition_stats: Vec<Option<PartitionStatistics>>,
    location: (Vec<String>, Vec<u64>),
    bloom_filter_index_location: LocationsWithOption,
    bloom_filter_index_size: Vec<u64>,
    inverted_index_size: Vec<Option<u64>>,
    inverted_index_metas: Vec<Option<Vec<u8>>>,
    virtual_block_meta: Vec<Option<VirtualBlockMeta>>,
    compression: Vec<u8>,
    create_on: Vec<Option<i64>>,
    column_stats: HashMap<ColumnId, ColStatBuilder>,
    column_meta: HashMap<ColumnId, ColMetaBuilder>,

    segment_schema: TableSchema,
    table_schema: TableSchemaRef,
    block_per_segment: usize,
}

impl ColumnOrientedSegmentBuilder {
    pub fn segment_schema(&self) -> TableSchemaRef {
        self.table_schema.clone()
    }
}

const INITIAL_SEGMENT_BUILDER_CAPACITY: usize = 16;

struct ColStatBuilder {
    min: ColumnBuilder,
    max: ColumnBuilder,
    null_count: Vec<u64>,
    in_memory_size: Vec<u64>,
    distinct_of_values: Vec<Option<u64>>,
    /// Statistics of the column over the blocks added so far.
    summary: ColumnStatistics,
}

impl ColStatBuilder {
    fn new(data_type: &TableDataType, initial_capacity: usize) -> Self {
        // A bound is null when the block has no value of the column or the
        // bound is unknown, whatever the type of the column.
        let data_type = DataType::from(data_type).wrap_nullable();
        Self {
            min: ColumnBuilder::with_capacity(&data_type, initial_capacity),
            max: ColumnBuilder::with_capacity(&data_type, initial_capacity),
            null_count: Vec::with_capacity(initial_capacity),
            in_memory_size: Vec::with_capacity(initial_capacity),
            distinct_of_values: Vec::with_capacity(initial_capacity),
            summary: ColumnStatistics::new(Scalar::Null, Scalar::Null, 0, 0, Some(0)),
        }
    }

    /// Add the statistics of the column over a block.
    fn push(&mut self, stat: &ColumnStatistics) {
        self.min.push(stat.min.as_ref());
        self.max.push(stat.max.as_ref());
        self.null_count.push(stat.null_count);
        self.in_memory_size.push(stat.in_memory_size);
        self.distinct_of_values.push(stat.distinct_of_values);
        self.summary = if self.null_count.len() == 1 {
            // The first block: merging it with the initial statistics would drop its
            // sum, which is only known if the sum of every input is.
            merge_column_statistics([stat])
        } else {
            merge_column_statistics([&self.summary, stat])
        };
    }
}

#[derive(Default)]
struct ColMetaBuilder {
    offset: Vec<u64>,
    length: Vec<u64>,
    num_values: Vec<u64>,
}

impl SegmentBuilder for ColumnOrientedSegmentBuilder {
    type Segment = ColumnOrientedSegment;
    fn block_count(&self) -> usize {
        self.row_count.len()
    }

    fn add_block(
        &mut self,
        block_meta: BlockMeta,
        _virtual_input: VirtualBlockInput,
    ) -> Result<()> {
        if block_meta.is_split() {
            // A column-oriented segment has no place for the column groups.
            return Err(ErrorCode::Unimplemented(format!(
                "column-oriented segments cannot store split block {}",
                block_meta.location.0
            )));
        }
        self.row_count.push(block_meta.row_count);
        self.block_size.push(block_meta.block_size);
        self.file_size.push(block_meta.file_size);
        self.cluster_stats.push(block_meta.cluster_stats);
        self.partition_stats.push(block_meta.partition_stats);
        self.location.0.push(block_meta.location.0);
        self.location.1.push(block_meta.location.1);
        self.bloom_filter_index_location
            .add_location(block_meta.bloom_filter_index_location.as_ref());
        self.bloom_filter_index_size
            .push(block_meta.bloom_filter_index_size);
        self.inverted_index_size
            .push(block_meta.inverted_index_size);
        self.inverted_index_metas.push(
            block_meta
                .inverted_index_metas
                .as_ref()
                .map(|metas| encode(&MetaEncoding::MessagePack, metas))
                .transpose()?,
        );
        self.virtual_block_meta.push(block_meta.virtual_block_meta);
        self.compression.push(block_meta.compression.to_u8());
        self.create_on
            .push(block_meta.create_on.map(|t| t.timestamp()));
        for (col_id, col_stat) in self.column_stats.iter_mut() {
            col_stat.push(&block_meta.col_stats[col_id]);
        }
        for (col_id, col_meta) in self.column_meta.iter_mut() {
            let meta = &block_meta.col_metas[col_id].as_parquet().unwrap();
            col_meta.offset.push(meta.offset);
            col_meta.length.push(meta.len);
            col_meta.num_values.push(meta.num_values);
        }
        Ok(())
    }

    fn build(
        &mut self,
        thresholds: BlockThresholds,
        cluster_key_info: Option<&ClusterKeyInfo>,
        additional_stats_meta: Option<AdditionalStatsMeta>,
    ) -> Result<Self::Segment> {
        let mut this = std::mem::replace(
            self,
            ColumnOrientedSegmentBuilder::new(self.table_schema.clone(), self.block_per_segment),
        );
        let summary = this.build_summary(thresholds, cluster_key_info, additional_stats_meta)?;
        let cluster_stats = this.cluster_stats;
        let mut cluster_stats_binary = Vec::with_capacity(cluster_stats.len());
        for stats in cluster_stats {
            if let Some(stats) = stats {
                cluster_stats_binary.push(Some(encode(&MetaEncoding::MessagePack, &stats)?));
            } else {
                cluster_stats_binary.push(None);
            }
        }
        let mut columns = vec![
            UInt64Type::from_data(this.row_count),
            UInt64Type::from_data(this.block_size),
            UInt64Type::from_data(this.file_size),
            BinaryType::from_opt_data(cluster_stats_binary),
            Column::Tuple(vec![
                StringType::from_data(this.location.0),
                UInt64Type::from_data(this.location.1),
            ]),
            Column::Tuple(vec![
                StringType::from_data(this.bloom_filter_index_location.locations),
                UInt64Type::from_data(this.bloom_filter_index_location.versions),
            ])
            .wrap_nullable(Some(this.bloom_filter_index_location.validity.into())),
            UInt64Type::from_data(this.bloom_filter_index_size),
            UInt64Type::from_opt_data(this.inverted_index_size),
            BinaryType::from_opt_data(this.inverted_index_metas),
            UInt8Type::from_data(this.compression),
            Int64Type::from_opt_data(this.create_on),
        ];
        let mut column_stats = this.column_stats;
        let mut column_meta = this.column_meta;
        for field in this.table_schema.leaf_fields() {
            let col_id = field.column_id();
            if supported_stat_type(&field.data_type().into()) {
                let col_stat = column_stats.remove(&col_id).unwrap();
                columns.push(Column::Tuple(vec![
                    col_stat.min.build(),
                    col_stat.max.build(),
                    UInt64Type::from_data(col_stat.null_count),
                    UInt64Type::from_data(col_stat.in_memory_size),
                    UInt64Type::from_opt_data(col_stat.distinct_of_values),
                ]));
            }

            let col_meta = column_meta.remove(&col_id).unwrap();
            columns.push(Column::Tuple(vec![
                UInt64Type::from_data(col_meta.offset),
                UInt64Type::from_data(col_meta.length),
                UInt64Type::from_data(col_meta.num_values),
            ]));
        }
        let segment = ColumnOrientedSegment {
            block_metas: DataBlock::new_from_columns(columns),
            summary,
            segment_schema: this.segment_schema.clone(),
        };
        Ok(segment)
    }

    fn new(table_schema: TableSchemaRef, block_per_segment: usize) -> Self {
        let segment_schema = segment_schema(&table_schema);
        // Cap initial capacity so opening multiple partitioned segment builders on wide
        // tables grows on demand instead of pre-allocating `block_per_segment` slots per column.
        let initial_capacity = block_per_segment.min(INITIAL_SEGMENT_BUILDER_CAPACITY);

        let mut column_stats = HashMap::new();
        let mut column_meta = HashMap::new();

        for field in table_schema.leaf_fields() {
            if supported_stat_type(&field.data_type().into()) {
                column_stats.insert(
                    field.column_id(),
                    ColStatBuilder::new(field.data_type(), initial_capacity),
                );
            }
            column_meta.insert(field.column_id(), ColMetaBuilder::default());
        }

        Self {
            row_count: Vec::with_capacity(initial_capacity),
            block_size: Vec::with_capacity(initial_capacity),
            file_size: Vec::with_capacity(initial_capacity),
            cluster_stats: Vec::with_capacity(initial_capacity),
            partition_stats: Vec::with_capacity(initial_capacity),
            location: (
                Vec::with_capacity(initial_capacity),
                Vec::with_capacity(initial_capacity),
            ),
            bloom_filter_index_location: LocationsWithOption::new_with_capacity(initial_capacity),
            bloom_filter_index_size: Vec::with_capacity(initial_capacity),
            inverted_index_size: Vec::with_capacity(initial_capacity),
            inverted_index_metas: Vec::with_capacity(initial_capacity),
            virtual_block_meta: Vec::with_capacity(initial_capacity),
            compression: Vec::with_capacity(initial_capacity),
            create_on: Vec::with_capacity(initial_capacity),
            column_stats,
            column_meta,
            segment_schema,
            table_schema,
            block_per_segment,
        }
    }
}

impl ColumnOrientedSegmentBuilder {
    pub fn build_summary(
        &mut self,
        thresholds: BlockThresholds,
        cluster_key_info: Option<&ClusterKeyInfo>,
        additional_stats_meta: Option<AdditionalStatsMeta>,
    ) -> Result<Statistics> {
        let row_count = self.row_count.iter().sum();
        let block_count = self.row_count.len() as u64;

        let perfect_block_count = self
            .row_count
            .iter()
            .zip(self.block_size.iter())
            .zip(self.cluster_stats.iter())
            .filter(|((row_count, block_size), cluster_stats)| {
                thresholds.check_large_enough(**row_count as usize, **block_size as usize)
                    || cluster_stats.as_ref().is_some_and(|v| v.level != 0)
            })
            .count() as u64;

        let uncompressed_byte_size = self.block_size.iter().sum();
        let compressed_byte_size = self.file_size.iter().sum();

        let mut index_size = self.bloom_filter_index_size.iter().sum::<u64>()
            + self
                .inverted_index_size
                .iter()
                .map(|v| v.unwrap_or_default())
                .sum::<u64>();

        let mut virtual_block_count = 0;
        for virtual_block_meta in self.virtual_block_meta.iter().flatten() {
            virtual_block_count += 1;
            index_size += virtual_block_meta.virtual_column_size;
        }

        let col_stats = self
            .column_stats
            .iter()
            .map(|(col_id, col_stat)| (*col_id, col_stat.summary.clone()))
            .collect();

        let cluster_stats = reduce_cluster_statistics(&self.cluster_stats, cluster_key_info);
        let partition_stats =
            validate_segment_partition_statistics(self.partition_stats.iter().map(Option::as_ref))?;

        Ok(Statistics {
            row_count,
            block_count,
            perfect_block_count,
            uncompressed_byte_size,
            compressed_byte_size,
            index_size,
            bloom_index_size: None,
            ngram_index_size: None,
            inverted_index_size: None,
            vector_index_size: None,
            spatial_index_size: None,
            virtual_column_size: None,
            col_stats,
            virtual_col_stats: None,
            spatial_stats: None,
            cluster_stats,
            partition_stats,
            virtual_block_count: Some(virtual_block_count),
            virtual_segment_schema: None,
            additional_stats_meta,
        })
    }
}

struct LocationsWithOption {
    locations: Vec<String>,
    versions: Vec<u64>,
    validity: MutableBitmap,
}

impl LocationsWithOption {
    fn new_with_capacity(capacity: usize) -> Self {
        Self {
            locations: Vec::with_capacity(capacity),
            versions: Vec::with_capacity(capacity),
            validity: MutableBitmap::with_capacity(capacity),
        }
    }

    fn add_location(&mut self, location: Option<&Location>) {
        if let Some(location) = location {
            self.locations.push(location.0.clone());
            self.versions.push(location.1);
            self.validity.push(true);
        } else {
            self.locations.push(String::new());
            self.versions.push(0);
            self.validity.push(false);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A bound may be null in a column that is not nullable: the max of a
    /// string that has no truncated upper bound is unknown.
    #[test]
    fn test_col_stat_builder_takes_null_bounds() {
        let string = |value: &str| Scalar::String(value.to_string());
        let mut builder = ColStatBuilder::new(&TableDataType::String, 3);
        builder.push(&ColumnStatistics::new(
            string("b"),
            string("c"),
            0,
            8,
            Some(2),
        ));
        builder.push(&ColumnStatistics::new(
            string("a"),
            Scalar::Null,
            1,
            8,
            Some(1),
        ));
        builder.push(&ColumnStatistics::new(
            Scalar::Null,
            Scalar::Null,
            3,
            0,
            Some(0),
        ));

        // The summary keeps the upper bound unknown.
        let summary = ColumnStatistics::new(string("a"), Scalar::Null, 4, 16, Some(3));
        assert_eq!(builder.summary, summary);

        let scalars = |column: Column| -> Vec<Scalar> {
            (0..column.len())
                .map(|row| column.index(row).unwrap().to_owned())
                .collect()
        };
        assert_eq!(scalars(builder.min.build()), vec![
            string("b"),
            string("a"),
            Scalar::Null
        ]);
        assert_eq!(scalars(builder.max.build()), vec![
            string("c"),
            Scalar::Null,
            Scalar::Null
        ]);
    }

    #[test]
    fn test_column_oriented_segment_builder_grows_on_demand() {
        use databend_common_expression::TableField;
        use databend_common_expression::TableSchemaRefExt;
        use databend_common_expression::types::NumberDataType;

        let fields = (0..200)
            .map(|i| {
                TableField::new(
                    &format!("c{i}"),
                    TableDataType::Number(NumberDataType::Int64),
                )
            })
            .collect();
        let schema = TableSchemaRefExt::create(fields);

        let builders: Vec<_> = (0..32)
            .map(|_| ColumnOrientedSegmentBuilder::new(schema.clone(), 1000))
            .collect();

        for builder in &builders {
            assert_eq!(builder.block_per_segment, 1000);
            assert!(builder.row_count.capacity() <= INITIAL_SEGMENT_BUILDER_CAPACITY);
            assert!(builder.column_stats.len() == 200);
            for stat in builder.column_stats.values() {
                assert!(stat.null_count.capacity() <= INITIAL_SEGMENT_BUILDER_CAPACITY);
                assert!(stat.in_memory_size.capacity() <= INITIAL_SEGMENT_BUILDER_CAPACITY);
                assert!(stat.distinct_of_values.capacity() <= INITIAL_SEGMENT_BUILDER_CAPACITY);
            }
        }

        // Verify a builder still grows cleanly past INITIAL_SEGMENT_BUILDER_CAPACITY.
        let mut stat = ColStatBuilder::new(
            &TableDataType::Number(NumberDataType::Int64),
            INITIAL_SEGMENT_BUILDER_CAPACITY,
        );
        for i in 0..32i64 {
            stat.push(&ColumnStatistics::new(
                Scalar::Number(databend_common_expression::types::NumberScalar::Int64(i)),
                Scalar::Number(databend_common_expression::types::NumberScalar::Int64(
                    i + 1,
                )),
                0,
                8,
                Some(1),
            ));
        }
        assert_eq!(stat.null_count.len(), 32);
        assert_eq!(stat.min.build().len(), 32);
        assert_eq!(stat.max.build().len(), 32);
    }
}
