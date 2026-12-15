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
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use databend_common_catalog::plan::ClusterLevelLogStats;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::BlockThresholds;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchemaRef;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_storages_common_table_meta::meta::AdditionalStatsMeta;
use databend_storages_common_table_meta::meta::BlockHLL;
use databend_storages_common_table_meta::meta::BlockTopN;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::ColumnTopN;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::SegmentStatistics;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::Versioned;
use databend_storages_common_table_meta::meta::column_oriented_segment::*;
use databend_storages_common_table_meta::meta::merge_column_top_n_mut;
use log::info;
use opendal::Operator;

use crate::FuseSegmentFormat;
use crate::FuseTable;
use crate::io::TableMetaLocationGenerator;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::statistics::ColumnHLLAccumulator;
use crate::statistics::MAX_CLUSTER_PREFIX_SEGMENTS;
use crate::statistics::RowOrientedSegmentBuilder;
use crate::statistics::partition_values;
use crate::statistics::pure_linear_cluster_prefix;

const DEFAULT_MAX_OPEN_PARTITIONS_ROW: usize = 256;
const DEFAULT_MAX_OPEN_PARTITIONS_COLUMN: usize = 32;
const DEFAULT_MAX_BUFFERED_BLOCKS_MULTIPLIER: usize = 4;

struct PartitionSegmentState<B: SegmentBuilder> {
    segment_builder: B,
    level_stats: BTreeMap<Option<i32>, ClusterLevelLogStats>,
    hll_accumulator: ColumnHLLAccumulator,
    block_top_ns: Vec<BlockTopN>,
    top_n: BlockTopN,
    seq: u64,
}

impl<B: SegmentBuilder> PartitionSegmentState<B> {
    fn new(table_schema: TableSchemaRef, block_per_segment: usize, seq: u64) -> Self {
        Self {
            segment_builder: B::new(table_schema, block_per_segment),
            level_stats: BTreeMap::new(),
            hll_accumulator: ColumnHLLAccumulator::default(),
            block_top_ns: Vec::new(),
            top_n: HashMap::new(),
            seq,
        }
    }

    fn block_count(&self) -> usize {
        self.segment_builder.block_count()
    }

    fn add_block(
        &mut self,
        extended_block_meta: ExtendedBlockMeta,
        block_top_n_template: Option<&BlockTopN>,
    ) -> Result<()> {
        ClusterLevelLogStats::accumulate(&mut self.level_stats, &extended_block_meta.block_meta);

        let virtual_input = extended_block_meta
            .draft_virtual_block_meta
            .map(VirtualBlockInput::Draft)
            .unwrap_or(VirtualBlockInput::None);

        self.segment_builder
            .add_block(extended_block_meta.block_meta, virtual_input)?;

        self.hll_accumulator
            .add_hll(extended_block_meta.column_hlls)?;
        let mut block_top_n = block_top_n_template.cloned().unwrap_or_default();
        if let Some(top_n) = extended_block_meta.column_top_n {
            merge_column_top_n_mut(&mut block_top_n, top_n)?;
        }
        merge_column_top_n_mut(&mut self.top_n, block_top_n.clone())?;
        self.block_top_ns.push(block_top_n);
        Ok(())
    }
}

enum State<B: SegmentBuilder> {
    None,
    GenerateSegment(PartitionSegmentState<B>),
    SerializedSegment {
        data: Vec<u8>,
        location: String,
        segment: B::Segment,
        stats: Option<(String, Vec<u8>, BlockHLL)>,
        top_n: BlockTopN,
        level_stats: BTreeMap<Option<i32>, ClusterLevelLogStats>,
    },
    PreCommitSegment {
        location: String,
        segment: B::Segment,
        hll: BlockHLL,
        top_n: BlockTopN,
        level_stats: BTreeMap<Option<i32>, ClusterLevelLogStats>,
    },
    Finished,
}

pub struct TransformSerializeSegment<B: SegmentBuilder> {
    data_accessor: Operator,
    meta_locations: TableMetaLocationGenerator,
    table_schema: TableSchemaRef,
    open_segments: HashMap<Vec<Scalar>, PartitionSegmentState<B>>,
    seen_cluster_prefixes: HashSet<Scalar>,
    total_buffered_blocks: usize,
    next_seq: u64,
    max_open_partitions: usize,
    max_buffered_blocks: usize,
    block_top_n_template: Option<BlockTopN>,
    state: State<B>,

    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    output_data: Option<DataBlock>,
    pending_block: Option<ExtendedBlockMeta>,

    thresholds: BlockThresholds,
    cluster_key_info: Option<ClusterKeyInfo>,
    partition_key_count: usize,
    partition_key_id: Option<u32>,
    table_meta_timestamps: TableMetaTimestamps,
    is_column_oriented: bool,
}

impl<B: SegmentBuilder> TransformSerializeSegment<B> {
    pub fn new(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        table: &FuseTable,
        thresholds: BlockThresholds,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<Self> {
        let cluster_key_info = table.cluster_key_info();
        let is_column_oriented = table.is_column_oriented();
        let max_open_partitions = if is_column_oriented {
            DEFAULT_MAX_OPEN_PARTITIONS_COLUMN
        } else {
            DEFAULT_MAX_OPEN_PARTITIONS_ROW
        };
        let max_buffered_blocks = thresholds
            .block_per_segment
            .max(1)
            .saturating_mul(DEFAULT_MAX_BUFFERED_BLOCKS_MULTIPLIER);

        let block_top_n_template =
            table
                .append_top_n_columns(table.schema())?
                .map(|(columns, capacity)| {
                    columns
                        .into_values()
                        .map(|field| (field.column_id(), ColumnTopN::with_capacity(capacity)))
                        .collect()
                });

        Ok(TransformSerializeSegment {
            input,
            output,
            output_data: None,
            pending_block: None,
            data_accessor: table.get_operator(),
            meta_locations: table.meta_location_generator().clone(),
            table_schema: table.schema(),
            open_segments: HashMap::new(),
            seen_cluster_prefixes: HashSet::new(),
            total_buffered_blocks: 0,
            next_seq: 0,
            max_open_partitions,
            max_buffered_blocks,
            state: State::None,
            block_top_n_template,
            thresholds,
            cluster_key_info,
            partition_key_count: table.partition_key_count(),
            partition_key_id: table.partition_key_id(),
            table_meta_timestamps,
            is_column_oriented,
        })
    }

    fn take_segment(&mut self, key: &[Scalar]) -> Option<PartitionSegmentState<B>> {
        let state = self.open_segments.remove(key)?;
        self.total_buffered_blocks -= state.block_count();
        Some(state)
    }

    fn take_largest_segment(&mut self) -> Option<PartitionSegmentState<B>> {
        let key = self
            .open_segments
            .iter()
            .max_by_key(|(_, state)| (state.block_count(), Reverse(state.seq)))
            .map(|(key, _)| key.clone())?;
        self.take_segment(&key)
    }

    fn take_oldest_segment(&mut self) -> Option<PartitionSegmentState<B>> {
        let key = self
            .open_segments
            .iter()
            .min_by_key(|(_, state)| state.seq)
            .map(|(key, _)| key.clone())?;
        self.take_segment(&key)
    }
}

pub fn new_serialize_segment_processor(
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    table: &FuseTable,
    thresholds: BlockThresholds,
    table_meta_timestamps: TableMetaTimestamps,
) -> Result<ProcessorPtr> {
    match table.segment_format {
        FuseSegmentFormat::Row => {
            let processor = TransformSerializeSegment::<RowOrientedSegmentBuilder>::new(
                input,
                output,
                table,
                thresholds,
                table_meta_timestamps,
            )?;
            Ok(ProcessorPtr::create(Box::new(processor)))
        }
        FuseSegmentFormat::Column => {
            let processor = TransformSerializeSegment::<ColumnOrientedSegmentBuilder>::new(
                input,
                output,
                table,
                thresholds,
                table_meta_timestamps,
            )?;
            Ok(ProcessorPtr::create(Box::new(processor)))
        }
    }
}

#[async_trait]
impl<B: SegmentBuilder> Processor for TransformSerializeSegment<B> {
    fn name(&self) -> String {
        "TransformSerializeSegment".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if matches!(
            &self.state,
            State::GenerateSegment(_) | State::PreCommitSegment { .. }
        ) {
            return Ok(Event::Sync);
        }

        if matches!(&self.state, State::SerializedSegment { .. }) {
            return Ok(Event::Async);
        }

        if self.output.is_finished() {
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if let Some(data_block) = self.output_data.take() {
            self.output.push_data(Ok(data_block));
            return Ok(Event::NeedConsume);
        }

        if self.pending_block.is_none() && self.input.is_finished() {
            if let Some(segment_state) = self.take_oldest_segment() {
                self.state = State::GenerateSegment(segment_state);
                return Ok(Event::Sync);
            }

            self.output.finish();
            self.state = State::Finished;
            return Ok(Event::Finished);
        }

        if self.pending_block.is_some() || self.input.has_data() {
            let extended_block_meta = if let Some(block) = self.pending_block.take() {
                block
            } else {
                let input_meta = self
                    .input
                    .pull_data()
                    .unwrap()?
                    .get_meta()
                    .cloned()
                    .ok_or_else(|| ErrorCode::Internal("No block meta. It's a bug"))?;
                ExtendedBlockMeta::downcast_ref_from(&input_meta)
                    .ok_or_else(|| ErrorCode::Internal("No block meta. It's a bug"))?
                    .clone()
            };

            let partition_key = if self.partition_key_count != 0 {
                let Some(next_partition) = partition_values(
                    extended_block_meta.block_meta.partition_stats.as_ref(),
                    self.partition_key_count,
                    self.partition_key_id,
                ) else {
                    return Err(ErrorCode::Internal(
                        "partitioned block is missing valid partition statistics",
                    ));
                };
                next_partition.to_vec()
            } else if let Some(prefix) = pure_linear_cluster_prefix(
                extended_block_meta.block_meta.cluster_stats.as_ref(),
                extended_block_meta.block_meta.row_count,
                self.cluster_key_info.as_ref(),
            ) {
                if self.seen_cluster_prefixes.contains(prefix) {
                    vec![prefix.clone()]
                } else if self.seen_cluster_prefixes.len() < MAX_CLUSTER_PREFIX_SEGMENTS {
                    self.seen_cluster_prefixes.insert(prefix.clone());
                    vec![prefix.clone()]
                } else {
                    Vec::new()
                }
            } else {
                Vec::new()
            };

            if !self.open_segments.contains_key(&partition_key)
                && self.open_segments.len() >= self.max_open_partitions
            {
                if let Some(segment_state) = self.take_largest_segment() {
                    self.pending_block = Some(extended_block_meta);
                    self.state = State::GenerateSegment(segment_state);
                    return Ok(Event::Sync);
                }
            }

            let block_count = if let Some(entry) = self.open_segments.get_mut(&partition_key) {
                entry.add_block(extended_block_meta, self.block_top_n_template.as_ref())?;
                self.total_buffered_blocks += 1;
                entry.block_count()
            } else {
                let seq = self.next_seq;
                self.next_seq += 1;
                let mut entry = PartitionSegmentState::new(
                    self.table_schema.clone(),
                    self.thresholds.block_per_segment,
                    seq,
                );
                entry.add_block(extended_block_meta, self.block_top_n_template.as_ref())?;
                let count = entry.block_count();
                self.open_segments.insert(partition_key.clone(), entry);
                self.total_buffered_blocks += 1;
                count
            };

            if block_count >= self.thresholds.block_per_segment {
                if let Some(segment_state) = self.take_segment(&partition_key) {
                    self.state = State::GenerateSegment(segment_state);
                    return Ok(Event::Sync);
                }
            }

            if self.total_buffered_blocks >= self.max_buffered_blocks {
                if let Some(segment_state) = self.take_largest_segment() {
                    self.state = State::GenerateSegment(segment_state);
                    return Ok(Event::Sync);
                }
            }

            // The last input block may have been held in `pending_block` while another
            // partition was serialized. If the input finished in the meantime, no port event
            // remains to wake this processor, so start draining open partitions immediately.
            if self.input.is_finished() {
                if let Some(segment_state) = self.take_oldest_segment() {
                    self.state = State::GenerateSegment(segment_state);
                    return Ok(Event::Sync);
                }
            }
        }

        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::None) {
            State::GenerateSegment(mut segment_state) => {
                let location = self
                    .meta_locations
                    .gen_segment_info_location(self.table_meta_timestamps, self.is_column_oriented);

                let mut additional_stats_meta = None;
                let mut stats = None;
                let block_top_ns = std::mem::take(&mut segment_state.block_top_ns);
                let has_top_n = block_top_ns.iter().any(|top_n| !top_n.is_empty());
                if !segment_state.hll_accumulator.is_empty() || has_top_n {
                    let segment_stats_location = TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(location.as_str());
                    let block_top_ns = if has_top_n { block_top_ns } else { Vec::new() };
                    let stats_data = segment_state
                        .hll_accumulator
                        .build_segment_statistics(block_top_ns)
                        .to_bytes()?;
                    let stats_summary = segment_state.hll_accumulator.take_summary();
                    additional_stats_meta = Some(AdditionalStatsMeta {
                        size: stats_data.len() as u64,
                        location: (segment_stats_location.clone(), SegmentStatistics::VERSION),
                        ..Default::default()
                    });
                    stats = Some((segment_stats_location, stats_data, stats_summary));
                }
                let mut top_n = std::mem::take(&mut segment_state.top_n);
                top_n.retain(|_, column_top_n| !column_top_n.values.is_empty());

                let segment_info = segment_state.segment_builder.build(
                    self.thresholds,
                    self.cluster_key_info.as_ref(),
                    additional_stats_meta,
                )?;

                self.state = State::SerializedSegment {
                    data: segment_info.serialize()?,
                    location,
                    segment: segment_info,
                    stats,
                    top_n,
                    level_stats: segment_state.level_stats,
                }
            }
            State::PreCommitSegment {
                location,
                segment,
                hll,
                top_n,
                level_stats,
            } => {
                let format_version = segment.format_version();

                // emit log entry.
                let meta = MutationLogs {
                    entries: vec![MutationLogEntry::AppendSegment {
                        segment_location: location,
                        format_version,
                        summary: segment.summary().clone(),
                        hll,
                        top_n,
                        level_stats: level_stats.into_values().collect(),
                    }],
                    ..Default::default()
                };

                self.output_data = Some(DataBlock::empty_with_meta(Box::new(meta)));
            }
            _state => {
                return Err(ErrorCode::Internal("Unknown state for fuse table sink"));
            }
        }

        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::None) {
            State::SerializedSegment {
                data,
                location,
                segment,
                stats,
                top_n,
                level_stats,
            } => {
                // Persist segment before stats so VACUUM (which derives `_hs` stats paths from
                // `_sg` segment paths) cannot be left with an uncollectable orphan stats object.
                self.data_accessor.write(&location, data).await?;
                let mut hll = HashMap::new();
                if let Some((stats_location, stats_data, summary)) = stats {
                    self.data_accessor
                        .write(&stats_location, stats_data)
                        .await?;
                    hll = summary;
                }
                info!("fuse append wrote down segment {} ", location);

                self.state = State::PreCommitSegment {
                    location,
                    segment,
                    hll,
                    top_n,
                    level_stats,
                };
            }
            _state => {
                return Err(ErrorCode::Internal("Unknown state for fuse table sink."));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use databend_common_expression::BlockMetaInfoDowncast;
    use databend_common_expression::BlockThresholds;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Scalar;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_pipeline::core::Event;
    use databend_common_pipeline::core::InputPort;
    use databend_common_pipeline::core::OutputPort;
    use databend_common_pipeline::core::Processor;
    use databend_common_pipeline::core::port::connect;
    use databend_storages_common_table_meta::meta::BlockHLLState;
    use databend_storages_common_table_meta::meta::BlockMeta;
    use databend_storages_common_table_meta::meta::ClusterStatistics;
    use databend_storages_common_table_meta::meta::ColumnStatistics;
    use databend_storages_common_table_meta::meta::Compression;
    use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
    use databend_storages_common_table_meta::meta::PartitionStatistics;
    use databend_storages_common_table_meta::meta::Statistics;
    use databend_storages_common_table_meta::meta::TableMetaTimestamps;
    use opendal::Operator;
    use opendal::services::Memory;

    use super::*;

    struct TestPorts {
        input: Arc<InputPort>,
        upstream: Arc<OutputPort>,
        output: Arc<OutputPort>,
        downstream: Arc<InputPort>,
    }

    impl TestPorts {
        fn new() -> Self {
            let ports = Self {
                input: InputPort::create(),
                upstream: OutputPort::create(),
                output: OutputPort::create(),
                downstream: InputPort::create(),
            };
            unsafe {
                connect(&ports.input, &ports.upstream);
                connect(&ports.downstream, &ports.output);
            }
            ports.downstream.set_need_data();
            ports
        }
    }

    fn make_block_meta(id: usize, partition: Option<i32>, rows: u64) -> ExtendedBlockMeta {
        let mut col_stats = HashMap::new();
        col_stats.insert(0u32, ColumnStatistics {
            min: Scalar::Number(NumberScalar::Int32(id as i32)),
            max: Scalar::Number(NumberScalar::Int32(id as i32)),
            null_count: 0,
            in_memory_size: rows * 4,
            distinct_of_values: Some(1),
        });
        let mut block_meta = BlockMeta::new(
            rows,
            rows * 4,
            rows * 4,
            col_stats,
            HashMap::new(),
            Some(ClusterStatistics {
                cluster_key_id: 0,
                min: vec![Scalar::Number(NumberScalar::Int32(id as i32))],
                max: vec![Scalar::Number(NumberScalar::Int32(id as i32))],
                level: 0,
                pages: None,
            }),
            (format!("b_{id}.parquet"), 1),
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Zstd,
            None,
        );
        block_meta.partition_stats = partition
            .map(|p| PartitionStatistics::new(0, vec![Scalar::Number(NumberScalar::Int32(p))]));
        ExtendedBlockMeta {
            block_meta,
            column_hlls: Some(BlockHLLState::Serialized(vec![id as u8])),
            column_top_n: None,
            draft_virtual_block_meta: None,
        }
    }

    fn make_processor(
        ports: &TestPorts,
        operator: Operator,
        partition_key_count: usize,
        block_per_segment: usize,
        max_open_partitions: usize,
        max_buffered_blocks: usize,
    ) -> TransformSerializeSegment<RowOrientedSegmentBuilder> {
        let table_schema = Arc::new(TableSchema::new(vec![TableField::new(
            "p",
            TableDataType::Number(NumberDataType::Int32),
        )]));
        let thresholds = BlockThresholds {
            block_per_segment,
            ..Default::default()
        };
        TransformSerializeSegment {
            data_accessor: operator,
            meta_locations: TableMetaLocationGenerator::new("test".to_string()),
            table_schema,
            open_segments: HashMap::new(),
            seen_cluster_prefixes: HashSet::new(),
            total_buffered_blocks: 0,
            next_seq: 0,
            max_open_partitions,
            max_buffered_blocks,
            block_top_n_template: None,
            state: State::None,
            input: ports.input.clone(),
            output: ports.output.clone(),
            output_data: None,
            pending_block: None,
            thresholds,
            cluster_key_info: None,
            partition_key_count,
            partition_key_id: (partition_key_count > 0).then_some(0),
            table_meta_timestamps: TableMetaTimestamps::new(None, chrono::Duration::zero()),
            is_column_oriented: false,
        }
    }

    async fn run_processor(
        processor: &mut TransformSerializeSegment<RowOrientedSegmentBuilder>,
        ports: &TestPorts,
        inputs: Vec<ExtendedBlockMeta>,
    ) -> Result<Vec<(String, Statistics)>> {
        let mut iter = inputs.into_iter();
        let mut outputs = Vec::new();
        let operator = processor.data_accessor.clone();

        loop {
            match processor.event()? {
                Event::NeedData => {
                    if let Some(meta) = iter.next() {
                        ports
                            .upstream
                            .push_data(Ok(DataBlock::empty_with_meta(Box::new(meta))));
                    } else {
                        ports.upstream.finish();
                    }
                }
                Event::NeedConsume => {
                    if ports.downstream.has_data() {
                        let block = ports.downstream.pull_data().unwrap()?;
                        let meta = block.get_meta().cloned().unwrap();
                        let logs = MutationLogs::downcast_from(meta).unwrap();
                        for entry in logs.entries {
                            if let MutationLogEntry::AppendSegment {
                                segment_location,
                                summary,
                                ..
                            } = entry
                            {
                                assert!(
                                    operator.exists(&segment_location).await?,
                                    "segment object was not persisted: {segment_location}"
                                );
                                outputs.push((segment_location, summary));
                            }
                        }
                        ports.downstream.set_need_data();
                    }
                }
                Event::Sync => processor.process()?,
                Event::Async => processor.async_process().await?,
                Event::Finished => break,
            }
        }
        Ok(outputs)
    }

    fn summary_partition(summary: &Statistics) -> i32 {
        match &summary.partition_stats.as_ref().unwrap().values[0] {
            Scalar::Number(NumberScalar::Int32(v)) => *v,
            other => panic!("unexpected partition scalar: {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_interleaved_partitions_coalesce_into_one_segment_per_partition() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let ports = TestPorts::new();
        let mut processor = make_processor(&ports, operator, 1, 1000, 64, 4000);

        // Interleave 3 partitions across 9 blocks (previously created 9 tiny segments).
        let inputs = vec![
            make_block_meta(1, Some(10), 100),
            make_block_meta(2, Some(20), 200),
            make_block_meta(3, Some(30), 300),
            make_block_meta(4, Some(10), 100),
            make_block_meta(5, Some(20), 200),
            make_block_meta(6, Some(30), 300),
            make_block_meta(7, Some(10), 100),
            make_block_meta(8, Some(20), 200),
            make_block_meta(9, Some(30), 300),
        ];

        let segments = run_processor(&mut processor, &ports, inputs).await?;
        assert_eq!(segments.len(), 3);
        let mut by_partition: HashMap<i32, (u64, u64)> = HashMap::new();
        for (_, summary) in segments {
            by_partition.insert(
                summary_partition(&summary),
                (summary.block_count, summary.row_count),
            );
        }
        assert_eq!(by_partition.get(&10), Some(&(3, 300)));
        assert_eq!(by_partition.get(&20), Some(&(3, 600)));
        assert_eq!(by_partition.get(&30), Some(&(3, 900)));
        Ok(())
    }

    #[tokio::test]
    async fn test_block_per_segment_flushes_only_full_partition() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let ports = TestPorts::new();
        let mut processor = make_processor(&ports, operator, 1, 2, 64, 16);

        let inputs = vec![
            make_block_meta(1, Some(1), 10),
            make_block_meta(2, Some(2), 20),
            make_block_meta(3, Some(1), 10), // P1 reaches 2 -> flushes P1 only
            make_block_meta(4, Some(2), 20), // P2 reaches 2 -> flushes P2
            make_block_meta(5, Some(1), 10), // P1 trailing 1 block -> flushes on EOF
        ];

        let segments = run_processor(&mut processor, &ports, inputs).await?;
        assert_eq!(segments.len(), 3);
        let block_counts: Vec<(i32, u64)> = segments
            .iter()
            .map(|(_, summary)| (summary_partition(summary), summary.block_count))
            .collect();
        assert_eq!(block_counts, vec![(1, 2), (2, 2), (1, 1)]);
        Ok(())
    }

    #[tokio::test]
    async fn test_max_open_partitions_evicts_largest_partition() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let ports = TestPorts::new();
        // At most 2 open partitions; block_per_segment = 10.
        let mut processor = make_processor(&ports, operator, 1, 10, 2, 40);

        let inputs = vec![
            make_block_meta(1, Some(1), 10),
            make_block_meta(2, Some(2), 20),
            make_block_meta(3, Some(2), 20), // P2 has 2 blocks, P1 has 1 block
            make_block_meta(4, Some(3), 30), /* triggers eviction of P2 (largest), P3 kept as pending_block */
            make_block_meta(5, Some(1), 10), // joins still-open P1
        ];

        let segments = run_processor(&mut processor, &ports, inputs).await?;
        assert_eq!(segments.len(), 3);
        let emitted: Vec<(i32, u64)> = segments
            .iter()
            .map(|(_, summary)| (summary_partition(summary), summary.block_count))
            .collect();
        // First evicted: P2 (2 blocks), then EOF drains P1 (2 blocks) and P3 (1 block).
        assert_eq!(emitted, vec![(2, 2), (1, 2), (3, 1)]);
        Ok(())
    }

    #[tokio::test]
    async fn test_max_buffered_blocks_bounds_total_blocks() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let ports = TestPorts::new();
        // At most 3 buffered blocks across all partitions.
        let mut processor = make_processor(&ports, operator, 1, 10, 16, 3);

        let inputs = vec![
            make_block_meta(1, Some(1), 10),
            make_block_meta(2, Some(2), 20),
            make_block_meta(3, Some(1), 10), // total=3 -> flushes largest (P1: 2 blocks)
            make_block_meta(4, Some(2), 20), // total=2
        ];

        let segments = run_processor(&mut processor, &ports, inputs).await?;
        assert_eq!(segments.len(), 2);
        let emitted: Vec<(i32, u64)> = segments
            .iter()
            .map(|(_, summary)| (summary_partition(summary), summary.block_count))
            .collect();
        assert_eq!(emitted, vec![(1, 2), (2, 2)]);
        Ok(())
    }

    #[tokio::test]
    async fn test_unpartitioned_table_batches_to_block_per_segment() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let ports = TestPorts::new();
        let mut processor = make_processor(&ports, operator, 0, 2, 64, 16);

        let inputs = vec![
            make_block_meta(1, None, 10),
            make_block_meta(2, None, 20),
            make_block_meta(3, None, 30),
        ];

        let segments = run_processor(&mut processor, &ports, inputs).await?;
        assert_eq!(segments.len(), 2);
        assert_eq!(segments[0].1.block_count, 2);
        assert_eq!(segments[1].1.block_count, 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_missing_partition_stats_returns_error() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let ports = TestPorts::new();
        let mut processor = make_processor(&ports, operator, 1, 10, 64, 40);

        let err = run_processor(&mut processor, &ports, vec![make_block_meta(1, None, 10)])
            .await
            .unwrap_err();
        assert!(
            err.message()
                .contains("partitioned block is missing valid partition statistics"),
            "unexpected error: {err}"
        );
        Ok(())
    }
}
