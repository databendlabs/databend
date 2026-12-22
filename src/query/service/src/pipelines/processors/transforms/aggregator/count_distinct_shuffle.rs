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

//! Distributed shuffle adapters for [`super::build_count_distinct_pipeline`].
//!
//! On each worker receiving an inner `GROUP BY g, key` global shuffle,
//! [`UnpackCountDistinctShuffle`] normalizes raw forwarded rows and partial hash-table states
//! into plain `[g..., key]` blocks for the bucketed `CountDistinct` pipeline, and
//! [`WrapCountDistinctStates`] / [`CountDistinctStatesInjector`] emit the worker's local
//! per-group counts as serialized `COUNT` states to the outer final aggregation.

use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::BlockProfileStatistics;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::PayloadFlushState;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::group_hash_entries;
use databend_common_expression::group_hash_route_index;
use databend_common_expression::local_block_meta_serde;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::Transform;
use databend_common_settings::FlightCompression;

use crate::pipelines::processors::transforms::aggregator::AggregateMeta;
use crate::pipelines::processors::transforms::aggregator::AggregateStatesMeta;
use crate::pipelines::processors::transforms::aggregator::AggregatorParams;
use crate::servers::flight::v1::exchange::DataExchange;
use crate::servers::flight::v1::exchange::ExchangeInjector;
use crate::servers::flight::v1::exchange::ExchangeSorting;
use crate::servers::flight::v1::exchange::MergeExchangeParams;
use crate::servers::flight::v1::exchange::ShuffleExchangeParams;
use crate::servers::flight::v1::scatter::FlightScatter;
use crate::sessions::QueryContext;

/// Unpacks blocks arriving from an inner `GROUP BY g, key` global shuffle (with no aggregate
/// functions) into plain blocks ordered as `inner_group_columns`.
pub struct UnpackCountDistinctShuffle {
    raw_group_columns: Vec<usize>,
    flush_state: PayloadFlushState,
}

impl UnpackCountDistinctShuffle {
    pub fn create(raw_group_columns: Vec<usize>) -> Self {
        Self {
            raw_group_columns,
            flush_state: PayloadFlushState::default(),
        }
    }
}

impl AccumulatingTransform for UnpackCountDistinctShuffle {
    const NAME: &'static str = "UnpackCountDistinctShuffle";

    fn transform(&mut self, mut data_block: DataBlock) -> Result<Vec<DataBlock>> {
        match data_block.take_meta() {
            None => {
                if data_block.is_empty() {
                    return Ok(vec![]);
                }
                let entries = self
                    .raw_group_columns
                    .iter()
                    .map(|&idx| data_block.get_by_offset(idx).clone())
                    .collect();
                Ok(vec![DataBlock::new(entries, data_block.num_rows())])
            }
            Some(meta) if AggregateStatesMeta::downcast_ref_from(&meta).is_some() => {
                let states = AggregateStatesMeta::downcast_from(meta).unwrap();
                Ok(states
                    .into_payloads(data_block)?
                    .into_iter()
                    .map(|payload| payload.data_block)
                    .filter(|block| !block.is_empty())
                    .collect())
            }
            Some(meta) => {
                let Some(agg_meta) = AggregateMeta::downcast_from(meta) else {
                    return Err(ErrorCode::Internal(
                        "UnpackCountDistinctShuffle only accepts aggregate states or raw rows",
                    ));
                };
                let mut blocks = Vec::with_capacity(agg_meta.payloads.len());
                for payload in agg_meta.payloads {
                    let block = payload
                        .payload
                        .aggregate_flush_all_with_state(&mut self.flush_state)?;
                    if !block.is_empty() {
                        blocks.push(block);
                    }
                }
                Ok(blocks)
            }
        }
    }

    fn on_finish(&mut self, _output: bool) -> Result<Vec<DataBlock>> {
        Ok(vec![])
    }
}

/// Carries a block of `[Tuple([count: UInt64]), g_1, ..., g_k]` rows into
/// [`CountDistinctStatesScatter::route_meta_block`].
pub struct CountDistinctStatesMeta {
    pub block: DataBlock,
}

impl Debug for CountDistinctStatesMeta {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CountDistinctStatesMeta")
            .field("rows", &self.block.num_rows())
            .finish()
    }
}

local_block_meta_serde!(CountDistinctStatesMeta);

#[typetag::serde(name = "count_distinct_states")]
impl BlockMetaInfo for CountDistinctStatesMeta {
    fn output_stats(&self) -> Option<BlockProfileStatistics> {
        Some(BlockProfileStatistics {
            rows: self.block.num_rows(),
            bytes: self.block.memory_size(),
        })
    }
}

/// Wraps column 0 (`count: UInt64`) of [`super::CountDistinctSum`] or
/// [`super::CountDistinctCombine`] in the 1-field `Tuple([UInt64])` serialized `COUNT` state
/// layout, and when `route_by_group` is set, packages the block for [`CountDistinctStatesScatter`].
pub struct WrapCountDistinctStates {
    route_by_group: bool,
}

impl WrapCountDistinctStates {
    pub fn create(route_by_group: bool) -> Self {
        Self { route_by_group }
    }
}

impl Transform for WrapCountDistinctStates {
    const NAME: &'static str = "WrapCountDistinctStates";

    fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        if block.is_empty() {
            return Ok(DataBlock::empty());
        }
        let rows = block.num_rows();
        let mut entries = block.columns().to_vec();
        let count_col = entries[0].to_column();
        entries[0] = BlockEntry::Column(Column::Tuple(vec![count_col]));
        let states_block = DataBlock::new(entries, rows);
        if self.route_by_group {
            Ok(DataBlock::empty_with_meta(Box::new(
                CountDistinctStatesMeta {
                    block: states_block,
                },
            )))
        } else {
            Ok(states_block)
        }
    }
}

pub struct CountDistinctStatesInjector {
    outer_params: Arc<AggregatorParams>,
}

impl CountDistinctStatesInjector {
    pub fn create(outer_params: Arc<AggregatorParams>) -> Arc<dyn ExchangeInjector> {
        Arc::new(Self { outer_params })
    }
}

impl ExchangeInjector for CountDistinctStatesInjector {
    fn flight_scatter(
        &self,
        _ctx: &Arc<QueryContext>,
        exchange: &DataExchange,
    ) -> Result<Arc<Box<dyn FlightScatter>>> {
        let DataExchange::GlobalShuffleExchange(exchange) = exchange else {
            return Err(ErrorCode::Internal(format!(
                "CountDistinct cannot shuffle through {exchange:?}"
            )));
        };
        let partitions = exchange
            .destination_channels
            .iter()
            .map(|(_, channels)| channels.len())
            .sum();
        Ok(Arc::new(Box::new(CountDistinctStatesScatter {
            partitions,
            states_schema: self.outer_params.states_schema(),
        })))
    }

    fn global_shuffle_schema(&self, _: &DataSchemaRef) -> DataSchemaRef {
        self.outer_params.input_schema.clone()
    }

    fn exchange_sorting(&self) -> Option<Arc<dyn ExchangeSorting>> {
        None
    }

    fn apply_merge_serializer(
        &self,
        _: &MergeExchangeParams,
        _: Option<FlightCompression>,
        _: &mut Pipeline,
    ) -> Result<()> {
        Err(ErrorCode::Internal(
            "CountDistinct grouped states shuffle through the global shuffle",
        ))
    }

    fn apply_shuffle_serializer(
        &self,
        _: &ShuffleExchangeParams,
        _: Option<FlightCompression>,
        _: &mut Pipeline,
    ) -> Result<()> {
        Err(ErrorCode::Internal(
            "CountDistinct grouped states shuffle through the global shuffle",
        ))
    }

    fn apply_merge_deserializer(&self, _: &MergeExchangeParams, _: &mut Pipeline) -> Result<()> {
        Err(ErrorCode::Internal(
            "CountDistinct grouped states shuffle through the global shuffle",
        ))
    }

    fn apply_shuffle_deserializer(
        &self,
        _: &ShuffleExchangeParams,
        _: &mut Pipeline,
    ) -> Result<()> {
        Err(ErrorCode::Internal(
            "CountDistinct grouped states shuffle through the global shuffle",
        ))
    }
}

struct CountDistinctStatesScatter {
    partitions: usize,
    states_schema: DataSchemaRef,
}

impl FlightScatter for CountDistinctStatesScatter {
    fn name(&self) -> &'static str {
        "CountDistinctStates"
    }

    fn execute(&self, _: DataBlock) -> Result<Vec<DataBlock>> {
        Err(ErrorCode::Internal(
            "CountDistinctStatesScatter only routes through the hash shuffle",
        ))
    }

    fn scatter_indices(&self, _: &DataBlock) -> Result<Option<Vec<u64>>> {
        Err(ErrorCode::Internal(
            "CountDistinctStatesScatter only routes wrapped state blocks",
        ))
    }

    fn route_meta_block(&self, mut data_block: DataBlock) -> Result<Option<Vec<DataBlock>>> {
        let meta = data_block
            .take_meta()
            .and_then(CountDistinctStatesMeta::downcast_from)
            .ok_or_else(|| {
                ErrorCode::Internal("CountDistinctStatesScatter expects CountDistinctStatesMeta")
            })?;
        let block = meta.block;
        if block.is_empty() {
            return Ok(Some(vec![DataBlock::empty(); self.partitions]));
        }
        if self.partitions <= 1 {
            let rows = block.num_rows();
            return Ok(Some(vec![block.add_meta(Some(
                AggregateStatesMeta::create(self.states_schema.clone(), vec![-1], vec![rows]),
            ))?]));
        }
        let group_offsets: Vec<usize> = (1..block.num_columns()).collect();
        let mut hashes = vec![0; block.num_rows()];
        group_hash_entries(ProjectedBlock::project(&group_offsets, &block), &mut hashes);
        let partitions_u64 = self.partitions as u64;
        for hash in &mut hashes {
            *hash = group_hash_route_index(*hash, partitions_u64);
        }
        let parts = block.scatter(&hashes, self.partitions)?;
        let routed = parts
            .into_iter()
            .map(|part| {
                if part.is_empty() {
                    Ok(DataBlock::empty())
                } else {
                    let rows = part.num_rows();
                    part.add_meta(Some(AggregateStatesMeta::create(
                        self.states_schema.clone(),
                        vec![-1],
                        vec![rows],
                    )))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(routed))
    }
}
