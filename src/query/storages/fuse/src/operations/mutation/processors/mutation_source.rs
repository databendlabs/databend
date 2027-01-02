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
use std::ops::Not;
use std::sync::Arc;

use async_channel::Receiver;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::build_origin_block_row_num;
use databend_common_catalog::plan::gen_mutation_stream_meta;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockMetaInfoPtr;
use databend_common_expression::DataBlock;
use databend_common_expression::Expr;
use databend_common_expression::FilterExecutor;
use databend_common_expression::Value;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::StringType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_storage::MutationStatus;
use databend_storages_common_io::ReadSettings;

use crate::BlockReadResult;
use crate::FuseStorageFormat;
use crate::fuse_part::FuseBlockPartInfo;
use crate::io::BlockReader;
use crate::operations::common::BlockMetaIndex;
use crate::operations::mutation::ClusterStatsGenType;
use crate::operations::mutation::Mutation;
use crate::operations::mutation::SerializeBlock;
use crate::operations::mutation::SerializeDataMeta;

#[derive(Debug, Clone, PartialEq)]
pub enum MutationAction {
    Deletion,
    Update,
}

enum State {
    /// `None` means the next partition has to be fetched.
    ReadData(Option<PartInfoPtr>),
    FilterData(PartInfoPtr, BlockReadResult),
    ReadRemain {
        part: PartInfoPtr,
        data_block: DataBlock,
        filter: Option<Value<BooleanType>>,
    },
    MergeRemain {
        part: PartInfoPtr,
        block_read_result: BlockReadResult,
        data_block: DataBlock,
        filter: Option<Value<BooleanType>>,
    },
    PerformOperator(DataBlock, String),
    Output(DataBlock),
    Finish,
}

pub struct MutationSource {
    state: State,
    output: Arc<OutputPort>,

    ctx: Arc<dyn TableContext>,
    /// Receives the partitions streamed by the pruning pipeline. If absent,
    /// the partitions are taken from the query context.
    partition_receiver: Option<Receiver<Result<PartInfoPtr>>>,
    filter: Arc<Option<Expr>>,
    /// The filter reads `_block_name` and `_segment_name` as the two columns following the
    /// columns of `block_reader`.
    filter_reads_locations: bool,
    block_reader: Arc<BlockReader>,
    remain_reader: Arc<Option<BlockReader>>,
    operators: Vec<BlockOperator>,
    storage_format: FuseStorageFormat,
    action: MutationAction,
    update_stream_columns: bool,

    index: BlockMetaIndex,
    stats_type: ClusterStatsGenType,
    update_rows: u64,
    deleted_rows: u64,
}

impl MutationSource {
    #[allow(clippy::too_many_arguments)]
    pub fn try_create(
        ctx: Arc<dyn TableContext>,
        action: MutationAction,
        output: Arc<OutputPort>,
        filter: Arc<Option<Expr>>,
        filter_reads_locations: bool,
        block_reader: Arc<BlockReader>,
        remain_reader: Arc<Option<BlockReader>>,
        operators: Vec<BlockOperator>,
        storage_format: FuseStorageFormat,
        update_stream_columns: bool,
        partition_receiver: Option<Receiver<Result<PartInfoPtr>>>,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(Box::new(MutationSource {
            state: State::ReadData(None),
            output,
            ctx: ctx.clone(),
            partition_receiver,
            filter,
            filter_reads_locations,
            block_reader,
            remain_reader,
            operators,
            storage_format,
            action,
            update_stream_columns,
            index: BlockMetaIndex::default(),
            stats_type: ClusterStatsGenType::Generally,
            update_rows: 0,
            deleted_rows: 0,
        })))
    }
}

#[async_trait::async_trait]
impl Processor for MutationSource {
    fn name(&self) -> String {
        "MutationSource".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        // Partitions streamed by the pruning pipeline are received in `async_process`.
        if matches!(self.state, State::ReadData(None)) && self.partition_receiver.is_none() {
            self.state = self
                .ctx
                .get_partition()
                .map_or(State::Finish, |part| State::ReadData(Some(part)));
        }

        if matches!(self.state, State::Finish) {
            self.partition_receiver.take();
            self.output.finish();
            return Ok(Event::Finished);
        }

        if self.output.is_finished() {
            self.state = State::Finish;
            // Release the receiver now so upstream senders can stop before the graph is dropped.
            self.partition_receiver.take();
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if matches!(self.state, State::Output(_)) {
            if let State::Output(data_block) = std::mem::replace(&mut self.state, State::Finish) {
                self.state = State::ReadData(None);

                self.output.push_data(Ok(data_block));
                return Ok(Event::NeedConsume);
            }
        }

        if matches!(self.state, State::ReadData(_) | State::ReadRemain { .. }) {
            Ok(Event::Async)
        } else {
            Ok(Event::Sync)
        }
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Finish) {
            State::FilterData(part, read_res) => {
                let chunks = read_res.columns_chunks()?;
                let mut data_block = self.block_reader.deserialize_chunks_with_part_info(
                    part.clone(),
                    chunks,
                    &self.storage_format,
                )?;
                let rows = data_block.num_rows();
                self.ctx.get_scan_progress().incr(&ProgressValues {
                    rows,
                    bytes: data_block.memory_size(),
                });

                let fuse_part = FuseBlockPartInfo::from_part(&part)?;
                if let Some(filter) = self.filter.as_ref() {
                    assert_eq!(filter.data_type(), &DataType::Boolean);

                    let func_ctx = self.ctx.get_function_context()?;
                    let mut executor = FilterExecutor::new(
                        filter.clone(),
                        func_ctx,
                        rows,
                        None,
                        &BUILTIN_FUNCTIONS,
                        false,
                    );
                    let bitmap = if self.filter_reads_locations {
                        let Some(index) = &fuse_part.block_meta_index else {
                            return Err(ErrorCode::Internal("It's a bug. Need block meta index"));
                        };
                        let mut filter_block = data_block.clone();
                        for location in [&index.block_location, &index.segment_location] {
                            filter_block.add_entry(BlockEntry::new_const_column_arg::<StringType>(
                                location.clone(),
                                rows,
                            ));
                        }
                        executor.select_to_bitmap(&filter_block, None)
                    } else {
                        executor.select_to_bitmap(&data_block, None)
                    };
                    let bitmap: Bitmap = bitmap
                        .map_err(|e| e.add_message("eval filter failed:"))?
                        .into();
                    let affect_rows = bitmap.len() - bitmap.null_count();
                    let predicates = Value::<BooleanType>::Column(bitmap);

                    if affect_rows != 0 {
                        self.update_mutation_status(affect_rows);

                        match self.action {
                            MutationAction::Deletion => {
                                if affect_rows == rows {
                                    // all the rows should be removed.
                                    let meta = Box::new(SerializeDataMeta::SerializeBlock(
                                        SerializeBlock::create(
                                            self.index.clone(),
                                            self.stats_type.clone(),
                                            0,
                                            affect_rows as u64,
                                        ),
                                    ));
                                    self.state = State::Output(DataBlock::empty_with_meta(meta));
                                } else {
                                    if self.update_stream_columns {
                                        let row_num = build_origin_block_row_num(rows);
                                        data_block.add_entry(row_num);
                                    }

                                    let predicate_col = predicates.into_column().unwrap();
                                    let filter = predicate_col.not();
                                    data_block = data_block.filter_with_bitmap(&filter)?;
                                    if self.remain_reader.is_none() {
                                        self.state = State::PerformOperator(
                                            data_block,
                                            fuse_part.location.clone(),
                                        );
                                    } else {
                                        self.state = State::ReadRemain {
                                            part,
                                            data_block,
                                            filter: Some(Value::Column(filter)),
                                        }
                                    }
                                }
                            }

                            MutationAction::Update => {
                                data_block.add_value(predicates.upcast(), DataType::Boolean);
                                if self.remain_reader.is_none() {
                                    self.state = State::PerformOperator(
                                        data_block,
                                        fuse_part.location.clone(),
                                    );
                                } else {
                                    self.state = State::ReadRemain {
                                        part,
                                        data_block,
                                        filter: None,
                                    };
                                }
                            }
                        }
                    } else {
                        // Do nothing.
                        self.state = State::Output(DataBlock::empty());
                    }
                } else {
                    self.update_mutation_status(rows);
                    self.state = State::PerformOperator(data_block, fuse_part.location.clone());
                }
            }
            State::MergeRemain {
                part,
                block_read_result,
                mut data_block,
                filter,
            } => {
                let path = FuseBlockPartInfo::from_part(&part)?.location.clone();
                if let Some(remain_reader) = self.remain_reader.as_ref() {
                    let chunks = block_read_result.columns_chunks()?;
                    let remain_block = remain_reader.deserialize_chunks_with_part_info(
                        part,
                        chunks,
                        &self.storage_format,
                    )?;

                    // Record the remain memory size, rows has been recorded.
                    self.ctx.get_scan_progress().incr(&ProgressValues {
                        rows: 0,
                        bytes: remain_block.memory_size(),
                    });

                    let remain_block = if let Some(filter) = filter {
                        // for deletion.
                        remain_block.filter_boolean_value(&filter)?
                    } else {
                        remain_block
                    };

                    data_block.merge_block(remain_block)
                } else {
                    return Err(ErrorCode::Internal("It's a bug. Need remain reader"));
                };

                self.state = State::PerformOperator(data_block, path);
            }
            State::PerformOperator(data_block, path) => {
                let update_rows = std::mem::take(&mut self.update_rows);
                let deleted_rows = std::mem::take(&mut self.deleted_rows);
                let func_ctx = self.ctx.get_function_context()?;
                let block = self
                    .operators
                    .iter()
                    .try_fold(data_block, |input, op| op.execute(&func_ctx, input))?;
                let inner_meta =
                    Box::new(SerializeDataMeta::SerializeBlock(SerializeBlock::create(
                        self.index.clone(),
                        self.stats_type.clone(),
                        update_rows,
                        deleted_rows,
                    )));
                let meta: BlockMetaInfoPtr = if self.update_stream_columns {
                    Box::new(gen_mutation_stream_meta(Some(inner_meta), &path)?)
                } else {
                    inner_meta
                };
                self.state = State::Output(block.add_meta(Some(meta))?);
            }
            _ => return Err(ErrorCode::Internal("It's a bug.")),
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Finish) {
            State::ReadData(None) => {
                let Some(receiver) = &self.partition_receiver else {
                    return Err(ErrorCode::Internal("It's a bug. Need partition receiver"));
                };
                self.state = match receiver.recv().await {
                    Ok(part) => {
                        let part = part?;
                        Profile::record_usize_profile(ProfileStatisticsName::ScanPartitions, 1);
                        State::ReadData(Some(part))
                    }
                    // All the partitions have been received.
                    Err(_) => State::Finish,
                };
            }
            State::ReadData(Some(part)) => {
                let settings = ReadSettings::from_ctx(&self.ctx)?;
                match Mutation::from_part(&part)? {
                    Mutation::MutationDeletedSegment(deleted_segment) => {
                        self.update_mutation_status(deleted_segment.summary.row_count as usize);
                        self.state = State::Output(DataBlock::empty_with_meta(Box::new(
                            SerializeDataMeta::DeletedSegment(deleted_segment.clone()),
                        )))
                    }
                    Mutation::MutationPartInfo(part) => {
                        self.index = BlockMetaIndex {
                            segment_idx: part.index.segment_idx,
                            block_idx: part.index.block_idx,
                        };
                        if matches!(self.action, MutationAction::Deletion) {
                            self.stats_type =
                                ClusterStatsGenType::WithOrigin(part.cluster_stats.clone());
                        }

                        let inner_part = part.inner_part.clone();
                        let fuse_part = FuseBlockPartInfo::from_part(&inner_part)?;

                        if part.whole_block_mutation
                            && matches!(self.action, MutationAction::Deletion)
                        {
                            // whole block deletion.
                            self.update_mutation_status(fuse_part.nums_rows);
                            let meta = Box::new(SerializeDataMeta::SerializeBlock(
                                SerializeBlock::create(
                                    self.index.clone(),
                                    self.stats_type.clone(),
                                    0,
                                    fuse_part.nums_rows as u64,
                                ),
                            ));
                            self.state = State::Output(DataBlock::empty_with_meta(meta));
                        } else {
                            let read_res = self
                                .block_reader
                                .read_files_by_merge_io(&settings, &fuse_part.data_files(), &None)
                                .await?;
                            self.state = State::FilterData(inner_part, read_res);
                        }
                    }
                }
            }
            State::ReadRemain {
                part,
                data_block,
                filter,
            } => {
                if let Some(remain_reader) = self.remain_reader.as_ref() {
                    let fuse_part = FuseBlockPartInfo::from_part(&part)?;

                    let settings = ReadSettings::from_ctx(&self.ctx)?;
                    let read_res = remain_reader
                        .read_files_by_merge_io(&settings, &fuse_part.data_files(), &None)
                        .await?;
                    self.state = State::MergeRemain {
                        part,
                        block_read_result: read_res,
                        data_block,
                        filter,
                    };
                } else {
                    return Err(ErrorCode::Internal("It's a bug. No remain reader"));
                }
            }
            _ => return Err(ErrorCode::Internal("It's a bug.")),
        }
        Ok(())
    }
}

impl MutationSource {
    fn update_mutation_status(&mut self, num_rows: usize) {
        let (update_rows, deleted_rows) = if self.action == MutationAction::Update {
            self.update_rows = num_rows as u64;
            (num_rows as u64, 0)
        } else {
            self.deleted_rows = num_rows as u64;
            (0, num_rows as u64)
        };
        self.ctx
            .mutation_state()
            .add_mutation_status(MutationStatus {
                insert_rows: 0,
                update_rows,
                deleted_rows,
            });
    }
}
