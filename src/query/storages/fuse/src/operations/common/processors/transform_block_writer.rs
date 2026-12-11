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
use std::collections::VecDeque;
use std::sync::Arc;

use async_trait::async_trait;
use databend_common_base::base::ProgressValues;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_metrics::storage::metrics_inc_recluster_write_block_nums;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::AsyncAccumulatingTransform;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storage::MutationStatus;
use opendal::Operator;

use crate::FuseTable;
use crate::io::BlockSerialization;
use crate::io::BlockWriter;
use crate::io::PendingMultipartFinish;
use crate::io::StreamBlockBuilder;
use crate::io::StreamBlockProperties;
use crate::operations::MutationLogEntry;
use crate::operations::MutationLogs;

enum ResumeAfterUpload {
    Consume,
    Serialize,
    Finalize,
}

enum State {
    Consume,
    Collect(DataBlock),
    Serialize,
    UploadParts { resume: ResumeAfterUpload },
    Finalize,
    Flush,
    CompleteMultipart(Box<PendingMultipartFinish>),
}

pub struct TransformBlockBuilder {
    state: State,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,

    properties: Arc<StreamBlockProperties>,

    builder: Option<StreamBlockBuilder>,
    need_flush: bool,
    input_data_size: usize,
    input_num_rows: usize,

    input_data: VecDeque<(usize, DataBlock)>,
    output_data: Option<DataBlock>,
}

impl TransformBlockBuilder {
    pub fn try_create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        properties: Arc<StreamBlockProperties>,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(Box::new(TransformBlockBuilder {
            state: State::Consume,
            input,
            output,
            properties,
            builder: None,
            need_flush: false,
            input_data: VecDeque::new(),
            input_data_size: 0,
            input_num_rows: 0,
            output_data: None,
        })))
    }

    fn get_or_create_builder(&mut self) -> Result<&mut StreamBlockBuilder> {
        if self.builder.is_none() {
            self.builder = Some(StreamBlockBuilder::try_new_with_config(
                self.properties.clone(),
            )?);
        }
        Ok(self.builder.as_mut().unwrap())
    }

    fn split_input(&self, input: DataBlock) -> Vec<DataBlock> {
        let block_size = input.estimate_block_size(input.num_columns());
        let num_rows = input.num_rows();
        let average_row_size = block_size.div_ceil(num_rows);
        let max_rows = self
            .properties
            .block_thresholds
            .min_bytes_per_block
            .div_ceil(average_row_size)
            .min(self.properties.block_thresholds.max_rows_per_block);
        input.split_by_rows_no_tail(max_rows)
    }
}

#[async_trait]
impl Processor for TransformBlockBuilder {
    fn name(&self) -> String {
        "TransformBlockBuilder".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            // Drop any in-progress builder/pending multipart finish promptly so active S3
            // multipart uploads are aborted instead of leaked.
            self.builder = None;
            self.state = State::Consume;
            self.input.finish();
            return Ok(Event::Finished);
        }

        match self.state {
            State::Collect(_) | State::Serialize | State::Flush | State::Finalize => {
                return Ok(Event::Sync);
            }
            State::UploadParts { .. } | State::CompleteMultipart(_) => {
                return Ok(Event::Async);
            }
            State::Consume => {}
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if let Some(data_block) = self.output_data.take() {
            self.output.push_data(Ok(data_block));
            return Ok(Event::NeedConsume);
        }

        // To avoid tail fragments, flush only when the input is large enough.
        if self.need_flush
            && self
                .properties
                .block_thresholds
                .check_large_enough(self.input_num_rows, self.input_data_size)
        {
            self.state = State::Flush;
            return Ok(Event::Sync);
        }

        if !self.need_flush && !self.input_data.is_empty() {
            self.state = State::Serialize;
            return Ok(Event::Sync);
        }

        if self.input.has_data() {
            let input_data = self.input.pull_data().unwrap()?;
            self.state = State::Collect(input_data);
            return Ok(Event::Sync);
        }

        if self.input.is_finished() {
            if !self.input_data.is_empty() || self.builder.is_some() {
                self.state = State::Finalize;
                return Ok(Event::Sync);
            }
            self.output.finish();
            return Ok(Event::Finished);
        }

        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Consume) {
            State::Collect(block) => {
                // Check if the datablock is valid, this is needed to ensure data is correct
                block.check_valid()?;
                self.input_num_rows += block.num_rows();
                for block in self.split_input(block) {
                    let block_size = block.estimate_block_size(block.num_columns());
                    self.input_data_size += block_size;
                    self.input_data.push_back((block_size, block));
                }
            }
            State::Serialize => {
                while let Some((block_size, b)) = self.input_data.pop_front() {
                    self.input_data_size -= block_size;
                    self.input_num_rows -= b.num_rows();

                    let builder = self.get_or_create_builder()?;
                    builder.write(b)?;

                    let need_flush = builder.need_flush();
                    let has_pending = builder.has_pending_uploads();

                    if need_flush {
                        self.need_flush = true;
                        if has_pending {
                            self.state = State::UploadParts {
                                resume: ResumeAfterUpload::Consume,
                            };
                        }
                        return Ok(());
                    }

                    if has_pending {
                        let resume = if self.input_data.is_empty() {
                            ResumeAfterUpload::Consume
                        } else {
                            ResumeAfterUpload::Serialize
                        };
                        self.state = State::UploadParts { resume };
                        return Ok(());
                    }
                }
            }
            State::Finalize => {
                while let Some((_, b)) = self.input_data.pop_front() {
                    let builder = self.get_or_create_builder()?;
                    builder.write(b)?;

                    if builder.has_pending_uploads() {
                        self.state = State::UploadParts {
                            resume: ResumeAfterUpload::Finalize,
                        };
                        return Ok(());
                    }
                }
                self.state = State::Flush;
            }
            State::Flush => {
                if let Some(builder) = self.builder.take() {
                    if !builder.is_empty() {
                        if builder.has_active_multipart() {
                            let pending = builder.finish_multipart_prepare()?;
                            self.state = State::CompleteMultipart(Box::new(pending));
                            self.need_flush = false;
                            return Ok(());
                        }
                        let serialized = builder.finish()?;
                        self.output_data = Some(DataBlock::empty_with_meta(Box::new(serialized)));
                    }
                }
                self.need_flush = false;
            }
            _ => return Err(ErrorCode::Internal("It's a bug.")),
        }
        Ok(())
    }

    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Consume) {
            State::UploadParts { resume } => {
                if let Some(builder) = self.builder.as_mut() {
                    builder.upload_pending_parts().await?;
                }
                self.state = match resume {
                    ResumeAfterUpload::Consume => State::Consume,
                    ResumeAfterUpload::Serialize => State::Serialize,
                    ResumeAfterUpload::Finalize => State::Finalize,
                };
            }
            State::CompleteMultipart(pending) => {
                let serialized = pending.complete().await?;
                self.output_data = Some(DataBlock::empty_with_meta(Box::new(serialized)));
            }
            _ => return Err(ErrorCode::Internal("It's a bug.")),
        }
        Ok(())
    }
}

pub struct TransformBlockWriter {
    kind: MutationKind,
    dal: Operator,
    ctx: Arc<dyn TableContext>,
    // Only used in multi table insert
    table_id: Option<u64>,
}

impl TransformBlockWriter {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        kind: MutationKind,
        table: &FuseTable,
        with_tid: bool,
    ) -> Self {
        Self {
            ctx,
            dal: table.get_operator(),
            table_id: if with_tid { Some(table.get_id()) } else { None },
            kind,
        }
    }
}

#[async_trait::async_trait]
impl AsyncAccumulatingTransform for TransformBlockWriter {
    const NAME: &'static str = "TransformBlockWriter";

    async fn transform(&mut self, data: DataBlock) -> Result<Option<DataBlock>> {
        debug_assert!(data.is_empty());

        if let Some(ptr) = data.get_owned_meta() {
            if let Some(serialized) = BlockSerialization::downcast_from(ptr) {
                let extended_block_meta = if serialized.data_written {
                    BlockWriter::write_down_except_data(&self.dal, serialized).await?
                } else {
                    BlockWriter::write_down(&self.dal, serialized).await?
                };

                let bytes = if let Some(draft_virtual_block_meta) =
                    &extended_block_meta.draft_virtual_block_meta
                {
                    (extended_block_meta.block_meta.block_size
                        + draft_virtual_block_meta
                            .virtual_columns
                            .as_ref()
                            .map(|meta| meta.virtual_column_size)
                            .unwrap_or_default()) as usize
                } else {
                    extended_block_meta.block_meta.block_size as usize
                };

                self.ctx.get_write_progress().incr(&ProgressValues {
                    rows: extended_block_meta.block_meta.row_count as usize,
                    bytes,
                });

                // appending new data block
                if self.table_id.is_none() {
                    self.ctx
                        .mutation_state()
                        .add_mutation_status(MutationStatus {
                            insert_rows: extended_block_meta.block_meta.row_count,
                            update_rows: 0,
                            deleted_rows: 0,
                        });
                }

                let output = if matches!(self.kind, MutationKind::Insert) {
                    DataBlock::empty_with_meta(Box::new(extended_block_meta))
                } else {
                    if matches!(self.kind, MutationKind::Recluster) {
                        metrics_inc_recluster_write_block_nums();
                    }

                    DataBlock::empty_with_meta(Box::new(MutationLogs {
                        entries: vec![MutationLogEntry::AppendBlock {
                            block_meta: Arc::new(extended_block_meta),
                            merge_hll: false,
                        }],
                        ..Default::default()
                    }))
                };

                return Ok(Some(output));
            }
        }

        Err(ErrorCode::Internal(
            "Cannot downcast meta to BlockSerialization",
        ))
    }
}
