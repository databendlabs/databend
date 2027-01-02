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

use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::types::binary::BinaryColumnBuilder;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::AsyncAccumulatingTransform;
use databend_common_pipeline_transforms::TransformPipelineHelper;

use super::super::MERGE_CHECK_INTERVAL;
use super::super::build::write_sst;
use super::super::codec::Key;
use super::super::codec::read_varint;
use super::super::invalid;
use super::super::serialize;
use super::super::sst::Builder;
use super::super::sst::SST_BYTES;
use super::BulkLayout;
use super::Report;
use super::binary;
use crate::FuseTable;
use crate::operations::current_node_memory_budget;
use crate::secondary_index::IndexWrite;
use crate::secondary_index::check_index_aborting;
use crate::secondary_index::run_index_task;

impl BulkLayout {
    pub fn build_writer(
        &self,
        ctx: Arc<dyn TableContext>,
        table: Arc<dyn Table>,
        pipeline: &mut Pipeline,
    ) -> Result<()> {
        let partition = self.partition(&ctx.get_cluster().local_id)?;
        // Reserve space for sort, read-ahead, compression, filters and PUT.
        let limit = (current_node_memory_budget(&ctx, 60, 1)? / 8).min(4 * SST_BYTES);
        if limit == 0 {
            return Err(ErrorCode::MemoryExceedsLimit(
                "No memory available for SECONDARY index writer",
            ));
        }
        if pipeline.output_len() != 1 {
            return Err(invalid("expected one ordered posting stream per worker"));
        }
        pipeline.add_async_accumulating_transformer(|| {
            Writer(Some(State {
                ctx: ctx.clone(),
                table: table.clone(),
                write: self.write,
                report: Report {
                    attempt: self.attempt,
                    partition,
                    ..Default::default()
                },
                start: Instant::now(),
                limit,
                builder: Builder::default(),
                key: vec![],
            }))
        });
        Ok(())
    }
}

struct State {
    ctx: Arc<dyn TableContext>,
    table: Arc<dyn Table>,
    write: IndexWrite,
    report: Report,
    start: Instant,
    limit: usize,
    builder: Builder,
    key: Key,
}

impl State {
    async fn seal(&mut self) -> Result<()> {
        write_sst(
            &mut self.builder,
            FuseTable::try_from_table(self.table.as_ref())?,
            self.write,
            &mut self.report.files,
            || check_index_aborting(self.ctx.as_ref()),
        )
        .await
    }

    async fn consume(&mut self, data: DataBlock) -> Result<()> {
        let keys = binary(&data, 0)?;
        let values = binary(&data, 1)?;
        for (i, (key, mut value)) in keys.iter().zip(values.iter()).enumerate() {
            if i.is_multiple_of(MERGE_CHECK_INTERVAL) {
                check_index_aborting(self.ctx.as_ref())?;
            }
            if key.is_empty() {
                let seq = read_varint(&mut value)?;
                let count = read_varint(&mut value)?;
                if !value.is_empty() || !self.report.scanned.insert(seq) {
                    return Err(invalid("invalid or duplicate scan completion"));
                }
                self.report.postings = self
                    .report
                    .postings
                    .checked_add(count)
                    .ok_or_else(|| invalid("posting count overflow"))?;
                continue;
            }
            if key != self.key {
                if key < self.key.as_slice() {
                    return Err(invalid("unordered bulk load stream"));
                }
                if !self.key.is_empty() {
                    self.builder.finish_posting(&self.key)?;
                    if self.builder.needs_flush(self.limit) {
                        self.seal().await?;
                    }
                }
                self.key.clear();
                self.key.extend_from_slice(key);
            }
            let mut seq = 0u64;
            while !value.is_empty() {
                seq = seq
                    .checked_add(read_varint(&mut value)?)
                    .ok_or_else(|| invalid("posting sequence overflow"))?;
                self.builder.push_seq(seq);
            }
        }
        Ok(())
    }
}

// Keep CPU work on the query runtime. Only one builder or in-flight upload
// is retained per range, irrespective of how many files it produces.
struct Writer(Option<State>);

#[async_trait::async_trait]
impl AsyncAccumulatingTransform for Writer {
    const NAME: &'static str = "SecondaryIndexWriter";

    async fn transform(&mut self, data: DataBlock) -> Result<Option<DataBlock>> {
        let mut state = self.0.take().unwrap();
        self.0 = Some(
            run_index_task(async move {
                if state.report.scan_ms == 0 {
                    state.report.scan_ms = state.start.elapsed().as_millis() as u64;
                }
                state.consume(data).await?;
                Ok(state)
            })
            .await?,
        );
        Ok(None)
    }

    async fn on_finish(&mut self, output: bool) -> Result<Option<DataBlock>> {
        if !output {
            return Ok(None);
        }
        let mut state = self.0.take().unwrap();
        run_index_task(async move {
            if !state.key.is_empty() {
                state.builder.finish_posting(&state.key)?;
                state.seal().await?;
            }
            Ok(Some(DataBlock::new_from_columns(vec![Column::Binary(
                BinaryColumnBuilder::repeat(&serialize(&state.report)?, 1).build(),
            )])))
        })
        .await
    }
}
