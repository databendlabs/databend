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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_base::base::Progress;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::types::binary::BinaryColumnBuilder;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::AsyncSource;
use databend_common_pipeline::sources::AsyncSourcer;
use databend_common_pipeline_transforms::traits::SortSpiller;
use databend_common_pipeline_transforms::traits::SpillReader;
use parking_lot::Mutex;

use super::super::build::IndexBlock;
use super::super::build::Keys;
use super::super::build::merge_range;
use super::super::build::scan;
use super::super::codec::varint;
use super::super::invalid;
use super::BulkPlan;
use super::plan::Replay;
use crate::FuseTable;
use crate::operations::current_node_memory_budget;
use crate::secondary_index::check_index_aborting;
use crate::secondary_index::run_index_task;

/// Empty keys are reserved for block completion records. Even NULL has a
/// nonempty encoding. Keep these records in-band through spill and shuffle.
pub(super) fn pack(ctx: &dyn TableContext, mut columns: Vec<Keys>) -> Result<DataBlock> {
    if columns.len() == 1 {
        // Large blocks and replay samples are already a complete sorted run.
        let col = columns.pop().unwrap();
        let n = col.offsets.len() - 1;
        let offsets = std::iter::once(0)
            .chain(col.offsets.into_iter().map(u64::from))
            .collect();
        let keys = BinaryColumnBuilder::from_data(col.bytes, offsets);
        let mut values = BinaryColumnBuilder::with_capacity(n + 1, (n + 1) * 2);
        varint(col.seq, &mut values.data);
        let width = values.data.len();
        varint(n as u64, &mut values.data);
        values.commit_row();
        for _ in 0..n {
            values.data.extend_from_within(..width);
            values.commit_row();
        }
        return Ok(DataBlock::new_from_columns(vec![
            Column::Binary(keys.build()),
            Column::Binary(values.build()),
        ]));
    }
    let rows: usize = columns.iter().map(|c| c.offsets.len()).sum();
    let mut keys =
        BinaryColumnBuilder::with_capacity(rows, columns.iter().map(|c| c.bytes.len()).sum());
    let mut values = BinaryColumnBuilder::with_capacity(rows, rows * 2);
    for col in &columns {
        keys.commit_row();
        varint(col.seq, &mut values.data);
        varint((col.offsets.len() - 1) as u64, &mut values.data);
        values.commit_row();
    }
    merge_range(
        || check_index_aborting(ctx),
        &columns,
        &[],
        &[2],
        |key, seqs| {
            keys.put_slice(key);
            keys.commit_row();
            let mut prev = 0;
            for &seq in seqs {
                varint(seq - prev, &mut values.data);
                prev = seq;
            }
            values.commit_row();
        },
    )?;
    Ok(DataBlock::new_from_columns(vec![
        Column::Binary(keys.build()),
        Column::Binary(values.build()),
    ]))
}

struct Scan<S> {
    ctx: Arc<dyn TableContext>,
    table: Arc<dyn Table>,
    column: u32,
    blocks: Arc<Vec<IndexBlock>>,
    next: Arc<AtomicUsize>,
    replay: Arc<Mutex<Vec<Replay>>>,
    spiller: S,
    pending: Option<DataBlock>,
    rows: usize,
}

impl BulkPlan {
    pub fn build_scan(
        &self,
        ctx: Arc<dyn TableContext>,
        table: Arc<dyn Table>,
        spiller: impl SortSpiller,
        pipeline: &mut Pipeline,
    ) -> Result<()> {
        let blocks = self
            .shards
            .get(&ctx.get_cluster().local_id)
            .ok_or_else(|| invalid("missing bulk load shard"))?;
        let budget = current_node_memory_budget(&ctx, 60, 1)?;
        let rows = (ctx.get_settings().get_max_block_size()? as usize).clamp(1, 65536);
        let max_rows = blocks
            .iter()
            .map(|b| b.meta.row_count as usize)
            .max()
            .unwrap_or_default()
            .max(rows);
        let threads = (ctx.get_settings().get_max_threads()? as usize)
            .saturating_mul(2)
            .min(64)
            .min(blocks.len() + self.replay.lock().len())
            .min(budget / max_rows.saturating_mul(192))
            .max(1);
        let next = Arc::new(AtomicUsize::new(0));
        // scan() accounts the base column. Do not count exchange rows twice.
        let progress = Arc::new(Progress::create());
        pipeline.add_source(
            |out| {
                AsyncSourcer::create(progress.clone(), out, Scan {
                    ctx: ctx.clone(),
                    table: table.clone(),
                    column: self.layout.column_id,
                    blocks: blocks.clone(),
                    next: next.clone(),
                    replay: self.replay.clone(),
                    spiller: spiller.clone(),
                    pending: None,
                    rows,
                })
            },
            threads,
        )
    }
}

#[async_trait::async_trait]
impl<S: SortSpiller> AsyncSource for Scan<S> {
    const NAME: &'static str = "SecondaryIndexScan";

    async fn generate(&mut self) -> Result<Option<DataBlock>> {
        let data = if let Some(data) = self.pending.take() {
            data
        } else {
            let replay = self.replay.lock().pop();
            match replay {
                Some(Replay::Memory(data)) => data,
                Some(Replay::Spill(path)) => {
                    let reader = self.spiller.reader(&path)?;
                    run_index_task(async move { reader.read() }).await?
                }
                None => {
                    let blocks = self.blocks.clone();
                    let next = self.next.clone();
                    let ctx = self.ctx.clone();
                    let table = self.table.clone();
                    let column = self.column;
                    let rows = self.rows;
                    let batch = run_index_task(async move {
                        let base = FuseTable::try_from_table(table.as_ref())?;
                        let mut keys = Vec::new();
                        let mut count = 0;
                        while count < rows && keys.len() < 16 {
                            let i = next.fetch_add(1, Ordering::Relaxed);
                            let Some(block) = blocks.get(i) else { break };
                            check_index_aborting(ctx.as_ref())?;
                            let col = scan(ctx.clone(), base, column, block.clone()).await?;
                            count += col.offsets.len();
                            keys.push(col);
                        }
                        if keys.is_empty() {
                            Ok(None)
                        } else {
                            pack(ctx.as_ref(), keys).map(Some)
                        }
                    })
                    .await?;
                    let Some(batch) = batch else { return Ok(None) };
                    batch
                }
            }
        };
        if data.num_rows() > self.rows {
            self.pending = Some(data.slice(self.rows..data.num_rows()));
            Ok(Some(data.slice(0..self.rows)))
        } else {
            Ok(Some(data))
        }
    }
}
