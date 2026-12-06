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

//! Recluster of ordered blocks that merges only the cluster keys, then streams the other
//! columns into the output blocks.
//!
//! ```text
//!  LineagePartitioner ─┐                                     ┌─ serialize 0
//!  LineageWorker 0 ────┤                                     │
//!  ...                 ├── resize(N) ───────────────────────►├─ ...
//!  LineageWorker N-1 ──┘                                     └─ serialize N-1
//!            ▲  ▲
//!            └──┴── Arc<LineageStream>: work queues, decoded pages, outputs in flight
//! ```
//!
//! The partitioner reads the key fields of every input block; workers decode them, and the
//! last one merges the keys alone into the source `(run, row)` of every output row, the
//! lineage, and cuts it into outputs. The partitioner then reads the other fields in windows,
//! by the output that needs them first, and cuts the bytes into whole pages that workers decode
//! independently. Once every run decoded the rows of an output, a worker gathers the output,
//! copying each row once, and pushes it to its serializer. Only the outputs in a window are in
//! flight, so the rows decoded are bounded by the window, not by the task.

databend_common_tracing::register_module_tag!("[FUSE-RECLUSTER]");

mod input;
mod partitioner;
mod plan;
mod stream;
mod worker;

use std::collections::BTreeSet;
use std::sync::Arc;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::ReclusterTask;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContextQueryState;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::types::DataType;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::BlockReader;
use databend_common_storages_fuse::operations::ReclusterIndexMergeState;
use databend_common_storages_fuse::statistics::ClusterStatsGenerator;

use self::input::TaskInput;
use self::partitioner::LineagePartitioner;
use self::stream::LineageStream;
use self::stream::OutputSpec;
use self::worker::LineageWorker;
use crate::sessions::QueryContext;

/// The table fields the cluster keys are computed from, `None` if the key operators reshape
/// the block in a way the lineage stream does not follow.
pub fn lineage_key_fields(stats: &ClusterStatsGenerator, num_fields: usize) -> Option<Vec<usize>> {
    let mut fields = BTreeSet::new();
    for desc in stats.sort_descs() {
        if desc.offset < num_fields {
            fields.insert(desc.offset);
        }
    }
    for operator in &stats.eval_operators {
        match operator {
            BlockOperator::Map {
                exprs,
                projections: None,
            } => {
                for expr in exprs {
                    fields.extend(expr.column_refs().into_keys().filter(|i| *i < num_fields));
                }
            }
            _ => return None,
        }
    }
    Some(fields.into_iter().collect())
}

/// Builds the sources of a MergeBlocks task that end in `max_threads` outputs of ordered output
/// blocks with the extra cluster key columns, as the serializers take them. With `index_merge`,
/// the stream publishes its lineage to the index merge of the task as soon as the keys are
/// merged, and every block carries where its rows come from.
#[allow(clippy::too_many_arguments)]
pub fn build_recluster_lineage_pipeline(
    ctx: Arc<QueryContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    task: &ReclusterTask,
    stats: &ClusterStatsGenerator,
    key_fields: Vec<usize>,
    thresholds: BlockThresholds,
    enable_fixed_rows: bool,
    max_threads: usize,
    max_io_requests: usize,
    index_merge: Option<Arc<ReclusterIndexMergeState>>,
) -> Result<()> {
    let schema = table.schema();
    let num_fields = schema.fields().len();
    let reader = BlockReader::create(
        ctx.clone(),
        table.file_owner(),
        table.get_operator(),
        schema.clone(),
        Projection::Columns((0..num_fields).collect()),
        CachePolicy::READ_ONLY,
    )?;
    let input = Arc::new(TaskInput::try_create(
        task, &reader, num_fields, key_fields,
    )?);
    let workers = max_threads.max(1);
    let spec = OutputSpec {
        keys: SortKeyDescription::new(
            stats.sort_descs().into(),
            DataSchemaRefExt::create(stats.out_fields.clone()),
            enable_fixed_rows,
        )?,
        enable_fixed_rows,
        thresholds,
        operators: CompoundBlockOperator::compact_map(stats.eval_operators.clone(), num_fields),
        func_ctx: stats.func_ctx.clone(),
        data_types: schema
            .fields()
            .iter()
            .map(|field| DataType::from(field.data_type()))
            .collect(),
        field_names: schema
            .fields()
            .iter()
            .map(|field| field.name().to_string())
            .collect(),
        // One output more than the serializers keeps them busy while an output gathers.
        window: workers + 1,
    };
    let stream = LineageStream::try_create(
        input,
        reader,
        spec,
        index_merge,
        ctx.clone().get_abort_checker(),
    )?;
    if stream.input.runs.is_empty() {
        stream.build_plan()?;
    }

    let mut items = Vec::with_capacity(workers + 1);
    let output = OutputPort::create();
    items.push(PipeItem::create(
        ProcessorPtr::create(LineagePartitioner::create(
            output.clone(),
            stream.clone(),
            table.get_operator(),
            max_io_requests,
        )),
        vec![],
        vec![output],
    ));
    for _ in 0..workers {
        let output = OutputPort::create();
        items.push(PipeItem::create(
            ProcessorPtr::create(LineageWorker::create(output.clone(), stream.clone())),
            vec![],
            vec![output],
        ));
    }
    pipeline.add_pipe(Pipe::create(0, workers + 1, items));
    pipeline.try_resize(workers)
}
