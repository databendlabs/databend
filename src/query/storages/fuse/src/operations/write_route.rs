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

//! Cross-node skew-resistant partition write routing (`TransformFuseWriteRoute`) for distributed
//! FUSE `PARTITION BY` inserts (`TableWriteRoute`).
//!
//! Evaluates the FUSE table's normalized partition key expressions over the prepared write schema,
//! computes vectorized row hashes via `group_hash_entries`, and appends an 8-byte `Binary` route
//! key through [`HotPartitionTracker`]: small/normal partitions (`< fanout_ramp_bytes`) route
//! deterministically to one cluster node, while skewed hot partitions (`>= fanout_ramp_bytes`)
//! ramp fanout exponentially (`1 -> 2 -> 4 -> 8 -> 16 -> 32`) across cluster nodes.

use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FunctionContext;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::group_hash_entries;
use databend_common_pipeline_transforms::HotPartitionTracker;
use databend_common_pipeline_transforms::MIN_FANOUT_RAMP_BYTES;
use databend_common_pipeline_transforms::append_salted_route_key_column;
use databend_common_pipeline_transforms::processors::Transform;
use databend_common_sql::evaluator::BlockOperator;

use crate::FuseTable;

const FUSE_MIN_ROUTE_RAMP_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone)]
pub struct TransformFuseWriteRoute {
    partition_eval: Option<BlockOperator>,
    partition_key_offsets: Arc<[usize]>,
    func_ctx: FunctionContext,
    tracker: Arc<HotPartitionTracker>,
}

impl TransformFuseWriteRoute {
    pub fn try_create(
        ctx: Arc<dyn TableContext>,
        table: &FuseTable,
        input_schema: DataSchemaRef,
    ) -> Result<Self> {
        let num_input_columns = input_schema.num_fields();
        let block_thresholds = table.get_block_thresholds();
        let layout = table.get_cluster_stats_gen(ctx.clone(), 0, block_thresholds, input_schema)?;
        if layout.partition_key_index.is_empty() {
            return Err(ErrorCode::Internal(
                "TransformFuseWriteRoute requires a partitioned FuseTable",
            ));
        }

        let key_exprs = match layout.eval_operators.as_slice() {
            [] => Vec::new(),
            [BlockOperator::Map { exprs, .. }] => exprs.clone(),
            _ => {
                return Err(ErrorCode::Internal(
                    "unexpected key evaluation operators for TransformFuseWriteRoute",
                ));
            }
        };
        let num_partition_exprs = layout
            .partition_key_index
            .iter()
            .filter(|&&offset| offset >= num_input_columns)
            .count();
        let partition_exprs = key_exprs[..num_partition_exprs].to_vec();
        let partition_eval = (!partition_exprs.is_empty()).then_some(BlockOperator::Map {
            exprs: partition_exprs,
            projections: None,
        });
        let func_ctx = ctx.get_function_context()?;

        // Align cross-node hot-partition salting threshold with FUSE's intra-node
        // `PartitionKeyExchange` (`max(max_bytes_per_block, 64 MiB)`), floored at
        // `MIN_FANOUT_RAMP_BYTES`.
        let ramp_bytes = (block_thresholds.max_bytes_per_block as u64)
            .max(FUSE_MIN_ROUTE_RAMP_BYTES)
            .max(MIN_FANOUT_RAMP_BYTES);

        Ok(Self {
            partition_eval,
            partition_key_offsets: layout.partition_key_index.into(),
            func_ctx,
            tracker: Arc::new(HotPartitionTracker::new_with_ramp_bytes(ramp_bytes)),
        })
    }
}

impl Transform for TransformFuseWriteRoute {
    const NAME: &'static str = "TransformFuseWriteRoute";

    fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        if block.is_empty() {
            return Ok(append_salted_route_key_column(block, &[], &self.tracker));
        }

        let mut hashes = vec![0u64; block.num_rows()];
        if let Some(ref eval) = self.partition_eval {
            let eval_block = eval.execute(&self.func_ctx, block.clone())?;
            let hash_columns = ProjectedBlock::project(&self.partition_key_offsets, &eval_block);
            group_hash_entries(hash_columns, &mut hashes);
        } else {
            let hash_columns = ProjectedBlock::project(&self.partition_key_offsets, &block);
            group_hash_entries(hash_columns, &mut hashes);
        }

        Ok(append_salted_route_key_column(
            block,
            &hashes,
            &self.tracker,
        ))
    }
}
