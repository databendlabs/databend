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

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::collections::HashSet;

    use databend_common_expression::ConstantFolder;
    use databend_common_expression::FromData;
    use databend_common_expression::RawExpr;
    use databend_common_expression::Scalar;
    use databend_common_expression::type_check;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::UInt64Type;
    use databend_common_functions::BUILTIN_FUNCTIONS;

    use super::*;

    #[test]
    fn test_fuse_write_route_evaluates_partition_expr_and_fans_out_skew() -> Result<()> {
        // Partition expression `col(0) % 4` appended at offset 2.
        let raw_expr = RawExpr::FunctionCall {
            span: None,
            name: "modulo".to_string(),
            params: vec![],
            args: vec![
                RawExpr::ColumnRef {
                    span: None,
                    id: 0usize,
                    data_type: DataType::Number(NumberDataType::UInt64),
                    display_name: "id".to_string(),
                },
                RawExpr::Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::UInt64(4)),
                    data_type: Some(DataType::Number(NumberDataType::UInt64)),
                },
            ],
        };
        let typed_expr = type_check::check(raw_expr, &BUILTIN_FUNCTIONS)?;
        let mod_expr = ConstantFolder::fold(
            Cow::Owned(typed_expr),
            &FunctionContext::default(),
            &BUILTIN_FUNCTIONS,
        )
        .0
        .into_owned();

        let mut router = TransformFuseWriteRoute {
            partition_eval: Some(BlockOperator::Map {
                exprs: vec![mod_expr],
                projections: None,
            }),
            partition_key_offsets: Arc::from([2usize]),
            func_ctx: FunctionContext::default(),
            tracker: Arc::new(HotPartitionTracker::new_with_ramp_bytes(1024)),
        };

        // Below ramp (`1 KiB`): equal `id % 4` values map to identical 8-byte route keys, and
        // input columns stay intact without leaking the evaluated temporary partition expression.
        let small = DataBlock::new_from_columns(vec![
            UInt64Type::from_data(vec![1u64, 2, 5, 6]),
            UInt64Type::from_data(vec![10u64, 20, 50, 60]),
        ]);
        let routed = router.transform(small)?;
        assert_eq!(routed.num_columns(), 3);
        assert_eq!(routed.num_rows(), 4);
        let route_col = routed.get_by_offset(2);
        assert_eq!(route_col.index(0), route_col.index(2));
        assert_eq!(route_col.index(1), route_col.index(3));
        assert_ne!(route_col.index(0), route_col.index(1));

        // Exceed `1 KiB` ramp on `id % 4 == 0`: subsequent blocks rotate across salted route keys,
        // while normal partition `id % 4 == 3` stays pinned to 1 deterministic key across blocks.
        let hot_ids: Vec<u64> = (0..128u64).map(|i| i * 4).collect();
        let _ = router.transform(DataBlock::new_from_columns(vec![
            UInt64Type::from_data(hot_ids),
            UInt64Type::from_data(vec![42u64; 128]),
        ]))?;

        let mut hot_keys: HashSet<Vec<u8>> = HashSet::new();
        let mut cold_keys: HashSet<Vec<u8>> = HashSet::new();
        for b in 0..4u64 {
            let probe = router.transform(DataBlock::new_from_columns(vec![
                UInt64Type::from_data(vec![b * 4]),
                UInt64Type::from_data(vec![1u64]),
            ]))?;
            hot_keys.extend(
                probe
                    .get_by_offset(2)
                    .value()
                    .as_column()
                    .unwrap()
                    .as_binary()
                    .unwrap()
                    .iter()
                    .map(|k| k.to_vec()),
            );

            let cold_probe = router.transform(DataBlock::new_from_columns(vec![
                UInt64Type::from_data(vec![b * 4 + 3]),
                UInt64Type::from_data(vec![1u64]),
            ]))?;
            cold_keys.extend(
                cold_probe
                    .get_by_offset(2)
                    .value()
                    .as_column()
                    .unwrap()
                    .as_binary()
                    .unwrap()
                    .iter()
                    .map(|k| k.to_vec()),
            );
        }
        assert!(
            hot_keys.len() >= 2,
            "hot partition must fan out across multiple route keys, got {}",
            hot_keys.len()
        );
        assert_eq!(cold_keys.len(), 1);
        Ok(())
    }
}
