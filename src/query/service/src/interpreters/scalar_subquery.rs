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

use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_sql::BindContext;
use databend_common_sql::ColumnSet;
use databend_common_sql::IndexType;
use databend_common_sql::MetadataRef;
use databend_common_sql::Symbol;
use databend_common_sql::optimizer::ir::PlannedQuery;
use databend_common_sql::optimizer::ir::QueryPlan;
use databend_common_sql::plans::Plan;
use parking_lot::RwLock;

use crate::interpreters::access::Accessor;
use crate::interpreters::query_executor::ServiceQueryExecutor;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::sessions::QueryContext;
use crate::sessions::TableContextQueryState;

const MAX_SCALAR_SUBQUERY_PARTITIONS: usize = 16;
const MAX_SCALAR_SUBQUERY_ROWS: usize = 1_000_000;
const MAX_SCALAR_SUBQUERY_BYTES: usize = 64 * 1024 * 1024;
const MAX_FOLDED_SCALAR_BYTES: usize = 64 * 1024;

/// Speculatively evaluate a small, locally-planned scalar subquery bounded by `Limit(2)` during
/// optimization. Returns `Some(Scalar::Null)` for 0 rows, `Some(val)` for 1 row, or `None` when
/// folding should fall back to normal join execution (privilege failure, over scan/value budget,
/// >1 row, or non-abort error).
pub(super) async fn eval_scalar_subquery(
    parent_ctx: &Arc<QueryContext>,
    planned: PlannedQuery,
    metadata: MetadataRef,
    output_column: Symbol,
    source_tables: &[IndexType],
) -> Result<Option<Scalar>> {
    if parent_ctx.is_nested_execution_forbidden() {
        return Ok(None);
    }
    let sub_ctx = QueryContext::create_from(parent_ctx);

    let rbac_plan = Plan::Query {
        s_expr: Box::new(QueryPlan::Planned(planned.clone())),
        metadata: metadata.clone(),
        bind_context: Box::new(BindContext::new()),
        rewrite_kind: None,
        formatted_ast: None,
        ignore_result: false,
    };
    if Accessor::create(sub_ctx.clone())
        .check(&rbac_plan)
        .await
        .is_err()
    {
        return Ok(None);
    }

    {
        let meta = metadata.read();
        for &idx in source_tables {
            if let Some(table) = meta.tables().get(idx) {
                sub_ctx.attach_table(
                    table.catalog(),
                    table.database(),
                    table.name(),
                    table.table(),
                );
            }
        }
    }

    let mut state_guard = sub_ctx.begin_speculative_subquery();
    let outcome = async {
        let exec_metadata = Arc::new(RwLock::new(metadata.read().clone()));
        let mut builder = PhysicalPlanBuilder::new(exec_metadata, sub_ctx.clone(), false);
        let physical_plan = builder
            .build_query(&planned, ColumnSet::from([output_column]))
            .await
            .ok()?;
        if !within_scan_budget(&physical_plan) {
            return None;
        }

        let col_idx = physical_plan
            .output_schema()
            .ok()?
            .index_of(&output_column.to_string())
            .ok()?;

        state_guard.mark_executed();
        let blocks = ServiceQueryExecutor::new(sub_ctx.clone())
            .execute_query_with_physical_plan(&physical_plan)
            .await
            .ok()?;
        let scalar = extract_single_scalar(&blocks, col_idx)?;
        (scalar.as_ref().memory_size() <= MAX_FOLDED_SCALAR_BYTES).then_some(scalar)
    }
    .await;

    match outcome {
        Some(scalar) => {
            state_guard.commit();
            Ok(Some(scalar))
        }
        None => {
            drop(state_guard);
            if let Err(err) = sub_ctx.check_aborting() {
                return Err(err.with_context("scalar subquery aborted"));
            }
            Ok(None)
        }
    }
}

fn within_scan_budget(plan: &PhysicalPlan) -> bool {
    if plan.is_distributed_plan() {
        return false;
    }

    let mut sources = Vec::new();
    plan.get_all_data_source(&mut sources);
    let (mut total_parts, mut total_rows, mut total_bytes) = (0usize, 0usize, 0usize);
    for (_, source) in &sources {
        if matches!(
            source.parts.kind,
            PartitionsShuffleKind::BroadcastCluster | PartitionsShuffleKind::BroadcastWarehouse
        ) {
            return false;
        }
        total_parts = total_parts
            .saturating_add(source.parts.len().max(source.statistics.partitions_scanned));
        total_rows = total_rows.saturating_add(source.statistics.read_rows);
        total_bytes = total_bytes.saturating_add(source.statistics.read_bytes);
    }
    total_parts <= MAX_SCALAR_SUBQUERY_PARTITIONS
        && total_rows <= MAX_SCALAR_SUBQUERY_ROWS
        && total_bytes <= MAX_SCALAR_SUBQUERY_BYTES
}

fn extract_single_scalar(blocks: &[DataBlock], col_idx: usize) -> Option<Scalar> {
    let mut total_rows = 0usize;
    let mut first_non_empty: Option<&DataBlock> = None;
    for block in blocks {
        let rows = block.num_rows();
        if rows == 0 {
            continue;
        }
        total_rows += rows;
        if total_rows > 1 {
            return None;
        }
        first_non_empty = Some(block);
    }
    match first_non_empty {
        None => Some(Scalar::Null),
        Some(block) => block
            .columns()
            .get(col_idx)?
            .index(0)
            .map(|scalar| scalar.to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::number::NumberColumn;

    use super::extract_single_scalar;

    fn i64_block(values: &[i64]) -> DataBlock {
        let col = Column::Number(NumberColumn::Int64(values.to_vec().into()));
        DataBlock::new(vec![BlockEntry::Column(col)], values.len())
    }

    #[test]
    fn test_extract_single_scalar() {
        assert_eq!(extract_single_scalar(&[], 0), Some(Scalar::Null));
        assert_eq!(
            extract_single_scalar(&[i64_block(&[])], 0),
            Some(Scalar::Null)
        );
        assert_eq!(
            extract_single_scalar(&[i64_block(&[]), i64_block(&[42])], 0),
            Some(Scalar::Number(NumberScalar::Int64(42)))
        );
        assert_eq!(extract_single_scalar(&[i64_block(&[1, 2])], 0), None);
        assert_eq!(
            extract_single_scalar(&[i64_block(&[1]), i64_block(&[2])], 0),
            None
        );
        assert_eq!(extract_single_scalar(&[i64_block(&[42])], 1), None);
    }
}
