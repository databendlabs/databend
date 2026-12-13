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

use std::ops::Not;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::RemoteExpr;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::filter::FilterExecutor;
use databend_common_expression::types::Bitmap;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_pipeline_transforms::processors::Transform;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_pruner::RangeIndexInput;
use databend_storages_common_pruner::RangePruner;
use databend_storages_common_pruner::RangeResult;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;

use crate::statistics::ColumnDefaults;

/// The predicate selects expired rows, so only `KeepAll` permits deletion without a read.
pub struct TtlDrop {
    index: RangeIndex,
}

impl TtlDrop {
    pub fn try_create(
        func_ctx: FunctionContext,
        predicate: &RemoteExpr<String>,
        schema: TableSchemaRef,
    ) -> Result<Self> {
        let index = RangeIndex::try_create(
            func_ctx,
            &predicate.as_expr(&BUILTIN_FUNCTIONS),
            schema,
            StatisticsOfColumns::default(),
        )?;
        Ok(Self { index })
    }

    pub(super) fn segment_expiry_candidate(&self, summary: &Statistics) -> bool {
        let input = RangeIndexInput::new(
            &summary.col_stats,
            summary.row_count,
            summary.spatial_stats.as_ref(),
        );
        self.index.evaluate(&input, None) == RangeResult::KeepAll
    }

    // Summaries written before #21267 may omit blocks (#21305). Verify each block
    // before using its defaults to complete the statistics of the removed segment.
    pub(super) fn verify_expired_segment(
        &self,
        segment: &CompactSegmentInfo,
        defaults: &ColumnDefaults,
    ) -> Result<Option<Statistics>> {
        let blocks = segment.block_metas()?;
        if !blocks.iter().all(|block| self.block_expired(block)) {
            return Ok(None);
        }
        Ok(Some(
            defaults
                .segment_summary(&segment.summary, &blocks)
                .into_owned(),
        ))
    }

    fn evaluate_block(&self, block: &BlockMeta) -> RangeResult {
        self.index
            .evaluate(&RangeIndexInput::from_block_meta(block, None, None), None)
    }

    pub(super) fn block_expired(&self, block: &BlockMeta) -> bool {
        self.evaluate_block(block) == RangeResult::KeepAll
    }

    pub(super) fn block_may_have_expired_rows(&self, block: &BlockMeta) -> bool {
        self.evaluate_block(block) != RangeResult::Drop
    }
}

/// Removes the expired rows of the blocks COMPACT and RECLUSTER rewrite. It counts them
/// apart from the blocks, which a later step may merge or split.
#[derive(Clone)]
pub struct TransformTtlFilter {
    func_ctx: FunctionContext,
    expired: Expr,
    deleted_rows: Arc<AtomicU64>,
}

impl TransformTtlFilter {
    /// `schema` describes the blocks to filter; columns after its fields are ignored.
    pub fn try_create(
        func_ctx: FunctionContext,
        predicate: &RemoteExpr<String>,
        schema: &TableSchema,
    ) -> Result<Self> {
        let expired = predicate
            .as_expr(&BUILTIN_FUNCTIONS)
            .project_column_ref(|name| schema.index_of(name))?;
        Ok(Self {
            func_ctx,
            expired,
            deleted_rows: Arc::new(AtomicU64::new(0)),
        })
    }

    /// The rows the filter and its clones removed, for the serializers to report.
    pub fn deleted_rows(&self) -> Arc<AtomicU64> {
        self.deleted_rows.clone()
    }

    pub fn filter(&self, block: DataBlock) -> Result<DataBlock> {
        if block.is_empty() {
            return Ok(block);
        }
        // Sized to the block, as DELETE does: `select_to_bitmap` may select in slices
        // of this many rows.
        let mut executor = FilterExecutor::new(
            self.expired.clone(),
            self.func_ctx.clone(),
            block.num_rows(),
            None,
            &BUILTIN_FUNCTIONS,
            false,
        );
        let expired: Bitmap = executor.select_to_bitmap(&block)?.into();
        let removed = expired.true_count();
        if removed == 0 {
            return Ok(block);
        }
        self.deleted_rows
            .fetch_add(removed as u64, Ordering::Relaxed);
        block.filter_with_bitmap(&expired.not())
    }
}

impl Transform for TransformTtlFilter {
    const NAME: &'static str = "TransformTtlFilter";

    fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        self.filter(block)
    }
}
