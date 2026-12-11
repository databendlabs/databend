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

use databend_common_catalog::plan::Filters;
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
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;

/// What COMPACT and RECLUSTER delete by the table TTL, decided from statistics: the
/// segments and blocks proven expired, and which of the blocks RECLUSTER rewrites anyway
/// may hold expired rows. Unexpired, NULL and unknown TTL values are kept.
#[derive(Clone)]
pub struct TtlDrop {
    /// Built on NOT(predicate): a range that cannot keep a row has expired.
    expired: RangeIndex,
    /// Built on the predicate: a range it may select may hold expired rows.
    has_expired: RangeIndex,
}

impl TtlDrop {
    pub fn try_create(
        func_ctx: FunctionContext,
        filters: &Filters,
        schema: TableSchemaRef,
    ) -> Result<Self> {
        let index = |expr: &RemoteExpr<String>| {
            RangeIndex::try_create(
                func_ctx.clone(),
                &expr.as_expr(&BUILTIN_FUNCTIONS),
                schema.clone(),
                StatisticsOfColumns::default(),
            )
        };
        Ok(Self {
            expired: index(&filters.inverted_filter)?,
            has_expired: index(&filters.filter)?,
        })
    }

    /// Whether every row of `segment` expired. Its blocks must prove it too: a summary
    /// written before #21267 can leave out blocks (#21305).
    pub fn segment_expired(&self, segment: &CompactSegmentInfo) -> Result<bool> {
        if self
            .expired
            .should_keep(&Self::summary_input(&segment.summary), None)
        {
            return Ok(false);
        }
        Ok(segment
            .block_metas()?
            .iter()
            .all(|block| self.block_expired(block)))
    }

    pub fn block_expired(&self, block: &BlockMeta) -> bool {
        !self
            .expired
            .should_keep(&RangeIndexInput::from_block_meta(block, None, None), None)
    }

    /// Whether rewriting `block` may remove expired rows.
    pub fn block_has_expired_rows(&self, block: &BlockMeta) -> bool {
        self.has_expired
            .should_keep(&RangeIndexInput::from_block_meta(block, None, None), None)
    }

    fn summary_input(summary: &Statistics) -> RangeIndexInput<'_> {
        RangeIndexInput::new(
            &summary.col_stats,
            summary.row_count,
            summary.spatial_stats.as_ref(),
        )
    }
}

/// Removes expired rows from the blocks maintenance rewrites.
#[derive(Clone)]
pub struct TtlRowFilter {
    func_ctx: FunctionContext,
    /// The TTL predicate over the columns of the rewritten blocks.
    expired: Expr,
}

impl TtlRowFilter {
    /// `schema` describes the blocks to filter; columns after its fields are ignored.
    pub fn try_create(
        func_ctx: FunctionContext,
        filters: &Filters,
        schema: &TableSchema,
    ) -> Result<Self> {
        let expired = filters
            .filter
            .as_expr(&BUILTIN_FUNCTIONS)
            .project_column_ref(|name| schema.index_of(name))?;
        Ok(Self { func_ctx, expired })
    }

    /// The block without the rows the predicate selects, so a NULL TTL value is kept.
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
        if expired.true_count() == 0 {
            return Ok(block);
        }
        block.filter_with_bitmap(&expired.not())
    }
}

/// Removes the expired rows of the blocks COMPACT and RECLUSTER rewrite. It counts them
/// apart from the blocks, which a later step may merge or split.
#[derive(Clone)]
pub struct TransformTtlFilter {
    row_filter: TtlRowFilter,
    deleted_rows: Arc<AtomicU64>,
}

impl TransformTtlFilter {
    pub fn new(row_filter: TtlRowFilter) -> Self {
        Self {
            row_filter,
            deleted_rows: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The rows the filter and its clones removed, for the serializers to report.
    pub fn deleted_rows(&self) -> Arc<AtomicU64> {
        self.deleted_rows.clone()
    }

    /// `block` without its expired rows, which are counted.
    pub fn filter(&self, block: DataBlock) -> Result<DataBlock> {
        let rows = block.num_rows();
        let block = self.row_filter.filter(block)?;
        self.deleted_rows
            .fetch_add((rows - block.num_rows()) as u64, Ordering::Relaxed);
        Ok(block)
    }
}

impl Transform for TransformTtlFilter {
    const NAME: &'static str = "TransformTtlFilter";

    fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        self.filter(block)
    }
}
