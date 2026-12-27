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
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::RemoteExpr;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::filter_helper::FilterHelpers;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::BooleanType;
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
    leaf_column_ids: Vec<ColumnId>,
}

impl TtlDrop {
    pub fn try_create(
        func_ctx: FunctionContext,
        predicate: &RemoteExpr<String>,
        schema: TableSchemaRef,
    ) -> Result<Self> {
        let predicate = predicate.as_expr(&BUILTIN_FUNCTIONS);
        let mut leaf_column_ids = Vec::new();
        for name in predicate.column_refs().keys() {
            let ids = schema.field_with_name(name)?.leaf_column_ids();
            // RangeIndex can resolve a top-level name like `a:1` to a tuple field.
            // Never delete a block using another column's statistics.
            if schema.leaf_columns_of(name) != ids {
                return Err(ErrorCode::SemanticError(format!(
                    "Ambiguous TTL column '{name}'"
                )));
            }
            leaf_column_ids.extend(ids);
        }
        leaf_column_ids.sort_unstable();
        leaf_column_ids.dedup();
        let index =
            RangeIndex::try_create(func_ctx, &predicate, schema, StatisticsOfColumns::default())?;
        Ok(Self {
            index,
            leaf_column_ids,
        })
    }

    /// The stored columns the predicate reads.
    pub fn leaf_column_ids(&self) -> &[ColumnId] {
        &self.leaf_column_ids
    }

    pub(crate) fn segment_expiry_candidate(&self, summary: &Statistics) -> bool {
        let input = RangeIndexInput::new(
            &summary.col_stats,
            summary.row_count,
            summary.spatial_stats.as_ref(),
        );
        self.index.evaluate(&input, None) == RangeResult::KeepAll
    }

    // Summaries written before #21267 may omit blocks (#21305). Verify each block
    // before using its defaults to complete the statistics of the removed segment.
    pub(crate) fn verify_expired_segment(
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

    pub(crate) fn block_expired(&self, block: &BlockMeta) -> bool {
        self.evaluate_block(block) == RangeResult::KeepAll
    }

    pub(crate) fn block_may_have_expired_rows(&self, block: &BlockMeta) -> bool {
        self.evaluate_block(block) != RangeResult::Drop
    }
}

/// Filters expired rows during COMPACT and RECLUSTER.
/// Counts deletions independently of downstream block merges and splits.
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

    pub fn add_deleted_rows(&self, rows: u64) {
        self.deleted_rows.fetch_add(rows, Ordering::Relaxed);
    }

    /// Column indexes referenced by the TTL predicate.
    pub fn fields(&self) -> Vec<usize> {
        let mut fields: Vec<usize> = self.expired.column_refs().into_keys().collect();
        fields.sort_unstable();
        fields
    }

    /// The rows of `block` to keep, or `None` if none expired. Counts the expired rows
    /// as removed.
    pub fn alive_rows(&self, block: &DataBlock) -> Result<Option<Bitmap>> {
        self.alive_rows_in_mask(block, None)
    }

    /// Evaluates TTL expiration over `block`, incrementing `deleted_rows` only for expired
    /// rows where `owner_mask` is set (or all expired rows when `owner_mask` is `None`).
    pub fn alive_rows_in_mask(
        &self,
        block: &DataBlock,
        owner_mask: Option<&Bitmap>,
    ) -> Result<Option<Bitmap>> {
        if block.is_empty() {
            return Ok(None);
        }
        // A single comparison, evaluated over the whole block as `FilterExecutor` does
        // one: nothing to short-circuit, and no row selection to build.
        let expired = Evaluator::new(block, &self.func_ctx, &BUILTIN_FUNCTIONS)
            .run(&self.expired)?
            .try_downcast::<BooleanType>()?;
        let expired = FilterHelpers::filter_to_bitmap(expired, block.num_rows());
        let removed = expired.len() - expired.null_count();
        if removed == 0 {
            return Ok(None);
        }
        let alive: Bitmap = (!expired).into();
        let owned_removed = match owner_mask {
            Some(mask) => mask
                .true_count()
                .saturating_sub((&alive & mask).true_count()),
            None => removed,
        };
        if owned_removed > 0 {
            self.add_deleted_rows(owned_removed as u64);
        }
        Ok(Some(alive))
    }

    pub fn filter(&self, block: DataBlock) -> Result<DataBlock> {
        match self.alive_rows(&block)? {
            Some(alive) => block.filter_with_bitmap(&alive),
            None => Ok(block),
        }
    }
}

impl Transform for TransformTtlFilter {
    const NAME: &'static str = "TransformTtlFilter";

    fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        self.filter(block)
    }
}
