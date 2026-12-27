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

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::plan::Partitions;
use databend_common_catalog::table::CompactionLimits;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::FieldIndex;
use databend_common_io::constants::DEFAULT_BLOCK_PER_SEGMENT;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::OneBlockSource;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::TableSnapshot;

use crate::FUSE_OPT_KEY_BLOCK_PER_SEGMENT;
use crate::FuseTable;
use crate::Table;
use crate::TableContext;
use crate::operations::PlanOutcome;
use crate::operations::TtlDrop;
use crate::operations::common::CommitMeta;
use crate::operations::common::CommitSink;
use crate::operations::common::ConflictResolveContext;
use crate::operations::common::MutationGenerator;
use crate::operations::common::SnapshotChanges;
use crate::operations::mutation::BlockCompactMutator;
use crate::operations::mutation::CompactSelectionStats;
use crate::operations::mutation::SegmentCompactMutator;
use crate::operations::mutation::SegmentCompactionState;
use crate::operations::mutation::compact_part_segment_locations;

pub struct CompactBlocksPlan {
    pub partitions: Partitions,
    pub base_snapshot: Arc<TableSnapshot>,
    pub touched_segments: Vec<String>,
    pub stats: CompactSelectionStats,
}

pub struct CompactSegmentsPlan {
    pub compaction: SegmentCompactionState,
    pub base_snapshot: Arc<TableSnapshot>,
    pub table_meta_timestamps: databend_storages_common_table_meta::meta::TableMetaTimestamps,
    pub touched_segments: Vec<String>,
}

#[derive(Clone)]
pub struct CompactOptions {
    // the snapshot that compactor working on, it never changed during phases compaction.
    pub base_snapshot: Arc<TableSnapshot>,
    pub block_per_seg: usize,
    pub num_segment_limit: Option<usize>,
    pub num_block_limit: Option<usize>,
}

impl FuseTable {
    #[async_backtrace::framed]
    pub async fn plan_compact_segments(
        &self,
        ctx: Arc<dyn TableContext>,
        num_segment_limit: Option<usize>,
        max_touched_segments: Option<usize>,
        claimed_segments: &HashSet<String>,
    ) -> Result<PlanOutcome<CompactSegmentsPlan>> {
        self.plan_compact_segments_with_mode(
            ctx,
            num_segment_limit,
            max_touched_segments,
            claimed_segments,
            false,
        )
        .await
    }

    /// Selects mergeable segments for `EXPLAIN` without writing segment/stats objects or
    /// populating caches.
    #[async_backtrace::framed]
    pub async fn explain_compact_segments(
        &self,
        ctx: Arc<dyn TableContext>,
        num_segment_limit: Option<usize>,
        max_touched_segments: Option<usize>,
    ) -> Result<Option<CompactSegmentsPlan>> {
        Ok(self
            .plan_compact_segments_with_mode(
                ctx,
                num_segment_limit,
                max_touched_segments,
                &HashSet::new(),
                true,
            )
            .await?
            .plan)
    }

    #[async_backtrace::framed]
    async fn plan_compact_segments_with_mode(
        &self,
        ctx: Arc<dyn TableContext>,
        num_segment_limit: Option<usize>,
        max_touched_segments: Option<usize>,
        claimed_segments: &HashSet<String>,
        dry_run: bool,
    ) -> Result<PlanOutcome<CompactSegmentsPlan>> {
        let compact_options = if let Some(v) = self
            .compact_options_with_segment_limit(num_segment_limit, ctx.cache_policy())
            .await?
        {
            v
        } else {
            return Ok(PlanOutcome::empty(false));
        };

        let table_meta_timestamps =
            ctx.get_table_meta_timestamps(self, Some(compact_options.base_snapshot.clone()))?;
        let mut segment_compactor = SegmentCompactMutator::try_create(
            ctx.clone(),
            compact_options,
            self.meta_location_generator().clone(),
            self.operator.clone(),
            self.cluster_key_info(),
            table_meta_timestamps,
            self.file_owner(),
        )?;
        segment_compactor.partition_key_count = self.partition_key_count();
        segment_compactor.partition_key_id = self.partition_key_id();
        segment_compactor.claimed_segments = claimed_segments.clone();
        segment_compactor.max_touched_segments = max_touched_segments;
        segment_compactor.dry_run = dry_run;

        let has_work = segment_compactor.target_select().await?;
        let base_snapshot = segment_compactor.base_snapshot().clone();
        let compaction = segment_compactor.into_compaction_state();
        let skipped_claimed = compaction.skipped_claimed_segments;
        if !has_work {
            return Ok(PlanOutcome::empty(skipped_claimed));
        }

        let touched_segments = compaction.touched_segment_locations(&base_snapshot);
        Ok(PlanOutcome::planned(
            CompactSegmentsPlan {
                compaction,
                base_snapshot,
                table_meta_timestamps,
                touched_segments,
            },
            skipped_claimed,
        ))
    }

    #[async_backtrace::framed]
    pub(crate) async fn do_compact_segments(
        &self,
        ctx: Arc<dyn TableContext>,
        pipeline: &mut Pipeline,
        num_segment_limit: Option<usize>,
    ) -> Result<()> {
        let Some(plan) = self
            .plan_compact_segments(ctx.clone(), num_segment_limit, None, &HashSet::new())
            .await?
            .plan
        else {
            return Ok(());
        };
        self.build_compact_segment_pipeline(
            ctx,
            pipeline,
            plan.compaction,
            plan.base_snapshot,
            plan.table_meta_timestamps,
        )
    }

    pub fn build_compact_segment_pipeline(
        &self,
        ctx: Arc<dyn TableContext>,
        pipeline: &mut Pipeline,
        compaction: SegmentCompactionState,
        base_snapshot: Arc<TableSnapshot>,
        table_meta_timestamps: databend_storages_common_table_meta::meta::TableMetaTimestamps,
    ) -> Result<()> {
        let snapshot_changes = SnapshotChanges {
            appended_segments: vec![],
            replaced_segments: compaction.replaced_segments,
            removed_segment_indexes: compaction.removed_segment_indexes,
            merged_statistics: compaction.removed_statistics.clone(),
            removed_statistics: compaction.removed_statistics,
        };

        let conflict_resolve_ctx =
            ConflictResolveContext::ModifiedSegmentExistsInLatest(snapshot_changes);
        let meta = CommitMeta::new(
            conflict_resolve_ctx,
            vec![],
            self.get_id(),
            0,
            0,
            HashMap::new(),
            HashMap::new(),
        );
        let block = DataBlock::empty_with_meta(Box::new(meta));

        pipeline.add_source(|output| OneBlockSource::create(output, block.clone()), 1)?;

        let snapshot_gen = MutationGenerator::new(Some(base_snapshot), MutationKind::Compact);
        pipeline.add_sink(|input| {
            CommitSink::try_create(
                self,
                ctx.clone(),
                None,
                Default::default(),
                snapshot_gen.clone(),
                input,
                None,
                None,
                table_meta_timestamps,
                false,
                None,
            )
        })
    }

    /// Compact blocks, also dropping what `ttl` proves expired.
    #[async_backtrace::framed]
    pub async fn compact_blocks(
        &self,
        ctx: Arc<dyn TableContext>,
        limits: CompactionLimits,
        ttl: Option<Arc<TtlDrop>>,
        claimed_segments: &HashSet<String>,
    ) -> Result<PlanOutcome<CompactBlocksPlan>> {
        self.check_format_supported()?;
        if limits.segment_limit == Some(0) {
            return Ok(PlanOutcome::empty(false));
        }
        // A single block needs no compaction, but may still have expired.
        let min_blocks = if ttl.is_some() { 1 } else { 2 };
        let compact_options = if let Some(v) = self
            .compact_options(
                limits.segment_limit,
                limits.block_limit,
                ctx.cache_policy(),
                min_blocks,
            )
            .await?
        {
            v
        } else {
            return Ok(PlanOutcome::empty(false));
        };

        let thresholds = self.get_block_thresholds();
        let mut mutator = BlockCompactMutator::new(
            ctx.clone(),
            thresholds,
            compact_options,
            self.operator.clone(),
            self.cluster_key_info(),
            self.file_owner(),
        );
        mutator.partition_key_count = self.partition_key_count();
        mutator.partition_key_id = self.partition_key_id();
        mutator.virtual_column_layout_policy = self.virtual_column_layout_policy();
        mutator.ttl = ttl;
        mutator.claimed_segments = claimed_segments.clone();

        let (partitions, stats) = mutator.target_select().await?;
        let skipped_claimed = stats.skipped_claimed_segments;
        if partitions.is_empty() {
            return Ok(PlanOutcome::empty(skipped_claimed));
        }

        let base_snapshot = mutator.compact_params.base_snapshot.clone();
        let touched_segments = compact_part_segment_locations(&partitions, &base_snapshot);
        Ok(PlanOutcome::planned(
            CompactBlocksPlan {
                partitions,
                base_snapshot,
                touched_segments,
                stats,
            },
            skipped_claimed,
        ))
    }

    async fn compact_options_with_segment_limit(
        &self,
        num_segment_limit: Option<usize>,
        policy: CachePolicy,
    ) -> Result<Option<CompactOptions>> {
        self.compact_options(num_segment_limit, None, policy, 2)
            .await
    }

    #[async_backtrace::framed]
    async fn compact_options(
        &self,
        num_segment_limit: Option<usize>,
        num_block_limit: Option<usize>,
        policy: CachePolicy,
        min_blocks: u64,
    ) -> Result<Option<CompactOptions>> {
        let snapshot_opt = self.read_table_snapshot_with_policy(policy).await?;
        let base_snapshot = if let Some(val) = snapshot_opt {
            val
        } else {
            // no snapshot, no compaction.
            return Ok(None);
        };

        if base_snapshot.summary.block_count < min_blocks {
            return Ok(None);
        }

        let block_per_seg =
            self.get_option(FUSE_OPT_KEY_BLOCK_PER_SEGMENT, DEFAULT_BLOCK_PER_SEGMENT);

        Ok(Some(CompactOptions {
            base_snapshot,
            block_per_seg,
            num_segment_limit,
            num_block_limit,
        }))
    }

    pub fn all_column_indices(&self) -> Vec<FieldIndex> {
        self.schema_with_stream()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| !matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_))))
            .map(|(i, _)| i)
            .collect::<Vec<FieldIndex>>()
    }
}
