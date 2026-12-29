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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::TableSchemaRef;
use databend_common_metrics::storage::*;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_pruner::RangeIndexInput;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::column_oriented_segment::AbstractSegment;

use crate::io::read::SegmentReader;
use crate::pruning::PruningContext;
use crate::pruning::PruningCostKind;
use crate::pruning::SegmentLocation;
use crate::pruning_pipeline::PrunedCompactSegmentMeta;
use crate::pruning_pipeline::PrunedSegmentMeta;

pub struct SegmentPruner {
    pub pruning_ctx: Arc<PruningContext>,
    pub table_schema: TableSchemaRef,
    pub projection: HashSet<String>,
}

impl SegmentPruner {
    pub fn create(
        pruning_ctx: Arc<PruningContext>,
        table_schema: TableSchemaRef,
        projection: HashSet<String>,
    ) -> Result<Arc<SegmentPruner>> {
        Ok(Arc::new(SegmentPruner {
            pruning_ctx,
            table_schema,
            projection,
        }))
    }

    #[async_backtrace::framed]
    pub async fn pruning_generic<T: PrunedSegmentMeta>(
        &self,
        segment_locs: Vec<SegmentLocation>,
    ) -> Result<Vec<(SegmentLocation, Arc<T::Segment>)>> {
        self.pruning_generic_with_policy::<T>(segment_locs, self.pruning_ctx.ctx.cache_policy())
            .await
    }

    #[async_backtrace::framed]
    pub async fn pruning_generic_with_policy<T: PrunedSegmentMeta>(
        &self,
        segment_locs: Vec<SegmentLocation>,
        policy: CachePolicy,
    ) -> Result<Vec<(SegmentLocation, Arc<T::Segment>)>> {
        if segment_locs.is_empty() {
            return Ok(vec![]);
        }

        let policy = policy.at_most(self.pruning_ctx.ctx.cache_policy());
        let mut res = Vec::with_capacity(segment_locs.len());

        let pruning_stats = self.pruning_ctx.pruning_stats.clone();
        let range_pruner = self.pruning_ctx.range_pruner.clone();
        let pruning_cost = self.pruning_ctx.pruning_cost.clone();

        for segment_location in segment_locs {
            self.pruning_ctx.check_aborting()?;
            if let Some(pruner) = &self.pruning_ctx.secondary_index_pruner
                && !pruner
                    .keep_segment(&self.pruning_ctx, &segment_location.location.0)
                    .await?
            {
                continue;
            }
            let info = pruning_cost
                .measure_async(
                    PruningCostKind::SegmentsRead,
                    T::SegmentReader::read_compact_segment(
                        self.pruning_ctx.dal.clone(),
                        segment_location.location.clone(),
                        &self.projection,
                        self.table_schema.clone(),
                        policy,
                    ),
                )
                .await
                .map_err(|err| {
                    self.pruning_ctx
                        .file_owner
                        .missing_file_error("Segment file", err)
                })?;

            let total_bytes = info.summary().uncompressed_byte_size;
            // Perf.
            {
                metrics_inc_segments_range_pruning_before(1);
                metrics_inc_bytes_segment_range_pruning_before(total_bytes);

                pruning_stats.set_segments_range_pruning_before(1);
            }

            let range_input = RangeIndexInput::new(
                &info.summary().col_stats,
                info.summary().row_count,
                info.summary().spatial_stats.as_ref(),
            );
            if pruning_cost.measure(PruningCostKind::SegmentsRange, || {
                self.pruning_ctx
                    .partition_pruner
                    .as_ref()
                    .is_none_or(|pruner| {
                        pruner.should_keep(info.summary().partition_stats.as_ref())
                    })
                    && range_pruner.should_keep(&range_input, None)
            }) {
                // Perf.
                {
                    metrics_inc_segments_range_pruning_after(1);
                    metrics_inc_bytes_segment_range_pruning_after(total_bytes);

                    pruning_stats.set_segments_range_pruning_after(1);
                }

                res.push((segment_location, info.clone()));
            }
        }
        Ok(res)
    }

    #[async_backtrace::framed]
    pub async fn pruning(
        &self,
        segment_locs: Vec<SegmentLocation>,
    ) -> Result<Vec<(SegmentLocation, Arc<CompactSegmentInfo>)>> {
        self.pruning_generic::<PrunedCompactSegmentMeta>(segment_locs)
            .await
    }

    #[async_backtrace::framed]
    pub(crate) async fn pruning_with_policy(
        &self,
        segment_locs: Vec<SegmentLocation>,
        policy: CachePolicy,
    ) -> Result<Vec<(SegmentLocation, Arc<CompactSegmentInfo>)>> {
        self.pruning_generic_with_policy::<PrunedCompactSegmentMeta>(segment_locs, policy)
            .await
    }
}
