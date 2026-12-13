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

databend_common_tracing::register_module_tag!("[SINK-COMMIT]");

use std::any::Any;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_metrics::storage::*;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::readers::snapshot_reader::TableSnapshotAccessor;
use log::info;

use crate::operations::common::ConflictResolveContext;
use crate::operations::common::SnapshotGenerator;
use crate::statistics::TableStatsGenerator;
use crate::statistics::merge_statistics;
use crate::statistics::reducers::deduct_statistics_mut;

#[derive(Clone)]
pub struct MutationGenerator {
    base_snapshot: Option<Arc<TableSnapshot>>,
    conflict_resolve_ctx: ConflictResolveContext,

    pub(crate) mutation_kind: MutationKind,
    logical_change_delta: (u64, u64),
}

impl MutationGenerator {
    pub fn new(base_snapshot: Option<Arc<TableSnapshot>>, mutation_kind: MutationKind) -> Self {
        MutationGenerator {
            base_snapshot,
            conflict_resolve_ctx: ConflictResolveContext::None,
            mutation_kind,
            logical_change_delta: (0, 0),
        }
    }
}

impl SnapshotGenerator for MutationGenerator {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn set_conflict_resolve_context(&mut self, ctx: ConflictResolveContext) {
        self.conflict_resolve_ctx = ctx;
    }

    fn set_logical_change_delta(&mut self, updated_rows: u64, deleted_rows: u64) {
        self.logical_change_delta = (updated_rows, deleted_rows);
    }

    fn logical_change_delta(&self, _previous: &Option<Arc<TableSnapshot>>) -> (u64, u64) {
        self.logical_change_delta
    }

    fn skip_auto_vacuum(&self) -> bool {
        matches!(self.mutation_kind, MutationKind::Recluster)
    }

    fn is_noop_against(&self, previous: &Option<Arc<TableSnapshot>>) -> bool {
        match &self.conflict_resolve_ctx {
            ConflictResolveContext::RefreshSegments(ctx) => {
                ConflictResolveContext::resolve_refresh_segments(
                    self.base_snapshot.segments(),
                    previous.segments(),
                    &ctx.replaced_segments,
                )
                .is_empty()
            }
            _ => false,
        }
    }

    fn do_generate_new_snapshot(
        &self,
        table_info: &TableInfo,
        cluster_key_info: Option<ClusterKeyInfo>,
        previous: &Option<Arc<TableSnapshot>>,
        table_meta_timestamps: TableMetaTimestamps,
        table_stats_gen: TableStatsGenerator,
    ) -> Result<TableSnapshot> {
        match &self.conflict_resolve_ctx {
            ConflictResolveContext::RefreshSegments(ctx) => {
                let surviving = ConflictResolveContext::resolve_refresh_segments(
                    self.base_snapshot.segments(),
                    previous.segments(),
                    &ctx.replaced_segments,
                );
                if surviving.is_empty() {
                    metrics_inc_commit_mutation_unresolvable_conflict();
                    return Err(ErrorCode::UnresolvableConflict(format!(
                        "conflict resolve context:{:?}",
                        self.conflict_resolve_ctx
                    )));
                }
                let snapshot_changed = self.base_snapshot.snapshot_id() != previous.snapshot_id();
                let skipped_segment_count = ctx.replaced_segments.len() - surviving.len();
                if snapshot_changed || skipped_segment_count > 0 {
                    info!(
                        event = "commit.refresh_segments_rebased",
                        table_id = table_info.ident.table_id,
                        operation = self.mutation_kind.to_string().to_ascii_lowercase().as_str(),
                        snapshot_changed,
                        surviving_segment_count = surviving.len(),
                        skipped_segment_count;
                        "Refresh segments rebased against latest snapshot"
                    );
                }
                metrics_inc_commit_mutation_modified_segment_exists_in_latest();

                let mut new_segments = previous.segments().to_vec();
                let mut new_summary = previous.summary();
                new_summary.virtual_segment_schema = None;
                new_summary.virtual_col_stats = None;
                new_summary.spatial_stats = None;
                for (latest_pos, change) in surviving {
                    new_segments[latest_pos] = change.location.clone();
                    change
                        .origin_stats
                        .apply_delta_to(&change.new_stats, &mut new_summary);
                }

                let table_statistics_location = table_stats_gen.table_statistics_location();
                for (id, ndv) in table_stats_gen.column_distinct_values() {
                    if let Some(stats) = new_summary.col_stats.get_mut(&id) {
                        stats.distinct_of_values = Some(ndv);
                    }
                }
                new_summary.additional_stats_meta = table_stats_gen.additional_stats_meta();
                TableSnapshot::try_new(
                    Some(table_info.ident.seq),
                    previous.clone(),
                    table_info.schema().as_ref().clone(),
                    new_summary,
                    new_segments,
                    cluster_key_info,
                    table_statistics_location,
                    table_meta_timestamps,
                )
            }
            ConflictResolveContext::ModifiedSegmentExistsInLatest(ctx) => {
                if let Some((removed, replaced)) =
                    ConflictResolveContext::is_modified_segments_exists_in_latest(
                        self.base_snapshot.segments(),
                        previous.segments(),
                        &ctx.replaced_segments,
                        &ctx.removed_segment_indexes,
                    )
                {
                    let snapshot_changed =
                        self.base_snapshot.snapshot_id() != previous.snapshot_id();
                    if snapshot_changed {
                        info!(
                            event = "commit.segments_validated",
                            table_id = table_info.ident.table_id,
                            operation = self.mutation_kind.to_string().to_ascii_lowercase().as_str(),
                            snapshot_changed,
                            removed_segment_count = removed.len(),
                            replaced_segment_count = replaced.len();
                            "Mutation segments validated against latest snapshot"
                        );
                    }
                    metrics_inc_commit_mutation_modified_segment_exists_in_latest();
                    let new_segments = ConflictResolveContext::merge_segments(
                        previous.segments().to_vec(),
                        ctx.appended_segments.clone(),
                        replaced,
                        removed,
                    );
                    let previous_summary = previous.summary();
                    let rewrote_all =
                        previous_summary.row_count == ctx.removed_statistics.row_count;
                    let mut new_summary = merge_statistics(
                        previous_summary,
                        &ctx.merged_statistics,
                        cluster_key_info.as_ref(),
                    );
                    deduct_statistics_mut(&mut new_summary, &ctx.removed_statistics);
                    // When the mutation rewrote every row, the merged statistics describe
                    // them all, also the columns the previous summary lacked.
                    if rewrote_all {
                        new_summary.col_stats = ctx.merged_statistics.col_stats.clone();
                    }

                    let table_statistics_location = table_stats_gen.table_statistics_location();
                    for (id, ndv) in table_stats_gen.column_distinct_values() {
                        if let Some(stats) = new_summary.col_stats.get_mut(&id) {
                            stats.distinct_of_values = Some(ndv);
                        }
                    }
                    new_summary.additional_stats_meta = table_stats_gen.additional_stats_meta();
                    let new_snapshot = TableSnapshot::try_new(
                        Some(table_info.ident.seq),
                        previous.clone(),
                        table_info.schema().as_ref().clone(),
                        new_summary,
                        new_segments,
                        cluster_key_info,
                        table_statistics_location,
                        table_meta_timestamps,
                    )?;

                    if matches!(
                        self.mutation_kind,
                        MutationKind::Compact | MutationKind::Recluster
                    ) && !is_materialized_view_engine(&table_info.meta.engine)
                    {
                        // for compaction, a basic but very important verification:
                        // the number of rows should be the same
                        assert_eq!(
                            ctx.merged_statistics.row_count,
                            ctx.removed_statistics.row_count
                        );
                    }

                    Ok(new_snapshot)
                } else {
                    metrics_inc_commit_mutation_unresolvable_conflict();
                    Err(ErrorCode::UnresolvableConflict(format!(
                        "conflict resolve context:{:?}",
                        self.conflict_resolve_ctx
                    )))
                }
            }
            _ => Err(ErrorCode::Internal(
                "conflict_resolve_ctx should not be AppendOnly in MutationGenerator",
            )),
        }
    }
}
