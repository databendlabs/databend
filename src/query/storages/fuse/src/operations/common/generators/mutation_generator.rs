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
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_metrics::storage::*;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SnapshotId;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::readers::snapshot_reader::TableSnapshotAccessor;
use log::info;
use parking_lot::Mutex;

use crate::operations::common::ConflictResolveContext;
use crate::operations::common::SnapshotGenerator;
use crate::statistics::TableStatsGenerator;
use crate::statistics::merge_statistics;
use crate::statistics::reducers::deduct_statistics_mut;

/// Snapshot identity and surviving segment replacements published by [`CommitSink`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefreshCommittedSnapshot {
    pub snapshot_id: SnapshotId,
    pub prev_snapshot_id: Option<SnapshotId>,
    pub committed_base_segment_indices: HashSet<usize>,
    pub superseded_base_segment_indices: HashSet<usize>,
    pub replacement_segments: HashSet<Location>,
    pub committed_replacements: Vec<(usize, Location)>,
}

/// Authoritative commit outcome populated by [`CommitSink`] for a refresh pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RefreshCommitOutcome {
    /// In-place artifact refresh (e.g. Ngram `_i_b/` bloom files) that required no new snapshot.
    InPlaceNoSnapshot,
    /// Every segment replacement produced by this quantum was superseded by concurrent commits
    /// (`SnapshotGenerator::is_noop_against` skipped snapshot publication).
    SupersededNoop,
    /// A new [`TableSnapshot`] was published to Meta.
    Committed(RefreshCommittedSnapshot),
}

pub type RefreshCommitReceipt = Arc<Mutex<Option<RefreshCommitOutcome>>>;

#[derive(Clone)]
pub struct MutationGenerator {
    base_snapshot: Option<Arc<TableSnapshot>>,
    conflict_resolve_ctx: ConflictResolveContext,

    pub(crate) mutation_kind: MutationKind,
    logical_change_delta: (u64, u64),
    expected_indexes: Vec<TableIndex>,
    expected_stored_columns: Vec<(ColumnId, String)>,
    refresh_commit_receipt: Option<RefreshCommitReceipt>,
}

impl MutationGenerator {
    pub fn new(base_snapshot: Option<Arc<TableSnapshot>>, mutation_kind: MutationKind) -> Self {
        MutationGenerator {
            base_snapshot,
            conflict_resolve_ctx: ConflictResolveContext::None,
            mutation_kind,
            logical_change_delta: (0, 0),
            expected_indexes: Vec::new(),
            expected_stored_columns: Vec::new(),
            refresh_commit_receipt: None,
        }
    }

    pub fn with_expected_indexes(mut self, expected_indexes: Vec<TableIndex>) -> Self {
        self.expected_indexes = expected_indexes;
        self
    }

    pub fn with_expected_stored_columns(
        mut self,
        expected_stored_columns: Vec<(ColumnId, String)>,
    ) -> Self {
        self.expected_stored_columns = expected_stored_columns;
        self
    }

    pub fn with_refresh_commit_receipt(mut self, receipt: Option<RefreshCommitReceipt>) -> Self {
        self.refresh_commit_receipt = receipt;
        self
    }

    pub fn record_refresh_outcome(&self, outcome: RefreshCommitOutcome) {
        if let Some(receipt) = &self.refresh_commit_receipt {
            *receipt.lock() = Some(outcome);
        }
    }

    pub fn prepare_committed_refresh(
        &self,
        snapshot: &TableSnapshot,
    ) -> Option<(RefreshCommitReceipt, RefreshCommittedSnapshot)> {
        let receipt = self.refresh_commit_receipt.as_ref()?.clone();
        let snap_segs: HashSet<&Location> = snapshot.segments.iter().collect();
        let mut committed_base_segment_indices = HashSet::new();
        let mut superseded_base_segment_indices = HashSet::new();
        let mut replacement_segments = HashSet::new();
        let mut committed_replacements = Vec::new();
        match &self.conflict_resolve_ctx {
            ConflictResolveContext::RefreshSegments(replaced) => {
                for (&base_idx, change) in replaced {
                    if snap_segs.contains(&change.location) {
                        committed_base_segment_indices.insert(base_idx);
                        replacement_segments.insert(change.location.clone());
                        committed_replacements.push((base_idx, change.location.clone()));
                    } else {
                        superseded_base_segment_indices.insert(base_idx);
                    }
                }
            }
            ConflictResolveContext::ModifiedSegmentExistsInLatest(changes) => {
                for (&base_idx, loc) in &changes.replaced_segments {
                    if snap_segs.contains(loc) {
                        committed_base_segment_indices.insert(base_idx);
                        replacement_segments.insert(loc.clone());
                        committed_replacements.push((base_idx, loc.clone()));
                    } else {
                        superseded_base_segment_indices.insert(base_idx);
                    }
                }
            }
            _ => return None,
        }
        Some((receipt, RefreshCommittedSnapshot {
            snapshot_id: snapshot.snapshot_id,
            prev_snapshot_id: snapshot.prev_snapshot_id.map(|(id, _)| id),
            committed_base_segment_indices,
            superseded_base_segment_indices,
            replacement_segments,
            committed_replacements,
        }))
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

    fn validate_commit(&self, table_info: &TableInfo) -> Result<()> {
        let indexes = &table_info.meta.indexes;
        for expected in &self.expected_indexes {
            let unchanged = indexes.get(&expected.name).is_some_and(|cur| {
                cur.index_type == expected.index_type
                    && cur.version == expected.version
                    && cur.column_ids == expected.column_ids
                    && cur.options == expected.options
            });
            if !unchanged {
                return Err(ErrorCode::RefreshIndexError(format!(
                    "Index {} definition changed during refresh",
                    expected.name
                )));
            }
        }
        for (col_id, expected) in &self.expected_stored_columns {
            let ok = table_info.meta.schema.fields().iter().any(|f| {
                f.column_id() == *col_id
                    && matches!(f.computed_expr(), Some(ComputedExpr::Stored(e)) if e == expected)
            });
            if !ok {
                let msg = format!(
                    "Stored computed column (id={col_id}) definition changed during refresh"
                );
                return Err(ErrorCode::AlterTableError(msg));
            }
        }
        Ok(())
    }

    fn is_noop_against(&self, previous: &Option<Arc<TableSnapshot>>) -> bool {
        matches!(&self.conflict_resolve_ctx, ConflictResolveContext::RefreshSegments(replaced)
            if ConflictResolveContext::resolve_refresh_segments(
                self.base_snapshot.segments(),
                previous.segments(),
                replaced,
            ).is_empty())
    }

    fn do_generate_new_snapshot(
        &self,
        table_info: &TableInfo,
        cluster_key_info: Option<ClusterKeyInfo>,
        previous: &Option<Arc<TableSnapshot>>,
        table_meta_timestamps: TableMetaTimestamps,
        table_stats_gen: TableStatsGenerator,
    ) -> Result<TableSnapshot> {
        let snapshot_changed = self.base_snapshot.snapshot_id() != previous.snapshot_id();
        let (new_segments, mut new_summary) = match &self.conflict_resolve_ctx {
            ConflictResolveContext::RefreshSegments(replaced) => {
                let surviving = ConflictResolveContext::resolve_refresh_segments(
                    self.base_snapshot.segments(),
                    previous.segments(),
                    replaced,
                );
                if surviving.is_empty() {
                    metrics_inc_commit_mutation_unresolvable_conflict();
                    return Err(ErrorCode::UnresolvableConflict(format!(
                        "conflict resolve context:{:?}",
                        self.conflict_resolve_ctx
                    )));
                }
                let skipped = replaced.len() - surviving.len();
                if snapshot_changed || skipped > 0 {
                    metrics_inc_refresh_occ_rebased_segments(surviving.len() as u64);
                    info!(
                        event = "commit.refresh_segments_rebased",
                        table_id = table_info.ident.table_id,
                        surviving_segment_count = surviving.len(),
                        skipped_segment_count = skipped;
                        "Refresh segments rebased against latest snapshot"
                    );
                }
                metrics_inc_commit_mutation_modified_segment_exists_in_latest();

                let mut new_segments = previous.segments().to_vec();
                let mut new_summary = previous.summary();
                new_summary.virtual_segment_schema = None;
                new_summary.virtual_col_stats = None;
                new_summary.spatial_stats = None;
                if !self.expected_stored_columns.is_empty() {
                    use databend_common_expression as expr;
                    let schema = table_info.schema();
                    let stale = self
                        .expected_stored_columns
                        .iter()
                        .filter_map(|&(c, _)| schema.fields().iter().find(|f| f.column_id() == c))
                        .flat_map(expr::TableField::leaf_column_ids)
                        .chain([
                            expr::ORIGIN_VERSION_COLUMN_ID,
                            expr::ORIGIN_BLOCK_ID_COLUMN_ID,
                            expr::ORIGIN_BLOCK_ROW_NUM_COLUMN_ID,
                        ]);
                    for id in stale {
                        new_summary.col_stats.remove(&id);
                    }
                }
                for (latest_pos, change) in surviving {
                    new_segments[latest_pos] = change.location.clone();
                    change.apply_to(&mut new_summary);
                }
                (new_segments, new_summary)
            }
            ConflictResolveContext::ModifiedSegmentExistsInLatest(ctx) => {
                let Some((removed, replaced)) =
                    ConflictResolveContext::is_modified_segments_exists_in_latest(
                        self.base_snapshot.segments(),
                        previous.segments(),
                        &ctx.replaced_segments,
                        &ctx.removed_segment_indexes,
                    )
                else {
                    metrics_inc_commit_mutation_unresolvable_conflict();
                    return Err(ErrorCode::UnresolvableConflict(format!(
                        "conflict resolve context:{:?}",
                        self.conflict_resolve_ctx
                    )));
                };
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
                let rewrote_all = previous_summary.row_count == ctx.removed_statistics.row_count;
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
                if matches!(
                    self.mutation_kind,
                    MutationKind::Compact | MutationKind::Recluster
                ) && !is_materialized_view_engine(&table_info.meta.engine)
                {
                    // for compaction, a basic but very important verification:
                    // the number of rows should be the same, except the rows
                    // deleted by the table TTL, counted where they are removed.
                    assert_eq!(
                        ctx.merged_statistics.row_count + self.logical_change_delta.1,
                        ctx.removed_statistics.row_count
                    );
                }
                (new_segments, new_summary)
            }
            _ => {
                return Err(ErrorCode::Internal(
                    "conflict_resolve_ctx should not be AppendOnly in MutationGenerator",
                ));
            }
        };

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
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use databend_common_meta_app::schema::TableIndexType;

    use super::*;

    fn mk_index(name: &str, version: &str) -> TableIndex {
        TableIndex {
            name: name.to_string(),
            column_ids: vec![1],
            sync_creation: false,
            options: BTreeMap::new(),
            index_type: TableIndexType::Inverted,
            version: version.to_string(),
        }
    }

    #[test]
    fn test_validate_commit_rejects_dropped_or_replaced_index_and_allows_unrelated() {
        let target = mk_index("inv1", "v1");
        let generator = MutationGenerator::new(None, MutationKind::Refresh)
            .with_expected_indexes(vec![target.clone()]);

        let mut info = TableInfo::default();
        info.meta.indexes.insert("inv1".into(), target);
        info.meta
            .indexes
            .insert("other".into(), mk_index("other", "v1"));
        assert!(generator.validate_commit(&info).is_ok());

        // Replacing target version rejects the in-flight refresh.
        info.meta
            .indexes
            .insert("inv1".into(), mk_index("inv1", "v2"));
        assert_eq!(
            generator.validate_commit(&info).unwrap_err().code(),
            ErrorCode::REFRESH_INDEX_ERROR
        );

        // Dropping target index rejects the in-flight refresh.
        info.meta.indexes.remove("inv1");
        assert_eq!(
            generator.validate_commit(&info).unwrap_err().code(),
            ErrorCode::REFRESH_INDEX_ERROR
        );
    }
}
