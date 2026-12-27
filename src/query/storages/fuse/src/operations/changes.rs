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
use std::time::Instant;

use chrono::Utc;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::StreamTablePart;
use databend_common_catalog::plan::block_id_from_location;
use databend_common_catalog::table::NavigationPoint;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableStatistics;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BASE_BLOCK_IDS_COL_NAME;
use databend_common_expression::ORIGIN_BLOCK_ID_COLUMN_ID;
use databend_common_expression::ORIGIN_VERSION_COLUMN_ID;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::decimal::Decimal128Type;
use databend_common_expression::types::decimal::DecimalScalar;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::table::ChangeType;
use databend_storages_common_table_meta::table::OPT_KEY_CHANGE_TRACKING_BEGIN_VER;
use databend_storages_common_table_meta::table::OPT_KEY_TABLE_VER;
use databend_storages_common_table_meta::table::StreamMode;
use log::info;

use crate::FuseTable;
use crate::io::FuseCaches;
use crate::io::SegmentsIO;
use crate::io::SnapshotsIO;
use crate::pruning::FusePruner;

#[derive(Clone)]
pub struct ChangesDesc {
    pub mode: StreamMode,
    pub seq: u64,
    pub location: Option<String>,
    pub desc: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangesQuery {
    pub query: String,
    pub mode: StreamMode,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamBacklog {
    // Physical rows in latest-only endpoint blocks.
    pub rows_added: u64,
    // Physical rows in base-only endpoint blocks.
    pub rows_removed: u64,
    // Estimated CDC rows the stream may need to process, bounded by the
    // physical endpoint candidates.
    pub estimated_rows: u64,
}

impl FuseTable {
    pub fn with_changes_desc(&self, changes_desc: ChangesDesc) -> Self {
        let mut table = self.clone();
        table.changes_desc = Some(changes_desc);
        table
    }

    pub async fn get_change_descriptor(
        &self,
        ctx: &Arc<dyn TableContext>,
        append_only: bool,
        desc: String,
        navigation: Option<&NavigationPoint>,
    ) -> Result<ChangesDesc> {
        // To support analyze table, we move the change tracking check out of the function.
        let source = if let Some(point) = navigation {
            self.navigate_to_point(ctx, point).await?.as_ref().clone()
        } else {
            self.clone()
        };
        let location = source.snapshot_loc();
        let seq = match navigation {
            Some(NavigationPoint::StreamInfo(info)) => info
                .options()
                .get(OPT_KEY_TABLE_VER)
                .ok_or_else(|| ErrorCode::Internal("table version must be set"))?
                .parse::<u64>()?,
            Some(_) => {
                if let Some(snapshot_loc) = &location {
                    let (snapshot, _) = SnapshotsIO::read_snapshot(
                        snapshot_loc.clone(),
                        self.get_operator(),
                        CachePolicy::DEFAULT,
                    )
                    .await?;
                    let Some(prev_table_seq) = snapshot.prev_table_seq else {
                        return Err(ErrorCode::IllegalStream(
                            "The stream navigation at point has not table version".to_string(),
                        ));
                    };

                    // The table version is the version of the table when the snapshot was created.
                    // We need make sure the version greater than the table version,
                    // and less equal than the table version after the snapshot commit.
                    prev_table_seq + 1
                } else {
                    unreachable!()
                }
            }
            None => source.table_info.ident.seq,
        };

        let mode = if append_only {
            StreamMode::AppendOnly
        } else {
            StreamMode::Standard
        };
        Ok(ChangesDesc {
            mode,
            seq,
            location,
            desc,
        })
    }

    pub async fn get_changes_query(
        &self,
        ctx: Arc<dyn TableContext>,
        mode: &StreamMode,
        base_location: &Option<String>,
        table_desc: String,
        seq: u64,
    ) -> Result<ChangesQuery> {
        let suffix = format!("{:08x}", Utc::now().timestamp());

        let optimized_mode = self.optimize_stream_mode(mode, base_location).await?;
        let query = match &optimized_mode {
            StreamMode::AppendOnly => {
                let append_alias = format!("_change_append${}", suffix);
                format!(
                    "select *, \
                            'INSERT' as change$action, \
                            false as change$is_update, \
                            {append_alias}.change$row_id \
                    from {table_desc} as {append_alias} \
                    where not(is_not_null(_origin_version) and \
                              (_origin_version < {seq} or \
                               contains({append_alias}._base_block_ids, _origin_block_id)))",
                )
            }
            StreamMode::Standard => {
                let schema = self.schema();
                let fields = schema.fields();
                let quote = ctx.get_settings().get_sql_dialect()?.default_ident_quote();

                let a_table_alias = format!("_change_insert${}", suffix);
                let d_table_alias = format!("_change_delete${}", suffix);

                let mut a_cols_vec = Vec::with_capacity(fields.len());
                let mut d_alias_vec = Vec::with_capacity(fields.len());
                let mut d_cols_vec = Vec::with_capacity(fields.len());
                let mut exprs_vec = Vec::with_capacity(fields.len());
                for (idx, field) in fields.iter().enumerate() {
                    let quoted = format!("{quote}{}{quote}", field.name());
                    let d_alias = format!("d_{suffix}_{idx}");

                    a_cols_vec.push(quoted.clone());
                    d_alias_vec.push(format!("{quoted} as {d_alias}"));
                    d_cols_vec.push(d_alias.clone());

                    exprs_vec.push(format!("not(same_stored_value({quoted}, {d_alias}))"));
                }
                let a_cols = a_cols_vec.join(", ");
                let d_cols_alias = d_alias_vec.join(", ");
                let d_cols = d_cols_vec.join(", ");
                let exprs = exprs_vec.join(" or ");

                let cte_name = format!("_change${}", suffix);
                format!(
                    "with {cte_name} as \
                    ( \
                        select * \
                        from ( \
                            select {a_cols}, \
                                    'INSERT' as a_change$action, \
                                    {a_table_alias}.change$row_id as a_change$row_id \
                            from {table_desc} as {a_table_alias} \
                        ) as A \
                        FULL OUTER JOIN ( \
                            select {d_cols_alias}, \
                                    'DELETE' as d_change$action, \
                                    {d_table_alias}.change$row_id as d_change$row_id \
                            from {table_desc} as {d_table_alias} \
                        ) as D \
                        on A.a_change$row_id = D.d_change$row_id \
                        where A.a_change$row_id is null or D.d_change$row_id is null or {exprs} \
                    ) \
                    select {a_cols}, \
                            a_change$action as change$action, \
                            d_change$action is not null as change$is_update, \
                            a_change$row_id as change$row_id \
                    from {cte_name} \
                    where a_change$action is not null \
                    union all \
                    select {d_cols}, \
                            d_change$action, \
                            a_change$action is not null, \
                            d_change$row_id \
                    from {cte_name} \
                    where d_change$action is not null",
                )
            }
        };
        Ok(ChangesQuery {
            query,
            mode: optimized_mode,
        })
    }

    async fn optimize_stream_mode(
        &self,
        mode: &StreamMode,
        base_location: &Option<String>,
    ) -> Result<StreamMode> {
        match mode {
            StreamMode::AppendOnly => Ok(StreamMode::AppendOnly),
            StreamMode::Standard => {
                let Some(base_location) = base_location else {
                    return Ok(StreamMode::AppendOnly);
                };
                let Some(latest_snapshot) = self.read_table_snapshot().await? else {
                    return Ok(StreamMode::Standard);
                };
                let base_snapshot = self.changes_read_offset_snapshot(base_location).await?;
                if logical_change_delta(Some(&base_snapshot), Some(&latest_snapshot))
                    .is_some_and(|delta| delta == (0, 0))
                {
                    Ok(StreamMode::AppendOnly)
                } else {
                    Ok(StreamMode::Standard)
                }
            }
        }
    }

    pub async fn do_read_changes_partitions(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        change_type: ChangeType,
        base_location: &Option<String>,
    ) -> Result<(PartStatistics, Partitions)> {
        let start = Instant::now();

        let (del_blocks, add_blocks) = self
            .collect_incremental_blocks(ctx.clone(), base_location)
            .await?;

        let mut push_downs = push_downs;
        let (blocks, base_block_ids_scalar) = match change_type {
            ChangeType::Append => {
                let mut base_block_ids = Vec::with_capacity(del_blocks.len());
                for base_block in del_blocks {
                    let block_id = block_id_from_location(&base_block.location.0)?;
                    base_block_ids.push(block_id);
                }
                let base_block_ids_scalar =
                    Scalar::Array(Decimal128Type::from_data_with_size(base_block_ids, None));
                push_downs = replace_push_downs(push_downs, &base_block_ids_scalar)?;
                (add_blocks, Some(base_block_ids_scalar))
            }
            ChangeType::Insert => (add_blocks, None),
            ChangeType::Delete => (del_blocks, None),
        };

        let summary = blocks.len();
        if summary == 0 {
            return Ok((PartStatistics::default(), Partitions::default()));
        }

        let table_schema = self.schema_with_stream();
        let bloom_index_cols = self.bloom_index_cols();
        let ngram_args =
            Self::create_ngram_index_args(&self.table_info.meta.indexes, &self.schema(), false)?;
        let spatial_index_columns =
            Self::create_spatial_index_columns(&self.table_info.meta.indexes);

        info!(
            "[FUSE-CHANGE-TRACKING] prune snapshot block start, at node {}",
            ctx.get_cluster().local_id,
        );

        let mut pruner = FusePruner::create_with_pages(
            &ctx,
            self.file_owner(),
            self.get_operator(),
            table_schema.clone(),
            &push_downs,
            None,
            None,
            vec![],
            bloom_index_cols,
            ngram_args,
            spatial_index_columns,
            self.table_info.meta.indexes.clone(),
            None,
        )?;

        let block_metas = pruner.stream_pruning(blocks).await?;
        let pruning_stats = pruner.pruning_stats();

        info!(
            "[FUSE-CHANGE-TRACKING] prune snapshot block end, final block numbers:{}, cost:{:?}, at node {}",
            block_metas.len(),
            start.elapsed(),
            ctx.get_cluster().local_id,
        );

        let block_metas = block_metas
            .into_iter()
            .map(|(block_meta_index, block_meta)| (Some(block_meta_index), block_meta))
            .collect::<Vec<_>>();

        let (stats, parts) = self.read_partitions_with_metas(
            table_schema,
            push_downs,
            &block_metas,
            summary,
            pruning_stats,
        )?;
        if let Some(base_block_ids_scalar) = base_block_ids_scalar {
            let wrapper =
                Partitions::create(PartitionsShuffleKind::Seq, vec![StreamTablePart::create(
                    parts,
                    base_block_ids_scalar,
                )]);
            Ok((stats, wrapper))
        } else {
            Ok((stats, parts))
        }
    }

    async fn collect_incremental_blocks(
        &self,
        ctx: Arc<dyn TableContext>,
        base: &Option<String>,
    ) -> Result<(Vec<Arc<BlockMeta>>, Vec<Arc<BlockMeta>>)> {
        let latest = self.snapshot_loc();

        let latest_segments = if let Some(snapshot) = latest {
            let (sn, _) = SnapshotsIO::read_snapshot(
                snapshot.to_string(),
                self.get_operator(),
                CachePolicy::DEFAULT,
            )
            .await?;
            HashSet::from_iter(sn.segments.clone())
        } else {
            HashSet::new()
        };

        let base_segments = if let Some(snapshot) = base {
            let sn = self.changes_read_offset_snapshot(snapshot).await?;
            HashSet::from_iter(sn.segments.clone())
        } else {
            HashSet::new()
        };

        let diff_in_base = base_segments
            .difference(&latest_segments)
            .cloned()
            .collect::<Vec<_>>();
        let diff_in_latest = latest_segments
            .difference(&base_segments)
            .cloned()
            .collect::<Vec<_>>();
        self.collect_incremental_blocks_from_diff(ctx, &diff_in_base, &diff_in_latest)
            .await
    }

    async fn collect_incremental_blocks_from_diff(
        &self,
        ctx: Arc<dyn TableContext>,
        diff_in_base: &[Location],
        diff_in_latest: &[Location],
    ) -> Result<(Vec<Arc<BlockMeta>>, Vec<Arc<BlockMeta>>)> {
        let chunk_size = ctx.get_settings().get_max_threads()? as usize * 4;
        let fuse_segment_io = SegmentsIO::create(ctx.clone(), self.get_operator(), self.schema());

        // Start from blocks that only exist in the base snapshot. Blocks with the
        // same location in the latest-side diff are unchanged blocks carried by
        // rewritten segments, so they are removed from the delete candidates.
        let mut base_blocks = HashMap::new();
        for chunk in diff_in_base.chunks(chunk_size) {
            let segments = fuse_segment_io
                .read_segments::<SegmentInfo>(chunk, CachePolicy::DEFAULT)
                .await?;
            for segment in segments {
                let segment = segment?;
                segment.blocks.into_iter().for_each(|block| {
                    base_blocks.insert(block.location.clone(), block);
                })
            }
        }

        let mut add_blocks = Vec::new();
        for chunk in diff_in_latest.chunks(chunk_size) {
            let segments = fuse_segment_io
                .read_segments::<SegmentInfo>(chunk, CachePolicy::DEFAULT)
                .await?;

            for segment in segments {
                let segment = segment?;
                segment.blocks.into_iter().for_each(|block| {
                    if base_blocks.remove(&block.location).is_none() {
                        add_blocks.push(block);
                    }
                });
            }
        }

        let del_blocks = base_blocks.into_values().collect::<Vec<_>>();
        Ok((del_blocks, add_blocks))
    }

    #[async_backtrace::framed]
    pub async fn stream_backlog(
        &self,
        ctx: Arc<dyn TableContext>,
        mode: &StreamMode,
        base_location: &Option<String>,
        seq: u64,
    ) -> Result<StreamBacklog> {
        let latest_snapshot = self.read_table_snapshot().await?;
        let base_snapshot = match base_location {
            Some(location) => Some(self.changes_read_offset_snapshot(location).await?),
            None => None,
        };

        let latest_segments = latest_snapshot
            .as_deref()
            .map_or_else(HashSet::new, |snapshot| {
                HashSet::from_iter(&snapshot.segments)
            });
        let base_segments = base_snapshot
            .as_deref()
            .map_or_else(HashSet::new, |snapshot| {
                HashSet::from_iter(&snapshot.segments)
            });
        // Identical endpoint segment sets produce no stream rows even if the
        // counters show intermediate changes that cancelled each other out.
        if base_segments == latest_segments {
            return Ok(StreamBacklog::default());
        }

        let logical_rows =
            logical_change_rows(base_snapshot.as_deref(), latest_snapshot.as_deref())?;
        if logical_rows
            .as_ref()
            .is_some_and(|rows| rows.inserted == 0 && rows.updated == 0 && rows.deleted == 0)
        {
            return Ok(StreamBacklog::default());
        }
        let latest_rows = latest_snapshot
            .as_deref()
            .map_or(0, |snapshot| snapshot.summary.row_count);
        let base_rows = base_snapshot
            .as_deref()
            .map_or(0, |snapshot| snapshot.summary.row_count);

        // Segment set differences bound the candidate change area. Base-only
        // segments may contain deleted rows, latest-only segments may contain
        // inserted rows, and common segments are definitely unchanged.
        let diff_in_base = base_segments
            .difference(&latest_segments)
            .map(|location| (**location).clone())
            .collect::<Vec<_>>();
        let diff_in_latest = latest_segments
            .difference(&base_segments)
            .map(|location| (**location).clone())
            .collect::<Vec<_>>();

        // Read only the changed segment metadata and compare block locations.
        // This filters out blocks that survived segment rewrites unchanged.
        let (del_blocks, add_blocks) = self
            .collect_incremental_blocks_from_diff(ctx, &diff_in_base, &diff_in_latest)
            .await?;

        // These physical block-level rows are the endpoint change candidates.
        // The stream may emit fewer rows after row-id joins and filtering.
        let candidate_added_rows = sum_block_rows(&add_blocks);
        let candidate_removed_rows = sum_block_rows(&del_blocks);

        if matches!(mode, StreamMode::AppendOnly) {
            // UPDATE does not change append-only cardinality: an inserted row
            // that is later updated is still one appended endpoint row.
            let estimated_rows = match &logical_rows {
                Some(rows) if rows.deleted == 0 || del_blocks.is_empty() => {
                    rows.inserted.min(candidate_added_rows)
                }
                Some(rows) => rows.inserted.min(estimate_append_candidate_rows(
                    seq,
                    &add_blocks,
                    &del_blocks,
                )?),
                // A legacy offset has no complete logical delta. Do not treat
                // unknown counters as zero; fall back to endpoint metadata.
                None => estimate_append_candidate_rows(seq, &add_blocks, &del_blocks)?,
            };
            return Ok(StreamBacklog {
                rows_added: candidate_added_rows,
                rows_removed: candidate_removed_rows,
                estimated_rows,
            });
        }

        let estimated_rows = if del_blocks.is_empty() {
            candidate_added_rows
        } else if add_blocks.is_empty() {
            candidate_removed_rows
        } else if let Some(rows) = &logical_rows {
            (rows.inserted + rows.updated).min(candidate_added_rows)
                + (rows.deleted + rows.updated).min(candidate_removed_rows)
        } else {
            let candidate_rows = candidate_added_rows + candidate_removed_rows;
            let changed_blocks = add_blocks.len().max(del_blocks.len()) as u64;
            latest_rows
                .abs_diff(base_rows)
                .max(changed_blocks)
                .min(candidate_rows)
        };

        Ok(StreamBacklog {
            rows_added: candidate_added_rows,
            rows_removed: candidate_removed_rows,
            estimated_rows,
        })
    }

    pub fn check_changes_valid(&self, desc: &str, seq: u64) -> Result<()> {
        if !self.change_tracking_enabled() {
            return Err(ErrorCode::IllegalStream(format!(
                "Change tracking is not enabled on table {desc}",
            )));
        }

        if let Some(value) = self
            .table_info
            .options()
            .get(OPT_KEY_CHANGE_TRACKING_BEGIN_VER)
        {
            let begin_version = value.parse::<u64>()?;
            if begin_version > seq {
                return Err(ErrorCode::IllegalStream(format!(
                    "Change tracking has been missing for the time range requested on table {desc}",
                )));
            }
        }
        Ok(())
    }

    pub async fn changes_table_statistics(
        &self,
        _ctx: Arc<dyn TableContext>,
        base_location: &Option<String>,
        change_type: ChangeType,
    ) -> Result<Option<TableStatistics>> {
        let Some(base_location) = base_location else {
            // No base snapshot means this changes scan covers the full range from an empty
            // endpoint to the attached latest snapshot (the first MV refresh uses this form).
            // Do not call `table_statistics` recursively here: `self` is still an attached
            // changes source, so re-entering it either loses the scan-level `ChangeType` or
            // recurses back into this method. Derive the endpoint statistics directly instead.
            let Some(latest_snapshot) = self.read_table_snapshot().await? else {
                return Ok(None);
            };
            let num_rows = match change_type {
                ChangeType::Append | ChangeType::Insert => latest_snapshot.summary.row_count,
                ChangeType::Delete => 0,
            };
            return Ok(Some(scale_snapshot_statistics(&latest_snapshot, num_rows)));
        };

        let base_snapshot = self.changes_read_offset_snapshot(base_location).await?;
        let Some(latest_snapshot) = self.read_table_snapshot().await? else {
            return Ok(None);
        };

        if HashSet::<&Location>::from_iter(&base_snapshot.segments)
            == HashSet::<&Location>::from_iter(&latest_snapshot.segments)
        {
            return Ok(Some(scale_snapshot_statistics(&latest_snapshot, 0)));
        }

        let base_rows = base_snapshot.summary.row_count;
        let latest_rows = latest_snapshot.summary.row_count;
        let logical_rows = logical_change_rows(Some(&base_snapshot), Some(&latest_snapshot))?;
        let Some(logical_rows) = logical_rows else {
            return Ok(Some(legacy_changes_table_statistics(
                &base_snapshot,
                &latest_snapshot,
                change_type,
            )));
        };
        let num_rows = if logical_rows.updated == 0 && logical_rows.deleted == 0 {
            match change_type {
                ChangeType::Append | ChangeType::Insert => logical_rows.inserted,
                ChangeType::Delete => 0,
            }
        } else if logical_rows.updated == 0 && logical_rows.inserted == 0 {
            match change_type {
                ChangeType::Append | ChangeType::Insert => 0,
                ChangeType::Delete => logical_rows.deleted,
            }
        } else {
            let total_rows = base_rows + logical_rows.inserted;
            let net_rows = i128::from(latest_rows) - i128::from(base_rows);
            let base_deleted = if logical_rows.deleted == 0 || total_rows == 0 {
                0
            } else {
                rounded_ratio(logical_rows.deleted, base_rows, total_rows)
                    .max(base_rows.saturating_sub(latest_rows))
                    .min(logical_rows.deleted.min(base_rows))
            };
            let insert_survived = (net_rows + i128::from(base_deleted)).max(0) as u64;
            let base_survived = base_rows - base_deleted;
            let endpoint_updated = if logical_rows.updated == 0 || total_rows == 0 {
                0
            } else {
                rounded_ratio(logical_rows.updated, base_survived, total_rows)
                    .min(logical_rows.updated)
                    .min(base_survived)
            };
            match change_type {
                ChangeType::Append => insert_survived,
                ChangeType::Insert => insert_survived + endpoint_updated,
                ChangeType::Delete => base_deleted + endpoint_updated,
            }
        };

        let source = match change_type {
            ChangeType::Append | ChangeType::Insert => &latest_snapshot,
            ChangeType::Delete => &base_snapshot,
        };
        Ok(Some(scale_snapshot_statistics(source, num_rows)))
    }

    pub async fn changes_read_offset_snapshot(
        &self,
        base_location: &String,
    ) -> Result<Arc<TableSnapshot>> {
        SnapshotsIO::read_snapshot(
            base_location.to_string(),
            self.get_operator(),
            CachePolicy::DEFAULT,
        )
        .await
        .map(|(snapshot, _)| snapshot)
        .map_err(|_| offset_snapshot_error(base_location))
    }

    /// Checks that the offset snapshot of a stream still exists, without reading it. Returns
    /// the error of [`Self::changes_read_offset_snapshot`] if it does not. A snapshot that exists
    /// but fails to decode passes here, which is acceptable: reading the stream still reports it,
    /// and reading every snapshot is the cost this check avoids.
    pub async fn check_changes_offset_snapshot(&self, base_location: &str) -> Result<()> {
        if FuseCaches::instance().snapshots.contains(base_location) {
            return Ok(());
        }
        self.get_operator_ref()
            .stat(base_location)
            .await
            .map(|_| ())
            .map_err(|_| offset_snapshot_error(base_location))
    }
}

fn offset_snapshot_error(location: &str) -> ErrorCode {
    ErrorCode::IllegalStream(format!(
        "Failed to read the offset snapshot: {location:?}, maybe purged"
    ))
}

fn replace_push_downs(
    push_downs: Option<PushDownInfo>,
    base_block_ids: &Scalar,
) -> Result<Option<PushDownInfo>> {
    fn visit_expr_column(expr: &mut RemoteExpr<String>, base_block_ids: &Scalar) -> Result<()> {
        match expr {
            RemoteExpr::ColumnRef {
                span,
                id,
                data_type,
                ..
            } => {
                if id == BASE_BLOCK_IDS_COL_NAME {
                    *expr = RemoteExpr::Constant {
                        span: *span,
                        scalar: base_block_ids.clone(),
                        data_type: data_type.clone(),
                    };
                }
            }
            RemoteExpr::Cast { expr, .. } => {
                visit_expr_column(expr, base_block_ids)?;
            }
            RemoteExpr::FunctionCall { args, .. } => {
                for arg in args.iter_mut() {
                    visit_expr_column(arg, base_block_ids)?;
                }
            }
            _ => (),
        }
        Ok(())
    }

    if let Some(mut push_downs) = push_downs {
        if let Some(filters) = &mut push_downs.filters {
            visit_expr_column(&mut filters.filter, base_block_ids)?;
            visit_expr_column(&mut filters.inverted_filter, base_block_ids)?;
        }
        if let Some(filters) = &mut push_downs.secure_filters {
            visit_expr_column(&mut filters.filter, base_block_ids)?;
            visit_expr_column(&mut filters.inverted_filter, base_block_ids)?;
        }
        Ok(Some(push_downs))
    } else {
        Ok(None)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct LogicalChangeRows {
    inserted: u64,
    updated: u64,
    deleted: u64,
}

/// Compare only endpoints with known, continuous counters. An empty base does
/// not establish the start of a potentially restarted counting history.
fn logical_change_delta(
    base: Option<&TableSnapshot>,
    latest: Option<&TableSnapshot>,
) -> Option<(u64, u64)> {
    let base_counters = base?.logical_change_counters()?;
    let latest_counters = latest?.logical_change_counters()?;
    latest_counters.delta_from(&base_counters)
}

/// Estimate logical rows only when both endpoints have comparable counters.
/// Missing or discontinuous history must fall back to endpoint processing.
fn logical_change_rows(
    base: Option<&TableSnapshot>,
    latest: Option<&TableSnapshot>,
) -> Result<Option<LogicalChangeRows>> {
    let Some((updated, deleted)) = logical_change_delta(base, latest) else {
        return Ok(None);
    };
    let base_rows = base.map_or(0, |snapshot| snapshot.summary.row_count);
    let latest_rows = latest.map_or(0, |snapshot| snapshot.summary.row_count);
    let inserted = (latest_rows + deleted)
        .checked_sub(base_rows)
        .ok_or_else(|| ErrorCode::Internal("invalid logical inserted row count"))?;
    Ok(Some(LogicalChangeRows {
        inserted,
        updated,
        deleted,
    }))
}

pub(crate) fn estimate_change_rows(
    base: Option<&TableSnapshot>,
    latest: &TableSnapshot,
    mode: &StreamMode,
) -> Result<u64> {
    if let Some(rows) = logical_change_rows(base, Some(latest))? {
        return Ok(match mode {
            StreamMode::AppendOnly => rows.inserted,
            StreamMode::Standard => rows
                .inserted
                .saturating_add(rows.deleted)
                .saturating_add(rows.updated.saturating_mul(2)),
        });
    }

    Ok(latest
        .summary
        .row_count
        .abs_diff(base.map_or(0, |snapshot| snapshot.summary.row_count)))
}

fn estimate_append_candidate_rows(
    seq: u64,
    add_blocks: &[Arc<BlockMeta>],
    del_blocks: &[Arc<BlockMeta>],
) -> Result<u64> {
    let mut base_block_ids = HashSet::with_capacity(del_blocks.len());
    for block in del_blocks {
        base_block_ids.insert(block_id_from_location(&block.location.0)?);
    }

    Ok(add_blocks.iter().fold(0_u64, |rows, block| {
        let row_count = block.row_count;
        let block_rows = if let Some(version_stats) = block.col_stats.get(&ORIGIN_VERSION_COLUMN_ID)
        {
            let null_rows = version_stats.null_count.min(row_count);
            let origin_version_before_offset = matches!(
                &version_stats.max,
                Scalar::Number(NumberScalar::UInt64(max)) if *max < seq
            );
            let origin_block_from_base = block
                .col_stats
                .get(&ORIGIN_BLOCK_ID_COLUMN_ID)
                .is_some_and(|stats| {
                    if stats.null_count > 0 {
                        return false;
                    }
                    let (
                        Scalar::Decimal(DecimalScalar::Decimal128(min, _)),
                        Scalar::Decimal(DecimalScalar::Decimal128(max, _)),
                    ) = (&stats.min, &stats.max)
                    else {
                        return false;
                    };
                    min == max && base_block_ids.contains(min)
                });
            if null_rows == row_count || origin_version_before_offset || origin_block_from_base {
                null_rows
            } else {
                row_count
            }
        } else {
            row_count
        };
        rows + block_rows
    }))
}

fn rounded_ratio(value: u64, numerator: u64, denominator: u64) -> u64 {
    if value == 0 || numerator == 0 || denominator == 0 {
        return 0;
    }
    debug_assert!(numerator <= denominator);

    let product = u128::from(value) * u128::from(numerator);
    ((product + u128::from(denominator / 2)) / u128::from(denominator)) as u64
}

fn legacy_changes_table_statistics(
    base: &TableSnapshot,
    latest: &TableSnapshot,
    change_type: ChangeType,
) -> TableStatistics {
    let base = &base.summary;
    let latest = &latest.summary;
    let divisor = match change_type {
        ChangeType::Append => 1,
        ChangeType::Insert if latest.row_count <= base.row_count => 2,
        ChangeType::Delete if latest.row_count >= base.row_count => 2,
        _ => 1,
    };
    let diff = |latest: u64, base: u64| latest.abs_diff(base) / divisor;
    let optional_diff = |latest: Option<u64>, base: Option<u64>| match (latest, base) {
        (Some(latest), base) => Some(diff(latest, base.unwrap_or_default())),
        (None, base) => base.map(|value| value / divisor),
    };

    TableStatistics {
        num_rows: Some(diff(latest.row_count, base.row_count)),
        data_size: Some(diff(
            latest.uncompressed_byte_size,
            base.uncompressed_byte_size,
        )),
        data_size_compressed: Some(diff(latest.compressed_byte_size, base.compressed_byte_size)),
        index_size: Some(diff(latest.index_size, base.index_size)),
        bloom_index_size: optional_diff(latest.bloom_index_size, base.bloom_index_size),
        ngram_index_size: optional_diff(latest.ngram_index_size, base.ngram_index_size),
        inverted_index_size: optional_diff(latest.inverted_index_size, base.inverted_index_size),
        vector_index_size: optional_diff(latest.vector_index_size, base.vector_index_size),
        virtual_column_size: optional_diff(latest.virtual_column_size, base.virtual_column_size),
        number_of_blocks: Some(diff(latest.block_count, base.block_count)),
        number_of_segments: None,
    }
}

fn scale_snapshot_statistics(snapshot: &TableSnapshot, rows: u64) -> TableStatistics {
    let summary = &snapshot.summary;
    let source_rows = summary.row_count;
    let scale = |value| {
        if value == 0 || rows == 0 || source_rows == 0 {
            0
        } else {
            debug_assert!(rows <= source_rows);
            ((u128::from(value) * u128::from(rows)) / u128::from(source_rows)) as u64
        }
    };
    TableStatistics {
        num_rows: Some(rows),
        data_size: Some(scale(summary.uncompressed_byte_size)),
        data_size_compressed: Some(scale(summary.compressed_byte_size)),
        index_size: Some(scale(summary.index_size)),
        bloom_index_size: summary.bloom_index_size.map(scale),
        ngram_index_size: summary.ngram_index_size.map(scale),
        inverted_index_size: summary.inverted_index_size.map(scale),
        vector_index_size: summary.vector_index_size.map(scale),
        virtual_column_size: summary.virtual_column_size.map(scale),
        number_of_blocks: Some(scale(summary.block_count)),
        number_of_segments: None,
    }
}

fn sum_block_rows(blocks: &[Arc<BlockMeta>]) -> u64 {
    blocks.iter().map(|block| block.row_count).sum()
}

#[cfg(test)]
#[allow(dead_code)]
mod tests {
    use chrono::TimeDelta;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::DecimalSize;
    use databend_storages_common_table_meta::meta::ColumnStatistics;
    use databend_storages_common_table_meta::meta::Compression;
    use databend_storages_common_table_meta::meta::Statistics;
    use databend_storages_common_table_meta::meta::TableMetaTimestamps;

    use super::*;

    const TEST_USER_COLUMN_ID: u32 = 0;

    fn test_block_path(uuid: &str) -> String {
        format!("root/_b/{uuid}_v0.parquet")
    }

    fn snapshot(rows: u64) -> TableSnapshot {
        snapshot_at(None, None, rows)
    }

    fn snapshot_at(
        prev_table_seq: Option<u64>,
        previous: Option<Arc<TableSnapshot>>,
        rows: u64,
    ) -> TableSnapshot {
        TableSnapshot::try_new(
            prev_table_seq,
            previous,
            TableSchema::default(),
            Statistics {
                row_count: rows,
                ..Default::default()
            },
            vec![],
            None,
            None,
            TableMetaTimestamps::new(None, TimeDelta::hours(1)),
        )
        .unwrap()
    }

    fn test_block_id(uuid: &str) -> i128 {
        block_id_from_location(&test_block_path(uuid)).unwrap()
    }

    fn u64_stats(min: u64, max: u64, null_count: u64) -> ColumnStatistics {
        ColumnStatistics {
            min: Scalar::Number(NumberScalar::UInt64(min)),
            max: Scalar::Number(NumberScalar::UInt64(max)),
            null_count,
            in_memory_size: 0,
            distinct_of_values: None,
            sum: None,
        }
    }

    fn block_id_stats(min: i128, max: i128, null_count: u64) -> ColumnStatistics {
        ColumnStatistics {
            min: Scalar::Decimal(DecimalScalar::Decimal128(min, DecimalSize::default_128())),
            max: Scalar::Decimal(DecimalScalar::Decimal128(max, DecimalSize::default_128())),
            null_count,
            in_memory_size: 0,
            distinct_of_values: None,
            sum: None,
        }
    }

    fn test_block(
        uuid: &str,
        row_count: u64,
        block_size: u64,
        col_stats: HashMap<u32, ColumnStatistics>,
    ) -> Arc<BlockMeta> {
        Arc::new(BlockMeta {
            row_count,
            block_size,
            file_size: block_size,
            col_stats,
            col_metas: HashMap::new(),
            cluster_stats: None,
            partition_stats: None,
            location: (test_block_path(uuid), 0),
            bloom_filter_index_location: None,
            bloom_filter_index_size: 0,
            inverted_index_size: None,
            inverted_index_metas: None,
            ngram_filter_index_size: None,
            vector_index_size: None,
            vector_index_location: None,
            vector_index_metas: None,
            spatial_index_size: None,
            spatial_index_location: None,
            spatial_stats: None,
            granule_index: None,
            vector_stats: None,
            packed_vector_stats: None,
            virtual_block_meta: None,
            virtual_path_statistics: None,
            column_groups: Vec::new(),
            compression: Compression::None,
            create_on: None,
        })
    }

    fn inserted_block(uuid: &str, row_count: u64) -> Arc<BlockMeta> {
        test_block(uuid, row_count, row_count * 100, HashMap::new())
    }

    fn inserted_block_with_user_stats(
        uuid: &str,
        row_count: u64,
        min: u64,
        max: u64,
    ) -> Arc<BlockMeta> {
        let mut col_stats = HashMap::new();
        col_stats.insert(TEST_USER_COLUMN_ID, u64_stats(min, max, 0));
        test_block(uuid, row_count, row_count * 100, col_stats)
    }

    fn rewritten_block(
        uuid: &str,
        row_count: u64,
        origin_uuid: &str,
        origin_version: u64,
    ) -> Arc<BlockMeta> {
        let mut col_stats = HashMap::new();
        col_stats.insert(
            ORIGIN_VERSION_COLUMN_ID,
            u64_stats(origin_version, origin_version, 0),
        );
        let origin_block_id = test_block_id(origin_uuid);
        col_stats.insert(
            ORIGIN_BLOCK_ID_COLUMN_ID,
            block_id_stats(origin_block_id, origin_block_id, 0),
        );
        test_block(uuid, row_count, row_count * 100, col_stats)
    }

    fn rewritten_block_with_user_stats(
        uuid: &str,
        row_count: u64,
        origin_uuid: &str,
        origin_version: u64,
        min: u64,
        max: u64,
    ) -> Arc<BlockMeta> {
        let mut col_stats = HashMap::new();
        col_stats.insert(
            ORIGIN_VERSION_COLUMN_ID,
            u64_stats(origin_version, origin_version, 0),
        );
        let origin_block_id = test_block_id(origin_uuid);
        col_stats.insert(
            ORIGIN_BLOCK_ID_COLUMN_ID,
            block_id_stats(origin_block_id, origin_block_id, 0),
        );
        col_stats.insert(TEST_USER_COLUMN_ID, u64_stats(min, max, 0));
        test_block(uuid, row_count, row_count * 100, col_stats)
    }

    fn compacted_block_with_user_stats(
        uuid: &str,
        row_count: u64,
        origin_uuids: &[&str],
        origin_version: u64,
        min: u64,
        max: u64,
    ) -> Arc<BlockMeta> {
        let mut col_stats = HashMap::new();
        col_stats.insert(
            ORIGIN_VERSION_COLUMN_ID,
            u64_stats(origin_version, origin_version, 0),
        );
        let min_origin_block_id = origin_uuids
            .iter()
            .map(|uuid| test_block_id(uuid))
            .min()
            .unwrap();
        let max_origin_block_id = origin_uuids
            .iter()
            .map(|uuid| test_block_id(uuid))
            .max()
            .unwrap();
        col_stats.insert(
            ORIGIN_BLOCK_ID_COLUMN_ID,
            block_id_stats(min_origin_block_id, max_origin_block_id, 0),
        );
        col_stats.insert(TEST_USER_COLUMN_ID, u64_stats(min, max, 0));
        test_block(uuid, row_count, row_count * 100, col_stats)
    }

    fn mixed_version_block(
        uuid: &str,
        row_count: u64,
        origin_uuid: &str,
        min_origin_version: u64,
        max_origin_version: u64,
    ) -> Arc<BlockMeta> {
        let mut col_stats = HashMap::new();
        col_stats.insert(
            ORIGIN_VERSION_COLUMN_ID,
            u64_stats(min_origin_version, max_origin_version, 0),
        );
        let origin_block_id = test_block_id(origin_uuid);
        col_stats.insert(
            ORIGIN_BLOCK_ID_COLUMN_ID,
            block_id_stats(origin_block_id, origin_block_id, 0),
        );
        test_block(uuid, row_count, row_count * 100, col_stats)
    }

    fn strip_counters(snapshot: &TableSnapshot) -> TableSnapshot {
        let mut value = serde_json::to_value(snapshot.clone()).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .remove("logical_change_counters");
        serde_json::from_value(value).unwrap()
    }

    fn legacy_snapshot(rows: u64) -> TableSnapshot {
        strip_counters(&snapshot(rows))
    }

    #[test]
    fn test_logical_change_rows() {
        let legacy = legacy_snapshot(10);
        let base = snapshot_at(Some(10), None, 10);
        let mut latest = snapshot_at(Some(11), Some(Arc::new(base.clone())), 9);
        latest.add_logical_change_delta(2, 3);

        assert_eq!(
            logical_change_rows(Some(&legacy), Some(&latest)).unwrap(),
            None
        );
        assert_eq!(
            logical_change_rows(Some(&base), Some(&latest)).unwrap(),
            Some(LogicalChangeRows {
                inserted: 2,
                updated: 2,
                deleted: 3,
            })
        );

        // Either counter decreasing makes the delta unknown, even in one epoch.
        for (updated, deleted) in [(3, 0), (0, 3)] {
            let mut newer_base = snapshot_at(Some(12), Some(Arc::new(latest.clone())), 10);
            newer_base.add_logical_change_delta(updated, deleted);
            assert_eq!(logical_change_delta(Some(&newer_base), Some(&latest)), None);
            assert_eq!(
                logical_change_rows(Some(&newer_base), Some(&latest)).unwrap(),
                None
            );
        }

        // Preserve upstream's estimate coverage with endpoints in one epoch.
        let base = snapshot_at(Some(20), None, 10);
        let mut updated = snapshot_at(Some(21), Some(Arc::new(base.clone())), 10);
        updated.add_logical_change_delta(2, 0);
        assert_eq!(
            estimate_change_rows(Some(&base), &updated, &StreamMode::Standard).unwrap(),
            4
        );
        assert_eq!(
            estimate_change_rows(Some(&base), &updated, &StreamMode::AppendOnly).unwrap(),
            0
        );
    }

    #[test]
    fn test_no_base_does_not_trust_partial_history() {
        let legacy = legacy_snapshot(10);
        let restarted = snapshot_at(Some(20), Some(Arc::new(legacy)), 11);
        assert_eq!(logical_change_delta(None, Some(&restarted)), None);
        assert_eq!(logical_change_rows(None, Some(&restarted)).unwrap(), None);
    }

    /// A restart must neither look like zero changes (zero base counters) nor
    /// cause subtraction underflow (nonzero base counters).
    #[test]
    fn test_restarted_counters_fall_back() {
        for (updated, deleted) in [(0, 0), (5, 3)] {
            let mut base = snapshot_at(Some(10), None, 3);
            base.add_logical_change_delta(updated, deleted);

            let mut mutated = snapshot_at(Some(11), Some(Arc::new(base.clone())), 2);
            mutated.add_logical_change_delta(1, 1);
            assert_eq!(
                logical_change_delta(Some(&base), Some(&mutated)),
                Some((1, 1)),
                "within one history the delta is visible"
            );

            let legacy = strip_counters(&snapshot_at(Some(12), Some(Arc::new(mutated)), 3));
            assert_eq!(logical_change_delta(Some(&base), Some(&legacy)), None);

            let after_upgrade = snapshot_at(Some(13), Some(Arc::new(legacy)), 4);
            assert_eq!(
                logical_change_delta(Some(&base), Some(&after_upgrade)),
                None,
                "different histories must fall back, base=({updated}, {deleted})"
            );
            assert_eq!(
                logical_change_rows(Some(&base), Some(&after_upgrade)).unwrap(),
                None,
            );
        }
    }

    /// The fix must not cost the optimization for streams created after the
    /// break, otherwise every table with a legacy ancestor regresses.
    #[test]
    fn test_history_after_restart_is_still_comparable() {
        let legacy = legacy_snapshot(10);
        // First counter-aware write mints a fresh history.
        let restarted = snapshot_at(Some(20), Some(Arc::new(legacy)), 10);
        // A stream created here uses `restarted` as its base.
        let mut later = snapshot_at(Some(21), Some(Arc::new(restarted.clone())), 9);
        later.add_logical_change_delta(2, 3);

        assert_eq!(
            logical_change_delta(Some(&restarted), Some(&later)),
            Some((2, 3))
        );
        assert_eq!(
            logical_change_rows(Some(&restarted), Some(&later)).unwrap(),
            Some(LogicalChangeRows {
                inserted: 2,
                updated: 2,
                deleted: 3,
            })
        );
    }
}
