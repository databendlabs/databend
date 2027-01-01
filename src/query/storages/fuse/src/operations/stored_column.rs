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

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression as expr;
use databend_common_expression::ColumnId;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta;

use crate::FuseTable;
use crate::io;

const MAX_COLUMN_GROUPS_BEFORE_COALESCE: usize = 4;

pub(crate) const ORIGIN_IDS: [ColumnId; 3] = [
    expr::ORIGIN_VERSION_COLUMN_ID,
    expr::ORIGIN_BLOCK_ID_COLUMN_ID,
    expr::ORIGIN_BLOCK_ROW_NUM_COLUMN_ID,
];

pub(crate) fn stored_sql(f: &expr::TableField) -> Option<&str> {
    match f.computed_expr() {
        Some(expr::ComputedExpr::Stored(sql)) => Some(sql),
        _ => None,
    }
}

pub fn stored_leaf_column_ids(schema: &expr::TableSchema) -> Vec<ColumnId> {
    let it = schema.fields().iter().filter(|f| stored_sql(f).is_some());
    it.flat_map(expr::TableField::leaf_column_ids).collect()
}

pub fn has_unmaterialized_stored_column_in_block(
    bm: &meta::BlockMeta,
    f: &expr::TableField,
) -> bool {
    stored_sql(f).is_some()
        && f.leaf_column_ids()
            .iter()
            .any(|id| bm.column_meta(id).is_none())
}

pub(crate) fn secondary_coalesce_ids(
    schema: &expr::TableSchema,
    bm: &meta::BlockMeta,
    target_ids: &[ColumnId],
) -> Vec<ColumnId> {
    if bm.column_groups.len() < MAX_COLUMN_GROUPS_BEFORE_COALESCE {
        return Vec::new();
    }
    let sec: HashSet<_> = bm.column_groups[1..]
        .iter()
        .flat_map(|g| g.leaf_column_metas.keys().copied())
        .collect();
    schema
        .fields()
        .iter()
        .filter(|f| {
            !matches!(f.computed_expr(), Some(expr::ComputedExpr::Virtual(_)))
                && !target_ids.contains(&f.column_id())
                && f.leaf_column_ids().iter().all(|l| sec.contains(l))
        })
        .map(expr::TableField::column_id)
        .collect()
}

pub async fn count_unmaterialized_blocks(
    ctx: Arc<dyn TableContext>,
    table: &FuseTable,
    snap: &meta::TableSnapshot,
    f: &expr::TableField,
) -> Result<u64> {
    let leaves = f.leaf_column_ids();
    if snap.summary.block_count == 0
        || leaves
            .iter()
            .all(|id| snap.summary.col_stats.contains_key(id))
    {
        return Ok(0);
    }
    let chunk = (ctx.get_settings().get_max_threads()? as usize).max(1) * 4;
    let seg_io = io::SegmentsIO::create(ctx, table.get_operator(), table.schema());
    let mut missing = 0u64;
    for locs in snap.segments.chunks(chunk) {
        let segs = seg_io
            .read_segments::<Arc<meta::CompactSegmentInfo>>(locs, CachePolicy::READ_ONLY)
            .await?;
        for seg in segs {
            let bms = seg?.block_metas()?;
            let n = bms
                .iter()
                .filter(|b| leaves.iter().any(|id| b.column_meta(id).is_none()))
                .count();
            missing += n as u64;
        }
    }
    Ok(missing)
}

/// Two-phase (Async read / Sync decode) reconciler that restores complete snapshot `col_stats`
/// for materialized `STORED` columns and downgrades snapshot V5 -> V4 off `GlobalIORuntime`.
pub struct StoredSnapshotReconciler {
    missing: Vec<ColumnId>,
    stats_acc: HashMap<ColumnId, Vec<meta::ColumnStatistics>>,
    all_materialized: bool,
    next_seg: usize,
    chunk: usize,
    seg_io: io::SegmentsIO,
    batch: Vec<Arc<meta::CompactSegmentInfo>>,
}

impl StoredSnapshotReconciler {
    pub fn try_new(
        ctx: Arc<dyn TableContext>,
        dal: &opendal::Operator,
        snap: &meta::TableSnapshot,
    ) -> Result<Option<Self>> {
        if snap.format_version != meta::TableSnapshot::UNMATERIALIZED_STORED_VERSION {
            return Ok(None);
        }
        let missing: Vec<_> = stored_leaf_column_ids(&snap.schema)
            .into_iter()
            .filter(|id| !snap.summary.col_stats.contains_key(id))
            .collect();
        if snap.summary.block_count == 0 || missing.is_empty() {
            return Ok(None);
        }
        let chunk = (ctx.get_settings().get_max_threads()? as usize).max(1) * 4;
        let seg_io = io::SegmentsIO::create(ctx, dal.clone(), Arc::new(snap.schema.clone()));
        let stats_acc = missing.iter().map(|&id| (id, Vec::new())).collect();
        Ok(Some(Self {
            missing,
            stats_acc,
            all_materialized: true,
            next_seg: 0,
            chunk,
            seg_io,
            batch: Vec::new(),
        }))
    }

    #[async_backtrace::framed]
    pub async fn read_next_chunk(&mut self, snap: &meta::TableSnapshot) -> Result<()> {
        let end = (self.next_seg + self.chunk).min(snap.segments.len());
        let locs = &snap.segments[self.next_seg..end];
        self.next_seg = end;
        self.batch = self
            .seg_io
            .read_segments::<Arc<meta::CompactSegmentInfo>>(locs, CachePolicy::READ_ONLY)
            .await?
            .into_iter()
            .collect::<Result<Vec<_>>>()?;
        Ok(())
    }

    /// Processes fetched segments on a Sync CPU thread; returns `true` once reconciliation finishes.
    pub fn process_chunk(&mut self, snap: &meta::TableSnapshot) -> Result<bool> {
        for seg in std::mem::take(&mut self.batch) {
            if seg.summary.row_count == 0 {
                continue;
            }
            self.stats_acc
                .retain(|id, acc| match seg.summary.col_stats.get(id) {
                    Some(s) => {
                        acc.push(s.clone());
                        true
                    }
                    None => false,
                });
            if self.all_materialized
                && self
                    .missing
                    .iter()
                    .any(|id| !seg.summary.col_stats.contains_key(id))
            {
                let bms = seg.block_metas()?;
                if self.missing.iter().any(|id| {
                    !seg.summary.col_stats.contains_key(id)
                        && bms.iter().any(|b| b.column_meta(id).is_none())
                }) {
                    self.all_materialized = false;
                }
            }
            if self.stats_acc.is_empty() && !self.all_materialized {
                return Ok(true);
            }
        }
        Ok(self.next_seg >= snap.segments.len())
    }

    pub fn into_reconciled(self, snap: meta::TableSnapshot) -> meta::TableSnapshot {
        let mut col_stats = snap.summary.col_stats.clone();
        for (id, acc) in self.stats_acc {
            if !acc.is_empty() {
                col_stats.insert(
                    id,
                    crate::statistics::reducers::reduce_column_statistics(&acc),
                );
            }
        }
        snap.with_reconciled_stored(col_stats, self.all_materialized)
    }
}
