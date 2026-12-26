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

//! The hidden table of a SECONDARY index: its definition for CREATE INDEX, and REFRESH INDEX.

use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_meta_app::schema::SecondaryIndexBinding;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableMeta;
use databend_common_storages_fuse::FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER;
use databend_common_storages_fuse::FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS;
use databend_common_storages_fuse::FUSE_OPT_KEY_RECLUSTER_DEPTH;
use databend_common_storages_fuse::FUSE_OPT_KEY_ROW_PER_BLOCK;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::set_backoff;
use databend_common_storages_fuse::secondary_index::RefreshPlan;
use databend_common_storages_fuse::secondary_index::SecondaryIndexRefresh;
use databend_common_storages_fuse::secondary_index::bind_index_table_by_id;
use databend_common_storages_fuse::segment_zone_map::RefreshOutcome;
use databend_storages_common_session::TxnTableHook;
use databend_storages_common_table_meta::table::FUSE_ENGINE;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_SEGMENT_FORMAT;
use log::info;
use log::warn;

use crate::interpreters::common::table_maintenance::execute_pipeline;
use crate::interpreters::hook::compact_hook::compact_after_write_enabled;
use crate::interpreters::hook::execute_deferred_table_hooks;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextSession;
use crate::sessions::TableContextSettings;

/// Snapshots of the hidden table are kept for an hour, whatever the base table keeps.
const INDEX_TABLE_RETENTION_HOURS: &str = "1";
/// The depth of `index_key` ranges a recluster of the hidden table leaves alone: about
/// the hidden blocks a lookup of one key reads. Fuse defaults to 1 up to 1000 blocks and
/// to 16 above. Allow three overlapping daily runs to accumulate before merging them
/// with the existing sorted run, instead of rewriting it after every refresh.
const INDEX_TABLE_RECLUSTER_DEPTH: &str = "4";
/// The rows of a block of the hidden table. A lookup reads and decodes each hidden block
/// that holds a matching key whole, before it reads the base table: a quarter of Fuse's
/// default of 1,000,000 rows cuts what a key not cached yet costs by as much, and a large
/// hidden table still has fewer blocks than its base table.
const INDEX_TABLE_ROWS_PER_BLOCK: &str = "262144";
const INDEX_STRING_KEY_PREFIX: u64 = 32;

/// The hidden table of a SECONDARY index on column `column_id` of a table with `base` meta:
/// a Fuse table in the same database and storage, of the index key, of the type of the
/// column made nullable, and the block ID, clustered by the index key, with the recluster
/// options of a table created with a cluster key.
pub fn secondary_index_table_meta(base: &TableMeta, column_id: ColumnId) -> Result<TableMeta> {
    if base
        .options
        .get(OPT_KEY_SEGMENT_FORMAT)
        .is_some_and(|v| v.eq_ignore_ascii_case("column_oriented"))
    {
        return Err(ErrorCode::UnsupportedIndex(
            "SECONDARY index does not support column-oriented segments",
        ));
    }
    let field = base.schema.field_of_column_id(column_id)?;
    if matches!(field.computed_expr(), Some(ComputedExpr::Virtual(_))) {
        return Err(ErrorCode::UnsupportedIndex(format!(
            "Secondary index does not support virtual computed column {}; use a STORED computed column instead",
            field.name()
        )));
    }
    if !TableIndex::is_supported_secondary_key_type(field.data_type()) {
        return Err(ErrorCode::UnsupportedIndex(format!(
            "Secondary index supports only cluster-key scalar type, but the type of column {} is {}",
            field.name(),
            field.data_type()
        )));
    }
    let schema = TableSchema::new(vec![
        TableField::new("index_key", field.data_type().wrap_nullable()),
        TableField::new("block_id", TableDataType::Binary),
    ]);
    let database_id = base.options.get(OPT_KEY_DATABASE_ID).ok_or_else(|| {
        ErrorCode::Internal(format!("table option {OPT_KEY_DATABASE_ID} is missing"))
    })?;
    let options = [
        (OPT_KEY_DATABASE_ID, database_id.as_str()),
        (
            FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS,
            INDEX_TABLE_RETENTION_HOURS,
        ),
        (FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER, "1"),
        (FUSE_OPT_KEY_RECLUSTER_DEPTH, INDEX_TABLE_RECLUSTER_DEPTH),
        (FUSE_OPT_KEY_ROW_PER_BLOCK, INDEX_TABLE_ROWS_PER_BLOCK),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .collect();
    Ok(TableMeta {
        schema: Arc::new(schema),
        engine: FUSE_ENGINE.to_string(),
        storage_params: base.storage_params.clone(),
        options,
        cluster_key_seq: 1,
        cluster_key_v2: Some((1, index_table_cluster_key(field.data_type()))),
        // Match the string cluster key width rather than widening block ranges at
        // the default automatic 16-character statistics boundary.
        field_stats_truncate_len: match field.data_type().remove_nullable() {
            TableDataType::String => [(0, INDEX_STRING_KEY_PREFIX)].into_iter().collect(),
            _ => Default::default(),
        },
        ..Default::default()
    })
}

/// The cluster key of a hidden table with keys of type `data_type`. Fuse would cluster a
/// string by its first 8 characters, which a key often shares with many others, e.g. a date
/// prefix: the blocks of one prefix would all overlap, and a recluster could not tell them
/// apart. 32 characters tell most keys apart.
fn index_table_cluster_key(data_type: &TableDataType) -> String {
    match data_type.remove_nullable() {
        TableDataType::String => {
            format!("(SUBSTRING(index_key FROM 1 FOR {INDEX_STRING_KEY_PREFIX}))")
        }
        _ => "(index_key)".to_string(),
    }
}

/// Keep the original index binding across retries. Each attempt reads fresh snapshots
/// of both tables, but must never follow a dropped index's name to its replacement.
///
/// Once an attempt commits, the hidden table is maintained as after any write: compacted and
/// reclustered if its blocks ask for it, without failing the refresh.
pub async fn refresh_secondary_index(
    ctx: &Arc<QueryContext>,
    table: Arc<dyn Table>,
    index_name: &str,
) -> Result<u64> {
    let mut backoff = set_backoff(None, None, None);
    loop {
        let refresh =
            SecondaryIndexRefresh::try_create(ctx.clone(), table.clone(), index_name).await?;
        let base = refresh.base().get_table_info().clone();
        let database = base.database_name()?.to_string();
        let (directory, blocks) = match refresh.plan(ctx.clone()).await? {
            RefreshPlan::Unchanged => return Ok(0),
            RefreshPlan::Changed { directory, blocks } => (directory, blocks),
        };
        let refreshed = blocks.len() as u64;
        let written = if blocks.is_empty() {
            None
        } else {
            let build_res = async {
                let mut build_res = PipelineBuildResult::create();
                let slot =
                    refresh.build_index_rows(ctx.clone(), blocks, &mut build_res.main_pipeline)?;
                execute_pipeline(ctx, build_res).await?;
                slot.take()
            }
            .await;
            match build_res {
                Ok(written) => Some(written),
                Err(e) => {
                    refresh.cleanup_unpublished(ctx.clone()).await;
                    return Err(e);
                }
            }
        };
        let hidden = refresh.index_table().get_table_info();
        let before = ctx
            .txn_mgr()
            .lock()
            .buffered_snapshot_location(hidden.ident.table_id);
        let wrote = written.is_some();
        match refresh.commit(ctx.clone(), directory, written).await {
            Ok(()) => {}
            Err(e) if e.code() == ErrorCode::TABLE_VERSION_MISMATCHED => {
                let Some(delay) = backoff.next_backoff() else {
                    return Err(e);
                };
                info!(
                    "refresh of SECONDARY index {index_name} conflicts, retry in {} ms: {e}",
                    delay.as_millis()
                );
                tokio::time::sleep(delay).await;
                continue;
            }
            Err(e) => return Err(e),
        }

        let hint = ctx.get_compaction_num_block_hint(&hidden.name);
        let compact_hint = if compact_after_write_enabled(ctx) {
            hint
        } else {
            0
        };
        let hook = (compact_hint > 0 || wrote).then(|| TxnTableHook {
            catalog: base.catalog().to_string(),
            database: database.clone(),
            table: hidden.name.clone(),
            table_id: hidden.ident.table_id,
            compaction_num_block_hint: compact_hint,
            written_segments: Default::default(),
            enable_auto_analyze: false,
            secondary_index: Some(refresh.binding()),
        });
        if ctx.txn_mgr().lock().is_active() {
            // Defer both maintenance and post-commit SegmentZoneMap refresh until transaction
            // commit; rollback discards the hook without publishing a zone map.
            if let Some(hook) = hook {
                ctx.txn_mgr()
                    .lock()
                    .defer_table_hook(hook, before.as_deref());
            }
        } else {
            let mut zone_map_refreshed = false;
            if compact_hint > 0
                && let Some(hook) = hook
            {
                // Use an independent session even in autocommit. Async maintenance
                // must not join a later transaction on the caller's session.
                zone_map_refreshed = Box::pin(execute_deferred_table_hooks(
                    ctx.clone(),
                    vec![hook],
                    "autocommit",
                ))
                .await;
            }
            if wrote && !zone_map_refreshed {
                refresh_index_zone_map(ctx, base.catalog(), &database, &refresh.binding()).await;
            }
        }
        return Ok(refreshed);
    }
}

/// Brings the segment zone map of the hidden table of the SECONDARY index `binding` up to the
/// segments a refresh wrote, unless it has one segment, which the zone map cannot prune.
/// Otherwise only a recluster round refreshes it, and a refresh whose sorted runs need no
/// recluster would leave every lookup reading all the segments of the hidden table. Failures
/// do not fail the refresh.
pub(crate) async fn refresh_index_zone_map(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    database: &str,
    binding: &SecondaryIndexBinding,
) {
    let result = async {
        if !ctx.get_settings().get_enable_segment_zone_map()? {
            return Ok(RefreshOutcome::Skipped);
        }
        let table = bind_index_table_by_id(ctx.as_ref(), catalog, database, binding).await?;
        let hidden = FuseTable::try_from_table(table.as_ref())?;
        let segments = hidden
            .read_table_snapshot()
            .await?
            .map_or(0, |snapshot| snapshot.segments.len());
        if segments <= 1 {
            return Ok(RefreshOutcome::Skipped);
        }
        // Every query that uses the index reads the hidden table: each full segment counts.
        hidden.refresh_segment_zone_map(ctx.clone(), 0).await
    }
    .await;
    match result {
        Ok(RefreshOutcome::Skipped) => {}
        Ok(outcome) => info!(
            "segment zone map of the index table of SECONDARY index {} refreshed: {outcome:?}",
            binding.index_name
        ),
        Err(e) => warn!(
            "failed to refresh the segment zone map of the index table of SECONDARY index {}: {e}",
            binding.index_name
        ),
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::VectorDataType;

    use super::*;

    fn base_meta(field: TableField) -> TableMeta {
        let mut options = std::collections::BTreeMap::new();
        options.insert(OPT_KEY_DATABASE_ID.to_string(), "1".to_string());
        TableMeta {
            schema: Arc::new(TableSchema::new(vec![field])),
            engine: FUSE_ENGINE.to_string(),
            options,
            ..Default::default()
        }
    }

    #[test]
    fn test_secondary_index_table_meta_revalidates_column_and_options() {
        // Supported scalar types succeed.
        for ty in [
            TableDataType::String,
            TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64))),
            TableDataType::Date,
            TableDataType::Timestamp,
            TableDataType::Boolean,
        ] {
            let meta = base_meta(TableField::new("k", ty));
            assert!(secondary_index_table_meta(&meta, 0).is_ok());
        }

        // Unsupported types (e.g. concurrent STRING -> BINARY ALTER after binder) are rejected.
        for ty in [
            TableDataType::Binary,
            TableDataType::Nullable(Box::new(TableDataType::Binary)),
            TableDataType::Variant,
            TableDataType::Vector(VectorDataType::Float32(4)),
        ] {
            let meta = base_meta(TableField::new("k", ty));
            let err = secondary_index_table_meta(&meta, 0).unwrap_err();
            assert_eq!(err.code(), ErrorCode::UNSUPPORTED_INDEX);
        }

        // Virtual computed columns are rejected.
        let virtual_field = TableField::new("k", TableDataType::String)
            .with_computed_expr(Some(ComputedExpr::Virtual("'x'".to_string())));
        let err = secondary_index_table_meta(&base_meta(virtual_field), 0).unwrap_err();
        assert_eq!(err.code(), ErrorCode::UNSUPPORTED_INDEX);

        // Column-oriented tables are rejected.
        let mut col_oriented = base_meta(TableField::new("k", TableDataType::String));
        col_oriented.options.insert(
            OPT_KEY_SEGMENT_FORMAT.to_string(),
            "column_oriented".to_string(),
        );
        let err = secondary_index_table_meta(&col_oriented, 0).unwrap_err();
        assert_eq!(err.code(), ErrorCode::UNSUPPORTED_INDEX);
    }
}
