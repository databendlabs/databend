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

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_meta_app::schema::TableInfo;
use databend_common_sql::is_session_independent_default;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;

use crate::FuseTable;
use crate::operations::common::ConflictResolveContext;
use crate::operations::common::SnapshotGenerator;
use crate::operations::common::SnapshotMerged;
use crate::statistics::TableStatsGenerator;
use crate::statistics::reducers::merge_statistics_mut;

#[derive(Clone)]
pub struct AppendGenerator {
    overwrite: bool,
    conflict_resolve_ctx: ConflictResolveContext,
}

impl AppendGenerator {
    pub fn new(overwrite: bool) -> Self {
        AppendGenerator {
            overwrite,
            conflict_resolve_ctx: ConflictResolveContext::None,
        }
    }

    pub fn is_overwrite(&self) -> bool {
        self.overwrite
    }
}

impl AppendGenerator {
    fn conflict_resolve_ctx(&self) -> Result<(&SnapshotMerged, &TableSchema)> {
        match &self.conflict_resolve_ctx {
            ConflictResolveContext::AppendOnly((ctx, schema)) => Ok((ctx, schema.as_ref())),
            _ => Err(ErrorCode::Internal(
                "conflict_resolve_ctx should only be Appendonly in AppendGenerator",
            )),
        }
    }
}

#[async_trait::async_trait]
impl SnapshotGenerator for AppendGenerator {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn set_conflict_resolve_context(&mut self, ctx: ConflictResolveContext) {
        self.conflict_resolve_ctx = ctx;
    }

    fn logical_change_delta(&self, previous: &Option<Arc<TableSnapshot>>) -> (u64, u64) {
        let deleted_rows = if self.overwrite {
            previous
                .as_ref()
                .map_or(0, |snapshot| snapshot.summary.row_count)
        } else {
            0
        };
        (0, deleted_rows)
    }

    fn do_generate_new_snapshot(
        &self,
        table_info: &TableInfo,
        cluster_key_info: Option<ClusterKeyInfo>,
        previous: &Option<Arc<TableSnapshot>>,
        table_meta_timestamps: TableMetaTimestamps,
        table_stats_gen: TableStatsGenerator,
    ) -> Result<TableSnapshot> {
        let table_schema = table_info.schema().as_ref().clone();
        let (snapshot_merged, expected_schema) = self.conflict_resolve_ctx()?;
        // A retry may see a different segment format as well as a new schema.
        let stored_on_read = FuseTable::computes_stored_on_read(table_info)?;
        if !is_write_schema_compatible(expected_schema, &table_schema, stored_on_read) {
            return Err(ErrorCode::UnresolvableConflict(format!(
                "schema was changed during insert, expected:{:?}, actual:{:?}",
                expected_schema, table_schema
            )));
        }
        let mut new_segments = snapshot_merged.merged_segments.clone();
        let mut new_summary = snapshot_merged.merged_statistics.clone();

        if let Some(snapshot) = previous {
            if !self.overwrite {
                // ADD COLUMN completes the statistics of the rows that do not store the
                // column. A summary without them cannot tell such rows from rows that
                // store the column without statistics, so it is not completed here.
                new_segments = snapshot_merged
                    .merged_segments
                    .iter()
                    .chain(snapshot.segments.iter())
                    .cloned()
                    .collect();

                merge_statistics_mut(
                    &mut new_summary,
                    &snapshot.summary,
                    cluster_key_info.as_ref(),
                );
            }
        }

        // merge statistics will set the additional_stats_meta to none,
        // so reset additional_stats_meta here.
        let table_statistics_location = table_stats_gen.table_statistics_location();
        for (id, ndv) in table_stats_gen.column_distinct_values() {
            if let Some(stats) = new_summary.col_stats.get_mut(&id) {
                stats.distinct_of_values = Some(ndv);
            }
        }
        new_summary.additional_stats_meta = table_stats_gen.additional_stats_meta();
        let has_unmaterialized_stored = new_summary.block_count > 0
            && table_schema.fields().iter().any(|f| {
                matches!(
                    f.computed_expr(),
                    Some(databend_common_expression::ComputedExpr::Stored(_))
                ) && expected_schema
                    .fields()
                    .iter()
                    .all(|ef| ef.column_id != f.column_id)
            });
        let mut snapshot = TableSnapshot::try_new(
            Some(table_info.ident.seq),
            previous.clone(),
            table_schema,
            new_summary,
            new_segments,
            cluster_key_info,
            table_statistics_location,
            table_meta_timestamps,
        )?;
        if self.overwrite {
            // No previous segment survives an overwrite.
            snapshot.segment_zone_map = None;
        }
        Ok(if has_unmaterialized_stored {
            snapshot.with_format_version(TableSnapshot::UNMATERIALIZED_STORED_VERSION)
        } else {
            snapshot
        })
    }
}

/// Blocks written under `expected` must remain readable under `current`. Written columns
/// already contain their defaults; newly added columns need stable missing values.
/// A STORED column added meanwhile is computed on read if `stored_on_read`, see
/// `FuseTable::computes_stored_on_read`. A MODIFY that changes the leaf count replaces
/// column IDs. The two schemas alone cannot distinguish that from a DROP plus ADD, so
/// reject both.
pub(crate) fn is_write_schema_compatible(
    expected: &TableSchema,
    current: &TableSchema,
    stored_on_read: bool,
) -> bool {
    fn physical(schema: &TableSchema) -> impl Iterator<Item = &TableField> {
        schema
            .fields()
            .iter()
            .filter(|f| !matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_))))
    }
    let mut written: HashMap<_, _> = physical(expected).map(|f| (f.column_id, f)).collect();
    let mut added = false;
    let compatible = physical(current).all(|f| match written.remove(&f.column_id) {
        Some(old) => {
            // DROP STORED keeps the values the writer computed.
            old.data_type == f.data_type
                && (f.computed_expr.is_none() || old.computed_expr == f.computed_expr)
                && old.auto_increment_expr == f.auto_increment_expr
        }
        None => {
            added = true;
            match f.computed_expr {
                Some(_) => stored_on_read,
                None => {
                    f.auto_increment_expr.is_none()
                        && (current.initial_default(f.column_id).is_some()
                            || is_session_independent_default(f))
                }
            }
        }
    });
    compatible && (!added || written.is_empty())
}

#[cfg(test)]
mod tests {
    use databend_common_expression::TableDataType;
    use databend_common_expression::types::NumberDataType;

    use super::*;

    // Without an initial default, buffered blocks cannot read a stable value of now().
    #[test]
    fn test_write_schema_requires_initial_clock_default() -> Result<()> {
        let written = TableSchema::new(vec![TableField::new(
            "id",
            TableDataType::Number(NumberDataType::Int32),
        )]);
        let mut current = written.clone();
        let clock = TableField::new("d", TableDataType::Timestamp)
            .with_default_expr(Some("now()".to_string()));
        current.add_column(&clock, 1)?;
        assert!(!is_write_schema_compatible(&written, &current, true));

        let clock_id = current.field(1).column_id;
        current.set_initial_default(clock_id, "'2026-01-01 00:00:00.000000+00:00'".to_string());
        assert!(is_write_schema_compatible(&written, &current, true));
        Ok(())
    }
}
