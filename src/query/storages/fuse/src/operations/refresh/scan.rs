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

use databend_common_ast::ast;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_sql::plans::RefreshSelection;
use databend_storages_common_table_meta::meta::BlockMeta;

use crate::FuseTable;
use crate::operations::stored_column;
use crate::operations::table_index;

pub(super) fn location_not_found_error(
    component: &RefreshComponentFilter,
    kind: &str,
    value: &str,
) -> ErrorCode {
    let msg = format!("{kind} '{value}' not found");
    match component {
        RefreshComponentFilter::VirtualColumns { .. } => ErrorCode::VirtualColumnError(msg),
        _ => ErrorCode::BadArguments(msg),
    }
}

pub(super) fn selection_not_found_error(
    component: &RefreshComponentFilter,
    selection: &RefreshSelection,
) -> ErrorCode {
    match selection {
        RefreshSelection::SegmentLocation(loc) => {
            location_not_found_error(component, "segment_location", loc)
        }
        RefreshSelection::BlockLocation(loc) => {
            location_not_found_error(component, "block_location", loc)
        }
    }
}

pub(super) fn unscheduled_stored_dependency<'a>(
    schema: &'a TableSchema,
    block_meta: &BlockMeta,
    spec: &table_index::IndexSpec,
    scheduled_stored_ids: &[ColumnId],
) -> (bool, Option<&'a str>) {
    let mut depends_on_unmaterialized_stored = false;
    let mut unscheduled_column = None;
    for &column_id in &spec.index.column_ids {
        if let Some(field) = schema.fields().iter().find(|f| f.column_id() == column_id)
            && stored_column::has_unmaterialized_stored_column_in_block(block_meta, field)
        {
            depends_on_unmaterialized_stored = true;
            if !scheduled_stored_ids.contains(&column_id) {
                unscheduled_column = Some(field.name().as_str());
            }
        }
    }
    (depends_on_unmaterialized_stored, unscheduled_column)
}

pub(super) fn resolve_stored_targets(
    table: &FuseTable,
    component: &RefreshComponentFilter,
) -> Result<Vec<TableField>> {
    let schema = table.schema_with_stream();
    let supports_stored = table.storage_format_as_parquet() && !table.is_column_oriented();
    let all_stored = || {
        schema
            .fields()
            .iter()
            .filter(|field| stored_column::stored_sql(field).is_some())
            .cloned()
            .collect()
    };
    match component {
        RefreshComponentFilter::All if supports_stored => Ok(all_stored()),
        RefreshComponentFilter::StoredColumns { columns } => {
            if !supports_stored {
                return Err(ErrorCode::Unimplemented(
                    "REFRESH STORED COLUMN is only supported on Parquet Fuse tables",
                ));
            }
            if columns.is_empty() {
                return Ok(all_stored());
            }
            let mut seen = HashSet::new();
            let mut targets = Vec::with_capacity(columns.len());
            for name in columns {
                let field = schema.field_with_name(name).map_err(|_| {
                    ErrorCode::UnknownColumn(format!("Column '{name}' does not exist"))
                })?;
                if stored_column::stored_sql(field).is_none() {
                    return Err(ErrorCode::BadArguments(format!(
                        "Column '{}' is not a stored computed column",
                        field.name()
                    )));
                }
                if seen.insert(field.column_id()) {
                    targets.push(field.clone());
                }
            }
            Ok(targets)
        }
        _ => Ok(Vec::new()),
    }
}

pub(super) fn resolve_index_specs(
    table: &FuseTable,
    component: &RefreshComponentFilter,
) -> Result<Vec<Arc<table_index::IndexSpec>>> {
    let meta = &table.get_table_info().meta;
    let live_column_ids: HashSet<_> = meta.schema.fields.iter().map(|f| f.column_id).collect();
    let all_names = || {
        meta.indexes
            .values()
            .filter(|index| {
                index.index_type != TableIndexType::Bloom
                    && index
                        .column_ids
                        .iter()
                        .all(|id| live_column_ids.contains(id))
            })
            .map(|index| index.name.clone())
            .collect()
    };
    let names: Vec<String> = match component {
        RefreshComponentFilter::All => all_names(),
        RefreshComponentFilter::Indexes { names, .. } if names.is_empty() => all_names(),
        RefreshComponentFilter::Indexes {
            names,
            expected_type,
        } => {
            let prefix = expected_type.map_or_else(|| "Index".into(), |ty| format!("{ty} index"));
            for name in names {
                let index = meta.indexes.get(name).ok_or_else(|| {
                    ErrorCode::RefreshIndexError(format!("{prefix} {name} does not exist"))
                })?;
                if let Some(expected_ast_type) = expected_type {
                    let expected = match expected_ast_type {
                        ast::TableIndexType::Inverted => TableIndexType::Inverted,
                        ast::TableIndexType::Ngram => TableIndexType::Ngram,
                        ast::TableIndexType::Vector => TableIndexType::Vector,
                        ast::TableIndexType::Spatial => TableIndexType::Spatial,
                    };
                    if index.index_type != expected && index.index_type != TableIndexType::Bloom {
                        return Err(ErrorCode::RefreshIndexError(format!(
                            "Index {name} is not a {expected} index"
                        )));
                    }
                }
            }
            names.clone()
        }
        _ => return Ok(Vec::new()),
    };
    if names.is_empty() {
        Ok(Vec::new())
    } else {
        table_index::build_index_specs(table, &names, false)
    }
}
