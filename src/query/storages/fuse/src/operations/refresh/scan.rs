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
use databend_common_exception::*;
use databend_common_expression as expr;
use databend_common_expression::ColumnId;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_sql::plans::*;
use databend_storages_common_table_meta::meta::BlockMeta;

use crate::FuseTable;
use crate::operations::stored_column;
use crate::operations::table_index;

pub(super) fn loc_err(component: &RefreshComponentFilter, kind: &str, val: &str) -> ErrorCode {
    let msg = format!("{kind} '{val}' not found");
    match component {
        RefreshComponentFilter::VirtualColumns { .. } => ErrorCode::VirtualColumnError(msg),
        _ => ErrorCode::BadArguments(msg),
    }
}

pub(super) fn sel_err(component: &RefreshComponentFilter, sel: &RefreshSelection) -> ErrorCode {
    match sel {
        RefreshSelection::SegmentLocation(l) => loc_err(component, "segment_location", l),
        RefreshSelection::BlockLocation(l) => loc_err(component, "block_location", l),
    }
}

pub(super) fn unscheduled_stored<'a>(
    schema: &'a expr::TableSchema,
    bm: &BlockMeta,
    spec: &table_index::IndexSpec,
    scheduled: &[ColumnId],
) -> (bool, Option<&'a str>) {
    let (mut on_stored, mut unsched) = (false, None);
    for &id in &spec.index.column_ids {
        if let Some(f) = schema.fields().iter().find(|f| f.column_id() == id)
            && stored_column::has_unmaterialized_stored_column_in_block(bm, f)
        {
            on_stored = true;
            if !scheduled.contains(&id) {
                unsched = Some(f.name().as_str());
            }
        }
    }
    (on_stored, unsched)
}

pub(super) fn resolve_stored_targets(
    table: &FuseTable,
    component: &RefreshComponentFilter,
) -> Result<Vec<expr::TableField>> {
    let schema = table.schema_with_stream();
    let ok_fmt = table.storage_format_as_parquet() && !table.is_column_oriented();
    let all = || {
        schema
            .fields()
            .iter()
            .filter(|f| stored_column::stored_sql(f).is_some())
            .cloned()
            .collect()
    };
    match component {
        RefreshComponentFilter::All if ok_fmt => Ok(all()),
        RefreshComponentFilter::StoredColumns { columns } => {
            if !ok_fmt {
                return Err(ErrorCode::Unimplemented(
                    "REFRESH STORED COLUMN is only supported on Parquet Fuse tables",
                ));
            }
            if columns.is_empty() {
                return Ok(all());
            }
            let (mut seen, mut out) = (HashSet::new(), Vec::with_capacity(columns.len()));
            for name in columns {
                let f = schema.field_with_name(name).map_err(|_| {
                    ErrorCode::UnknownColumn(format!("Column '{name}' does not exist"))
                })?;
                if stored_column::stored_sql(f).is_none() {
                    return Err(ErrorCode::BadArguments(format!(
                        "Column '{}' is not a stored computed column",
                        f.name()
                    )));
                }
                if seen.insert(f.column_id()) {
                    out.push(f.clone());
                }
            }
            Ok(out)
        }
        _ => Ok(Vec::new()),
    }
}

pub(super) fn resolve_index_specs(
    table: &FuseTable,
    component: &RefreshComponentFilter,
) -> Result<Vec<Arc<table_index::IndexSpec>>> {
    let meta = &table.get_table_info().meta;
    let live: HashSet<_> = meta.schema.fields.iter().map(|f| f.column_id).collect();
    let all_names = || {
        meta.indexes
            .values()
            .filter(|i| {
                i.index_type != TableIndexType::Bloom
                    && i.column_ids.iter().all(|id| live.contains(id))
            })
            .map(|i| i.name.clone())
            .collect()
    };
    let names: Vec<String> = match component {
        RefreshComponentFilter::All => all_names(),
        RefreshComponentFilter::Indexes { names, .. } if names.is_empty() => all_names(),
        RefreshComponentFilter::Indexes {
            names,
            expected_type,
            ..
        } => {
            let pfx = expected_type.map_or_else(|| "Index".into(), |t| format!("{t} index"));
            for name in names {
                let idx = meta.indexes.get(name).ok_or_else(|| {
                    ErrorCode::RefreshIndexError(format!("{pfx} {name} does not exist"))
                })?;
                if let Some(t) = expected_type {
                    let exp = match t {
                        ast::TableIndexType::Inverted => TableIndexType::Inverted,
                        ast::TableIndexType::Ngram => TableIndexType::Ngram,
                        ast::TableIndexType::Vector => TableIndexType::Vector,
                        ast::TableIndexType::Spatial => TableIndexType::Spatial,
                    };
                    if idx.index_type != exp && idx.index_type != TableIndexType::Bloom {
                        return Err(ErrorCode::RefreshIndexError(format!(
                            "Index {name} is not a {exp} index"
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
