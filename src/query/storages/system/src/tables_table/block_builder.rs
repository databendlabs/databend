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
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableStatistics;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::number::UInt64Type;
use databend_common_expression::utils::FromData;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::schema::is_dynamic_table_engine;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_storages_basic::view_table::QUERY;
use databend_common_storages_fuse::FuseTable;
use databend_storages_common_table_meta::table::is_internal_opt_key;

pub(super) enum BatchOwners {
    None,
    Fetched(Vec<Option<String>>),
    Preloaded(Arc<HashMap<OwnershipObject, String>>),
}

pub(super) enum ReadyBatch {
    Tables {
        catalog_name: String,
        db_name: String,
        db_id: u64,
        tables: Vec<Arc<dyn Table>>,
        owners: BatchOwners,
        stats: Option<Vec<Option<TableStatistics>>>,
    },
    ExternalNames {
        catalog_name: String,
        db_name: String,
        names: Vec<String>,
    },
}

impl ReadyBatch {
    pub fn num_rows(&self) -> usize {
        match self {
            ReadyBatch::Tables { tables, .. } => tables.len(),
            ReadyBatch::ExternalNames { names, .. } => names.len(),
        }
    }
}

/// Pure synchronous CPU `DataBlock` builder executed exclusively in `Processor::process`
/// (`Event::Sync` on `QueryWorkerPool`). Unprojected columns emit `O(1)` default constant
/// columns so unused strings, options, and statistics are never allocated.
pub(super) fn build_batch_block(
    schema: &TableSchemaRef,
    needed_cols: &[bool],
    projection_empty: bool,
    batch: ReadyBatch,
) -> Result<DataBlock> {
    let rows = batch.num_rows();
    if rows == 0 {
        return Ok(DataBlock::empty());
    }
    if projection_empty {
        return Ok(build_count_only_block(schema, rows));
    }

    match batch {
        ReadyBatch::Tables {
            catalog_name,
            db_name,
            db_id,
            tables,
            owners,
            stats,
        } => build_tables_batch_block(
            schema,
            needed_cols,
            &catalog_name,
            &db_name,
            db_id,
            &tables,
            owners,
            stats.as_deref(),
        ),
        ReadyBatch::ExternalNames {
            catalog_name,
            db_name,
            names,
        } => build_external_names_batch_block(schema, needed_cols, &catalog_name, &db_name, names),
    }
}

fn build_count_only_block(schema: &TableSchemaRef, rows: usize) -> DataBlock {
    let entries = schema
        .fields()
        .iter()
        .map(|field| default_const_entry(field.data_type().into(), rows))
        .collect();
    DataBlock::new(entries, rows)
}

fn default_const_entry(data_type: DataType, rows: usize) -> BlockEntry {
    let scalar = Scalar::default_value(&data_type);
    BlockEntry::new_const_column(data_type, scalar, rows)
}

#[allow(clippy::too_many_arguments)]
fn build_tables_batch_block(
    schema: &TableSchemaRef,
    needed_cols: &[bool],
    catalog_name: &str,
    db_name: &str,
    db_id: u64,
    tables: &[Arc<dyn Table>],
    mut owners: BatchOwners,
    stats: Option<&[Option<TableStatistics>]>,
) -> Result<DataBlock> {
    let rows = tables.len();
    let mut entries = Vec::with_capacity(schema.fields().len());

    for (col_idx, field) in schema.fields().iter().enumerate() {
        if !needed_cols.get(col_idx).copied().unwrap_or(true) {
            entries.push(default_const_entry(field.data_type().into(), rows));
            continue;
        }

        let col = match field.name().as_str() {
            "catalog" => StringType::from_data(vec![catalog_name; rows]),
            "database" => StringType::from_data(vec![db_name; rows]),
            "database_id" => UInt64Type::from_data(vec![db_id; rows]),
            "name" => StringType::from_data(tables.iter().map(|t| t.name()).collect::<Vec<_>>()),
            "table_id" => UInt64Type::from_data(
                tables
                    .iter()
                    .map(|t| t.get_table_info().ident.table_id)
                    .collect::<Vec<_>>(),
            ),
            "total_columns" => UInt64Type::from_data(
                tables
                    .iter()
                    .map(|t| t.schema().fields().len() as u64)
                    .collect::<Vec<_>>(),
            ),
            "engine" | "engine_full" => {
                StringType::from_data(tables.iter().map(|t| t.engine()).collect::<Vec<_>>())
            }
            "cluster_by" => StringType::from_data(
                tables
                    .iter()
                    .map(|t| {
                        t.get_table_info()
                            .meta
                            .cluster_key_str()
                            .unwrap_or_default()
                    })
                    .collect::<Vec<_>>(),
            ),
            "is_transient" => StringType::from_data(
                tables
                    .iter()
                    .map(|t| {
                        if t.options().contains_key("TRANSIENT") {
                            "TRANSIENT"
                        } else {
                            ""
                        }
                    })
                    .collect::<Vec<_>>(),
            ),
            "is_attach" => StringType::from_data(
                tables
                    .iter()
                    .map(|t| {
                        if FuseTable::is_table_attached(&t.get_table_info().meta.options) {
                            "ATTACH"
                        } else {
                            ""
                        }
                    })
                    .collect::<Vec<_>>(),
            ),
            "created_on" => TimestampType::from_data(
                tables
                    .iter()
                    .map(|t| t.get_table_info().meta.created_on.timestamp_micros())
                    .collect::<Vec<_>>(),
            ),
            "dropped_on" => TimestampType::from_opt_data(
                tables
                    .iter()
                    .map(|t| {
                        t.get_table_info()
                            .meta
                            .drop_on
                            .map(|d| d.timestamp_micros())
                    })
                    .collect::<Vec<_>>(),
            ),
            "updated_on" => TimestampType::from_data(
                tables
                    .iter()
                    .map(|t| t.get_table_info().meta.updated_on.timestamp_micros())
                    .collect::<Vec<_>>(),
            ),
            "num_rows" => build_stat_column(rows, stats, |s| s.num_rows),
            "data_size" => build_stat_column(rows, stats, |s| s.data_size),
            "data_compressed_size" => build_stat_column(rows, stats, |s| s.data_size_compressed),
            "index_size" => build_stat_column(rows, stats, |s| s.index_size),
            "bloom_index_size" => build_stat_column(rows, stats, |s| s.bloom_index_size),
            "ngram_index_size" => build_stat_column(rows, stats, |s| s.ngram_index_size),
            "inverted_index_size" => build_stat_column(rows, stats, |s| s.inverted_index_size),
            "vector_index_size" => build_stat_column(rows, stats, |s| s.vector_index_size),
            "virtual_column_size" => build_stat_column(rows, stats, |s| s.virtual_column_size),
            "number_of_segments" => build_stat_column(rows, stats, |s| s.number_of_segments),
            "number_of_blocks" => build_stat_column(rows, stats, |s| s.number_of_blocks),
            "owner" => {
                let owner_vals: Vec<Option<String>> =
                    match std::mem::replace(&mut owners, BatchOwners::None) {
                        BatchOwners::None => vec![None; rows],
                        BatchOwners::Fetched(vals) => vals,
                        BatchOwners::Preloaded(map) => {
                            if map.is_empty() {
                                vec![None; rows]
                            } else {
                                tables
                                    .iter()
                                    .map(|t| {
                                        map.get(&OwnershipObject::Table {
                                            catalog_name: catalog_name.to_string(),
                                            db_id,
                                            table_id: t.get_id(),
                                        })
                                        .cloned()
                                    })
                                    .collect()
                            }
                        }
                    };
                StringType::from_opt_data(owner_vals)
            }
            "comment" => StringType::from_data(
                tables
                    .iter()
                    .map(|t| t.get_table_info().meta.comment.as_str())
                    .collect::<Vec<_>>(),
            ),
            "table_type" => StringType::from_data(
                tables
                    .iter()
                    .map(|t| classify_table_type(t.engine()))
                    .collect::<Vec<_>>(),
            ),
            "is_external" => BooleanType::from_data(
                tables
                    .iter()
                    .map(|t| {
                        let info = t.get_table_info();
                        !info.is_shared() && info.meta.storage_params.is_some()
                    })
                    .collect::<Vec<_>>(),
            ),
            "table_option" => StringType::from_data(
                tables
                    .iter()
                    .map(|t| format_table_options(t.get_table_info()))
                    .collect::<Vec<_>>(),
            ),
            "storage_param" => StringType::from_data(
                tables
                    .iter()
                    .map(|t| {
                        let info = t.get_table_info();
                        if info.is_shared() {
                            String::new()
                        } else {
                            info.meta
                                .storage_params
                                .as_ref()
                                .map(|sp| sp.to_string())
                                .unwrap_or_default()
                        }
                    })
                    .collect::<Vec<_>>(),
            ),
            "view_query" => StringType::from_data(
                tables
                    .iter()
                    .map(|t| {
                        let info = t.get_table_info();
                        if info.engine() == "VIEW" {
                            info.options().get(QUERY).map_or("", String::as_str)
                        } else {
                            ""
                        }
                    })
                    .collect::<Vec<_>>(),
            ),
            other => unreachable!("unexpected system.tables column: {other}"),
        };

        entries.push(col.into());
    }

    Ok(DataBlock::new(entries, rows))
}

fn build_external_names_batch_block(
    schema: &TableSchemaRef,
    needed_cols: &[bool],
    catalog_name: &str,
    db_name: &str,
    names: Vec<String>,
) -> Result<DataBlock> {
    let rows = names.len();
    let mut names_opt = Some(names);
    let mut entries = Vec::with_capacity(schema.fields().len());

    for (col_idx, field) in schema.fields().iter().enumerate() {
        if !needed_cols.get(col_idx).copied().unwrap_or(true) {
            entries.push(default_const_entry(field.data_type().into(), rows));
            continue;
        }

        let col = match field.name().as_str() {
            "catalog" => StringType::from_data(vec![catalog_name; rows]),
            "database" => StringType::from_data(vec![db_name; rows]),
            "name" => StringType::from_data(names_opt.take().unwrap_or_default()),
            "table_type" => StringType::from_data(vec!["BASE TABLE"; rows]),
            _ => {
                entries.push(default_const_entry(field.data_type().into(), rows));
                continue;
            }
        };
        entries.push(col.into());
    }

    Ok(DataBlock::new(entries, rows))
}

fn build_stat_column(
    rows: usize,
    stats: Option<&[Option<TableStatistics>]>,
    extract: impl Fn(&TableStatistics) -> Option<u64>,
) -> databend_common_expression::Column {
    match stats {
        Some(stats) => UInt64Type::from_opt_data(
            stats
                .iter()
                .map(|s| s.as_ref().and_then(&extract))
                .collect::<Vec<_>>(),
        ),
        None => UInt64Type::from_opt_data(vec![None; rows]),
    }
}

fn classify_table_type(engine: &str) -> &'static str {
    if engine.eq_ignore_ascii_case("VIEW") {
        "VIEW"
    } else if is_materialized_view_engine(engine) {
        "MATERIALIZED VIEW"
    } else if is_dynamic_table_engine(engine) {
        "DYNAMIC TABLE"
    } else {
        "BASE TABLE"
    }
}

fn format_table_options(info: &databend_common_meta_app::schema::TableInfo) -> String {
    if info.engine().eq_ignore_ascii_case("VIEW") {
        return String::new();
    }
    let mut opts: Vec<_> = info
        .options()
        .iter()
        .filter(|(k, _)| !is_internal_opt_key(k))
        .collect();
    if opts.is_empty() {
        return String::new();
    }
    opts.sort_by_key(|(k, _)| *k);
    let mut out = String::new();
    for (k, v) in opts {
        out.push(' ');
        for ch in k.chars() {
            for upper in ch.to_uppercase() {
                out.push(upper);
            }
        }
        out.push_str("='");
        out.push_str(v);
        out.push('\'');
    }
    out
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use databend_common_meta_app::schema::TableIdent;
    use databend_common_meta_app::schema::TableInfo;
    use databend_common_meta_app::schema::TableMeta;
    use databend_common_storages_basic::NullTable;

    use super::*;
    use crate::tables_table::TablesTableWithoutHistory;
    use crate::tables_table::ViewsTableWithoutHistory;

    #[test]
    fn test_build_batch_block_leaves_unprojected_columns_const() -> Result<()> {
        let schema = TablesTableWithoutHistory::schema();
        let mut needed = vec![false; schema.fields().len()];
        let db_idx = schema.index_of("database")?;
        let name_idx = schema.index_of("name")?;
        needed[db_idx] = true;
        needed[name_idx] = true;

        let mut options = BTreeMap::new();
        options.insert("compression".to_string(), "zstd".to_string());
        let t1 = Arc::from(NullTable::try_create(TableInfo {
            ident: TableIdent::new(42, 1),
            desc: "'db1'.'t1'".to_string(),
            name: "t1".to_string(),
            meta: TableMeta {
                engine: "FUSE".to_string(),
                options,
                comment: "hello".to_string(),
                ..Default::default()
            },
            ..Default::default()
        })?);

        let block = build_batch_block(&schema, &needed, false, ReadyBatch::Tables {
            catalog_name: "default".to_string(),
            db_name: "db1".to_string(),
            db_id: 7,
            tables: vec![t1],
            owners: BatchOwners::None,
            stats: None,
        })?;

        assert_eq!(block.num_rows(), 1);
        assert_eq!(block.num_columns(), schema.fields().len());
        for (idx, entry) in block.columns().iter().enumerate() {
            assert_eq!(entry.data_type(), schema.fields()[idx].data_type().into());
            if idx == db_idx || idx == name_idx {
                assert!(matches!(entry, BlockEntry::Column(_)));
            } else {
                assert!(matches!(entry, BlockEntry::Const(_, _, 1)));
            }
        }
        Ok(())
    }

    #[test]
    fn test_build_views_and_count_only_blocks() -> Result<()> {
        let views_schema = ViewsTableWithoutHistory::schema();
        let empty_needed = vec![false; views_schema.fields().len()];
        let block = build_batch_block(
            &views_schema,
            &empty_needed,
            true,
            ReadyBatch::ExternalNames {
                catalog_name: "default".to_string(),
                db_name: "db1".to_string(),
                names: vec!["v1".to_string(), "v2".to_string(), "v3".to_string()],
            },
        )?;
        assert_eq!(block.num_rows(), 3);
        assert_eq!(block.num_columns(), views_schema.fields().len());
        assert!(
            block
                .columns()
                .iter()
                .all(|e| matches!(e, BlockEntry::Const(_, _, 3)))
        );
        Ok(())
    }
}
