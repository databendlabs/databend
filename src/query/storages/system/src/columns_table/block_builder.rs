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

use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::StringType;
use databend_common_expression::utils::FromData;

pub(super) enum ResolvedTableColumns {
    Table {
        database_name: String,
        table: Arc<dyn Table>,
    },
    Stream {
        database_name: String,
        table_name: String,
        source_schema: Arc<TableSchema>,
    },
    View {
        database_name: String,
        table_name: String,
        fields: Vec<TableField>,
    },
}

impl ResolvedTableColumns {
    pub fn num_columns(&self) -> usize {
        match self {
            Self::Table { table, .. } => table.schema().fields().len(),
            Self::Stream { source_schema, .. } => source_schema.fields().len(),
            Self::View { fields, .. } => fields.len(),
        }
    }
}

pub(super) struct ReadyColumnsBatch {
    pub tables: Vec<ResolvedTableColumns>,
    pub row_count: usize,
}

impl ReadyColumnsBatch {
    pub fn new(tables: Vec<ResolvedTableColumns>, max_rows: Option<usize>) -> Self {
        let total: usize = tables.iter().map(ResolvedTableColumns::num_columns).sum();
        let row_count = match max_rows {
            Some(limit) => total.min(limit),
            None => total,
        };
        Self { tables, row_count }
    }
}

/// Pure synchronous CPU `DataBlock` builder executed exclusively in `Processor::process`
/// (`Event::Sync` on `QueryWorkerPool`). Unprojected columns emit `O(1)` default constant
/// columns so unused type formatting (`wrapped_display`, `sql_name`) and strings are never allocated.
pub(super) fn build_columns_batch_block(
    schema: &TableSchemaRef,
    needed_cols: &[bool],
    projection_empty: bool,
    batch: ReadyColumnsBatch,
) -> Result<DataBlock> {
    let rows = batch.row_count;
    if rows == 0 {
        return Ok(DataBlock::empty());
    }
    if projection_empty {
        return Ok(build_count_only_block(schema, rows));
    }

    let need_name = needed_cols.first().copied().unwrap_or(true);
    let need_db = needed_cols.get(1).copied().unwrap_or(true);
    let need_table = needed_cols.get(2).copied().unwrap_or(true);
    let need_type = needed_cols.get(3).copied().unwrap_or(true);
    let need_data_type = needed_cols.get(4).copied().unwrap_or(true);
    let need_default_kind = needed_cols.get(5).copied().unwrap_or(true);
    let need_default_expr = needed_cols.get(6).copied().unwrap_or(true);
    let need_is_nullable = needed_cols.get(7).copied().unwrap_or(true);
    let need_comment = needed_cols.get(8).copied().unwrap_or(true);

    let mut names = Vec::with_capacity(if need_name { rows } else { 0 });
    let mut databases = Vec::with_capacity(if need_db { rows } else { 0 });
    let mut tables = Vec::with_capacity(if need_table { rows } else { 0 });
    let mut types = Vec::with_capacity(if need_type { rows } else { 0 });
    let mut data_types = Vec::with_capacity(if need_data_type { rows } else { 0 });
    let mut default_kinds: Vec<&'static str> =
        Vec::with_capacity(if need_default_kind { rows } else { 0 });
    let mut default_exprs = Vec::with_capacity(if need_default_expr { rows } else { 0 });
    let mut is_nullables: Vec<&'static str> =
        Vec::with_capacity(if need_is_nullable { rows } else { 0 });
    let mut comments = Vec::with_capacity(if need_comment { rows } else { 0 });

    let mut emitted = 0usize;
    'outer: for item in &batch.tables {
        let (db_name, tbl_name, fields, field_comments): (&str, &str, &[TableField], &[String]) =
            match item {
                ResolvedTableColumns::Table {
                    database_name,
                    table,
                } => (
                    database_name.as_str(),
                    table.name(),
                    table.get_table_info().meta.schema.fields().as_slice(),
                    table.field_comments().as_slice(),
                ),
                ResolvedTableColumns::Stream {
                    database_name,
                    table_name,
                    source_schema,
                } => (
                    database_name.as_str(),
                    table_name.as_str(),
                    source_schema.fields().as_slice(),
                    &[],
                ),
                ResolvedTableColumns::View {
                    database_name,
                    table_name,
                    fields,
                } => (
                    database_name.as_str(),
                    table_name.as_str(),
                    fields.as_slice(),
                    &[],
                ),
            };

        let has_comments = field_comments.len() == fields.len();
        for (idx, field) in fields.iter().enumerate() {
            if emitted >= rows {
                break 'outer;
            }
            emitted += 1;

            if need_name {
                names.push(field.name().clone());
            }
            if need_db {
                databases.push(db_name.to_string());
            }
            if need_table {
                tables.push(tbl_name.to_string());
            }
            if need_type {
                types.push(field.data_type().wrapped_display());
            }
            if need_data_type {
                data_types.push(field.data_type().remove_recursive_nullable().sql_name());
            }
            if need_default_kind {
                default_kinds.push(if field.default_expr().is_some() {
                    "DEFAULT"
                } else {
                    ""
                });
            }
            if need_default_expr {
                default_exprs.push(match field.default_expr() {
                    Some(expr) => expr.to_string(),
                    None => String::new(),
                });
            }
            if need_is_nullable {
                is_nullables.push(if field.is_nullable() { "YES" } else { "NO" });
            }
            if need_comment {
                let comment = if has_comments && !field_comments[idx].is_empty() {
                    field_comments[idx].clone()
                } else {
                    String::new()
                };
                comments.push(comment);
            }
        }
    }

    let mut entries = Vec::with_capacity(schema.fields().len());
    for (col_idx, field) in schema.fields().iter().enumerate() {
        if !needed_cols.get(col_idx).copied().unwrap_or(true) {
            entries.push(default_const_entry(field.data_type().into(), emitted));
            continue;
        }
        let col = match field.name().as_str() {
            "name" => StringType::from_data(std::mem::take(&mut names)),
            "database" => StringType::from_data(std::mem::take(&mut databases)),
            "table" => StringType::from_data(std::mem::take(&mut tables)),
            "type" => StringType::from_data(std::mem::take(&mut types)),
            "data_type" => StringType::from_data(std::mem::take(&mut data_types)),
            "default_kind" => StringType::from_data(std::mem::take(&mut default_kinds)),
            "default_expression" => StringType::from_data(std::mem::take(&mut default_exprs)),
            "is_nullable" => StringType::from_data(std::mem::take(&mut is_nullables)),
            "comment" => StringType::from_data(std::mem::take(&mut comments)),
            other => unreachable!("unexpected system.columns column: {other}"),
        };
        entries.push(col.into());
    }

    Ok(DataBlock::new(entries, emitted))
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

#[cfg(test)]
mod tests {
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableSchemaRefExt;
    use databend_common_expression::types::NumberDataType;
    use databend_common_meta_app::schema::TableIdent;
    use databend_common_meta_app::schema::TableInfo;
    use databend_common_meta_app::schema::TableMeta;
    use databend_common_storages_basic::NullTable;

    use super::*;
    use crate::columns_table::ColumnsTable;

    #[test]
    fn test_build_columns_batch_block_projection_and_truncation() -> Result<()> {
        let schema = ColumnsTable::schema();
        let mut needed = vec![false; schema.fields().len()];
        let name_idx = schema.index_of("name")?;
        let table_idx = schema.index_of("table")?;
        needed[name_idx] = true;
        needed[table_idx] = true;

        let tbl_schema = TableSchemaRefExt::create(vec![
            TableField::new("c1", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("c2", TableDataType::String),
            TableField::new("c3", TableDataType::Boolean),
        ]);
        let t1 = Arc::from(NullTable::try_create(TableInfo {
            ident: TableIdent::new(10, 1),
            desc: "'db1'.'t1'".to_string(),
            name: "t1".to_string(),
            meta: TableMeta {
                schema: tbl_schema,
                engine: "FUSE".to_string(),
                ..Default::default()
            },
            ..Default::default()
        })?);

        let batch = ReadyColumnsBatch::new(
            vec![ResolvedTableColumns::Table {
                database_name: "db1".to_string(),
                table: t1,
            }],
            Some(2),
        );
        let block = build_columns_batch_block(&schema, &needed, false, batch)?;
        assert_eq!(block.num_rows(), 2);
        assert_eq!(block.num_columns(), schema.fields().len());
        for (idx, entry) in block.columns().iter().enumerate() {
            if idx == name_idx || idx == table_idx {
                assert!(matches!(entry, BlockEntry::Column(_)));
            } else {
                assert!(matches!(entry, BlockEntry::Const(_, _, 2)));
            }
        }
        Ok(())
    }
}
