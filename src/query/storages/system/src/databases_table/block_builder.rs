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

use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::utils::FromData;

pub(super) struct DatabaseRow {
    pub catalog_name: String,
    pub db_name: String,
    pub db_id: u64,
    pub owner: Option<String>,
    pub dropped_on: Option<i64>,
}

/// Pure synchronous `DataBlock` builder executed exclusively in `Processor::process`
/// (`Event::Sync` on `QueryWorkerPool`). Unprojected columns emit `O(1)` constant columns.
pub(super) fn build_databases_batch_block(
    schema: &TableSchemaRef,
    needed_cols: &[bool],
    projection_empty: bool,
    rows: Vec<DatabaseRow>,
) -> Result<DataBlock> {
    let num_rows = rows.len();
    if num_rows == 0 {
        return Ok(DataBlock::empty());
    }
    if projection_empty {
        let entries = schema
            .fields()
            .iter()
            .map(|field| default_const_entry(field.data_type().into(), num_rows))
            .collect();
        return Ok(DataBlock::new(entries, num_rows));
    }

    let need_catalog = needed_cols.first().copied().unwrap_or(true);
    let need_name = needed_cols.get(1).copied().unwrap_or(true);
    let need_db_id = needed_cols.get(2).copied().unwrap_or(true);
    let need_owner = needed_cols.get(3).copied().unwrap_or(true);
    let need_dropped_on = needed_cols.get(4).copied().unwrap_or(true);

    let mut catalog_names = Vec::with_capacity(if need_catalog { num_rows } else { 0 });
    let mut db_names = Vec::with_capacity(if need_name { num_rows } else { 0 });
    let mut db_ids = Vec::with_capacity(if need_db_id { num_rows } else { 0 });
    let mut owners = Vec::with_capacity(if need_owner { num_rows } else { 0 });
    let mut dropped_on = Vec::with_capacity(if need_dropped_on { num_rows } else { 0 });

    for row in rows {
        if need_catalog {
            catalog_names.push(row.catalog_name);
        }
        if need_name {
            db_names.push(row.db_name);
        }
        if need_db_id {
            db_ids.push(row.db_id);
        }
        if need_owner {
            owners.push(row.owner);
        }
        if need_dropped_on {
            dropped_on.push(row.dropped_on);
        }
    }

    let mut entries = Vec::with_capacity(schema.fields().len());
    for (col_idx, field) in schema.fields().iter().enumerate() {
        if !needed_cols.get(col_idx).copied().unwrap_or(true) {
            entries.push(default_const_entry(field.data_type().into(), num_rows));
            continue;
        }
        let col = match field.name().as_str() {
            "catalog" => StringType::from_data(std::mem::take(&mut catalog_names)),
            "name" => StringType::from_data(std::mem::take(&mut db_names)),
            "database_id" => UInt64Type::from_data(std::mem::take(&mut db_ids)),
            "owner" => StringType::from_opt_data(std::mem::take(&mut owners)),
            "dropped_on" => TimestampType::from_opt_data(std::mem::take(&mut dropped_on)),
            other => unreachable!("unexpected system.databases column: {other}"),
        };
        entries.push(col.into());
    }

    Ok(DataBlock::new(entries, num_rows))
}

fn default_const_entry(data_type: DataType, rows: usize) -> BlockEntry {
    let scalar = Scalar::default_value(&data_type);
    BlockEntry::new_const_column(data_type, scalar, rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::databases_table::DatabasesTableWithoutHistory;

    #[test]
    fn test_databases_block_builder_leaves_unprojected_const() -> Result<()> {
        let schema = DatabasesTableWithoutHistory::schema();
        let mut needed = vec![false; schema.fields().len()];
        let name_idx = schema.index_of("name")?;
        needed[name_idx] = true;

        let block = build_databases_batch_block(&schema, &needed, false, vec![
            DatabaseRow {
                catalog_name: "default".to_string(),
                db_name: "db1".to_string(),
                db_id: 11,
                owner: None,
                dropped_on: None,
            },
            DatabaseRow {
                catalog_name: "default".to_string(),
                db_name: "db2".to_string(),
                db_id: 12,
                owner: None,
                dropped_on: None,
            },
        ])?;

        assert_eq!(block.num_rows(), 2);
        assert_eq!(block.num_columns(), schema.fields().len());
        for (idx, entry) in block.columns().iter().enumerate() {
            assert_eq!(entry.data_type(), schema.fields()[idx].data_type().into());
            if idx == name_idx {
                assert!(matches!(entry, BlockEntry::Column(_)));
            } else {
                assert!(matches!(entry, BlockEntry::Const(_, _, 2)));
            }
        }
        Ok(())
    }

    #[test]
    fn test_databases_block_builder_empty_projection_and_nullable_fields() -> Result<()> {
        use databend_common_expression::ScalarRef;

        let schema = DatabasesTableWithoutHistory::schema();

        let count_block =
            build_databases_batch_block(&schema, &vec![false; schema.fields().len()], true, vec![
                DatabaseRow {
                    catalog_name: "default".to_string(),
                    db_name: "db1".to_string(),
                    db_id: 1,
                    owner: None,
                    dropped_on: None,
                },
                DatabaseRow {
                    catalog_name: "default".to_string(),
                    db_name: "db2".to_string(),
                    db_id: 2,
                    owner: Some("role_a".to_string()),
                    dropped_on: Some(1_700_000_000_000_000),
                },
            ])?;
        assert_eq!(count_block.num_rows(), 2);
        assert!(
            count_block
                .columns()
                .iter()
                .all(|e| matches!(e, BlockEntry::Const(_, _, 2)))
        );

        let full_block =
            build_databases_batch_block(&schema, &vec![true; schema.fields().len()], false, vec![
                DatabaseRow {
                    catalog_name: "default".to_string(),
                    db_name: "live_db".to_string(),
                    db_id: 101,
                    owner: Some("role_live".to_string()),
                    dropped_on: None,
                },
                DatabaseRow {
                    catalog_name: "default".to_string(),
                    db_name: "dropped_db".to_string(),
                    db_id: 102,
                    owner: None,
                    dropped_on: Some(1_700_000_000_000_000),
                },
            ])?;
        assert_eq!(full_block.num_rows(), 2);
        assert_eq!(
            full_block.get_by_offset(3).index(0),
            Some(ScalarRef::String("role_live"))
        );
        assert_eq!(full_block.get_by_offset(3).index(1), Some(ScalarRef::Null));
        assert_eq!(full_block.get_by_offset(4).index(0), Some(ScalarRef::Null));
        assert_eq!(
            full_block.get_by_offset(4).index(1),
            Some(ScalarRef::Timestamp(1_700_000_000_000_000))
        );
        Ok(())
    }
}
