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

use databend_common_catalog::table::is_temp_table_by_table_info;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_meta_app::schema::TableInfo;
use databend_common_sql::parse_computed_expr;
use databend_common_sql::parse_computed_field_index_expr;

use crate::sessions::TableContext;

/// Check table identity before planning or executing automatic maintenance.
pub(crate) fn check_expected_table_id(actual_id: u64, expected_id: Option<u64>) -> Result<()> {
    if let Some(expected_id) = expected_id {
        if actual_id != expected_id {
            return Err(ErrorCode::InvalidOperation(format!(
                "Maintenance target changed: expected table id {}, found table id {}",
                expected_id, actual_id,
            )));
        }
    }
    Ok(())
}

/// AUTOINCREMENT counters of a temporary table exist only on the node that owns the session.
pub(crate) fn requires_local_write(table_info: &TableInfo) -> bool {
    is_temp_table_by_table_info(table_info)
        && table_info
            .meta
            .schema
            .fields()
            .iter()
            .any(|field| field.auto_increment_expr().is_some())
}

pub fn check_referenced_computed_columns(
    ctx: Arc<dyn TableContext>,
    schema: DataSchemaRef,
    column: &str,
) -> Result<()> {
    for f in schema.fields() {
        if let Some(computed_expr) = f.computed_expr() {
            let expr = match computed_expr {
                ComputedExpr::Stored(expr) => expr,
                ComputedExpr::Virtual(expr) => expr,
            };
            match parse_computed_expr(ctx.clone(), schema.clone(), expr) {
                Ok(expr) => {
                    if expr.data_type() != f.data_type() {
                        return Err(ErrorCode::ColumnReferencedByComputedColumn(format!(
                            "expected computed column expression have type {}, but got type {}, may caused by modify column `{}`.",
                            f.data_type(),
                            expr.data_type(),
                            column,
                        )));
                    }
                }
                Err(_) => {
                    return Err(ErrorCode::ColumnReferencedByComputedColumn(format!(
                        "column `{}` is referenced by computed column `{}`",
                        column,
                        f.name()
                    )));
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn check_policy_column(field: &TableField) -> Result<()> {
    if field.computed_expr().is_some() {
        return Err(ErrorCode::AlterTableError(format!(
            "Cannot bind a security policy to computed column '{}'",
            field.name()
        )));
    }
    Ok(())
}

/// A stored result is read independently of the mask on its inputs. Follow
/// intermediate computed columns too, including virtual ones.
pub(crate) fn check_stored_mask_dependencies(
    ctx: Arc<dyn TableContext>,
    schema: &TableSchema,
    stored: &TableField,
    is_masked: impl Fn(&TableField) -> bool,
) -> Result<()> {
    let Some(ComputedExpr::Stored(sql)) = stored.computed_expr() else {
        return Ok(());
    };
    let data_schema = Arc::new(DataSchema::from(schema));
    let mut pending = vec![sql];
    let mut visited = HashSet::new();
    while let Some(sql) = pending.pop() {
        let expr = parse_computed_field_index_expr(ctx.clone(), data_schema.clone(), sql)?;
        for &index in expr.column_refs().keys() {
            if !visited.insert(index) {
                continue;
            }
            let input = schema.field(index);
            if is_masked(input) {
                return Err(ErrorCode::AlterTableError(format!(
                    "Stored computed column '{}' cannot depend on masked column '{}'",
                    stored.name(),
                    input.name()
                )));
            }
            if let Some(ComputedExpr::Virtual(expr) | ComputedExpr::Stored(expr)) =
                input.computed_expr()
            {
                pending.push(expr);
            }
        }
    }
    Ok(())
}

pub fn stored_computed_column_references(
    ctx: Arc<dyn TableContext>,
    schema: DataSchemaRef,
    column: &str,
) -> Result<bool> {
    for field in schema.fields() {
        let Some(ComputedExpr::Stored(sql)) = field.computed_expr() else {
            continue;
        };
        let expr = parse_computed_expr(ctx.clone(), schema.clone(), sql)?;
        if expr
            .column_refs()
            .keys()
            .any(|binding| binding.column_name == column)
        {
            return Ok(true);
        }
    }
    Ok(false)
}
