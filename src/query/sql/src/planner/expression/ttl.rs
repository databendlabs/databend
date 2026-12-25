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
use std::sync::OnceLock;

use databend_common_ast::ast::BinaryOperator;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::Expr as AstExpr;
use databend_common_ast::ast::IntervalKind;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::TypeName;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::Value;
use databend_common_expression::eval_function;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_common_meta_app::schema::TableInfo;
use databend_meta_client::types::MetaId;
use parking_lot::RwLock;

use super::expression_parser::bind_context_from_schema;
use crate::Metadata;
use crate::ScalarBinder;
use crate::planner::semantic::NameResolutionContext;
use crate::planner::semantic::PersistedTypeCheckAdapter;

/// Keep the original binding across table refreshes, including the refresh under
/// the commit lock. A replacement column can have the same name and type.
pub struct TtlBinding {
    pub definition: String,
    table_id: MetaId,
    schema: TableSchemaRef,
    column_name: OnceLock<Option<String>>,
}

impl TtlBinding {
    pub fn new(table: &TableInfo, definition: String) -> Self {
        Self {
            definition,
            table_id: table.ident.table_id,
            schema: table.schema(),
            column_name: OnceLock::new(),
        }
    }

    pub fn validate(&self, table: &TableInfo) -> Result<()> {
        if table.ident.table_id != self.table_id {
            return Err(ErrorCode::UnresolvableConflict(
                "TTL target table changed; retry the statement",
            ));
        }
        if table.meta.ttl.as_deref() != Some(self.definition.as_str()) {
            return Err(ErrorCode::UnresolvableConflict(
                "TTL definition changed; retry the statement",
            ));
        }
        if Arc::ptr_eq(&self.schema, &table.meta.schema) {
            return Ok(());
        }
        // Parse only on refresh, at most once across RECLUSTER FINAL rounds.
        let name = self
            .column_name
            .get_or_init(|| ttl_column_name(&self.definition).ok());
        if let Some(name) = name
            && let Ok(old) = self.schema.field_with_name(name)
            && let Ok(new) = table.meta.schema.field_with_name(name)
            && old == new
        {
            return Ok(());
        }
        Err(ErrorCode::UnresolvableConflict(
            "TTL column changed; retry the statement",
        ))
    }
}

/// Stored identifiers are already normalized, independent of the current session.
fn ttl_column_name(sql: &str) -> Result<String> {
    let ast = parse_expr(&tokenize_sql(sql)?, Dialect::default())?;
    let (AstExpr::ColumnRef { column, .. }, _) = ttl_parts(&ast)? else {
        return Err(invalid_ttl());
    };
    Ok(column.column.name().to_owned())
}

/// A TTL is a time column, optionally plus a nonnegative single-unit interval.
fn ttl_parts(expr: &AstExpr) -> Result<(&AstExpr, Option<&AstExpr>)> {
    let (column, interval) = match expr {
        AstExpr::ColumnRef { .. } => (expr, None),
        AstExpr::BinaryOp {
            op: BinaryOperator::Plus,
            left,
            right,
            ..
        } => (left.as_ref(), Some(right.as_ref())),
        _ => return Err(invalid_ttl()),
    };
    if !matches!(column, AstExpr::ColumnRef { column, .. }
        if column.database.is_none() && column.table.is_none()
            && matches!(column.column, ColumnID::Name(_)))
    {
        return Err(invalid_ttl());
    }
    if let Some(interval) = interval {
        if !matches!(interval, AstExpr::Interval { expr, unit, .. }
            if matches!(expr.as_ref(), AstExpr::Literal { value: Literal::UInt64(_), .. })
                && matches!(unit, IntervalKind::MicroSecond | IntervalKind::Second
                    | IntervalKind::Minute | IntervalKind::Hour | IntervalKind::Day
                    | IntervalKind::Week | IntervalKind::Month | IntervalKind::Quarter
                    | IntervalKind::Year))
        {
            return Err(invalid_ttl());
        }
    }
    Ok((column, interval))
}

fn invalid_ttl() -> ErrorCode {
    ErrorCode::SemanticError(
        "TTL must be a time column or a time column + INTERVAL <nonnegative integer> <unit>",
    )
}

/// Bind the time column and evaluate the interval once. This is a transient
/// binding result; TableMeta continues to store only the normalized SQL text.
pub(crate) fn bind_ttl_definition<'a>(
    ctx: Arc<dyn TableContext>,
    schema: &TableSchemaRef,
    ast: &'a AstExpr,
    names: &NameResolutionContext,
) -> Result<(&'a AstExpr, Option<Scalar>)> {
    let (column, interval) = ttl_parts(ast)?;
    let metadata = Arc::new(RwLock::new(Metadata::default()));
    let mut bind_context = bind_context_from_schema(schema, &metadata);
    let func_ctx = ctx.get_function_context()?;
    let adapter = PersistedTypeCheckAdapter::new(&ctx.get_settings(), func_ctx.clone())?;
    let mut binder = ScalarBinder::with_adapter(&mut bind_context, adapter, names, metadata, &[]);
    binder.forbid_virtual_computed_column();
    let (_, data_type) = binder.bind(column)?;
    if !matches!(
        data_type.remove_nullable(),
        DataType::Date | DataType::Timestamp | DataType::TimestampTz
    ) {
        return Err(ErrorCode::SemanticError(
            "TTL column must be DATE, TIMESTAMP or TIMESTAMP_TZ",
        ));
    }
    let interval = if let Some(AstExpr::Interval { expr, unit, span }) = interval {
        // Match SQL INTERVAL lowering: convert the checked literal and unit to
        // an interval string, then use the existing strict function evaluator.
        let (value, _) = eval_function(
            *span,
            "to_interval",
            [(
                Value::Scalar(Scalar::String(format!("{expr:#} {unit}"))),
                DataType::String,
            )],
            &func_ctx,
            1,
            &BUILTIN_FUNCTIONS,
        )?;
        Some(
            value
                .index(0)
                .ok_or_else(|| ErrorCode::Internal("Missing TTL interval value"))?
                .to_owned(),
        )
    } else {
        None
    };
    Ok((column, interval))
}

fn timestamp_literal(micros: i64) -> Result<AstExpr> {
    Ok(parse_expr(
        &tokenize_sql(&format!("to_timestamp({micros}, 6)"))?,
        Dialect::default(),
    )?)
}

/// Build a column-to-constant DELETE predicate, preserving ordinary SQL time-zone
/// arithmetic. Retention TTL uses column < cutoff - interval, not column +
/// interval <= cutoff: these are deliberately different at calendar boundaries.
pub fn materialize_ttl_predicate(
    ctx: Arc<dyn TableContext>,
    schema: &TableSchemaRef,
    sql: &str,
) -> Result<AstExpr> {
    let ast = parse_expr(&tokenize_sql(sql)?, Dialect::default())?;
    let (column, interval) = bind_ttl_definition(
        ctx.clone(),
        schema,
        &ast,
        &NameResolutionContext::preserve_identifier_case(),
    )?;
    let func_ctx = ctx.get_function_context()?;
    let cutoff = func_ctx.now.timestamp_micros();
    let (op, threshold) = if let Some(interval) = interval {
        let (value, _) = local_fn!("minus").eval(
            [
                (
                    Value::Scalar(Scalar::Timestamp(cutoff)),
                    DataType::Timestamp,
                ),
                (Value::Scalar(interval), DataType::Interval),
            ],
            &func_ctx,
            1,
        )?;
        let Some(ScalarRef::Timestamp(threshold)) = value.index(0) else {
            return Err(ErrorCode::Internal("TTL cutoff must be a TIMESTAMP"));
        };
        (BinaryOperator::Lt, threshold)
    } else {
        (BinaryOperator::Lte, cutoff)
    };
    Ok(AstExpr::BinaryOp {
        span: None,
        op,
        left: Box::new(AstExpr::Cast {
            span: None,
            expr: Box::new(column.clone()),
            target_type: TypeName::Timestamp,
            pg_style: false,
        }),
        right: Box::new(timestamp_literal(threshold)?),
    })
}

#[cfg(test)]
mod tests {
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::NumberDataType;
    use databend_common_meta_app::schema::TableIdent;
    use databend_common_meta_app::schema::TableMeta;

    use super::*;

    fn table_info(table_id: u64, schema: TableSchema, ttl: &str) -> TableInfo {
        TableInfo {
            ident: TableIdent::new(table_id, 1),
            meta: TableMeta {
                schema: Arc::new(schema),
                ttl: Some(ttl.to_string()),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Statements deleting expired rows check the table again on commit retries, and
    /// MATERIALIZE TTL also after taking its lock.
    #[test]
    fn test_ttl_binding_revalidation() -> Result<()> {
        let schema = TableSchema::new(vec![
            TableField::new("ts", TableDataType::Timestamp),
            TableField::new("next_ts", TableDataType::Timestamp),
        ]);
        let bound = table_info(1, schema.clone(), "ts");
        let binding = TtlBinding::new(&bound, "ts".to_string());
        binding.validate(&bound)?;

        let mut unrelated = schema.clone();
        unrelated.add_columns(&[TableField::new(
            "unrelated",
            TableDataType::Number(NumberDataType::Int32),
        )])?;
        binding.validate(&table_info(1, unrelated, "ts"))?;

        // RENAME COLUMN ts TO old_ts, then next_ts TO ts: same name and type, another column.
        let mut swapped = schema.clone();
        swapped.rename_field(0, "old_ts");
        swapped.rename_field(1, "ts");
        for (changed, message) in [
            (
                table_info(1, schema.clone(), "ts + INTERVAL 1 DAY"),
                "TTL definition changed",
            ),
            (table_info(1, swapped, "ts"), "TTL column changed"),
            // CREATE OR REPLACE TABLE.
            (table_info(2, schema, "ts"), "TTL target table changed"),
        ] {
            let err = binding.validate(&changed).unwrap_err();
            assert_eq!(err.code(), ErrorCode::UNRESOLVABLE_CONFLICT, "{err}");
            assert!(err.message().contains(message), "{err}");
        }
        Ok(())
    }
}
