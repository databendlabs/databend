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

//! Iceberg v2/v3 equality-delete decoding, balanced boolean filter construction, and field-ID
//! schema evolution / type-promotion unification.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;

use arrow_array::RecordBatch;
use arrow_cast::cast;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::Expr;
use databend_common_expression::FunctionCall;
use databend_common_expression::FunctionID;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::decimal::DecimalDataType;
use databend_common_expression::types::decimal::DecimalSize;
use databend_common_functions::local::LocalFunction;
use databend_common_functions::local_fn;
use futures::StreamExt;
use opendal::Operator;
use opendal::Reader;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::ParquetRecordBatchStreamBuilder;

use super::deletes::read_delete_arrow_metadata;
use crate::ParquetFileReader;
use crate::transformer::timestamp_array_to_nanos_i64;

#[derive(Clone, Debug)]
pub(super) struct EqualityDeleteField {
    pub id: i32,
    pub table_field: TableField,
    pub arrow_field: arrow_schema::Field,
}

#[derive(Clone)]
pub(super) struct EqualityDeleteClause {
    pub predicate: Expr<String>,
    pub fields: Vec<EqualityDeleteField>,
}

pub(super) type EqualityFieldMap = BTreeMap<i32, (TableField, arrow_schema::Field)>;

fn estimate_expr_bytes(expr: &Expr<String>) -> usize {
    match expr {
        Expr::Constant(constant) => 96 + constant.scalar.as_ref().memory_size(),
        Expr::ColumnRef(col) => 96 + col.id.capacity() + col.display_name.capacity(),
        Expr::LambdaFunctionCall(_) => 96,
        Expr::Cast(cast) => 96 + estimate_expr_bytes(&cast.expr),
        Expr::FunctionCall(call) => 128 + call.args.iter().map(estimate_expr_bytes).sum::<usize>(),
    }
}

pub(super) fn estimate_eq_clause_bytes(clause: &Option<EqualityDeleteClause>) -> usize {
    match clause {
        None => 64,
        Some(c) => {
            estimate_expr_bytes(&c.predicate)
                + c.fields.len() * size_of::<EqualityDeleteField>()
                + 64
        }
    }
}

pub(super) async fn load_equality_deletes(
    table_schema: &TableSchema,
    nanos_ts_field_ids: &HashSet<i32>,
    equality_ids: &[i32],
    op: Operator,
    path: &str,
    batch_size: usize,
) -> Result<Option<EqualityDeleteClause>> {
    let arrow_meta = read_delete_arrow_metadata(&op, path).await?;
    let reader: Reader = op.reader(path).await?;
    let reader = ParquetFileReader::new(reader, 0);
    let mut stream = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta)
        .with_batch_size(batch_size)
        .build()?;

    let mut row_matches = Vec::new();
    let mut fields = Vec::new();
    while let Some(record_batch) = stream.next().await {
        let record_batch = record_batch?;
        if record_batch.num_columns() == 0 {
            return Ok(None);
        }
        let batch_fields = collect_equality_delete_rows(
            table_schema,
            nanos_ts_field_ids,
            equality_ids,
            path,
            &record_batch,
            &mut row_matches,
        )?;
        if fields.is_empty() {
            fields = batch_fields;
        }
    }
    if row_matches.is_empty() {
        return Ok(None);
    }
    Ok(Some(EqualityDeleteClause {
        predicate: build_equality_delete_filter(row_matches)?,
        fields,
    }))
}

fn true_expr() -> Expr<String> {
    Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Boolean(true),
        data_type: DataType::Boolean,
    })
}

/// Combine boolean expressions with the binary function `func` (`and` / `or`)
/// as a balanced tree, so its depth is `log2(exprs.len())`.
pub(super) fn balanced_bool_tree(
    mut exprs: Vec<Expr<String>>,
    func: &LocalFunction,
) -> Result<Option<Expr<String>>> {
    while exprs.len() > 1 {
        let mut combined = Vec::with_capacity(exprs.len().div_ceil(2));
        let mut iter = exprs.into_iter();
        while let Some(lhs) = iter.next() {
            match iter.next() {
                Some(rhs) => combined.push(func.call(vec![lhs, rhs])?),
                None => combined.push(lhs),
            }
        }
        exprs = combined;
    }
    Ok(exprs.pop())
}

fn build_equality_delete_filter(row_matches: Vec<Expr<String>>) -> Result<Expr<String>> {
    match balanced_bool_tree(row_matches, local_fn!("or"))? {
        Some(any_match) => local_fn!("not").call(vec![any_match]),
        None => Ok(true_expr()),
    }
}

fn eq_delete_col_name(field_id: i32) -> String {
    format!("__iceberg_eq_del_{field_id}")
}

fn collect_equality_delete_rows(
    table_schema: &TableSchema,
    nanos_ts_field_ids: &HashSet<i32>,
    equality_ids: &[i32],
    path: &str,
    record_batch: &RecordBatch,
    row_matches: &mut Vec<Expr<String>>,
) -> Result<Vec<EqualityDeleteField>> {
    if equality_ids.is_empty() {
        return Err(ErrorCode::StorageOther(format!(
            "Iceberg equality delete file {path} has no equality field ids"
        )));
    }

    let schema = record_batch.schema_ref();
    let mut columns = Vec::with_capacity(equality_ids.len());
    let mut resolved_fields = Vec::with_capacity(equality_ids.len());

    for &field_id in equality_ids {
        let field_idx = schema
            .fields()
            .iter()
            .position(|field| parquet_field_id(field) == Some(field_id))
            .ok_or_else(|| {
                if schema
                    .fields()
                    .iter()
                    .any(|field| has_nested_field_id(field, field_id))
                {
                    ErrorCode::Unimplemented(format!(
                        "Iceberg equality delete on nested field id {field_id} is not supported, in delete file {path}"
                    ))
                } else {
                    ErrorCode::StorageOther(format!(
                        "Iceberg equality delete file {path} has no column with field id {field_id}"
                    ))
                }
            })?;

        let raw_col = record_batch.column(field_idx);
        let compare_as_epoch_nanos = matches!(
            raw_col.data_type(),
            arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, _)
        ) || (nanos_ts_field_ids.contains(&field_id)
            && matches!(raw_col.data_type(), arrow_schema::DataType::Timestamp(_, _)));

        let col_name = eq_delete_col_name(field_id);
        let target_data_type = if compare_as_epoch_nanos {
            TableDataType::Number(NumberDataType::Int64).wrap_nullable()
        } else {
            match table_schema
                .fields()
                .iter()
                .find(|field| field.column_id() as i32 == field_id)
            {
                Some(table_field) => table_field.data_type().wrap_nullable(),
                None => TableField::from_foreign_arrow(schema.field(field_idx))?
                    .data_type()
                    .wrap_nullable(),
            }
        };
        let target_table_field =
            TableField::new_from_column_id(&col_name, target_data_type, field_id as u32);
        let target_arrow_field = arrow_schema::Field::from(&target_table_field).with_metadata(
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), field_id.to_string())]),
        );

        let aligned_col = if compare_as_epoch_nanos {
            timestamp_array_to_nanos_i64(raw_col.as_ref())?
        } else if raw_col.data_type() == target_arrow_field.data_type() {
            raw_col.clone()
        } else {
            cast(raw_col.as_ref(), target_arrow_field.data_type())?
        };
        let expr_type = DataType::from(target_table_field.data_type());
        let values = Column::from_foreign_arrow(aligned_col, &expr_type)?;
        let column_expr = Expr::ColumnRef(ColumnRef {
            span: None,
            id: col_name.clone(),
            data_type: expr_type.clone(),
            display_name: col_name,
        });
        columns.push((column_expr, values, expr_type.remove_nullable()));
        resolved_fields.push(EqualityDeleteField {
            id: field_id,
            table_field: target_table_field,
            arrow_field: target_arrow_field,
        });
    }

    row_matches.reserve(record_batch.num_rows());
    for row in 0..record_batch.num_rows() {
        let mut column_matches = Vec::with_capacity(columns.len());
        for (column_expr, values, value_type) in &columns {
            let value = values.index(row).ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "Row {row} out of the equality delete column of length {}",
                    values.len()
                ))
            })?;
            column_matches.push(equality_delete_column_match(
                column_expr.clone(),
                value.to_owned(),
                value_type,
            )?);
        }
        if let Some(row_match) = balanced_bool_tree(column_matches, local_fn!("and"))? {
            row_matches.push(row_match);
        }
    }
    Ok(resolved_fields)
}

fn parquet_field_id(field: &arrow_schema::Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|value| value.parse::<i32>().ok())
}

fn has_nested_field_id(field: &arrow_schema::Field, field_id: i32) -> bool {
    use arrow_schema::DataType as ArrowType;
    let children: &[arrow_schema::FieldRef] = match field.data_type() {
        ArrowType::Struct(fields) => &fields[..],
        ArrowType::List(f)
        | ArrowType::LargeList(f)
        | ArrowType::FixedSizeList(f, _)
        | ArrowType::Map(f, _) => std::slice::from_ref(f),
        _ => &[],
    };
    children.iter().any(|child| {
        parquet_field_id(child) == Some(field_id) || has_nested_field_id(child, field_id)
    })
}

fn equality_delete_column_match(
    column_expr: Expr<String>,
    value: Scalar,
    value_type: &DataType,
) -> Result<Expr<String>> {
    if matches!(value, Scalar::Null) {
        let is_not_null = local_fn!("is_not_null").call(vec![column_expr])?;
        return local_fn!("not").call(vec![is_not_null]);
    }

    let value_expr = Expr::Constant(Constant {
        span: None,
        scalar: value,
        data_type: value_type.clone(),
    });
    let eq = local_fn!("eq").call(vec![column_expr, value_expr])?;
    local_fn!("is_true").call(vec![eq])
}

fn widen_equality_delete_type(lhs: &TableDataType, rhs: &TableDataType) -> Option<TableDataType> {
    let lhs_inner = lhs.remove_nullable();
    let rhs_inner = rhs.remove_nullable();
    if lhs_inner == rhs_inner {
        return Some(lhs_inner.wrap_nullable());
    }
    let widened = match (&lhs_inner, &rhs_inner) {
        (TableDataType::Number(a), TableDataType::Number(b)) => {
            let signed_rank = |n: &NumberDataType| match n {
                NumberDataType::Int8 => Some(1u8),
                NumberDataType::Int16 => Some(2),
                NumberDataType::Int32 => Some(3),
                NumberDataType::Int64 => Some(4),
                _ => None,
            };
            let unsigned_rank = |n: &NumberDataType| match n {
                NumberDataType::UInt8 => Some(1u8),
                NumberDataType::UInt16 => Some(2),
                NumberDataType::UInt32 => Some(3),
                NumberDataType::UInt64 => Some(4),
                _ => None,
            };
            let float_rank = |n: &NumberDataType| match n {
                NumberDataType::Float32 => Some(1u8),
                NumberDataType::Float64 => Some(2),
                _ => None,
            };
            if let (Some(ra), Some(rb)) = (signed_rank(a), signed_rank(b)) {
                TableDataType::Number(if ra >= rb { *a } else { *b })
            } else if let (Some(ra), Some(rb)) = (unsigned_rank(a), unsigned_rank(b)) {
                TableDataType::Number(if ra >= rb { *a } else { *b })
            } else if let (Some(ra), Some(rb)) = (float_rank(a), float_rank(b)) {
                TableDataType::Number(if ra >= rb { *a } else { *b })
            } else {
                return None;
            }
        }
        (TableDataType::Decimal(da), TableDataType::Decimal(db))
            if da.size().scale() == db.size().scale() =>
        {
            let precision = da.size().precision().max(db.size().precision());
            let size = DecimalSize::new(precision, da.size().scale()).ok()?;
            TableDataType::Decimal(DecimalDataType::from(size))
        }
        _ => return None,
    };
    Some(widened.wrap_nullable())
}

fn rewrite_equality_predicate_types(
    expr: Expr<String>,
    widened_types: &HashMap<String, DataType>,
) -> Result<Expr<String>> {
    match expr {
        Expr::ColumnRef(mut col) => {
            if let Some(target_ty) = widened_types.get(&col.id)
                && &col.data_type != target_ty
            {
                col.data_type = target_ty.clone();
            }
            Ok(Expr::ColumnRef(col))
        }
        Expr::FunctionCall(call) => {
            let had_narrow_col = call.args.iter().any(|arg| {
                matches!(
                    arg,
                    Expr::ColumnRef(col)
                        if widened_types
                            .get(&col.id)
                            .is_some_and(|target| target != &col.data_type)
                )
            });
            let args = call
                .args
                .into_iter()
                .map(|arg| rewrite_equality_predicate_types(arg, widened_types))
                .collect::<Result<Vec<_>>>()?;
            let func_name = match call.id.as_ref() {
                FunctionID::Builtin { name, .. } | FunctionID::Factory { name, .. } => {
                    name.as_str()
                }
            };
            if had_narrow_col && func_name == "eq" && args.len() == 2 {
                local_fn!("eq").call(args)
            } else if had_narrow_col && func_name == "is_not_null" && args.len() == 1 {
                local_fn!("is_not_null").call(args)
            } else {
                Ok(Expr::FunctionCall(FunctionCall { args, ..call }))
            }
        }
        Expr::Cast(mut cast_expr) => {
            cast_expr.expr = Box::new(rewrite_equality_predicate_types(
                *cast_expr.expr,
                widened_types,
            )?);
            Ok(Expr::Cast(cast_expr))
        }
        other => Ok(other),
    }
}

pub(super) fn unify_equality_delete_clauses(
    clauses: Vec<EqualityDeleteClause>,
) -> Result<(Vec<Expr<String>>, EqualityFieldMap)> {
    let mut equality_fields: EqualityFieldMap = BTreeMap::new();
    let mut widened_expr_types: HashMap<String, DataType> = HashMap::new();
    let mut needs_rewrite = false;

    for clause in &clauses {
        for field in &clause.fields {
            match equality_fields.get_mut(&field.id) {
                None => {
                    equality_fields.insert(
                        field.id,
                        (field.table_field.clone(), field.arrow_field.clone()),
                    );
                }
                Some((existing_table_field, existing_arrow_field)) => {
                    if existing_table_field.data_type() != field.table_field.data_type() {
                        let widened = widen_equality_delete_type(
                            existing_table_field.data_type(),
                            field.table_field.data_type(),
                        )
                        .ok_or_else(|| {
                            ErrorCode::StorageOther(format!(
                                "Incompatible Iceberg equality delete types for field id {}: {:?} vs {:?}",
                                field.id,
                                existing_table_field.data_type(),
                                field.table_field.data_type()
                            ))
                        })?;
                        needs_rewrite = true;
                        let col_name = eq_delete_col_name(field.id);
                        let new_table_field =
                            TableField::new_from_column_id(&col_name, widened, field.id as u32);
                        let new_arrow_field = arrow_schema::Field::from(&new_table_field)
                            .with_metadata(HashMap::from([(
                                PARQUET_FIELD_ID_META_KEY.to_string(),
                                field.id.to_string(),
                            )]));
                        widened_expr_types
                            .insert(col_name, DataType::from(new_table_field.data_type()));
                        *existing_table_field = new_table_field;
                        *existing_arrow_field = new_arrow_field;
                    }
                }
            }
        }
    }

    let predicates = if needs_rewrite {
        clauses
            .into_iter()
            .map(|clause| rewrite_equality_predicate_types(clause.predicate, &widened_expr_types))
            .collect::<Result<Vec<_>>>()?
    } else {
        clauses.into_iter().map(|c| c.predicate).collect()
    };

    Ok((predicates, equality_fields))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::Array;
    use arrow_array::Int32Array;
    use arrow_array::Int64Array;
    use arrow_array::StringArray;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Evaluator;
    use databend_common_expression::FromData;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::StringType;
    use databend_common_functions::BUILTIN_FUNCTIONS;

    use super::*;

    fn mk_field(name: &str, dt: arrow_schema::DataType, id: i32) -> arrow_schema::Field {
        arrow_schema::Field::new(name, dt, true).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )]))
    }

    fn eval_filter(
        delete_fields: &[EqualityDeleteField],
        filter: &Expr<String>,
        block: &DataBlock,
    ) -> Vec<bool> {
        let delete_schema = TableSchema::new_from_column_ids(
            delete_fields
                .iter()
                .map(|field| field.table_field.clone())
                .collect(),
            Default::default(),
            0,
        );
        let projected = filter
            .clone()
            .project_column_ref(|name| delete_schema.index_of(name))
            .unwrap();
        Evaluator::new(block, &FunctionContext::default(), &BUILTIN_FUNCTIONS)
            .run(&projected)
            .unwrap()
            .convert_to_full_column(&DataType::Boolean, block.num_rows())
            .as_boolean()
            .unwrap()
            .iter()
            .collect()
    }

    #[test]
    fn test_equality_deletes_null_semantics_error_guards_and_balanced_depth() {
        let table_schema = TableSchema::new_from_column_ids(
            vec![
                TableField::new_from_column_id(
                    "a",
                    TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int32))),
                    1,
                ),
                TableField::new_from_column_id(
                    "b",
                    TableDataType::Nullable(Box::new(TableDataType::String)),
                    2,
                ),
            ],
            Default::default(),
            3,
        );
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            mk_field("a", arrow_schema::DataType::Int32, 1),
            mk_field("b", arrow_schema::DataType::Utf8, 2),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Int32Array::from(vec![Some(1), None])),
            Arc::new(StringArray::from(vec![Some("x"), Some("y")])),
        ])
        .unwrap();

        let no_nanos = HashSet::new();
        for bad_ids in [&[][..], &[99][..]] {
            assert!(
                collect_equality_delete_rows(
                    &table_schema,
                    &no_nanos,
                    bad_ids,
                    "del.pq",
                    &batch,
                    &mut vec![],
                )
                .is_err()
            );
        }

        // Nested field IDs must fail closed with UNIMPLEMENTED.
        let child = Arc::new(mk_field("x", arrow_schema::DataType::Int32, 4));
        let struct_col = arrow_array::StructArray::from(vec![(
            child,
            Arc::new(Int32Array::from(vec![Some(1)])) as arrow_array::ArrayRef,
        )]);
        let nested_batch = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![mk_field(
                "s",
                struct_col.data_type().clone(),
                3,
            )])),
            vec![Arc::new(struct_col)],
        )
        .unwrap();
        assert_eq!(
            collect_equality_delete_rows(
                &table_schema,
                &no_nanos,
                &[4],
                "del.pq",
                &nested_batch,
                &mut vec![],
            )
            .unwrap_err()
            .code(),
            ErrorCode::UNIMPLEMENTED
        );

        let mut row_matches = Vec::new();
        let fields = collect_equality_delete_rows(
            &table_schema,
            &no_nanos,
            &[1, 2],
            "del.pq",
            &batch,
            &mut row_matches,
        )
        .unwrap();
        let filter = build_equality_delete_filter(row_matches).unwrap();
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_opt_data(vec![Some(1), Some(1), None, None]),
            StringType::from_opt_data(vec![Some("x"), Some("z"), Some("y"), Some("x")]),
        ]);
        assert_eq!(eval_filter(&fields, &filter, &block), vec![
            false, true, false, true
        ]);
    }

    #[test]
    fn test_unify_equality_delete_clauses_widens_promoted_dropped_field() {
        let current_schema = TableSchema::new_from_column_ids(
            vec![TableField::new_from_column_id(
                "k",
                TableDataType::Number(NumberDataType::Int64),
                1,
            )],
            Default::default(),
            3,
        );
        let batch_old = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![
                mk_field("k", arrow_schema::DataType::Int32, 1),
                mk_field("dropped", arrow_schema::DataType::Int32, 2),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![Some(10)])),
                Arc::new(Int32Array::from(vec![Some(20)])),
            ],
        )
        .unwrap();
        let no_nanos = HashSet::new();
        let mut rows_old = Vec::new();
        let fields_old = collect_equality_delete_rows(
            &current_schema,
            &no_nanos,
            &[1, 2],
            "del_old.pq",
            &batch_old,
            &mut rows_old,
        )
        .unwrap();

        let big_val = 3_000_000_000_i64;
        let batch_new = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![
                mk_field("k", arrow_schema::DataType::Int64, 1),
                mk_field("dropped", arrow_schema::DataType::Int64, 2),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![Some(10), Some(11)])),
                Arc::new(Int64Array::from(vec![Some(big_val), None])),
            ],
        )
        .unwrap();
        let mut rows_new = Vec::new();
        let fields_new = collect_equality_delete_rows(
            &current_schema,
            &no_nanos,
            &[1, 2],
            "del_new.pq",
            &batch_new,
            &mut rows_new,
        )
        .unwrap();

        let (predicates, unified_map) = unify_equality_delete_clauses(vec![
            EqualityDeleteClause {
                predicate: build_equality_delete_filter(rows_old).unwrap(),
                fields: fields_old,
            },
            EqualityDeleteClause {
                predicate: build_equality_delete_filter(rows_new).unwrap(),
                fields: fields_new,
            },
        ])
        .unwrap();
        let unified_fields: Vec<EqualityDeleteField> = unified_map
            .into_iter()
            .map(|(id, (table_field, arrow_field))| EqualityDeleteField {
                id,
                table_field,
                arrow_field,
            })
            .collect();
        let combined = balanced_bool_tree(predicates, local_fn!("and"))
            .unwrap()
            .unwrap();
        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_opt_data(vec![Some(10), Some(10), Some(11), Some(10)]),
            Int64Type::from_opt_data(vec![Some(20), Some(big_val), None, Some(99)]),
        ]);
        assert_eq!(eval_filter(&unified_fields, &combined, &block), vec![
            false, false, false, true
        ]);
    }

    #[test]
    fn test_nanosecond_timestamp_equality_delete_preserves_sub_microsecond_distinct_rows() {
        use arrow_array::TimestampNanosecondArray;
        use databend_common_catalog::plan::PrewhereInfo;
        use databend_common_catalog::plan::Projection;
        use parquet::arrow::ArrowSchemaConverter;

        use crate::parquet_reader::predicate::build_predicate;
        use crate::read_schema::ParquetReadSchema;

        // Table schema maps Iceberg v3 `timestamp_ns` to `TableDataType::Timestamp` (microseconds),
        // yet equality-delete evaluation must compare at full 64-bit nanosecond precision!
        let table_schema = TableSchema::new_from_column_ids(
            vec![TableField::new_from_column_id(
                "ts_ns",
                TableDataType::Timestamp,
                1,
            )],
            Default::default(),
            2,
        );
        let arrow_ts_field = mk_field(
            "ts_ns",
            arrow_schema::DataType::Timestamp(
                arrow_schema::TimeUnit::Nanosecond,
                Some("UTC".into()),
            ),
            1,
        );
        let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_ts_field]));

        // Delete ONLY `1_000_000_001` ns and `-1_000_000_001` ns.
        let del_batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(
            TimestampNanosecondArray::from(vec![Some(1_000_000_001_i64), Some(-1_000_000_001_i64)])
                .with_timezone("UTC"),
        )])
        .unwrap();
        let nanos_ids = HashSet::from([1]);
        let mut row_matches = Vec::new();
        let eq_fields = collect_equality_delete_rows(
            &table_schema,
            &nanos_ids,
            &[1],
            "del_ns.pq",
            &del_batch,
            &mut row_matches,
        )
        .unwrap();
        let filter = build_equality_delete_filter(row_matches).unwrap();

        let (del_table_fields, del_arrow_fields): (Vec<_>, Vec<_>) = eq_fields
            .into_iter()
            .map(|f| (f.table_field, f.arrow_field))
            .unzip();
        let del_table_schema =
            TableSchema::new_from_column_ids(del_table_fields, Default::default(), 0);
        let del_read_schema = ParquetReadSchema::new(arrow_schema::Schema::new(del_arrow_fields));
        let prewhere = PrewhereInfo {
            output_columns: Projection::Columns(vec![0]),
            prewhere_columns: Projection::Columns(vec![0]),
            remain_columns: Projection::Columns(vec![]),
            filter: filter.as_remote_expr(),
            virtual_column_ids: None,
        };
        let schema_desc = ArrowSchemaConverter::new()
            .convert(arrow_schema.as_ref())
            .unwrap();
        let (predicate, _) = build_predicate(
            FunctionContext::default(),
            &prewhere,
            &del_table_schema,
            &schema_desc,
            Some(arrow_schema.as_ref()),
            Some(&del_read_schema),
        )
        .unwrap();

        // Data batch has rows differing ONLY in sub-microsecond nanoseconds (`001` vs `999`)!
        let data_batch = RecordBatch::try_new(arrow_schema, vec![Arc::new(
            TimestampNanosecondArray::from(vec![
                Some(1_000_000_001_i64),
                Some(1_000_000_999_i64),
                Some(-1_000_000_001_i64),
                Some(-1_000_000_999_i64),
            ])
            .with_timezone("UTC"),
        )])
        .unwrap();
        let kept: Vec<bool> = predicate
            .evaluate(&data_batch)
            .unwrap()
            .iter()
            .map(|v| v.unwrap())
            .collect();
        assert_eq!(kept, vec![false, true, false, true]);
    }
}
