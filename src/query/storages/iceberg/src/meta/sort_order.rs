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

//! Apache Iceberg native `SortOrder` parsing (`CREATE TABLE` / `ALTER TABLE ... SET OPTIONS`
//! `'sort-order'` / `'write.sort-order'`) and vectorized Arrow `RecordBatch` sort-order clustering
//! for `OPTIMIZE TABLE ... [COMPACT]`.

use std::collections::HashMap;

use arrow_array::RecordBatch;
use arrow_ord::sort::SortColumn;
use arrow_ord::sort::SortOptions;
use arrow_ord::sort::lexsort_to_indices;
use arrow_select::concat::concat_batches;
use arrow_select::take::take;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use iceberg::spec::NullOrder;
use iceberg::spec::PrimitiveType;
use iceberg::spec::Schema as IcebergSchema;
use iceberg::spec::SortDirection;
use iceberg::spec::SortField;
use iceberg::spec::SortOrder;
use iceberg::spec::Transform;
use iceberg::spec::Type as IcebergType;
use iceberg::transform::create_transform_function;

pub const SORT_ORDER_PROP: &str = "sort-order";
pub const WRITE_SORT_ORDER_PROP: &str = "write.sort-order";

pub(crate) fn is_sort_order_key(key: &str) -> bool {
    key.eq_ignore_ascii_case(SORT_ORDER_PROP) || key.eq_ignore_ascii_case(WRITE_SORT_ORDER_PROP)
}

/// Removes any `'sort-order'` / `'write.sort-order'` entry from `properties` and parses it into a
/// validated Apache Iceberg [`SortOrder`] against `ice_schema`.
pub(crate) fn extract_sort_order_property(
    properties: &mut HashMap<String, String>,
    ice_schema: &IcebergSchema,
) -> Result<Option<SortOrder>> {
    let matched_keys: Vec<String> = properties
        .keys()
        .filter(|k| is_sort_order_key(k))
        .cloned()
        .collect();
    if matched_keys.is_empty() {
        return Ok(None);
    }
    if matched_keys.len() > 1 {
        return Err(ErrorCode::TableOptionInvalid(format!(
            "Specify at most one of `{SORT_ORDER_PROP}` and `{WRITE_SORT_ORDER_PROP}`"
        )));
    }
    let raw = properties.remove(&matched_keys[0]).unwrap_or_default();
    Ok(Some(parse_iceberg_sort_order(&raw, ice_schema)?))
}

/// Parses an Iceberg sort-order specification string (e.g.
/// `"order_id ASC NULLS FIRST, day(created_at) DESC"` or `"unsorted"`) into a [`SortOrder`].
pub(crate) fn parse_iceberg_sort_order(raw: &str, ice_schema: &IcebergSchema) -> Result<SortOrder> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("unsorted")
        || trimmed.eq_ignore_ascii_case("none")
    {
        return Ok(SortOrder::unsorted_order());
    }

    let clauses = split_top_level_commas(trimmed)?;
    let mut fields = Vec::with_capacity(clauses.len());
    for clause in clauses {
        let clause = clause.trim();
        if clause.is_empty() {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "Empty sort term in Iceberg sort-order `{raw}`"
            )));
        }
        fields.push(parse_sort_field_clause(clause, ice_schema)?);
    }

    Ok(SortOrder {
        order_id: 1,
        fields,
    })
}

fn split_top_level_commas(input: &str) -> Result<Vec<&str>> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut in_quote: Option<char> = None;
    let mut start = 0usize;

    for (idx, ch) in input.char_indices() {
        if let Some(q) = in_quote {
            if ch == q {
                in_quote = None;
            }
            continue;
        }
        match ch {
            '\'' | '"' | '`' => in_quote = Some(ch),
            '(' => depth += 1,
            ')' => {
                if depth == 0 {
                    return Err(ErrorCode::TableOptionInvalid(format!(
                        "Unbalanced ')' in Iceberg sort-order `{input}`"
                    )));
                }
                depth -= 1;
            }
            ',' if depth == 0 => {
                out.push(&input[start..idx]);
                start = idx + 1;
            }
            _ => {}
        }
    }
    if depth != 0 || in_quote.is_some() {
        return Err(ErrorCode::TableOptionInvalid(format!(
            "Unclosed parenthesis or quote in Iceberg sort-order `{input}`"
        )));
    }
    out.push(&input[start..]);
    Ok(out)
}

fn parse_sort_field_clause(clause: &str, ice_schema: &IcebergSchema) -> Result<SortField> {
    let (expr_str, modifiers) = split_sort_expr_and_modifiers(clause);
    let (direction, null_order) = parse_direction_and_null_order(modifiers, clause)?;
    let (col_raw, transform) = parse_sort_transform(expr_str)?;
    let col_clean = col_raw.trim().trim_matches(['"', '`']);

    let field = ice_schema
        .field_by_name(col_clean)
        .or_else(|| {
            ice_schema
                .as_struct()
                .fields()
                .iter()
                .find(|f| f.name.eq_ignore_ascii_case(col_clean))
        })
        .ok_or_else(|| {
            ErrorCode::TableOptionInvalid(format!(
                "Sort-order column `{col_clean}` not found in Iceberg schema"
            ))
        })?;

    let IcebergType::Primitive(prim_ty) = field.field_type.as_ref() else {
        return Err(ErrorCode::TableOptionInvalid(format!(
            "Iceberg sort-order column `{}` must be a primitive type, got {}",
            field.name, field.field_type
        )));
    };
    if matches!(prim_ty, PrimitiveType::Variant) {
        return Err(ErrorCode::TableOptionInvalid(format!(
            "Iceberg sort-order cannot sort directly on VARIANT column `{}`",
            field.name
        )));
    }
    transform
        .result_type(field.field_type.as_ref())
        .map_err(|e| {
            ErrorCode::TableOptionInvalid(format!(
                "Invalid Iceberg sort transform `{transform}` on column `{}` ({}): {e}",
                field.name, field.field_type
            ))
        })?;
    let _ = create_transform_function(&transform).map_err(|e| {
        ErrorCode::TableOptionInvalid(format!(
            "Unsupported Iceberg sort transform `{transform}` on column `{}`: {e}",
            field.name
        ))
    })?;

    Ok(SortField::builder()
        .source_id(field.id)
        .transform(transform)
        .direction(direction)
        .null_order(null_order)
        .build())
}

fn split_sort_expr_and_modifiers(clause: &str) -> (&str, &str) {
    let trimmed = clause.trim();
    if let Some(open_idx) = trimmed.find('(')
        && let Some(rel_close) = trimmed[open_idx..].find(')')
    {
        let close_idx = open_idx + rel_close + 1;
        return (trimmed[..close_idx].trim(), trimmed[close_idx..].trim());
    }
    if let Some(first_quote) = trimmed.chars().next().filter(|&c| matches!(c, '"' | '`'))
        && let Some(end_q) = trimmed[1..].find(first_quote)
    {
        let split_at = end_q + 2;
        return (trimmed[..split_at].trim(), trimmed[split_at..].trim());
    }
    match trimmed.find(char::is_whitespace) {
        Some(ws) => (trimmed[..ws].trim(), trimmed[ws..].trim()),
        None => (trimmed, ""),
    }
}

fn parse_direction_and_null_order(
    modifiers: &str,
    full_clause: &str,
) -> Result<(SortDirection, NullOrder)> {
    let tokens: Vec<String> = modifiers
        .split_whitespace()
        .map(|t| t.to_ascii_uppercase())
        .collect();
    let mut idx = 0usize;
    let direction = match tokens.get(idx).map(String::as_str) {
        Some("ASC" | "ASCENDING") => {
            idx += 1;
            SortDirection::Ascending
        }
        Some("DESC" | "DESCENDING") => {
            idx += 1;
            SortDirection::Descending
        }
        _ => SortDirection::Ascending,
    };

    // Per Apache Iceberg SortOrder spec, default null order is NULLS FIRST for ASC and
    // NULLS LAST for DESC unless explicitly overridden.
    let default_nulls = match direction {
        SortDirection::Ascending => NullOrder::First,
        SortDirection::Descending => NullOrder::Last,
    };

    let null_order = if idx < tokens.len() {
        match (
            tokens.get(idx).map(String::as_str),
            tokens.get(idx + 1).map(String::as_str),
        ) {
            (Some("NULLS"), Some("FIRST")) if idx + 2 == tokens.len() => NullOrder::First,
            (Some("NULLS"), Some("LAST")) if idx + 2 == tokens.len() => NullOrder::Last,
            (Some("NULLS_FIRST"), None) if idx + 1 == tokens.len() => NullOrder::First,
            (Some("NULLS_LAST"), None) if idx + 1 == tokens.len() => NullOrder::Last,
            _ => {
                return Err(ErrorCode::TableOptionInvalid(format!(
                    "Invalid direction or NULLS clause in Iceberg sort-order term `{full_clause}`"
                )));
            }
        }
    } else {
        default_nulls
    };

    Ok((direction, null_order))
}

fn parse_sort_transform(expr: &str) -> Result<(&str, Transform)> {
    if let Some((fn_raw, rest)) = expr.split_once('(')
        && let Some(inner) = rest.strip_suffix(')')
    {
        let fn_name = fn_raw.trim().to_ascii_lowercase();
        return match fn_name.as_str() {
            "identity" => Ok((inner.trim(), Transform::Identity)),
            "year" | "years" => Ok((inner.trim(), Transform::Year)),
            "month" | "months" => Ok((inner.trim(), Transform::Month)),
            "day" | "days" => Ok((inner.trim(), Transform::Day)),
            "hour" | "hours" => Ok((inner.trim(), Transform::Hour)),
            "bucket" => {
                let Some((n_raw, col_raw)) = inner.split_once(',') else {
                    return Err(ErrorCode::TableOptionInvalid(format!(
                        "Invalid Iceberg sort bucket transform `{expr}`: expected bucket(N, col)"
                    )));
                };
                let n = n_raw.trim().parse::<u32>().map_err(|_| {
                    ErrorCode::TableOptionInvalid(format!(
                        "Invalid Iceberg bucket count in `{expr}`"
                    ))
                })?;
                if n == 0 {
                    return Err(ErrorCode::TableOptionInvalid(
                        "Iceberg bucket count must be >= 1".to_string(),
                    ));
                }
                Ok((col_raw.trim(), Transform::Bucket(n)))
            }
            "truncate" => {
                let Some((w_raw, col_raw)) = inner.split_once(',') else {
                    return Err(ErrorCode::TableOptionInvalid(format!(
                        "Invalid Iceberg sort truncate transform `{expr}`: expected truncate(W, col)"
                    )));
                };
                let w = w_raw.trim().parse::<u32>().map_err(|_| {
                    ErrorCode::TableOptionInvalid(format!(
                        "Invalid Iceberg truncate width in `{expr}`"
                    ))
                })?;
                if w == 0 {
                    return Err(ErrorCode::TableOptionInvalid(
                        "Iceberg truncate width must be >= 1".to_string(),
                    ));
                }
                Ok((col_raw.trim(), Transform::Truncate(w)))
            }
            _ => Err(ErrorCode::TableOptionInvalid(format!(
                "Unsupported Iceberg sort transform `{expr}`"
            ))),
        };
    }
    Ok((expr, Transform::Identity))
}

/// Concatenates `batches` and sorts all columns (including any trailing physical lineage columns
/// `_row_id` and `_last_updated_sequence_number`) according to `sort_order`.
pub(crate) fn sort_record_batches_by_iceberg_order(
    mut batches: Vec<RecordBatch>,
    ice_schema: &IcebergSchema,
    sort_order: &SortOrder,
) -> Result<Option<RecordBatch>> {
    batches.retain(|b| b.num_rows() > 0);
    if batches.is_empty() {
        return Ok(None);
    }
    let arrow_schema = batches[0].schema();
    let combined = if batches.len() == 1 {
        batches.pop().expect("len == 1")
    } else {
        concat_batches(&arrow_schema, &batches).map_err(|e| {
            ErrorCode::Internal(format!(
                "Failed to concatenate Arrow batches during Iceberg compaction sort: {e}"
            ))
        })?
    };

    if sort_order.is_unsorted() || combined.num_rows() <= 1 {
        return Ok(Some(combined));
    }

    let mut sort_columns = Vec::with_capacity(sort_order.fields.len());
    for sf in &sort_order.fields {
        if matches!(sf.transform, Transform::Void) {
            continue;
        }
        let Some(source_field) = ice_schema.field_by_id(sf.source_id) else {
            continue;
        };
        let Some(col_idx) = arrow_schema
            .fields()
            .iter()
            .position(|f| f.name() == &source_field.name)
        else {
            continue;
        };
        let base_col = combined.column(col_idx).clone();
        let key_values = if matches!(sf.transform, Transform::Identity) {
            base_col
        } else {
            let tf = create_transform_function(&sf.transform).map_err(|e| {
                ErrorCode::Internal(format!(
                    "Failed to instantiate Iceberg sort transform `{}`: {e}",
                    sf.transform
                ))
            })?;
            tf.transform(base_col).map_err(|e| {
                ErrorCode::Internal(format!(
                    "Failed to evaluate Iceberg sort transform `{}` on `{}`: {e}",
                    sf.transform, source_field.name
                ))
            })?
        };
        sort_columns.push(SortColumn {
            values: key_values,
            options: Some(SortOptions {
                descending: matches!(sf.direction, SortDirection::Descending),
                nulls_first: matches!(sf.null_order, NullOrder::First),
            }),
        });
    }

    if sort_columns.is_empty() {
        return Ok(Some(combined));
    }

    let indices = lexsort_to_indices(&sort_columns, None)
        .map_err(|e| ErrorCode::Internal(format!("Iceberg compaction sort lexsort failed: {e}")))?;
    let sorted_cols = combined
        .columns()
        .iter()
        .map(|col| {
            take(col.as_ref(), &indices, None).map_err(|e| {
                ErrorCode::Internal(format!("Iceberg compaction sort take failed: {e}"))
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let sorted = RecordBatch::try_new(arrow_schema, sorted_cols).map_err(|e| {
        ErrorCode::Internal(format!(
            "Failed to rebuild sorted RecordBatch for Iceberg compaction: {e}"
        ))
    })?;
    Ok(Some(sorted))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::Int64Array;
    use arrow_array::StringArray;
    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field as ArrowField;
    use arrow_schema::Schema as ArrowSchema;
    use iceberg::spec::NestedField;

    use super::*;

    #[test]
    fn test_parse_and_execute_iceberg_sort_order_preserves_trailing_lineage_columns() {
        let ice_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "item_id", IcebergType::Primitive(PrimitiveType::Long))
                    .into(),
                NestedField::optional(2, "site", IcebergType::Primitive(PrimitiveType::String))
                    .into(),
            ])
            .build()
            .unwrap();

        let mut props = HashMap::from([(
            "write.sort-order".to_string(),
            "site ASC NULLS LAST, item_id DESC NULLS FIRST".to_string(),
        )]);
        let order = extract_sort_order_property(&mut props, &ice_schema)
            .unwrap()
            .unwrap();
        assert!(props.is_empty());
        assert_eq!(order.fields.len(), 2);
        assert_eq!(order.fields[0].source_id, 2);
        assert_eq!(order.fields[0].direction, SortDirection::Ascending);
        assert_eq!(order.fields[0].null_order, NullOrder::Last);
        assert_eq!(order.fields[1].source_id, 1);
        assert_eq!(order.fields[1].direction, SortDirection::Descending);
        assert_eq!(order.fields[1].null_order, NullOrder::First);

        // Include trailing `_row_id` and `_last_updated_sequence_number` physical columns to verify
        // row-lineage columns permute in lockstep with sorted user columns!
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("item_id", ArrowDataType::Int64, true),
            ArrowField::new("site", ArrowDataType::Utf8, true),
            ArrowField::new("_row_id", ArrowDataType::Int64, true),
            ArrowField::new("_last_updated_sequence_number", ArrowDataType::Int64, true),
        ]));
        let b1 = RecordBatch::try_new(arrow_schema.clone(), vec![
            Arc::new(Int64Array::from(vec![Some(10), Some(30)])),
            Arc::new(StringArray::from(vec![None, Some("US")])),
            Arc::new(Int64Array::from(vec![Some(1001), Some(1002)])),
            Arc::new(Int64Array::from(vec![Some(1), Some(2)])),
        ])
        .unwrap();
        let b2 = RecordBatch::try_new(arrow_schema, vec![
            Arc::new(Int64Array::from(vec![Some(50), None])),
            Arc::new(StringArray::from(vec![Some("US"), Some("EU")])),
            Arc::new(Int64Array::from(vec![Some(1003), Some(1004)])),
            Arc::new(Int64Array::from(vec![Some(3), Some(4)])),
        ])
        .unwrap();

        let sorted = sort_record_batches_by_iceberg_order(vec![b1, b2], &ice_schema, &order)
            .unwrap()
            .unwrap();
        // Expected order (`site ASC NULLS LAST, item_id DESC NULLS FIRST`):
        // 1. ("EU", None) -> _row_id=1004, seq=4
        // 2. ("US", 50)   -> _row_id=1003, seq=3
        // 3. ("US", 30)   -> _row_id=1002, seq=2
        // 4. (None, 10)   -> _row_id=1001, seq=1
        let row_ids = sorted
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let seqs = sorted
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(row_ids.values(), &[1004, 1003, 1002, 1001]);
        assert_eq!(seqs.values(), &[4, 3, 2, 1]);
    }
}
