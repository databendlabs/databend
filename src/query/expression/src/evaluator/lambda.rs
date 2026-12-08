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

use databend_common_column::bitmap::Bitmap;
use databend_common_column::buffer::Buffer;
use databend_common_exception::Result;

use crate::BlockEntry;
use crate::Column;
use crate::DataBlock;
use crate::FunctionRegistry;
use crate::Value;
use crate::expression::Expr;
use crate::kernels::RepeatIndex;
use crate::types::AnyType;
use crate::types::DataType;
use crate::types::DecimalColumn;
use crate::types::NumberColumn;

pub(super) type VectorizedLambda = (Column, Buffer<u64>, Option<Bitmap>, Vec<BlockEntry>);

/// Cap total expanded bytes for captured non-constant outer columns in vectorized lambdas;
/// larger expansions fall back to the per-row path, which keeps each capture zero-copy.
const MAX_VECTORIZED_LAMBDA_CAPTURE_BYTES: usize = 64 * 1024 * 1024;

/// Converts a boolean (possibly nullable or all-null) filter predicate column into a
/// `Bitmap` where SQL `NULL` evaluates to `false`.
pub(super) fn filter_bitmap(result_col: Column) -> Bitmap {
    match result_col {
        Column::Boolean(bm) => bm,
        Column::Nullable(n) => n.column().as_boolean().map_or_else(
            || Bitmap::new_constant(false, n.len()),
            |bm| bm & n.validity(),
        ),
        Column::Null { len } => Bitmap::new_constant(false, len),
        _ => unreachable!("filter predicate must be boolean"),
    }
}

#[recursive::recursive]
pub(super) fn expr_depends_on_other_rows(fn_registry: &FunctionRegistry, expr: &Expr) -> bool {
    match expr {
        Expr::Constant(_) | Expr::ColumnRef(_) => false,
        Expr::Cast(cast) => expr_depends_on_other_rows(fn_registry, &cast.expr),
        Expr::FunctionCall(call) => {
            fn_registry
                .get_property(&call.function.signature.name)
                .is_some_and(|prop| prop.depends_on_other_rows)
                || call
                    .args
                    .iter()
                    .any(|arg| expr_depends_on_other_rows(fn_registry, arg))
        }
        Expr::LambdaFunctionCall(call) => {
            call.args
                .iter()
                .any(|arg| expr_depends_on_other_rows(fn_registry, arg))
                || expr_depends_on_other_rows(fn_registry, &call.lambda_expr)
        }
    }
}

fn estimate_expanded_binary_bytes(
    offsets: &Buffer<u64>,
    repeat_indices: &[RepeatIndex],
    inner_len: usize,
) -> usize {
    repeat_indices.iter().fold(
        inner_len.saturating_mul(std::mem::size_of::<u64>()),
        |acc, r| {
            let i = r.row as usize;
            let row_bytes = (offsets[i + 1] - offsets[i]) as usize;
            acc.saturating_add(row_bytes.saturating_mul(r.count as usize))
        },
    )
}

pub(super) fn estimate_expanded_column_bytes(
    col: &Column,
    repeat_indices: &[RepeatIndex],
    inner_len: usize,
    max_count: usize,
) -> usize {
    match col {
        Column::Nullable(nc) => {
            inner_len
                .div_ceil(8)
                .saturating_add(estimate_expanded_column_bytes(
                    nc.column(),
                    repeat_indices,
                    inner_len,
                    max_count,
                ))
        }
        Column::String(_) => inner_len.saturating_mul(16),
        Column::Variant(c) | Column::Binary(c) | Column::Bitmap(c) | Column::Geometry(c) => {
            estimate_expanded_binary_bytes(c.offsets(), repeat_indices, inner_len)
        }
        Column::Geography(c) => {
            estimate_expanded_binary_bytes(c.0.offsets(), repeat_indices, inner_len)
        }
        Column::Tuple(fields) => fields.iter().fold(0usize, |acc, f| {
            acc.saturating_add(estimate_expanded_column_bytes(
                f,
                repeat_indices,
                inner_len,
                max_count,
            ))
        }),
        Column::Array(_) | Column::Map(_) | Column::Vector(_) | Column::Encoded(_) => {
            col.memory_size(false).saturating_mul(max_count)
        }
        Column::Boolean(_) => inner_len.div_ceil(8),
        Column::Null { .. } | Column::EmptyArray { .. } | Column::EmptyMap { .. } => 0,
        Column::Number(n) => {
            let width = match n {
                NumberColumn::Int8(_) | NumberColumn::UInt8(_) => 1,
                NumberColumn::Int16(_) | NumberColumn::UInt16(_) => 2,
                NumberColumn::Int32(_) | NumberColumn::UInt32(_) | NumberColumn::Float32(_) => 4,
                NumberColumn::Int64(_) | NumberColumn::UInt64(_) | NumberColumn::Float64(_) => 8,
            };
            inner_len.saturating_mul(width)
        }
        Column::Decimal(d) => {
            let width = match d {
                DecimalColumn::Decimal64(_, _) => 8,
                DecimalColumn::Decimal128(_, _) => 16,
                DecimalColumn::Decimal256(_, _) => 32,
            };
            inner_len.saturating_mul(width)
        }
        Column::Date(_) => inner_len.saturating_mul(4),
        Column::Timestamp(_) | Column::TimestampNtz(_) => inner_len.saturating_mul(8),
        Column::TimestampTz(_) | Column::Interval(_) | Column::Opaque(_) => {
            inner_len.saturating_mul(16)
        }
    }
}

pub(super) fn try_prepare_vectorized_lambda(
    fn_registry: &FunctionRegistry,
    args: &[Value<AnyType>],
    data_types: &[DataType],
    lambda_idx: usize,
    expr: &Expr,
) -> Result<Option<VectorizedLambda>> {
    if expr_depends_on_other_rows(fn_registry, expr) {
        return Ok(None);
    }
    let unpack = |c: &Column| match c {
        Column::Array(deref!(a)) => Some((a.underlying_column(), a.underlying_offsets())),
        Column::Map(deref!(m)) => Some((m.underlying_column(), m.underlying_offsets())),
        _ => None,
    };
    let (inner_col, offsets, outer_validity, raw_validity) = match &args[lambda_idx] {
        Value::Column(Column::Nullable(nc)) => {
            let Some((ic, offs)) = unpack(nc.column()) else {
                return Ok(None);
            };
            let keep = data_types[lambda_idx].is_nullable_or_null();
            (
                ic,
                offs,
                keep.then(|| nc.validity().clone()),
                Some(nc.validity()),
            )
        }
        Value::Column(c) => {
            let Some((ic, offs)) = unpack(c) else {
                return Ok(None);
            };
            (ic, offs, None, None)
        }
        _ => return Ok(None),
    };
    if lambda_idx == 0 {
        return Ok(Some((inner_col, offsets, outer_validity, Vec::new())));
    }
    let outer_len = offsets.len() - 1;
    let safe_nulls = match raw_validity {
        None => true,
        Some(bm) if bm.null_count() == 0 => true,
        Some(bm) if bm.null_count() == outer_len && inner_col.len() == 0 => false,
        Some(bm) => offsets
            .as_slice()
            .windows(2)
            .enumerate()
            .all(|(r, w)| bm.get_bit(r) || w[1] == w[0]),
    };
    if !safe_nulls {
        return Ok(None);
    }
    let entries = if args[..lambda_idx]
        .iter()
        .all(|a| matches!(a, Value::Scalar(_)))
    {
        (0..lambda_idx)
            .map(|i| {
                let Value::Scalar(s) = &args[i] else {
                    unreachable!()
                };
                BlockEntry::new_const_column(data_types[i].clone(), s.clone(), inner_col.len())
            })
            .collect()
    } else if u32::try_from(outer_len).is_ok() {
        let mut repeat_indices = Vec::with_capacity(outer_len);
        let mut max_count = 0usize;
        for (row, w) in offsets.as_slice().windows(2).enumerate() {
            let count = w[1] - w[0];
            if count > 0 {
                let Ok(count) = u32::try_from(count) else {
                    return Ok(None);
                };
                max_count = max_count.max(count as usize);
                repeat_indices.push(RepeatIndex {
                    row: row as u32,
                    count,
                });
            }
        }
        let mut total_expanded_bytes = 0usize;
        for arg in &args[..lambda_idx] {
            if let Value::Column(col) = arg {
                total_expanded_bytes =
                    total_expanded_bytes.saturating_add(estimate_expanded_column_bytes(
                        col,
                        &repeat_indices,
                        inner_col.len(),
                        max_count,
                    ));
                if total_expanded_bytes > MAX_VECTORIZED_LAMBDA_CAPTURE_BYTES {
                    return Ok(None);
                }
            }
        }
        let raw_outer: Vec<BlockEntry> = (0..lambda_idx)
            .map(|i| BlockEntry::new(args[i].clone(), || (data_types[i].clone(), outer_len)))
            .collect();
        DataBlock::new(raw_outer, outer_len)
            .take_compacted_indices(&repeat_indices, inner_col.len())?
            .take_columns()
    } else {
        return Ok(None);
    };
    Ok(Some((inner_col, offsets, outer_validity, entries)))
}

#[cfg(test)]
mod tests {
    use databend_common_column::bitmap::Bitmap;

    use super::*;
    use crate::Evaluator;
    use crate::FromData;
    use crate::FunctionContext;
    use crate::RawExpr;
    use crate::Scalar;
    use crate::type_check::check;
    use crate::types::BooleanType;
    use crate::types::Int64Type;
    use crate::types::NumberDataType;
    use crate::types::NumberScalar;
    use crate::types::StringType;
    use crate::types::array::ArrayColumn;
    use crate::types::binary::BinaryColumnBuilder;
    use crate::types::nullable::NullableColumn;

    fn test_registry() -> FunctionRegistry {
        use crate::FunctionProperty;
        use crate::property::FunctionDomain;

        let mut registry = FunctionRegistry::empty();
        registry.register_2_arg::<Int64Type, Int64Type, Int64Type, _>(
            "plus",
            |_, _, _| FunctionDomain::Full,
            |a, b, _| a + b,
        );
        registry.register_2_arg::<Int64Type, Int64Type, BooleanType, _>(
            "gt",
            |_, _, _| FunctionDomain::Full,
            |a, b, _| a > b,
        );
        registry.properties.insert(
            "running_difference".to_string(),
            FunctionProperty::default()
                .non_deterministic()
                .depends_on_other_rows(),
        );
        registry.register_1_arg_core::<Int64Type, Int64Type, _, _>(
            "running_difference",
            |_, _| FunctionDomain::Full,
            |val, _| match val {
                Value::Scalar(_) => Value::Scalar(0i64),
                Value::Column(col) => {
                    let mut out = Vec::with_capacity(col.len());
                    let mut prev = 0i64;
                    for (idx, &v) in col.iter().enumerate() {
                        out.push(if idx == 0 { 0 } else { v - prev });
                        prev = v;
                    }
                    Value::Column(out.into())
                }
            },
        );
        registry
    }

    fn i64_ty() -> DataType {
        DataType::Number(NumberDataType::Int64)
    }

    fn i64_array_col(rows: &[&[i64]]) -> Column {
        let mut flat = Vec::new();
        let mut offsets = Vec::with_capacity(rows.len() + 1);
        offsets.push(0u64);
        for r in rows {
            flat.extend_from_slice(r);
            offsets.push(flat.len() as u64);
        }
        Column::Array(Box::new(ArrayColumn::new(
            Int64Type::from_data(flat),
            offsets.into(),
        )))
    }

    fn str_i64_map_col(rows: &[&[(&str, i64)]]) -> Column {
        let mut keys = Vec::new();
        let mut vals = Vec::new();
        let mut offsets = Vec::with_capacity(rows.len() + 1);
        offsets.push(0u64);
        for r in rows {
            for (k, v) in *r {
                keys.push(*k);
                vals.push(*v);
            }
            offsets.push(keys.len() as u64);
        }
        let tuple = Column::Tuple(vec![
            StringType::from_data(keys),
            Int64Type::from_data(vals),
        ]);
        Column::Map(Box::new(ArrayColumn::new(tuple, offsets.into())))
    }

    fn raw_col(id: usize, data_type: DataType) -> RawExpr {
        RawExpr::ColumnRef {
            span: None,
            id,
            data_type,
            display_name: format!("c{id}"),
        }
    }

    #[test]
    fn test_filter_bitmap_handles_nullable_and_null() {
        assert_eq!(
            filter_bitmap(Column::Boolean(Bitmap::from([true, false, true]))),
            Bitmap::from([true, false, true])
        );
        // Nullable(Boolean): SQL NULL (validity=false) must evaluate to false even when underlying bit is true.
        let nullable = BooleanType::from_opt_data(vec![Some(true), None, Some(false), None]);
        assert_eq!(
            filter_bitmap(nullable),
            Bitmap::from([true, false, false, false])
        );
        // Nullable(Boolean) where underlying value bit is true but validity bit is false.
        let dirty_null = Column::Nullable(Box::new(NullableColumn::new(
            Column::Boolean(Bitmap::from([true, true])),
            Bitmap::from([true, false]),
        )));
        assert_eq!(filter_bitmap(dirty_null), Bitmap::from([true, false]));

        // All-null column.
        assert_eq!(
            filter_bitmap(Column::Null { len: 3 }),
            Bitmap::from([false, false, false])
        );
    }

    #[test]
    fn test_expr_depends_on_other_rows() {
        let pure_expr = check(
            RawExpr::FunctionCall {
                span: None,
                name: "plus".to_string(),
                params: vec![],
                args: vec![raw_col(0, i64_ty()), raw_col(1, i64_ty())],
            },
            &test_registry(),
        )
        .unwrap();
        assert!(!expr_depends_on_other_rows(&test_registry(), &pure_expr));

        let run_diff_expr = check(
            RawExpr::FunctionCall {
                span: None,
                name: "running_difference".to_string(),
                params: vec![],
                args: vec![raw_col(0, i64_ty())],
            },
            &test_registry(),
        )
        .unwrap();
        assert!(expr_depends_on_other_rows(&test_registry(), &run_diff_expr));

        // Nested inside a Cast.
        let cast_wrapped = check(
            RawExpr::Cast {
                span: None,
                is_try: false,
                expr: Box::new(RawExpr::FunctionCall {
                    span: None,
                    name: "running_difference".to_string(),
                    params: vec![],
                    args: vec![raw_col(0, i64_ty())],
                }),
                dest_type: DataType::Nullable(Box::new(i64_ty())),
            },
            &test_registry(),
        )
        .unwrap();
        assert!(expr_depends_on_other_rows(&test_registry(), &cast_wrapped));
    }

    #[test]
    fn test_try_prepare_vectorized_lambda_scalar_and_column_captures() {
        let arr_ty = DataType::Array(Box::new(i64_ty()));
        let expr = check(raw_col(1, i64_ty()), &test_registry()).unwrap();

        // Scalar capture: expands via const column.
        let arr_col = i64_array_col(&[&[10, 20], &[], &[30]]);
        let args = vec![
            Value::Scalar(Scalar::Number(NumberScalar::Int64(5))),
            Value::Column(arr_col.clone()),
        ];
        let types = vec![i64_ty(), arr_ty.clone()];
        let (inner, offsets, validity, entries) =
            try_prepare_vectorized_lambda(&test_registry(), &args, &types, 1, &expr)
                .unwrap()
                .expect("scalar capture should vectorize");
        assert_eq!(inner.len(), 3);
        assert_eq!(offsets.as_slice(), &[0, 2, 2, 3]);
        assert!(validity.is_none());
        assert_eq!(entries.len(), 1);
        assert!(entries[0].is_const());

        // Column capture: expands outer column values matching array row counts (including 0-length row).
        let outer_col = Int64Type::from_data(vec![100i64, 200, 300]);
        let args = vec![Value::Column(outer_col), Value::Column(arr_col)];
        let (inner, offsets, _, entries) =
            try_prepare_vectorized_lambda(&test_registry(), &args, &types, 1, &expr)
                .unwrap()
                .expect("column capture should vectorize");
        assert_eq!(inner.len(), 3);
        assert_eq!(offsets.as_slice(), &[0, 2, 2, 3]);
        assert_eq!(
            entries[0].as_column().unwrap(),
            &Int64Type::from_data(vec![100i64, 100, 300])
        );
    }

    #[test]
    fn test_try_prepare_vectorized_lambda_sliced_array_and_map() {
        let expr = check(raw_col(1, i64_ty()), &test_registry()).unwrap();

        // Sliced array: drop row 0 ([1, 2]), keep rows 1..3 ([3], [4, 5]).
        let full_arr = i64_array_col(&[&[1, 2], &[3], &[4, 5]]);
        let sliced_arr = full_arr.slice(1..3);
        let outer_col = Int64Type::from_data(vec![10i64, 20]);
        let args = vec![Value::Column(outer_col.clone()), Value::Column(sliced_arr)];
        let types = vec![i64_ty(), DataType::Array(Box::new(i64_ty()))];

        let (inner, offsets, _, entries) =
            try_prepare_vectorized_lambda(&test_registry(), &args, &types, 1, &expr)
                .unwrap()
                .expect("sliced array should vectorize");
        assert_eq!(inner, Int64Type::from_data(vec![3i64, 4, 5]));
        assert_eq!(offsets.as_slice(), &[0, 1, 3]);
        assert_eq!(
            entries[0].as_column().unwrap(),
            &Int64Type::from_data(vec![10i64, 20, 20])
        );

        // Sliced map: drop row 0, keep rows 1..3.
        let full_map =
            str_i64_map_col(&[&[("a", 1), ("b", 2)], &[("c", 3)], &[("d", 4), ("e", 5)]]);
        let sliced_map = full_map.slice(1..3);
        let map_ty = DataType::Map(Box::new(DataType::Tuple(vec![DataType::String, i64_ty()])));
        let args = vec![Value::Column(outer_col), Value::Column(sliced_map)];
        let types = vec![i64_ty(), map_ty];

        let (inner, offsets, _, entries) =
            try_prepare_vectorized_lambda(&test_registry(), &args, &types, 1, &expr)
                .unwrap()
                .expect("sliced map should vectorize");
        assert_eq!(inner.len(), 3);
        assert_eq!(offsets.as_slice(), &[0, 1, 3]);
        assert_eq!(
            entries[0].as_column().unwrap(),
            &Int64Type::from_data(vec![10i64, 20, 20])
        );
    }

    #[test]
    fn test_try_prepare_vectorized_lambda_null_outer_array_cases() {
        let nullable_arr_ty = DataType::Nullable(Box::new(DataType::Array(Box::new(i64_ty()))));
        let expr = check(raw_col(1, i64_ty()), &test_registry()).unwrap();
        let outer = Int64Type::from_data(vec![10i64, 20]);

        // Case 1: NULL row has empty slice (w[1] == w[0]) -> safe to vectorize.
        let safe_nullable = Column::Nullable(Box::new(NullableColumn::new(
            i64_array_col(&[&[1, 2], &[]]),
            Bitmap::from([true, false]),
        )));
        let res = try_prepare_vectorized_lambda(
            &test_registry(),
            &[Value::Column(outer.clone()), Value::Column(safe_nullable)],
            &[i64_ty(), nullable_arr_ty.clone()],
            1,
            &expr,
        )
        .unwrap();
        let (inner, offsets, outer_validity, entries) =
            res.expect("NULL outer row with empty slice should vectorize");
        assert_eq!(inner.len(), 2);
        assert_eq!(offsets.as_slice(), &[0, 2, 2]);
        assert_eq!(outer_validity.unwrap(), Bitmap::from([true, false]));
        assert_eq!(
            entries[0].as_column().unwrap(),
            &Int64Type::from_data(vec![10i64, 10])
        );

        // Case 2: NULL row has non-empty dead child elements -> must fall back (Ok(None)).
        let dirty_nullable = Column::Nullable(Box::new(NullableColumn::new(
            i64_array_col(&[&[1, 2], &[99, 100]]),
            Bitmap::from([true, false]),
        )));
        let res = try_prepare_vectorized_lambda(
            &test_registry(),
            &[Value::Column(outer.clone()), Value::Column(dirty_nullable)],
            &[i64_ty(), nullable_arr_ty.clone()],
            1,
            &expr,
        )
        .unwrap();
        assert!(res.is_none());

        // Case 3: All-NULL outer array with 0 inner elements -> falls back (Ok(None)).
        let all_null_empty = Column::Nullable(Box::new(NullableColumn::new(
            i64_array_col(&[&[], &[]]),
            Bitmap::from([false, false]),
        )));
        let res = try_prepare_vectorized_lambda(
            &test_registry(),
            &[Value::Column(outer), Value::Column(all_null_empty)],
            &[i64_ty(), nullable_arr_ty],
            1,
            &expr,
        )
        .unwrap();
        assert!(res.is_none());
    }

    #[test]
    fn test_try_prepare_vectorized_lambda_wide_capture_and_row_dep_fallback() {
        let arr_ty = DataType::Array(Box::new(i64_ty()));

        // Wide-capture fallback: 1 outer row with 200 KiB Binary captured by a 400-element array
        // => ~80 MiB expanded (> 64 MiB MAX_VECTORIZED_LAMBDA_CAPTURE_BYTES) -> returns Ok(None)
        // without allocating the expanded column.
        let mut bin_builder = BinaryColumnBuilder::with_capacity(1, 200 * 1024);
        bin_builder.put_slice(&vec![0x78u8; 200 * 1024]);
        bin_builder.commit_row();
        let wide_col = Column::Binary(bin_builder.build());
        let big_row: Vec<i64> = (0..400).collect();
        let arr_col = i64_array_col(&[big_row.as_slice()]);
        let pure_expr = check(raw_col(1, i64_ty()), &test_registry()).unwrap();

        let res = try_prepare_vectorized_lambda(
            &test_registry(),
            &[Value::Column(wide_col), Value::Column(arr_col)],
            &[DataType::Binary, arr_ty.clone()],
            1,
            &pure_expr,
        )
        .unwrap();
        assert!(res.is_none());

        // depends_on_other_rows fallback: running_difference must NOT vectorize across outer rows.
        let run_diff_expr = check(
            RawExpr::FunctionCall {
                span: None,
                name: "running_difference".to_string(),
                params: vec![],
                args: vec![raw_col(0, i64_ty())],
            },
            &test_registry(),
        )
        .unwrap();
        let small_arr = i64_array_col(&[&[10, 15], &[100, 102]]);
        let res = try_prepare_vectorized_lambda(
            &test_registry(),
            &[Value::Column(small_arr)],
            &[arr_ty],
            0,
            &run_diff_expr,
        )
        .unwrap();
        assert!(res.is_none());
    }

    #[test]
    fn test_run_lambda_array_and_map_filter_with_nullable_predicate() {
        let fctx = FunctionContext::default();
        let empty_block = DataBlock::empty();
        let registry = test_registry();
        let evaluator = Evaluator::new(&empty_block, &fctx, &registry);

        // array_filter with captured nullable outer threshold: row 0 threshold=2, row 1 threshold=NULL, row 2 threshold=10.
        // Predicate `elem > threshold` yields Nullable(Boolean); SQL NULL must be treated as false!
        let nullable_i64 = DataType::Nullable(Box::new(i64_ty()));
        let threshold_col = Int64Type::from_opt_data(vec![Some(2), None, Some(10)]);
        let arr_col = i64_array_col(&[&[1, 3, 5], &[1, 2], &[5, 15]]);
        let arr_ty = DataType::Array(Box::new(i64_ty()));

        let gt_expr = check(
            RawExpr::FunctionCall {
                span: None,
                name: "gt".to_string(),
                params: vec![],
                args: vec![raw_col(1, i64_ty()), raw_col(0, nullable_i64.clone())],
            },
            &test_registry(),
        )
        .unwrap();

        let res = evaluator
            .run_lambda(
                "array_filter",
                vec![Value::Column(threshold_col.clone()), Value::Column(arr_col)],
                vec![nullable_i64.clone(), arr_ty.clone()],
                &gt_expr,
                &arr_ty,
                None,
            )
            .unwrap();
        assert_eq!(res, Value::Column(i64_array_col(&[&[3, 5], &[], &[15]])));

        // map_filter with same captured nullable outer threshold.
        let map_col =
            str_i64_map_col(&[&[("a", 1), ("b", 4)], &[("c", 9)], &[("d", 5), ("e", 20)]]);
        let map_ty = DataType::Map(Box::new(DataType::Tuple(vec![DataType::String, i64_ty()])));
        let map_gt_expr = check(
            RawExpr::FunctionCall {
                span: None,
                name: "gt".to_string(),
                params: vec![],
                args: vec![raw_col(2, i64_ty()), raw_col(0, nullable_i64.clone())],
            },
            &test_registry(),
        )
        .unwrap();

        let res = evaluator
            .run_lambda(
                "map_filter",
                vec![Value::Column(threshold_col), Value::Column(map_col)],
                vec![nullable_i64, map_ty.clone()],
                &map_gt_expr,
                &map_ty,
                None,
            )
            .unwrap();
        assert_eq!(
            res,
            Value::Column(str_i64_map_col(&[&[("b", 4)], &[], &[("e", 20)]]))
        );

        // running_difference falls back to per-row evaluation so row 1 does not subtract row 0 last element.
        let run_diff_expr = check(
            RawExpr::FunctionCall {
                span: None,
                name: "running_difference".to_string(),
                params: vec![],
                args: vec![raw_col(0, i64_ty())],
            },
            &test_registry(),
        )
        .unwrap();
        let res = evaluator
            .run_lambda(
                "array_transform",
                vec![Value::Column(i64_array_col(&[&[10, 15], &[100, 102]]))],
                vec![arr_ty.clone()],
                &run_diff_expr,
                &arr_ty,
                None,
            )
            .unwrap();
        assert_eq!(res, Value::Column(i64_array_col(&[&[0, 5], &[0, 2]])));
    }
}
