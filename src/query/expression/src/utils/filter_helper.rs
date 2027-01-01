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

use std::borrow::Cow;

use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;

use crate::ColumnIndex;
use crate::Constant;
use crate::ConstantFolder;
use crate::Expr;
use crate::FunctionContext;
use crate::FunctionRegistry;
use crate::Scalar;
use crate::Value;
use crate::arrow::and_validities;
use crate::arrow::bitmap_into_mut;
use crate::types::AnyType;
use crate::types::BooleanType;
use crate::types::DataType;
use crate::types::StringColumn;
use crate::values::Column;

pub struct FilterHelpers;

impl FilterHelpers {
    #[inline]
    pub fn is_all_unset(predicate: &Value<BooleanType>) -> bool {
        match &predicate {
            Value::Scalar(v) => !v,
            Value::Column(bitmap) => bitmap.null_count() == bitmap.len(),
        }
    }

    pub fn filter_to_bitmap(predicate: Value<BooleanType>, rows: usize) -> MutableBitmap {
        match predicate {
            Value::Scalar(true) => MutableBitmap::from_len_set(rows),
            Value::Scalar(false) => MutableBitmap::from_len_zeroed(rows),
            Value::Column(bitmap) => bitmap_into_mut(bitmap),
        }
    }

    #[inline]
    pub fn decode_predicate(value: Value<AnyType>) -> Value<BooleanType> {
        match value {
            Value::Scalar(Scalar::Null | Scalar::Boolean(false)) => Value::Scalar(false),
            Value::Scalar(Scalar::Boolean(true)) => Value::Scalar(true),
            Value::Column(Column::Nullable(column)) => {
                let (column, validity) = column.destructure();
                let boolean_column = column.into_boolean().unwrap();
                Value::Column(&boolean_column & &validity)
            }
            Value::Column(Column::Boolean(boolean_column)) => Value::Column(boolean_column),
            _ => unreachable!(),
        }
    }

    #[inline]
    pub fn is_all_unset_bitmap(bitmap: &Bitmap) -> bool {
        bitmap.null_count() == bitmap.len()
    }

    #[inline]
    pub fn finish_predicate(validity: Option<&Bitmap>, truth: bool) -> Value<AnyType> {
        match (truth, validity) {
            (false, _) => Value::Scalar(Scalar::Boolean(false)),
            (true, Some(bitmap)) if bitmap.null_count() > 0 => {
                Value::Column(Column::Boolean(bitmap.clone()))
            }
            (true, _) => Value::Scalar(Scalar::Boolean(true)),
        }
    }

    #[inline]
    pub fn split_nullable_column(column: Column) -> (Column, Option<Bitmap>) {
        match column.into_nullable() {
            Ok(nullable) => {
                let (column, validity) = nullable.destructure();
                (column, Some(validity))
            }
            Err(column) => (column, None),
        }
    }

    #[inline]
    pub fn split_nullable_string_column(column: Column) -> (StringColumn, Option<Bitmap>) {
        let (column, validity) = Self::split_nullable_column(column);
        (column.into_string().unwrap(), validity)
    }

    #[inline]
    pub fn split_nullable_value(
        value: Value<AnyType>,
        data_type: &DataType,
    ) -> (Value<AnyType>, Option<Bitmap>) {
        match (value, data_type) {
            (Value::Column(column), DataType::Nullable(_)) => {
                let (column, validity) = Self::split_nullable_column(column);
                (Value::Column(column), validity)
            }
            (value, _) => (value, None),
        }
    }

    #[inline]
    pub fn normalize_compare_values(
        left: Value<AnyType>,
        left_data_type: &DataType,
        right: Value<AnyType>,
        right_data_type: &DataType,
    ) -> (Value<AnyType>, Value<AnyType>, Option<Bitmap>) {
        let (left, left_validity) = Self::split_nullable_value(left, left_data_type);
        let (right, right_validity) = Self::split_nullable_value(right, right_data_type);
        (left, right, and_validities(left_validity, right_validity))
    }

    pub fn find_leveled_eq_filters<I: ColumnIndex>(
        expr: &Expr<I>,
        level_names: &[&str],
        func_ctx: &FunctionContext,
        fn_registry: &FunctionRegistry,
    ) -> databend_common_exception::Result<Vec<Vec<Scalar>>> {
        let mut scalars = vec![];
        for name in level_names {
            let mut values = Vec::new();
            expr.find_function_literals("eq", &mut |col_name, scalar, _| {
                if col_name.name() == *name {
                    values.push(scalar.clone());
                }
            });
            values.dedup();

            let mut results = Vec::with_capacity(values.len());
            let mut invalid_results = Vec::with_capacity(values.len());

            if !values.is_empty() {
                for value in values.iter() {
                    // replace eq with false, true
                    for (idx, t) in [false, true].iter().enumerate() {
                        let expr =
                            expr.replace_function_literals("eq", &mut |col_name, scalar, func| {
                                if col_name.name() == *name {
                                    if scalar == value {
                                        let data_type = func.function.signature.return_type.clone();
                                        Some(Expr::Constant(Constant {
                                            span: None,
                                            scalar: Scalar::Boolean(*t),
                                            data_type,
                                        }))
                                    } else {
                                        // for other values, we just ignore it
                                        None
                                    }
                                } else {
                                    // for other columns, we just ignore it
                                    None
                                }
                            });

                        let (folded_expr, _) =
                            ConstantFolder::fold(Cow::Owned(expr), func_ctx, fn_registry);

                        if let Expr::Constant(Constant {
                            scalar: Scalar::Boolean(false),
                            ..
                        }) = folded_expr.as_ref()
                        {
                            if idx == 0 {
                                results.push(value.clone());
                            } else {
                                // may contains negative values
                                invalid_results.push(value.clone());
                            }
                        }
                    }
                }

                values.retain(|v| !invalid_results.contains(v));
                if results.is_empty() && !values.is_empty() {
                    // No single value is required, as in `name = 'a' OR name = 'b'`. Take them
                    // all only if the filter is false once every one of them is false, so that
                    // each row passing it equals one of them.
                    let replaced =
                        expr.replace_function_literals("eq", &mut |col_name, scalar, func| {
                            (col_name.name() == *name && values.contains(scalar)).then(|| {
                                Expr::Constant(Constant {
                                    span: None,
                                    scalar: Scalar::Boolean(false),
                                    data_type: func.function.signature.return_type.clone(),
                                })
                            })
                        });
                    let (folded_expr, _) =
                        ConstantFolder::fold(Cow::Owned(replaced), func_ctx, fn_registry);
                    if let Expr::Constant(Constant {
                        scalar: Scalar::Boolean(false),
                        ..
                    }) = folded_expr.as_ref()
                    {
                        results = values;
                    }
                }
                scalars.push(results);
            } else {
                scalars.push(vec![]);
            }
        }
        Ok(scalars)
    }
}
