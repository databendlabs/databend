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

//! The exact sum kept in the statistics of an integer or Decimal column.
//!
//! The sum covers the non-NULL values of the rows the statistics describe and
//! has the type `sum` returns for the column, see [`sum_statistics_type`]. It
//! is either exact or unknown: a sum that leaves its type, or the inputs of
//! another type, make it unknown, never approximate. Statistics of all-NULL
//! rows keep a zero sum.

use databend_common_expression::Column;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Decimal;
use databend_common_expression::types::DecimalColumn;
use databend_common_expression::types::DecimalDataKind;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::i256;

/// The type of the sum kept for a column of `data_type`: the return type of
/// `sum` without its Nullable wrapper. `None` if no sum is kept for the type.
pub fn sum_statistics_type(data_type: &DataType) -> Option<DataType> {
    match data_type.remove_nullable() {
        DataType::Number(number) if number.is_integer() => {
            Some(DataType::Number(if number.is_signed() {
                NumberDataType::Int64
            } else {
                NumberDataType::UInt64
            }))
        }
        DataType::Decimal(size) => Some(DataType::Decimal(DecimalSize::new_unchecked(
            max_precision(size.data_kind()),
            size.scale(),
        ))),
        _ => None,
    }
}

/// The sum of the non-NULL values of `column`, a column of `data_type`.
pub fn column_sum_statistics(column: &Column, data_type: &DataType) -> Option<Scalar> {
    let sum_type = sum_statistics_type(data_type)?;
    let sum = column_sum(column, None, &data_type.remove_nullable())?;
    sum_to_scalar(sum, &sum_type)
}

/// The sum of `rows` rows that all hold `scalar`, a value of `data_type`.
pub fn repeated_sum_statistics(
    scalar: ScalarRef<'_>,
    rows: usize,
    data_type: &DataType,
) -> Option<Scalar> {
    let sum_type = sum_statistics_type(data_type)?;
    let value = match scalar {
        ScalarRef::Null => i256::ZERO,
        scalar => scalar_value(scalar, &data_type.remove_nullable())?,
    };
    let rows = i256::new(i128::try_from(rows).ok()?);
    sum_to_scalar(value.checked_mul(rows)?, &sum_type)
}

/// The sum of the rows of two sums, or `None` if it is unknown.
pub fn add_sum_statistics(left: &Scalar, right: &Scalar) -> Option<Scalar> {
    let sum_type = same_sum_type(left, right)?;
    let sum = sum_value(left)?.checked_add(sum_value(right)?)?;
    sum_to_scalar(sum, &sum_type)
}

/// The sum of the rows of `left` that are not rows of `right`, or `None` if it
/// is unknown. `right` must sum a subset of the rows of `left`.
pub fn sub_sum_statistics(left: &Scalar, right: &Scalar) -> Option<Scalar> {
    let sum_type = same_sum_type(left, right)?;
    let sum = sum_value(left)?.checked_sub(sum_value(right)?)?;
    sum_to_scalar(sum, &sum_type)
}

fn max_precision(kind: DecimalDataKind) -> u8 {
    match kind {
        DecimalDataKind::Decimal64 => i64::MAX_PRECISION,
        DecimalDataKind::Decimal128 => i128::MAX_PRECISION,
        DecimalDataKind::Decimal256 => i256::MAX_PRECISION,
    }
}

fn same_sum_type(left: &Scalar, right: &Scalar) -> Option<DataType> {
    let left_type = left.as_ref().infer_data_type();
    (left_type == right.as_ref().infer_data_type()).then_some(left_type)
}

/// The value of a sum kept in statistics.
fn sum_value(sum: &Scalar) -> Option<i256> {
    match sum {
        Scalar::Number(NumberScalar::Int64(value)) => Some(i256::new(*value as i128)),
        Scalar::Number(NumberScalar::UInt64(value)) => Some(i256::new(*value as i128)),
        Scalar::Decimal(decimal) => Some(decimal.as_decimal::<i256>()),
        _ => None,
    }
}

/// `sum` as a scalar of `sum_type`, or `None` if it is out of the type's range.
fn sum_to_scalar(sum: i256, sum_type: &DataType) -> Option<Scalar> {
    match sum_type {
        DataType::Number(NumberDataType::Int64) => {
            let in_range = sum >= i256::new(i64::MIN as i128) && sum <= i256::new(i64::MAX as i128);
            in_range.then(|| Scalar::Number(NumberScalar::Int64(sum.0.as_i64())))
        }
        DataType::Number(NumberDataType::UInt64) => {
            let in_range = sum >= i256::ZERO && sum <= i256::new(u64::MAX as i128);
            in_range.then(|| Scalar::Number(NumberScalar::UInt64(sum.0.as_u64())))
        }
        DataType::Decimal(size) => match size.data_kind() {
            DecimalDataKind::Decimal64 => decimal_scalar::<i64>(sum, *size),
            DecimalDataKind::Decimal128 => decimal_scalar::<i128>(sum, *size),
            DecimalDataKind::Decimal256 => decimal_scalar::<i256>(sum, *size),
        },
        _ => None,
    }
}

fn decimal_scalar<T: Decimal>(sum: i256, size: DecimalSize) -> Option<Scalar> {
    let max = T::DECIMAL_MAX.as_decimal::<i256>();
    let min = T::DECIMAL_MIN.as_decimal::<i256>();
    (sum >= min && sum <= max).then(|| Scalar::Decimal(T::from_i256_uncheck(sum).to_scalar(size)))
}

/// The value of a non-NULL `scalar` of `data_type`, whose Nullable wrapper is
/// removed, scaled as a Decimal of the type is stored.
fn scalar_value(scalar: ScalarRef<'_>, data_type: &DataType) -> Option<i256> {
    match (scalar, data_type) {
        (ScalarRef::Number(number), DataType::Number(number_type)) if number_type.is_integer() => {
            let value = match number {
                NumberScalar::UInt8(v) => v as i128,
                NumberScalar::UInt16(v) => v as i128,
                NumberScalar::UInt32(v) => v as i128,
                NumberScalar::UInt64(v) => v as i128,
                NumberScalar::Int8(v) => v as i128,
                NumberScalar::Int16(v) => v as i128,
                NumberScalar::Int32(v) => v as i128,
                NumberScalar::Int64(v) => v as i128,
                NumberScalar::Float32(_) | NumberScalar::Float64(_) => return None,
            };
            Some(i256::new(value))
        }
        (ScalarRef::Decimal(decimal), DataType::Decimal(size))
            if decimal.size().scale() == size.scale() =>
        {
            Some(decimal.as_decimal::<i256>())
        }
        _ => None,
    }
}

/// The sum of the values of `column` that `validity` keeps, `column` being a
/// column of `data_type` without its Nullable wrapper.
fn column_sum(column: &Column, validity: Option<&Bitmap>, data_type: &DataType) -> Option<i256> {
    match column {
        Column::Nullable(nullable) => {
            if validity.is_some() {
                return None;
            }
            column_sum(nullable.column(), Some(nullable.validity()), data_type)
        }
        Column::Encoded(encoded) => column_sum(&encoded.decode(), validity, data_type),
        Column::Number(number) => {
            let DataType::Number(number_type) = data_type else {
                return None;
            };
            if !number_type.is_integer() {
                return None;
            }
            let sum = match number {
                NumberColumn::UInt8(values) => sum_integers(values, validity),
                NumberColumn::UInt16(values) => sum_integers(values, validity),
                NumberColumn::UInt32(values) => sum_integers(values, validity),
                NumberColumn::UInt64(values) => sum_integers(values, validity),
                NumberColumn::Int8(values) => sum_integers(values, validity),
                NumberColumn::Int16(values) => sum_integers(values, validity),
                NumberColumn::Int32(values) => sum_integers(values, validity),
                NumberColumn::Int64(values) => sum_integers(values, validity),
                NumberColumn::Float32(_) | NumberColumn::Float64(_) => None,
            };
            sum.map(i256::new)
        }
        Column::Decimal(decimal) => {
            let DataType::Decimal(size) = data_type else {
                return None;
            };
            if decimal.size().scale() != size.scale() {
                return None;
            }
            match decimal {
                // The values of at most 2^64 rows of a 64-bit Decimal fit in an i128.
                DecimalColumn::Decimal64(values, _) => {
                    sum_integers(values, validity).map(i256::new)
                }
                DecimalColumn::Decimal128(values, _) => sum_decimals(values, validity),
                DecimalColumn::Decimal256(values, _) => sum_decimals(values, validity),
            }
        }
        _ => None,
    }
}

fn sum_integers<T: Copy + Into<i128>>(values: &[T], validity: Option<&Bitmap>) -> Option<i128> {
    let mut sum = 0i128;
    match validity.filter(|validity| validity.null_count() > 0) {
        Some(validity) => {
            for (value, valid) in values.iter().zip(validity.iter()) {
                if valid {
                    sum = sum.checked_add((*value).into())?;
                }
            }
        }
        None => {
            for value in values {
                sum = sum.checked_add((*value).into())?;
            }
        }
    }
    Some(sum)
}

fn sum_decimals<T: Decimal>(values: &[T], validity: Option<&Bitmap>) -> Option<i256> {
    let mut sum = i256::ZERO;
    match validity.filter(|validity| validity.null_count() > 0) {
        Some(validity) => {
            for (value, valid) in values.iter().zip(validity.iter()) {
                if valid {
                    sum = sum.checked_add(value.as_decimal::<i256>())?;
                }
            }
        }
        None => {
            for value in values {
                sum = sum.checked_add(value.as_decimal::<i256>())?;
            }
        }
    }
    Some(sum)
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Decimal64Type;
    use databend_common_expression::types::DecimalScalar;
    use databend_common_expression::types::Int8Type;
    use databend_common_expression::types::UInt64Type;

    use super::*;

    fn int64(value: i64) -> Scalar {
        Scalar::Number(NumberScalar::Int64(value))
    }

    #[test]
    fn test_sum_of_integer_columns() {
        let int8 = DataType::Number(NumberDataType::Int8).wrap_nullable();
        let column = Int8Type::from_opt_data(vec![Some(-128), None, Some(127), Some(-1)]);
        assert_eq!(column_sum_statistics(&column, &int8), Some(int64(-2)));

        let all_null = Int8Type::from_opt_data(vec![None, None]);
        assert_eq!(column_sum_statistics(&all_null, &int8), Some(int64(0)));

        let uint64 = DataType::Number(NumberDataType::UInt64);
        let column = UInt64Type::from_data(vec![u64::MAX, 0]);
        assert_eq!(
            column_sum_statistics(&column, &uint64),
            Some(Scalar::Number(NumberScalar::UInt64(u64::MAX)))
        );
        // The sum leaves the return type of `sum`: it is unknown.
        let column = UInt64Type::from_data(vec![u64::MAX, 1]);
        assert_eq!(column_sum_statistics(&column, &uint64), None);

        let float = DataType::Number(NumberDataType::Float64);
        assert_eq!(sum_statistics_type(&float), None);
    }

    #[test]
    fn test_sum_of_decimal_columns() {
        let size = DecimalSize::new_unchecked(10, 2);
        let data_type = DataType::Decimal(size);
        let sum_size = DecimalSize::new_unchecked(18, 2);
        assert_eq!(
            sum_statistics_type(&data_type),
            Some(DataType::Decimal(sum_size))
        );

        let column = Decimal64Type::from_data_with_size(vec![150, -25], Some(size));
        assert_eq!(
            column_sum_statistics(&column, &data_type),
            Some(Scalar::Decimal(DecimalScalar::Decimal64(125, sum_size)))
        );

        // The values fit in an i64, their sum not in Decimal(18, 2).
        let max = i64::DECIMAL_MAX;
        let column = Decimal64Type::from_data_with_size(vec![max, 1], Some(size));
        assert_eq!(column_sum_statistics(&column, &data_type), None);
        let column = Decimal64Type::from_data_with_size(vec![max, 1, -1], Some(size));
        assert_eq!(
            column_sum_statistics(&column, &data_type),
            Some(Scalar::Decimal(DecimalScalar::Decimal64(max, sum_size)))
        );
    }

    #[test]
    fn test_add_and_sub_sums() {
        assert_eq!(add_sum_statistics(&int64(3), &int64(-5)), Some(int64(-2)));
        assert_eq!(add_sum_statistics(&int64(i64::MAX), &int64(1)), None);
        assert_eq!(sub_sum_statistics(&int64(3), &int64(5)), Some(int64(-2)));
        assert_eq!(sub_sum_statistics(&int64(i64::MIN), &int64(1)), None);
        // Sums of different types describe different columns.
        let uint64 = Scalar::Number(NumberScalar::UInt64(1));
        assert_eq!(add_sum_statistics(&int64(1), &uint64), None);

        let int32 = DataType::Number(NumberDataType::Int32);
        let value = Scalar::Number(NumberScalar::Int32(i32::MAX));
        assert_eq!(
            repeated_sum_statistics(value.as_ref(), 3, &int32),
            Some(int64(3 * i32::MAX as i64))
        );
        assert_eq!(
            repeated_sum_statistics(ScalarRef::Null, 3, &int32.wrap_nullable()),
            Some(int64(0))
        );
    }
}
