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

use std::cmp::Ordering;

use crate::Scalar;
use crate::types::DataType;
use crate::types::Decimal;
use crate::types::DecimalDataType;
use crate::types::NumberDataType;
use crate::types::NumberScalar;
use crate::types::i256;
use crate::with_integer_mapped_type;

/// Represent a non-NULL constant in `target` without changing its value. Supports
/// exact integer/decimal conversion and finite float-to-float conversion, as well
/// as empty arrays and identity for other types. Unlike SQL CAST it never rounds and does
/// not prove that a comparison or a forward cast identifies a unique source value.
pub fn convert_constant_exact(value: &Scalar, target: &DataType) -> Option<Scalar> {
    match (value, target.remove_nullable_ref()) {
        (Scalar::Null, _) => None,
        (Scalar::Number(number), DataType::Number(target)) if target.is_float() => {
            let n = number.float_to_f64()?;
            if !n.is_finite() {
                return None;
            }
            match target {
                NumberDataType::Float32 if f64::from(n as f32) == n => {
                    Some(Scalar::Number(NumberScalar::Float32((n as f32).into())))
                }
                NumberDataType::Float64 => Some(Scalar::Number(NumberScalar::Float64(n.into()))),
                _ => None,
            }
        }
        (Scalar::Number(number), DataType::Number(target)) => {
            integer_constant(number.integer_to_i128()?, *target)
        }
        (Scalar::Decimal(decimal), DataType::Number(target)) if target.is_integer() => {
            let n = rescale_exact(decimal.as_decimal(), decimal.scale(), 0)?;
            if n < i256::from(i128::MIN) || n > i256::from(i128::MAX) {
                return None;
            }
            integer_constant(n.as_i128(), *target)
        }
        (Scalar::Number(_) | Scalar::Decimal(_), DataType::Decimal(size)) => {
            let (coefficient, scale) = match value {
                Scalar::Number(n) => (i256::from(n.integer_to_i128()?), 0),
                Scalar::Decimal(d) => (d.as_decimal(), d.scale()),
                _ => unreachable!(),
            };
            let n = rescale_exact(coefficient, scale, size.scale())?;
            if n < i256::min_for_precision(size.precision())
                || n > i256::max_for_precision(size.precision())
            {
                return None;
            }
            Some(match DecimalDataType::from(*size) {
                DecimalDataType::Decimal64(_) => i64::upcast_scalar(n.as_i128() as i64, *size),
                DecimalDataType::Decimal128(_) => i128::upcast_scalar(n.as_i128(), *size),
                DecimalDataType::Decimal256(_) => i256::upcast_scalar(n, *size),
            })
        }
        (Scalar::EmptyArray, ty @ DataType::Array(_)) => Some(Scalar::default_value(ty)),
        (Scalar::Array(values), DataType::EmptyArray) if values.len() == 0 => {
            Some(Scalar::EmptyArray)
        }
        (value, target) if value.as_ref().infer_data_type() == *target => Some(value.clone()),
        _ => None,
    }
}

fn integer_constant(value: i128, target: NumberDataType) -> Option<Scalar> {
    with_integer_mapped_type!(|N| match target {
        NumberDataType::N => Some(Scalar::Number(N::try_from(value).ok()?.into())),
        _ => None,
    })
}

fn rescale_exact(value: i256, from: u8, to: u8) -> Option<i256> {
    match from.cmp(&to) {
        Ordering::Equal => Some(value),
        Ordering::Less => value.checked_mul(i256::e(to - from)),
        Ordering::Greater => {
            let divisor = i256::e(from - to);
            if value.checked_rem(divisor)? != i256::ZERO {
                return None;
            }
            value.checked_div(divisor)
        }
    }
}
