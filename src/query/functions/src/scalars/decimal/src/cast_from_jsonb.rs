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

use databend_common_expression::EvalContext;
use databend_common_expression::PartialEvalPolicy;
use databend_common_expression::Value;
use databend_common_expression::serialize::read_decimal_with_size;
use databend_common_expression::try_vectorize_with_builder_1_arg_with_policy;
use databend_common_expression::types::Decimal;
use databend_common_expression::types::DecimalDataType;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::DecimalType;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::VariantType;
use databend_common_expression::types::i256;
use databend_common_expression::types::nullable::NullableColumnBuilder;
use jsonb::Number as JsonbNumber;
use jsonb::Value as JsonbValue;

use crate::cast::ScaleReduction;
use crate::decimal::DecimalExt;

pub(super) fn variant_to_decimal<T>(
    from: Value<VariantType>,
    ctx: &mut EvalContext,
    dest_type: DecimalDataType,
    only_cast_number: bool,
    null_on_error: bool,
) -> Value<NullableType<DecimalType<T>>>
where
    T: DecimalExt,
{
    let size = dest_type.size();
    let multiplier = T::e(size.scale());
    let min = T::min_for_precision(size.precision());
    let max = T::max_for_precision(size.precision());

    try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<DecimalType<T>>, _>(
        PartialEvalPolicy::SkipInactiveRows,
        |val, builder: &mut NullableColumnBuilder<DecimalType<T>>, ctx| match cast_to_decimal(
            val,
            min,
            max,
            multiplier,
            size,
            dest_type,
            ctx.func_ctx.rounding_mode,
            only_cast_number,
        ) {
            Ok(Some(val)) => {
                builder.push(val);
                Ok(())
            }
            Ok(None) => {
                builder.push_null();
                Ok(())
            }
            Err(_) if null_on_error => {
                builder.push_null();
                Ok(())
            }
            Err(err) => {
                builder.push_null();
                Err(err)
            }
        },
    )(from, ctx)
}

fn cast_to_decimal<T>(
    val: &[u8],
    min: T,
    max: T,
    multiplier: T,
    dest_size: DecimalSize,
    dest_type: DecimalDataType,
    rounding_mode: bool,
    only_cast_number: bool,
) -> Result<Option<T>, String>
where
    T: DecimalExt,
{
    let value = jsonb::from_slice(val).map_err(|e| format!("Invalid jsonb value, {e}"))?;
    match value {
        JsonbValue::Number(num) => match num {
            JsonbNumber::Int64(n) => {
                match T::from_i64(n)
                    .checked_mul(multiplier)
                    .take_if(|v| (min..=max).contains(v))
                {
                    Some(v) => Ok(Some(v)),
                    None => Err(format!("Decimal overflow, value `{n}`")),
                }
            }
            JsonbNumber::UInt64(n) => {
                match T::from_i128(n)
                    .and_then(|v| v.checked_mul(multiplier))
                    .take_if(|v| (min..=max).contains(v))
                {
                    Some(v) => Ok(Some(v)),
                    None => Err(format!("Decimal overflow, value `{n}`")),
                }
            }
            JsonbNumber::Float64(v) => T::from_float(v, dest_size, rounding_mode)
                .map(Some)
                .ok_or_else(|| format!("Decimal overflow, value `{v}`")),
            JsonbNumber::Decimal64(d) => {
                let from_size = DecimalSize::new(i64::MAX_PRECISION, d.scale)
                    .map_err(|e| format!("Invalid jsonb value, {}", e.message()))?;
                match dest_type {
                    DecimalDataType::Decimal64(_) => {
                        let x = d.value;
                        let min = i64::min_for_precision(dest_size.precision());
                        let max = i64::max_for_precision(dest_size.precision());
                        decimal_to_decimal(x, min, max, from_size, dest_size, rounding_mode)
                            .map(|v| Some(T::from_i64(v)))
                    }
                    DecimalDataType::Decimal128(_) | DecimalDataType::Decimal256(_) => {
                        let x = T::from_i64(d.value);
                        decimal_to_decimal(x, min, max, from_size, dest_size, rounding_mode)
                            .map(|v| Some(v))
                    }
                }
            }
            JsonbNumber::Decimal128(d) => {
                let from_size = DecimalSize::new(i128::MAX_PRECISION, d.scale)
                    .map_err(|e| format!("Invalid jsonb value, {}", e.message()))?;
                match dest_type {
                    DecimalDataType::Decimal64(_) => {
                        let x = d.value;
                        let min = i128::min_for_precision(dest_size.precision());
                        let max = i128::max_for_precision(dest_size.precision());
                        decimal_to_decimal(x, min, max, from_size, dest_size, rounding_mode)
                            .map(|v| Some(T::from_i128_uncheck(v)))
                    }
                    DecimalDataType::Decimal128(_) | DecimalDataType::Decimal256(_) => {
                        let x = T::from_i128_uncheck(d.value);
                        decimal_to_decimal(x, min, max, from_size, dest_size, rounding_mode)
                            .map(|v| Some(v))
                    }
                }
            }
            JsonbNumber::Decimal256(d) => {
                let from_size = DecimalSize::new(i256::MAX_PRECISION, d.scale)
                    .map_err(|e| format!("Invalid jsonb value, {}", e.message()))?;
                match dest_type {
                    DecimalDataType::Decimal64(_) | DecimalDataType::Decimal128(_) => {
                        let x = i256(d.value);
                        let min = i256::min_for_precision(dest_size.precision());
                        let max = i256::max_for_precision(dest_size.precision());
                        decimal_to_decimal(x, min, max, from_size, dest_size, rounding_mode)
                            .map(|v| Some(T::from_i256_uncheck(v)))
                    }
                    DecimalDataType::Decimal256(_) => {
                        let x = T::from_i256_uncheck(i256(d.value));
                        decimal_to_decimal(x, min, max, from_size, dest_size, rounding_mode)
                            .map(|v| Some(v))
                    }
                }
            }
        },
        _ => {
            if only_cast_number {
                return Ok(None);
            }
            match value {
                JsonbValue::Null => Ok(None),
                JsonbValue::Bool(b) => {
                    let v = if b {
                        T::e(dest_size.scale())
                    } else {
                        T::zero()
                    };
                    if (min..=max).contains(&v) {
                        Ok(Some(v))
                    } else {
                        Err("Decimal overflow".to_string())
                    }
                }
                JsonbValue::String(s) => {
                    read_decimal_with_size::<T>(s.as_bytes(), dest_size, true, rounding_mode)
                        .map_err(|e| {
                            format!("Failed to cast to variant value `{s}` to decimal, {e}")
                        })
                        .map(|(v, _)| Some(v))
                }
                _ => Err("Unsupported json type".to_string()),
            }
        }
    }
}

fn decimal_to_decimal<T: DecimalExt>(
    x: T,
    min: T,
    max: T,
    from_size: DecimalSize,
    dest_size: DecimalSize,
    rounding_mode: bool,
) -> Result<T, String> {
    if from_size.scale() == dest_size.scale() && from_size.precision() <= dest_size.precision() {
        // A JSONB coefficient's storage width is not a declared SQL precision.
        if (min..=max).contains(&x) {
            Ok(x)
        } else {
            Err("Decimal overflow".to_string())
        }
    } else if from_size.scale() > dest_size.scale() {
        ScaleReduction::<T>::new(from_size.scale() - dest_size.scale(), dest_size.precision())
            .reduce(x, rounding_mode)
            .ok_or_else(|| "Decimal overflow".to_string())
    } else {
        let factor = T::e(dest_size.scale() - from_size.scale());
        match x.checked_mul(factor) {
            Some(y) if y <= max && y >= min => Ok(y),
            _ => Err("Decimal overflow".to_string()),
        }
    }
}
