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

use std::ops::BitAnd;
use std::ops::BitOr;
use std::ops::BitXor;
use std::ops::Sub;

use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::PartialEvalPolicy;
use databend_common_expression::try_vectorize_with_builder_1_arg_with_policy;
use databend_common_expression::try_vectorize_with_builder_2_arg_with_policy;
use databend_common_expression::try_vectorize_with_row_builder_1_arg;
use databend_common_expression::try_vectorize_with_row_builder_2_arg;
use databend_common_expression::try_vectorize_with_row_builder_3_arg;
use databend_common_expression::types::ALL_SIGNED_INTEGER_TYPES;
use databend_common_expression::types::ALL_UNSIGNED_INTEGER_TYPES;
use databend_common_expression::types::ArrayType;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::types::binary::BinaryColumnBuilder;
use databend_common_expression::types::bitmap::BitmapType;
use databend_common_expression::vectorize_with_builder_1_arg_with_policy;
use databend_common_expression::with_signed_integer_mapped_type;
use databend_common_expression::with_unsigned_integer_mapped_type;
use databend_common_io::HybridBitmap;
use databend_common_io::bitmap::bitmap_contains;
use databend_common_io::bitmap::bitmap_has_all;
use databend_common_io::bitmap::bitmap_has_any;
use databend_common_io::bitmap::bitmap_len;
use databend_common_io::bitmap::bitmap_max;
use databend_common_io::bitmap::bitmap_min;
use databend_common_io::deserialize_bitmap;
use databend_common_io::parse_bitmap;
use itertools::join;

pub fn register(registry: &mut FunctionRegistry) {
    registry
        .scalar_builder("to_bitmap")
        .function()
        .typed_1_arg::<StringType, BitmapType>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::MayThrow)
        .vectorized(try_vectorize_with_row_builder_1_arg::<
            StringType,
            BitmapType,
            String,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |s, builder, _| {
                let rb = parse_bitmap(s.as_bytes()).map_err(|e| e.to_string())?;
                rb.serialize_into(&mut builder.data).unwrap();
                Ok(())
            },
        ))
        .register();

    registry
        .scalar_builder("to_bitmap")
        .function()
        .typed_1_arg::<UInt64Type, BitmapType>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::Full)
        .vectorized(vectorize_with_builder_1_arg_with_policy::<
            UInt64Type,
            BitmapType,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |arg, builder, _| {
                let mut rb = HybridBitmap::new();
                rb.insert(arg);

                rb.serialize_into(&mut builder.data).unwrap();
                builder.commit_row();
            },
        ))
        .register();

    for num_type in ALL_UNSIGNED_INTEGER_TYPES {
        with_unsigned_integer_mapped_type!(|NUM_TYPE| match num_type {
            NumberDataType::NUM_TYPE => {
                registry
                    .scalar_builder("build_bitmap")
                    .function()
                    .typed_1_arg::<ArrayType<NullableType<NumberType<NUM_TYPE>>>, BitmapType>()
                    .passthrough_nullable()
                    .calc_domain(|_, _| FunctionDomain::Full)
                    .vectorized(vectorize_with_builder_1_arg_with_policy::<
                        ArrayType<NullableType<NumberType<NUM_TYPE>>>,
                        BitmapType,
                    >(
                        PartialEvalPolicy::SkipInactiveRows,
                        |arg, builder, _| {
                            let mut rb = HybridBitmap::new();
                            for a in arg.iter() {
                                if let Some(a) = a {
                                    rb.insert(a.try_into().unwrap());
                                }
                            }

                            rb.serialize_into(&mut builder.data).unwrap();
                            builder.commit_row();
                        },
                    ))
                    .register();
            }
            _ => unreachable!(),
        })
    }

    for num_type in ALL_SIGNED_INTEGER_TYPES {
        with_signed_integer_mapped_type!(|NUM_TYPE| match num_type {
            NumberDataType::NUM_TYPE => {
                registry
                    .scalar_builder("build_bitmap")
                    .function()
                    .typed_1_arg::<ArrayType<NullableType<NumberType<NUM_TYPE>>>, BitmapType>()
                    .passthrough_nullable()
                    .calc_domain(|_, _| FunctionDomain::MayThrow)
                    .vectorized(try_vectorize_with_row_builder_1_arg::<
                        ArrayType<NullableType<NumberType<NUM_TYPE>>>,
                        BitmapType,
                        _,
                    >(
                        PartialEvalPolicy::SkipInactiveRows,
                        |arg, builder, _| {
                            let mut rb = HybridBitmap::new();
                            for a in arg.iter() {
                                if let Some(a) = a {
                                    if a >= 0 {
                                        rb.insert(a.try_into().unwrap());
                                    } else {
                                        return Err("build_bitmap just support positive integer");
                                    }
                                }
                            }

                            rb.serialize_into(&mut builder.data).unwrap();
                            Ok(())
                        },
                    ))
                    .register();
            }
            _ => unreachable!(),
        })
    }

    registry
        .scalar_builder("bitmap_count")
        .function()
        .typed_1_arg::<BitmapType, UInt64Type>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::MayThrow)
        .vectorized(try_vectorize_with_builder_1_arg_with_policy::<
            BitmapType,
            UInt64Type,
            _,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |arg, builder, _| {
                match bitmap_len(arg) {
                    Ok(n) => {
                        builder.push(n);
                    }
                    Err(e) => {
                        builder.push(0_u64);
                        return Err(e.to_string());
                    }
                }
                Ok(())
            },
        ))
        .register();

    registry.register_aliases("bitmap_count", &["bitmap_cardinality"]);

    registry
        .scalar_builder("to_string")
        .function()
        .typed_1_arg::<BitmapType, StringType>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::MayThrow)
        .vectorized(try_vectorize_with_row_builder_1_arg::<
            BitmapType,
            StringType,
            String,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |b, builder, _| {
                let rb = deserialize_bitmap(b).map_err(|e| e.to_string())?;
                builder.put_str(&join(rb, ","));
                Ok(())
            },
        ))
        .register();

    registry
        .scalar_builder("bitmap_to_array")
        .function()
        .typed_1_arg::<BitmapType, ArrayType<NumberType<u64>>>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::MayThrow)
        .vectorized(try_vectorize_with_row_builder_1_arg::<
            BitmapType,
            ArrayType<NumberType<u64>>,
            String,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |b, builder, _| {
                let rb = deserialize_bitmap(b).map_err(|e| e.to_string())?;
                for id in rb.into_iter() {
                    builder.put_item(id);
                }
                Ok(())
            },
        ))
        .register();

    registry.register_passthrough_nullable_2_arg::<BitmapType, UInt64Type, BooleanType, _, _>(
        "bitmap_contains",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<BitmapType, UInt64Type, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |b, item, builder, _| {
                match bitmap_contains(b, item) {
                    Ok(found) => {
                        builder.push(found);
                    }
                    Err(e) => {
                        builder.push(false);
                        return Err(e.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_3_arg::<BitmapType, UInt64Type, UInt64Type, BitmapType, _, _>(
        "bitmap_subset_limit",
        |_, _, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_3_arg::<BitmapType, UInt64Type, UInt64Type, BitmapType, String>(PartialEvalPolicy::SkipInactiveRows,
            |b, range_start, limit, builder, _| {
                let rb = deserialize_bitmap(b).map_err(|e| e.to_string())?;
                let collection = rb.iter().filter(|x| x >= &range_start).take(limit as usize);
                let subset_bitmap = HybridBitmap::from_iter(collection);
                subset_bitmap.serialize_into(&mut builder.data).unwrap();
                Ok(())
            }
        ),
    );

    registry.register_passthrough_nullable_3_arg::<BitmapType, UInt64Type, UInt64Type, BitmapType, _, _>(
        "bitmap_subset_in_range",
        |_, _, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_3_arg::<BitmapType, UInt64Type, UInt64Type, BitmapType, String>(PartialEvalPolicy::SkipInactiveRows,
            |b, start, end, builder, _| {
                let rb = deserialize_bitmap(b).map_err(|e| e.to_string())?;
                let collection = rb.iter().filter(|x| x >= &start && x < &end);
                let subset_bitmap = HybridBitmap::from_iter(collection);
                subset_bitmap.serialize_into(&mut builder.data).unwrap();
                Ok(())
            }
        ),
    );

    registry.register_passthrough_nullable_3_arg::<BitmapType, UInt64Type, UInt64Type, BitmapType, _, _>(
        "sub_bitmap",
        |_, _, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_3_arg::<BitmapType, UInt64Type, UInt64Type, BitmapType, String>(PartialEvalPolicy::SkipInactiveRows,
            |b, offset, length, builder, _| {
                let rb = deserialize_bitmap(b).map_err(|e| e.to_string())?;
                let subset_start = offset;
                let subset_length = length;
                let bitmap_len = rb.len();
                if subset_start >= bitmap_len {
                    let rb = HybridBitmap::new();
                    rb.serialize_into(&mut builder.data).unwrap();
                } else {
                    let subset_end = subset_start.saturating_add(subset_length).min(bitmap_len);
                    let subset_bitmap = (0_u64..)
                        .zip(rb)
                        .skip_while(|(index, _)| *index < subset_start)
                        .take_while(|(index, _)| *index < subset_end)
                        .map(|(_, value)| value);
                    let rb = HybridBitmap::from_iter(subset_bitmap);
                    rb.serialize_into(&mut builder.data).unwrap();
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_2_arg::<BitmapType, BitmapType, BooleanType, _, _>(
        "bitmap_has_all",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<BitmapType, BitmapType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |b, items, builder, _| {
                match bitmap_has_all(b, items) {
                    Ok(has_all) => {
                        builder.push(has_all);
                    }
                    Err(e) => {
                        builder.push(false);
                        return Err(e.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_2_arg::<BitmapType, BitmapType, BooleanType, _, _>(
        "bitmap_has_any",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<BitmapType, BitmapType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |b, items, builder, _| {
                match bitmap_has_any(b, items) {
                    Ok(has_any) => {
                        builder.push(has_any);
                    }
                    Err(e) => {
                        builder.push(false);
                        return Err(e.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry
        .scalar_builder("bitmap_max")
        .function()
        .typed_1_arg::<BitmapType, UInt64Type>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::MayThrow)
        .vectorized(try_vectorize_with_builder_1_arg_with_policy::<
            BitmapType,
            UInt64Type,
            _,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |b, builder, _| {
                let result = bitmap_max(b)
                    .map_err(|e| e.to_string())
                    .and_then(|val| val.ok_or_else(|| "The bitmap is empty".to_string()));
                builder.push(*result.as_ref().unwrap_or(&0));
                result.map(|_| ())
            },
        ))
        .register();

    registry
        .scalar_builder("bitmap_min")
        .function()
        .typed_1_arg::<BitmapType, UInt64Type>()
        .passthrough_nullable()
        .calc_domain(|_, _| FunctionDomain::MayThrow)
        .vectorized(try_vectorize_with_builder_1_arg_with_policy::<
            BitmapType,
            UInt64Type,
            _,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |b, builder, _| {
                let result = bitmap_min(b)
                    .map_err(|e| e.to_string())
                    .and_then(|val| val.ok_or_else(|| "The bitmap is empty".to_string()));
                builder.push(*result.as_ref().unwrap_or(&0));
                result.map(|_| ())
            },
        ))
        .register();

    registry.register_passthrough_nullable_2_arg::<BitmapType, BitmapType, BitmapType, _, _>(
        "bitmap_or",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_2_arg::<BitmapType, BitmapType, BitmapType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |arg1, arg2, builder, _| bitmap_logic_operate(arg1, arg2, builder, LogicOp::Or),
        ),
    );

    registry.register_passthrough_nullable_2_arg::<BitmapType, BitmapType, BitmapType, _, _>(
        "bitmap_and",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_2_arg::<BitmapType, BitmapType, BitmapType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |arg1, arg2, builder, _| bitmap_logic_operate(arg1, arg2, builder, LogicOp::And),
        ),
    );

    registry.register_passthrough_nullable_2_arg::<BitmapType, BitmapType, BitmapType, _, _>(
        "bitmap_xor",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_2_arg::<BitmapType, BitmapType, BitmapType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |arg1, arg2, builder, _| bitmap_logic_operate(arg1, arg2, builder, LogicOp::Xor),
        ),
    );

    registry.register_passthrough_nullable_2_arg::<BitmapType, BitmapType, BitmapType, _, _>(
        "bitmap_not",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_2_arg::<BitmapType, BitmapType, BitmapType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |arg1, arg2, builder, _| bitmap_logic_operate(arg1, arg2, builder, LogicOp::Not),
        ),
    );

    registry.register_aliases("bitmap_not", &["bitmap_and_not"]);
}

enum LogicOp {
    Or,
    And,
    Xor,
    Not,
}

/// Performs a logical operation on two input bitmaps, and writes the result bitmap of the row.
/// The caller commits the row.
fn bitmap_logic_operate(
    arg1: &[u8],
    arg2: &[u8],
    builder: &mut BinaryColumnBuilder,
    op: LogicOp,
) -> std::result::Result<(), String> {
    let rb1 = deserialize_bitmap(arg1).map_err(|e| e.to_string())?;
    let rb2 = deserialize_bitmap(arg2).map_err(|e| e.to_string())?;

    let rb = match op {
        LogicOp::Or => rb1.bitor(rb2),
        LogicOp::And => rb1.bitand(rb2),
        LogicOp::Xor => rb1.bitxor(rb2),
        LogicOp::Not => rb1.sub(rb2),
    };

    rb.serialize_into(&mut builder.data).unwrap();
    Ok(())
}
