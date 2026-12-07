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
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::iter::once;
use std::sync::Arc;

use bstr::ByteSlice;
use chrono_tz::Tz;
use databend_common_column::types::months_days_micros;
use databend_common_column::types::timestamp_tz;
use databend_common_exception::ErrorCode;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::Domain;
use databend_common_expression::EvalContext;
use databend_common_expression::Function;
use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionEval;
use databend_common_expression::FunctionFactory;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::FunctionSignature;
use databend_common_expression::PartialEvalPolicy;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableDataType;
use databend_common_expression::Value;
use databend_common_expression::display::error_value;
use databend_common_expression::display::scalar_ref_to_string;
use databend_common_expression::domain_evaluator;
use databend_common_expression::infer_schema_type;
use databend_common_expression::scalar_evaluator;
use databend_common_expression::try_vectorize_with_builder_1_arg_with_policy;
use databend_common_expression::try_vectorize_with_builder_2_arg_with_policy;
use databend_common_expression::try_vectorize_with_row_builder_1_arg;
use databend_common_expression::try_vectorize_with_row_builder_2_arg;
use databend_common_expression::try_vectorize_with_row_builder_3_arg;
use databend_common_expression::types::ALL_NUMERICS_TYPES;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::ArrayType;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DateType;
use databend_common_expression::types::GenericType;
use databend_common_expression::types::IntervalType;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::NullType;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::VariantType;
use databend_common_expression::types::binary::BinaryColumn;
use databend_common_expression::types::binary::BinaryColumnBuilder;
use databend_common_expression::types::date::clamp_date;
use databend_common_expression::types::interval::string_to_interval;
use databend_common_expression::types::nullable::NullableColumn;
use databend_common_expression::types::nullable::NullableColumnBuilder;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::types::number::*;
use databend_common_expression::types::string::StringColumnBuilder;
use databend_common_expression::types::timestamp::check_timestamp;
use databend_common_expression::types::timestamp::clamp_timestamp;
use databend_common_expression::types::timestamp_tz::TimestampTzType;
use databend_common_expression::types::variant::JSONB_NULL;
use databend_common_expression::types::variant::try_cast_nested_column_to_variants;
use databend_common_expression::types::variant::try_cast_scalar_to_variant;
use databend_common_expression::utils::auto_detect_datetime::parse_date_with_auto;
use databend_common_expression::utils::auto_detect_datetime::parse_timestamp_tz_with_auto;
use databend_common_expression::utils::auto_detect_datetime::parse_timestamp_with_auto;
use databend_common_expression::vectorize_with_builder_1_arg_with_policy;
use databend_common_expression::with_number_mapped_type;
use databend_common_io::Interval;
use databend_common_timezone::components_from_timestamp;
use jsonb::OwnedJsonb;
use jsonb::ParseOptions;
use jsonb::RawJsonb;
use jsonb::Value as JsonbValue;
use jsonb::jsonpath::parse_json_path;
use jsonb::keypath::parse_key_paths;
use jsonb::parse_owned_jsonb;

pub fn register(registry: &mut FunctionRegistry) {
    registry.register_aliases("to_string", &["json_to_string"]);
    registry.register_aliases("array_construct", &["json_array"]);
    registry.register_aliases("array_distinct", &["json_array_distinct"]);
    registry.register_aliases("array_except", &["json_array_except"]);
    registry.register_aliases("array_insert", &["json_array_insert"]);
    registry.register_aliases("array_intersection", &["json_array_intersection"]);
    registry.register_aliases("array_overlap", &["json_array_overlap"]);
    registry.register_aliases("object_keys", &["json_object_keys"]);
    registry.register_aliases("object_insert", &["json_object_insert"]);
    registry.register_aliases("object_delete", &["json_object_delete"]);
    registry.register_aliases("object_pick", &["json_object_pick"]);
    registry.register_aliases("object_construct", &["json_object"]);
    registry.register_aliases("try_object_construct", &["try_json_object"]);
    registry.register_aliases("object_construct_keep_null", &["json_object_keep_null"]);
    registry.register_aliases("try_object_construct_keep_null", &[
        "try_json_object_keep_null",
    ]);
    registry.register_aliases("is_float", &["is_double", "is_real"]);

    registry.register_context_dependent(|registry| {
    registry.register_passthrough_nullable_1_arg::<VariantType, VariantType, _>(
        "parse_json",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_1_arg::<VariantType, VariantType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |s, output, ctx| reparse_variant(s, ParseOptions::new(), output, ctx),
        ),
    );

    registry.register_passthrough_nullable_1_arg::<StringType, VariantType, _>(
        "parse_json",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_1_arg::<StringType, VariantType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |s, output, ctx| parse_json_text(s.as_bytes(), ParseOptions::new(), output, ctx),
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, VariantType, _, _>(
        "try_parse_json",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<VariantType>>(
            PartialEvalPolicy::SkipInactiveRows,
            |s, output, ctx| try_reparse_variant(s, ParseOptions::new(), output, ctx),
        ),
    );

    registry.register_combine_nullable_1_arg::<StringType, VariantType, _, _>(
        "try_parse_json",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg_with_policy::<StringType, NullableType<VariantType>>(
            PartialEvalPolicy::SkipInactiveRows,
            |s, output, _| try_parse_json_text(s.as_bytes(), ParseOptions::new(), output),
        ),
    );

    // The nullable forms handle NULL themselves, so the parameter is checked
    // even when every input is NULL, and a NULL parameter fails. An invalid
    // parameter fails even in `try_parse_json`.
    registry.register_nullable_variants(
        |registry| {
            registry.register_2_arg_core::<StringType, StringType, VariantType, _, _>(
                "parse_json",
                |_, _, _| FunctionDomain::MayThrow,
                |val, parameter, ctx| {
                    let parameter = parameter.as_scalar().map(|p| Some(p.as_str()));
                    let options = parse_json_parameter("parse_json", parameter, ctx);
                    try_vectorize_with_row_builder_1_arg::<StringType, VariantType, _>(
                        PartialEvalPolicy::SkipInactiveRows,
                        move |s, output, ctx| parse_json_text(s.as_bytes(), options, output, ctx),
                    )(val, ctx)
                },
            );
            registry
                .register_2_arg_core::<StringType, StringType, NullableType<VariantType>, _, _>(
                    "try_parse_json",
                    |_, _, _| FunctionDomain::MayThrow,
                    |val, parameter, ctx| {
                        let parameter = parameter.as_scalar().map(|p| Some(p.as_str()));
                        let options = parse_json_parameter("try_parse_json", parameter, ctx);
                        vectorize_with_builder_1_arg_with_policy::<
                            StringType,
                            NullableType<VariantType>,
                        >(PartialEvalPolicy::SkipInactiveRows, move |s, output, _| {
                            try_parse_json_text(s.as_bytes(), options, output)
                        })(val, ctx)
                    },
                );
        },
        |registry| {
            registry.register_2_arg_core::<
                NullableType<StringType>,
                NullableType<StringType>,
                NullableType<VariantType>,
                _,
                _,
            >(
                "parse_json",
                |_, _, _| FunctionDomain::MayThrow,
                |val, parameter, ctx| {
                    let parameter = parameter.as_scalar().map(|p| p.as_deref());
                    let options = parse_json_parameter("parse_json", parameter, ctx);
                    try_vectorize_with_builder_1_arg_with_policy::<
                        NullableType<StringType>,
                        NullableType<VariantType>,
                        _,
                    >(PartialEvalPolicy::SkipInactiveRows, move |s, output, ctx| {
                        let Some(s) = s else {
                            output.push_null();
                            return Ok(());
                        };
                        let result = parse_json_text(s.as_bytes(), options, &mut output.builder, ctx);
                        output.builder.commit_row();
                        output.validity.push(true);
                        result
                    })(val, ctx)
                },
            );
            registry.register_2_arg_core::<
                NullableType<StringType>,
                NullableType<StringType>,
                NullableType<VariantType>,
                _,
                _,
            >(
                "try_parse_json",
                |_, _, _| FunctionDomain::MayThrow,
                |val, parameter, ctx| {
                    let parameter = parameter.as_scalar().map(|p| p.as_deref());
                    let options = parse_json_parameter("try_parse_json", parameter, ctx);
                    vectorize_with_builder_1_arg_with_policy::<
                        NullableType<StringType>,
                        NullableType<VariantType>,
                    >(PartialEvalPolicy::SkipInactiveRows, move |s, output, _| match s {
                        Some(s) => try_parse_json_text(s.as_bytes(), options, output),
                        None => output.push_null(),
                    })(val, ctx)
                },
            );
        },
    );
    });

    registry.register_combine_nullable_1_arg::<VariantType, StringType, _, _>(
        "check_json",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<StringType>>(
            PartialEvalPolicy::SkipInactiveRows,
            |s, output, _| {
                // Variant value may be an invalid JSON, convert them to string and then check.
                let val = RawJsonb::new(s).to_string();
                match parse_owned_jsonb(val.as_bytes()) {
                    Ok(_) => output.push_null(),
                    Err(e) => output.push(&e.to_string()),
                }
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<StringType, StringType, _, _>(
        "check_json",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg_with_policy::<StringType, NullableType<StringType>>(
            PartialEvalPolicy::SkipInactiveRows,
            |s, output, _| match parse_owned_jsonb(s.as_bytes()) {
                Ok(_) => output.push_null(),
                Err(e) => output.push(&e.to_string()),
            },
        ),
    );

    registry
        .scalar_builder("length")
        .function()
        .typed_1_arg::<NullableType<VariantType>, NullableType<UInt32Type>>()
        .calc_domain(|_, _| FunctionDomain::MayThrow)
        .each_row_throw(|val, _| {
            let Some(v) = val else {
                return Ok::<_, jsonb::Error>(None);
            };
            Ok(RawJsonb::new(v).array_length()?.map(|len| len as u32))
        })
        .register();

    registry
        .scalar_builder("object_keys")
        .function()
        .typed_1_arg::<NullableType<VariantType>, NullableType<VariantType>>()
        .calc_domain(|_, _| FunctionDomain::MayThrow)
        .each_row_throw(|val, _| {
            let Some(v) = val else {
                return Ok::<_, jsonb::Error>(None);
            };
            Ok(RawJsonb::new(v).object_keys()?.map(|v| v.to_vec()))
        })
        .register();

    let get_by_keypath = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        if args_type.len() != 2 {
            return None;
        }
        if (args_type[0].remove_nullable() != DataType::Variant && args_type[0] != DataType::Null)
            || (args_type[1].remove_nullable() != DataType::String
                && args_type[1] != DataType::Null)
        {
            return None;
        }
        Some(Arc::new(Function {
            signature: FunctionSignature {
                name: "get_by_keypath".to_string(),
                args_type: args_type.to_vec(),
                return_type: DataType::Nullable(Box::new(DataType::Variant)),
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::MayThrow),
                eval: scalar_evaluator(|args, ctx| get_by_keypath_fn(args, ctx, false)),
                derive_stat: None,
            },
        }))
    }));
    registry.register_function_factory("get_by_keypath", get_by_keypath);

    let get_by_keypath_string = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        if args_type.len() != 2 {
            return None;
        }
        if (args_type[0].remove_nullable() != DataType::Variant && args_type[0] != DataType::Null)
            || (args_type[1].remove_nullable() != DataType::String
                && args_type[1] != DataType::Null)
        {
            return None;
        }
        Some(Arc::new(Function {
            signature: FunctionSignature {
                name: "get_by_keypath_string".to_string(),
                args_type: args_type.to_vec(),
                return_type: DataType::Nullable(Box::new(DataType::String)),
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::MayThrow),
                eval: scalar_evaluator(|args, ctx| get_by_keypath_fn(args, ctx, true)),
                derive_stat: None,
            },
        }))
    }));
    registry.register_function_factory("get_by_keypath_string", get_by_keypath_string);

    registry.register_combine_nullable_2_arg::<VariantType, StringType, VariantType, _, _>(
        "get",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<
            VariantType,
            StringType,
            NullableType<VariantType>,
            _,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |val, name, output, _| {
                match RawJsonb::new(val).get_by_name(name, false) {
                    Ok(Some(v)) => {
                        output.push(v.as_ref());
                    }
                    Ok(None) => {
                        output.push_null();
                    }
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_2_arg::<VariantType, Int64Type, VariantType, _, _>(
        "get",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<
            VariantType,
            Int64Type,
            NullableType<VariantType>,
            _,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |val, idx, output, _| {
                if idx < 0 || idx > i32::MAX as i64 {
                    output.push_null();
                } else {
                    match RawJsonb::new(val).get_by_index(idx as usize) {
                        Ok(Some(v)) => {
                            output.push(v.as_ref());
                        }
                        Ok(None) => {
                            output.push_null();
                        }
                        Err(err) => {
                            output.push_null();
                            return Err(err.to_string());
                        }
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_2_arg::<VariantType, StringType, VariantType, _, _>(
        "get_ignore_case",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<
            VariantType,
            StringType,
            NullableType<VariantType>,
            _,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |val, name, output, _| {
                match RawJsonb::new(val).get_by_name(name, true) {
                    Ok(Some(v)) => output.push(v.as_ref()),
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_2_arg::<VariantType, StringType, StringType, _, _>(
        "get_string",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<
            VariantType,
            StringType,
            NullableType<StringType>,
            _,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |val, name, output, _| {
                match RawJsonb::new(val).get_by_name(name, false) {
                    Ok(Some(v)) => {
                        let raw_jsonb = v.as_raw();
                        if let Ok(Some(s)) = raw_jsonb.as_str() {
                            output.push(&s);
                        } else if raw_jsonb.is_null().unwrap_or_default() {
                            output.push_null();
                        } else {
                            let json_str = raw_jsonb.to_string();
                            output.push(&json_str);
                        }
                    }
                    Ok(None) => {
                        output.push_null();
                    }
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_2_arg::<VariantType, Int64Type, StringType, _, _>(
        "get_string",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<
            VariantType,
            Int64Type,
            NullableType<StringType>,
            _,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |val, idx, output, _| {
                if idx < 0 || idx > i32::MAX as i64 {
                    output.push_null();
                } else {
                    match RawJsonb::new(val).get_by_index(idx as usize) {
                        Ok(Some(v)) => {
                            let raw_jsonb = v.as_raw();
                            if let Ok(Some(s)) = raw_jsonb.as_str() {
                                output.push(&s);
                            } else if raw_jsonb.is_null().unwrap_or_default() {
                                output.push_null();
                            } else {
                                let json_str = raw_jsonb.to_string();
                                output.push(&json_str);
                            }
                        }
                        Ok(None) => {
                            output.push_null();
                        }
                        Err(err) => {
                            output.push_null();
                            return Err(err.to_string());
                        }
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_2_arg::<VariantType, StringType, VariantType, _, _>(
        "json_path_query_array",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<
            VariantType,
            StringType,
            NullableType<VariantType>,
            _,
        >(PartialEvalPolicy::SkipInactiveRows, |v, path, output, _| {
            let result = parse_json_path(path.as_bytes())
                .map_err(|_| format!("Invalid JSON Path '{}'", error_value(path)))
                .and_then(|json_path| {
                    RawJsonb::new(v)
                        .select_array_by_path(&json_path)
                        .map_err(|err| format!("Select json path array failed err: {}", err))
                });
            match &result {
                Ok(owned_jsonb) => output.push(owned_jsonb.as_ref()),
                Err(_) => output.push_null(),
            }
            result.map(|_| ())
        }),
    );

    registry.register_combine_nullable_2_arg::<VariantType, StringType, VariantType, _, _>(
        "json_path_query_first",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<
            VariantType,
            StringType,
            NullableType<VariantType>,
            _,
        >(PartialEvalPolicy::SkipInactiveRows, |v, path, output, _| {
            let result = parse_json_path(path.as_bytes())
                .map_err(|_| format!("Invalid JSON Path '{}'", error_value(path)))
                .and_then(|json_path| {
                    RawJsonb::new(v)
                        .select_first_by_path(&json_path)
                        .map_err(|err| format!("Select json path first failed err: {}", err))
                });
            match &result {
                Ok(Some(owned_jsonb)) => output.push(owned_jsonb.as_ref()),
                _ => output.push_null(),
            }
            result.map(|_| ())
        }),
    );

    let json_path_match = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        if args_type.len() != 2 {
            return None;
        }
        if (args_type[0].remove_nullable() != DataType::Variant && args_type[0] != DataType::Null)
            || (args_type[1].remove_nullable() != DataType::String
                && args_type[1] != DataType::Null)
        {
            return None;
        }
        Some(Arc::new(Function {
            signature: FunctionSignature {
                name: "json_path_match".to_string(),
                args_type: args_type.to_vec(),
                return_type: DataType::Nullable(Box::new(DataType::Boolean)),
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::MayThrow),
                eval: scalar_evaluator(|args, ctx| path_predicate_fn(args, ctx, true)),
                derive_stat: None,
            },
        }))
    }));
    registry.register_function_factory("json_path_match", json_path_match);

    let json_path_exists = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        if args_type.len() != 2 {
            return None;
        }
        if (args_type[0].remove_nullable() != DataType::Variant && args_type[0] != DataType::Null)
            || (args_type[1].remove_nullable() != DataType::String
                && args_type[1] != DataType::Null)
        {
            return None;
        }
        Some(Arc::new(Function {
            signature: FunctionSignature {
                name: "json_path_exists".to_string(),
                args_type: args_type.to_vec(),
                return_type: DataType::Nullable(Box::new(DataType::Boolean)),
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::Full),
                eval: scalar_evaluator(|args, ctx| path_predicate_fn(args, ctx, false)),
                derive_stat: None,
            },
        }))
    }));
    registry.register_function_factory("json_path_exists", json_path_exists);

    registry.register_combine_nullable_2_arg::<VariantType, StringType, VariantType, _, _>(
        "get_path",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<
            VariantType,
            StringType,
            NullableType<VariantType>,
            _,
        >(PartialEvalPolicy::SkipInactiveRows, |v, path, output, _| {
            let result = parse_json_path(path.as_bytes())
                .map_err(|_| format!("Invalid JSON Path '{}'", error_value(path)))
                .and_then(|json_path| {
                    RawJsonb::new(v)
                        .select_value_by_path(&json_path)
                        .map_err(|err| format!("Select json path failed err: {}", err))
                });
            match &result {
                Ok(Some(owned_jsonb)) => output.push(owned_jsonb.as_ref()),
                _ => output.push_null(),
            }
            result.map(|_| ())
        }),
    );

    registry.register_combine_nullable_2_arg::<StringType, StringType, StringType, _, _>(
        "json_extract_path_text",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<
            StringType,
            StringType,
            NullableType<StringType>,
            String,
        >(PartialEvalPolicy::SkipInactiveRows, |s, path, output, _| {
            let result = parse_owned_jsonb(s.as_bytes())
                .map_err(|err| err.to_string())
                .and_then(|owned_jsonb| {
                    let json_path = parse_json_path(path.as_bytes())
                        .map_err(|_| format!("Invalid JSON Path '{}'", error_value(path)))?;
                    owned_jsonb
                        .as_raw()
                        .select_value_by_path(&json_path)
                        .map_err(|err| format!("Select json path text failed err: {}", err))
                });
            match &result {
                Ok(Some(v)) => {
                    let raw_jsonb = v.as_raw();
                    if let Ok(Some(s)) = raw_jsonb.as_str() {
                        output.push(&s);
                    } else if raw_jsonb.is_null().unwrap_or_default() {
                        output.push_null();
                    } else {
                        output.push(&raw_jsonb.to_string());
                    }
                }
                _ => output.push_null(),
            }
            result.map(|_| ())
        }),
    );

    registry.register_combine_nullable_1_arg::<VariantType, BooleanType, _, _>(
        "as_boolean",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<BooleanType>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).as_bool() {
                    Ok(Some(res)) => output.push(res),
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, Int64Type, _, _>(
        "as_integer",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<Int64Type>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).as_i64() {
                    Ok(Some(res)) => output.push(res),
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, Float64Type, _, _>(
        "as_float",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<Float64Type>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).as_f64() {
                    Ok(Some(res)) => output.push(res.into()),
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, StringType, _, _>(
        "as_string",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<StringType>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).as_str() {
                    Ok(Some(res)) => output.push(&res),
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_binary",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_binary() {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, BinaryType, _, _>(
        "as_binary",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<BinaryType>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).as_binary() {
                    Ok(Some(res)) => output.push(&res),
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_date",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_date() {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, DateType, _, _>(
        "as_date",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<DateType>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).as_date() {
                    Ok(Some(res)) => output.push(res.value),
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_timestamp",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_timestamp() {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_timestamp_tz",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_timestamp_tz() {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, TimestampType, _, _>(
        "as_timestamp",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<TimestampType>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).as_timestamp() {
                    Ok(Some(res)) => output.push(res.value),
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, TimestampTzType, _, _>(
        "as_timestamp_tz",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<TimestampTzType>, _>(PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).as_timestamp_tz() {
                    Ok(Some(res)) => {
                        output.push(timestamp_tz::new(res.value, res.offset));
                    }
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_interval",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_interval() {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, IntervalType, _, _>(
        "as_interval",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<IntervalType>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).as_interval() {
                    Ok(Some(res)) => {
                        output.push(months_days_micros::new(res.months, res.days, res.micros))
                    }
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, VariantType, _, _>(
        "as_array",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<VariantType>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_array() {
                    Ok(true) => output.push(v.as_bytes()),
                    Ok(false) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, VariantType, _, _>(
        "as_object",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<VariantType>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_object() {
                    Ok(true) => output.push(v.as_bytes()),
                    Ok(false) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_null_value",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_null() {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_boolean",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_boolean() {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_integer",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_i64() {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_float",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_f64() {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_decimal",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).as_number() {
                    Ok(Some(num)) => match num {
                        jsonb::Number::Float64(_) => output.push(false),
                        _ => output.push(true),
                    },
                    Ok(None) => output.push(false),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_string",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_string() {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_array",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_array() {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, BooleanType, _>(
        "is_object",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                match RawJsonb::new(v).is_object() {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    let to_variant = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        if args_type.len() != 1 {
            return None;
        }
        let return_type = if args_type[0].is_nullable_or_null() {
            DataType::Nullable(Box::new(DataType::Variant))
        } else {
            DataType::Variant
        };

        Some(Arc::new(Function {
            signature: FunctionSignature {
                name: "to_variant".to_string(),
                args_type: vec![DataType::Generic(0)],
                return_type,
            },
            eval: FunctionEval::Scalar {
                calc_domain: domain_evaluator(|_, args_domain| match &args_domain[0] {
                    domain if variant_encode_may_fail(domain) => FunctionDomain::MayThrow,
                    Domain::Nullable(nullable_domain) => {
                        FunctionDomain::Domain(Domain::Nullable(NullableDomain {
                            has_null: nullable_domain.has_null,
                            value: Some(Box::new(Domain::Undefined)),
                        }))
                    }
                    _ => FunctionDomain::Domain(Domain::Undefined),
                }),
                eval: scalar_evaluator(|args, ctx| match &args[0] {
                    Value::Scalar(scalar) => match scalar {
                        Scalar::Null => Value::Scalar(Scalar::Null),
                        _ => {
                            let mut buf = Vec::new();
                            if let Err(err) = try_cast_scalar_to_variant(
                                scalar.as_ref(),
                                &ctx.func_ctx.tz,
                                &mut buf,
                                None,
                            ) {
                                ctx.set_all_error(err.message());
                                buf = JSONB_NULL.to_vec();
                            }
                            Value::Scalar(Scalar::Variant(buf))
                        }
                    },
                    Value::Column(col) => {
                        let validity = match col {
                            Column::Null { len } => Some(Bitmap::new_constant(false, *len)),
                            Column::Nullable(deref!(nullable_column)) => {
                                Some(nullable_column.validity().clone())
                            }
                            _ => None,
                        };
                        let tz = ctx.func_ctx.tz;
                        let new_col = try_cast_column_to_variants(col, &tz, |row, err| {
                            ctx.set_error(row, err.message())
                        });
                        if let Some(validity) = validity {
                            Value::Column(Column::Variant(new_col).wrap_nullable(Some(validity)))
                        } else {
                            Value::Column(Column::Variant(new_col))
                        }
                    }
                }),
                derive_stat: None,
            },
        }))
    }));
    registry.register_context_dependent(|registry| {
        registry.register_function_factory("to_variant", to_variant);
    });
    registry.register_context_dependent(|registry| {
        registry.register_function_factory("nested_to_variant", nested_to_variant(false));
        registry.register_function_factory("try_nested_to_variant", nested_to_variant(true));
    });

    registry.register_context_dependent(|registry| {
        registry.register_combine_nullable_1_arg::<GenericType<0>, VariantType, _, _>(
            "try_to_variant",
            |_, domain| {
                // Values beyond the JSONB limits become NULL.
                let has_null = variant_encode_may_fail(domain)
                    || match domain {
                        Domain::Nullable(nullable_domain) => nullable_domain.has_null,
                        _ => false,
                    };
                FunctionDomain::Domain(NullableDomain {
                    has_null,
                    value: Some(Box::new(())),
                })
            },
            |val, ctx| match val {
                Value::Scalar(scalar) => match scalar {
                    Scalar::Null => Value::Scalar(None),
                    _ => {
                        let mut buf = Vec::new();
                        match try_cast_scalar_to_variant(
                            scalar.as_ref(),
                            &ctx.func_ctx.tz,
                            &mut buf,
                            None,
                        ) {
                            Ok(()) => Value::Scalar(Some(buf)),
                            Err(_) => Value::Scalar(None),
                        }
                    }
                },
                Value::Column(col) => {
                    let validity = match col {
                        Column::Null { len } => Bitmap::new_constant(false, len),
                        Column::Nullable(deref!(ref nullable_column)) => {
                            nullable_column.validity().clone()
                        }
                        _ => Bitmap::new_constant(true, col.len()),
                    };
                    // Values beyond the JSONB limits become NULL.
                    let mut failed = Vec::new();
                    let new_col = try_cast_column_to_variants(&col, &ctx.func_ctx.tz, |row, _| {
                        failed.push(row)
                    });
                    let validity = if failed.is_empty() {
                        validity
                    } else {
                        let mut validity: MutableBitmap = validity.iter().collect();
                        for row in failed {
                            validity.set(row, false);
                        }
                        validity.into()
                    };
                    Value::Column(NullableColumn::new(new_col, validity))
                }
            },
        );
    });

    registry.register_combine_nullable_1_arg::<VariantType, BooleanType, _, _>(
        "to_boolean",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<BooleanType>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                if RawJsonb::new(val).is_null().unwrap_or_default() {
                    output.push_null();
                } else {
                    match RawJsonb::new(val).to_bool() {
                        Ok(value) => output.push(value),
                        Err(err) => {
                            output.push_null();
                            return Err(err.to_string());
                        }
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, BooleanType, _, _>(
        "try_to_boolean",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<BooleanType>>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| match RawJsonb::new(v).to_bool() {
                Ok(res) => output.push(res),
                Err(_) => output.push_null(),
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, StringType, _, _>(
        "to_string",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<StringType>>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                let raw_jsonb = RawJsonb::new(val);
                if let Ok(Some(s)) = raw_jsonb.as_str() {
                    output.push(&s);
                } else if raw_jsonb.is_null().unwrap_or_default() {
                    output.push_null();
                } else {
                    let json_str = raw_jsonb.to_string();
                    output.push(&json_str);
                }
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, StringType, _, _>(
        "try_to_string",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<StringType>>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                let raw_jsonb = RawJsonb::new(val);
                if let Ok(Some(s)) = raw_jsonb.as_str() {
                    output.push(&s);
                } else if raw_jsonb.is_null().unwrap_or_default() {
                    output.push_null();
                } else {
                    let json_str = raw_jsonb.to_string();
                    output.push(&json_str);
                }
            },
        ),
    );

    registry.register_context_dependent(|registry| {
        registry.register_combine_nullable_1_arg::<VariantType, DateType, _, _>(
            "to_date",
            |_, _| FunctionDomain::MayThrow,
            try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<DateType>, _>(
                PartialEvalPolicy::SkipInactiveRows,
                |val, output, ctx| {
                    match cast_to_date(
                        val,
                        &ctx.func_ctx.tz,
                        ctx.func_ctx.enable_auto_detect_datetime_format,
                    ) {
                        Ok(Some(date)) => output.push(date),
                        Ok(None) => output.push_null(),
                        Err(err) => {
                            output.push_null();
                            return Err(format!("{}", err));
                        }
                    }
                    Ok(())
                },
            ),
        );

        registry.register_combine_nullable_1_arg::<VariantType, DateType, _, _>(
            "try_to_date",
            |_, _| FunctionDomain::Full,
            vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<DateType>>(
                PartialEvalPolicy::SkipInactiveRows,
                |val, output, ctx| match cast_to_date(
                    val,
                    &ctx.func_ctx.tz,
                    ctx.func_ctx.enable_auto_detect_datetime_format,
                ) {
                    Ok(Some(date)) => output.push(date),
                    _ => output.push_null(),
                },
            ),
        );

        registry.register_combine_nullable_1_arg::<VariantType, TimestampType, _, _>(
            "to_timestamp",
            |_, _| FunctionDomain::MayThrow,
            try_vectorize_with_builder_1_arg_with_policy::<
                VariantType,
                NullableType<TimestampType>,
                _,
            >(PartialEvalPolicy::SkipInactiveRows, |val, output, ctx| {
                match cast_to_timestamp(
                    val,
                    &ctx.func_ctx.tz,
                    ctx.func_ctx.enable_auto_detect_datetime_format,
                ) {
                    Ok(Some(ts)) => output.push(ts),
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(format!("{}", err));
                    }
                }
                Ok(())
            }),
        );

        registry.register_combine_nullable_1_arg::<VariantType, TimestampType, _, _>(
            "try_to_timestamp",
            |_, _| FunctionDomain::Full,
            vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<TimestampType>>(
                PartialEvalPolicy::SkipInactiveRows,
                |val, output, ctx| match cast_to_timestamp(
                    val,
                    &ctx.func_ctx.tz,
                    ctx.func_ctx.enable_auto_detect_datetime_format,
                ) {
                    Ok(Some(ts)) => output.push(ts),
                    _ => output.push_null(),
                },
            ),
        );

        registry.register_combine_nullable_1_arg::<VariantType, TimestampTzType, _, _>(
            "to_timestamp_tz",
            |_, _| FunctionDomain::MayThrow,
            try_vectorize_with_builder_1_arg_with_policy::<
                VariantType,
                NullableType<TimestampTzType>,
                _,
            >(PartialEvalPolicy::SkipInactiveRows, |val, output, ctx| {
                match cast_to_timestamp_tz(
                    val,
                    &ctx.func_ctx.tz,
                    ctx.func_ctx.enable_auto_detect_datetime_format,
                ) {
                    Ok(Some(ts)) => output.push(ts),
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(format!("{}", err));
                    }
                }
                Ok(())
            }),
        );

        registry.register_combine_nullable_1_arg::<VariantType, TimestampTzType, _, _>(
            "try_to_timestamp_tz",
            |_, _| FunctionDomain::Full,
            vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<TimestampTzType>>(
                PartialEvalPolicy::SkipInactiveRows,
                |val, output, ctx| match cast_to_timestamp_tz(
                    val,
                    &ctx.func_ctx.tz,
                    ctx.func_ctx.enable_auto_detect_datetime_format,
                ) {
                    Ok(Some(ts)) => output.push(ts),
                    _ => output.push_null(),
                },
            ),
        );
    });

    for dest_type in ALL_NUMERICS_TYPES {
        with_number_mapped_type!(|NUM_TYPE| match dest_type {
            NumberDataType::NUM_TYPE => {
                let name = format!("to_{dest_type}").to_lowercase();
                registry
                    .register_combine_nullable_1_arg::<VariantType, NumberType<NUM_TYPE>, _, _>(
                        &name,
                        |_, _| FunctionDomain::MayThrow,
                        try_vectorize_with_builder_1_arg_with_policy::<
                            VariantType,
                            NullableType<NumberType<NUM_TYPE>>,
                            _,
                        >(
                            PartialEvalPolicy::SkipInactiveRows,
                            move |val, output, _| {
                                if RawJsonb::new(val).is_null().unwrap_or_default() {
                                    output.push_null();
                                    return Ok(());
                                }
                                type Native = <NUM_TYPE as Number>::Native;
                                let value: Option<Native> = if dest_type.is_float() {
                                    RawJsonb::new(val)
                                        .to_f64()
                                        .ok()
                                        .and_then(num_traits::cast::cast)
                                } else if dest_type.is_signed() {
                                    RawJsonb::new(val)
                                        .to_i64()
                                        .ok()
                                        .and_then(num_traits::cast::cast)
                                } else {
                                    RawJsonb::new(val)
                                        .to_u64()
                                        .ok()
                                        .and_then(num_traits::cast::cast)
                                };
                                match value {
                                    Some(value) => output.push(value.into()),
                                    None => {
                                        output.push(NUM_TYPE::default());
                                        return Err(format!("unable to cast to type {dest_type}",));
                                    }
                                }
                                Ok(())
                            },
                        ),
                    );

                let name = format!("try_to_{dest_type}").to_lowercase();
                registry
                    .register_combine_nullable_1_arg::<VariantType, NumberType<NUM_TYPE>, _, _>(
                        &name,
                        |_, _| FunctionDomain::Full,
                        vectorize_with_builder_1_arg_with_policy::<
                            VariantType,
                            NullableType<NumberType<NUM_TYPE>>,
                        >(
                            PartialEvalPolicy::SkipInactiveRows,
                            move |v, output, _| {
                                if dest_type.is_float() {
                                    if let Ok(value) = RawJsonb::new(v).to_f64() {
                                        if let Some(new_value) = num_traits::cast::cast(value) {
                                            output.push(new_value);
                                        } else {
                                            output.push_null();
                                        }
                                    } else {
                                        output.push_null();
                                    }
                                } else if dest_type.is_signed() {
                                    if let Ok(value) = RawJsonb::new(v).to_i64() {
                                        if let Some(new_value) = num_traits::cast::cast(value) {
                                            output.push(new_value);
                                        } else {
                                            output.push_null();
                                        }
                                    } else {
                                        output.push_null();
                                    }
                                } else {
                                    if let Ok(value) = RawJsonb::new(v).to_u64() {
                                        if let Some(new_value) = num_traits::cast::cast(value) {
                                            output.push(new_value);
                                        } else {
                                            output.push_null();
                                        }
                                    } else {
                                        output.push_null();
                                    }
                                }
                            },
                        ),
                    );
            }
        });
    }

    registry.register_combine_nullable_1_arg::<VariantType, IntervalType, _, _>(
        "to_interval",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<IntervalType>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                match cast_to_interval(val) {
                    Ok(Some(interval)) => output.push(months_days_micros::new(
                        interval.months,
                        interval.days,
                        interval.micros,
                    )),
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push_null();
                        return Err(format!("{}", err));
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, IntervalType, _, _>(
        "try_to_interval",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<IntervalType>>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| match cast_to_interval(val) {
                Ok(Some(interval)) => output.push(months_days_micros::new(
                    interval.months,
                    interval.days,
                    interval.micros,
                )),
                _ => output.push_null(),
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, BinaryType, _, _>(
        "to_binary",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<BinaryType>, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                match cast_to_binary(val) {
                    Ok(Some(bin)) => output.push(&bin),
                    Ok(None) => output.push_null(),
                    Err(err) => {
                        output.push(&[]);
                        return Err(format!("{}", err));
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_combine_nullable_1_arg::<VariantType, BinaryType, _, _>(
        "try_to_binary",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg_with_policy::<VariantType, NullableType<BinaryType>>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| match cast_to_binary(val) {
                Ok(Some(bin)) => output.push(&bin),
                _ => output.push_null(),
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, StringType, _>(
        "json_pretty",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg_with_policy::<VariantType, StringType>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                let s = RawJsonb::new(val).to_pretty_string();
                output.put_str(&s);
                output.commit_row();
            },
        ),
    );

    // Unlike `to_string`, a JSON string keeps its quotes and a JSON null is
    // the text `null`. `parse_json` reads the result back as the same value
    // for JSON values. A date, timestamp, interval or binary value is written
    // as a JSON string, so it reads back as that string.
    registry.register_passthrough_nullable_1_arg::<VariantType, StringType, _>(
        "to_json",
        |_, _| FunctionDomain::Full,
        vectorize_with_builder_1_arg_with_policy::<VariantType, StringType>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                output.put_str(&RawJsonb::new(val).to_string());
                output.commit_row();
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg(
        "json_strip_nulls",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_1_arg::<VariantType, VariantType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                let owned_jsonb = RawJsonb::new(val)
                    .strip_nulls()
                    .map_err(|err| err.to_string())?;
                output.put_slice(owned_jsonb.as_ref());
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_2_arg(
        "concat",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_2_arg::<VariantType, VariantType, VariantType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |left, right, output, _| {
                let left_val = RawJsonb::new(left);
                let right_val = RawJsonb::new(right);
                let owned_jsonb = left_val.concat(&right_val).map_err(|err| err.to_string())?;
                output.put_slice(owned_jsonb.as_ref());
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_2_arg(
        "minus",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_2_arg::<VariantType, Int32Type, VariantType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, index, output, _| {
                let owned_jsonb = RawJsonb::new(val)
                    .delete_by_index(index)
                    .map_err(|err| err.to_string())?;
                output.put_slice(owned_jsonb.as_ref());
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_2_arg(
        "minus",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_2_arg::<VariantType, StringType, VariantType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, name, output, _| {
                let owned_jsonb = RawJsonb::new(val)
                    .delete_by_name(name)
                    .map_err(|err| err.to_string())?;
                output.put_slice(owned_jsonb.as_ref());
                Ok(())
            },
        ),
    );

    registry
        .register_passthrough_nullable_3_arg::<VariantType, Int32Type, VariantType, VariantType, _, _>(
            "array_insert",
            |_, _, _, _| FunctionDomain::MayThrow,
            try_vectorize_with_row_builder_3_arg::<VariantType, Int32Type, VariantType, VariantType, String>(PartialEvalPolicy::SkipInactiveRows,
                |val, pos, new_val, output, _| {
                    let new_value = RawJsonb::new(new_val);
                    let owned_jsonb = RawJsonb::new(val).array_insert(pos, &new_value).map_err(|err| err.to_string())?;
                    output.put_slice(owned_jsonb.as_ref());
                    Ok(())
                },
            ),
        );

    registry.register_passthrough_nullable_1_arg::<VariantType, VariantType, _>(
        "array_distinct",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_1_arg::<VariantType, VariantType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                let owned_jsonb = RawJsonb::new(val)
                    .array_distinct()
                    .map_err(|err| err.to_string())?;
                output.put_slice(owned_jsonb.as_ref());
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_2_arg::<VariantType, VariantType, VariantType, _, _>(
        "array_intersection",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_2_arg::<VariantType, VariantType, VariantType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |left, right, output, _| {
                let left_val = RawJsonb::new(left);
                let right_val = RawJsonb::new(right);
                let owned_jsonb = left_val
                    .array_intersection(&right_val)
                    .map_err(|err| err.to_string())?;
                output.put_slice(owned_jsonb.as_ref());
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_2_arg::<VariantType, VariantType, VariantType, _, _>(
        "array_except",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_2_arg::<VariantType, VariantType, VariantType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |left, right, output, _| {
                let left_val = RawJsonb::new(left);
                let right_val = RawJsonb::new(right);
                let owned_jsonb = left_val
                    .array_except(&right_val)
                    .map_err(|err| err.to_string())?;
                output.put_slice(owned_jsonb.as_ref());
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_2_arg::<VariantType, VariantType, BooleanType, _, _>(
        "array_overlap",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<VariantType, VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |left, right, output, _| {
                let left_val = RawJsonb::new(left);
                let right_val = RawJsonb::new(right);
                match left_val.array_overlap(&right_val) {
                    Ok(res) => {
                        output.push(res);
                    }
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_context_dependent(|registry| {
        registry
            .register_passthrough_nullable_2_arg::<VariantType, GenericType<0>, BooleanType, _, _>(
                "contains",
                |_, _, _| FunctionDomain::MayThrow,
                try_vectorize_with_builder_2_arg_with_policy::<
                    VariantType,
                    GenericType<0>,
                    BooleanType,
                    String,
                >(
                    PartialEvalPolicy::SkipInactiveRows,
                    |val, item, output, ctx| {
                        let array_val = RawJsonb::new(val);
                        let mut item_buf = vec![];
                        if let Err(err) = try_cast_scalar_to_variant(
                            item.clone(),
                            &ctx.func_ctx.tz,
                            &mut item_buf,
                            None,
                        ) {
                            output.push(false);
                            return Err(err.message());
                        }
                        let item_val = OwnedJsonb::new(item_buf);
                        let result = array_val.array_values().map(|vals_opt| {
                            vals_opt
                                .unwrap_or(vec![array_val.to_owned()])
                                .iter()
                                .any(|val| val.eq(&item_val))
                        });
                        output.push(*result.as_ref().unwrap_or(&false));
                        result.map(|_| ()).map_err(|err| err.to_string())
                    },
                ),
            );
    });

    registry.register_passthrough_nullable_2_arg::<VariantType, Int64Type, VariantType, _, _>(
        "slice",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_2_arg::<VariantType, Int64Type, VariantType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, start, output, _| {
                let array_val = RawJsonb::new(val);
                let vals = match array_val.array_values().map_err(|err| err.to_string())? {
                    Some(vals) => {
                        let start = if start >= 0 {
                            start as usize
                        } else {
                            let start = vals.len() as i64 + start;
                            if start >= 0 { start as usize } else { 0 }
                        };
                        let mut new_vals = vec![];
                        for (i, val) in vals.into_iter().enumerate() {
                            if i >= start {
                                new_vals.push(val);
                            }
                        }
                        new_vals
                    }
                    None => {
                        vec![]
                    }
                };
                let owned_jsonb = OwnedJsonb::build_array(vals.iter().map(|v| v.as_raw()))
                    .map_err(|err| err.to_string())?;
                output.put_slice(owned_jsonb.as_ref());
                Ok(())
            },
        ),
    );

    registry
        .register_passthrough_nullable_3_arg::<VariantType, Int64Type, Int64Type, VariantType, _, _>(
            "slice",
            |_, _, _, _| FunctionDomain::MayThrow,
            try_vectorize_with_row_builder_3_arg::<VariantType, Int64Type, Int64Type, VariantType, String>(PartialEvalPolicy::SkipInactiveRows,
                |val, start, end, output, _| {
                    let array_val = RawJsonb::new(val);
                    let vals = match array_val.array_values().map_err(|err| err.to_string())? {
                        Some(vals) => {
                            let start = if start >= 0 {
                                start as usize
                            } else {
                                let start = vals.len() as i64 + start;
                                if start >= 0 { start as usize } else { 0 }
                            };
                            let end = if end >= 0 {
                                end as usize
                            } else {
                                let end = vals.len() as i64 + end;
                                if end >= 0 { end as usize } else { 0 }
                            };
                            let mut new_vals = vec![];
                            for (i, val) in vals.into_iter().enumerate() {
                                if i >= start && i < end {
                                    new_vals.push(val);
                                }
                            }
                            new_vals
                        }
                        None => {
                            vec![]
                        }
                    };
                    let owned_jsonb = OwnedJsonb::build_array(vals.iter().map(|v| v.as_raw())).map_err(|err| err.to_string())?;
                    output.put_slice(owned_jsonb.as_ref());
                    Ok(())
                },
            ),
        );

    registry.register_2_arg_core::<NullType, GenericType<0>, NullType, _, _>(
        "array_indexof",
        |_, _, _| FunctionDomain::Full,
        |_, _, _| Value::Scalar(()),
    );

    registry.register_context_dependent(|registry| {
        registry.register_combine_nullable_2_arg::<VariantType, GenericType<0>, UInt64Type, _, _>(
            "array_indexof",
            |_, _, _| FunctionDomain::MayThrow,
            try_vectorize_with_builder_2_arg_with_policy::<
                VariantType,
                GenericType<0>,
                NullableType<UInt64Type>,
                _,
            >(
                PartialEvalPolicy::SkipInactiveRows,
                |val, item, output, ctx| {
                    let array_val = RawJsonb::new(val);
                    let mut item_buf = vec![];
                    if let Err(err) = try_cast_scalar_to_variant(
                        item.clone(),
                        &ctx.func_ctx.tz,
                        &mut item_buf,
                        None,
                    ) {
                        output.push_null();
                        return Err(err.message());
                    }
                    let item_val = OwnedJsonb::new(item_buf);
                    let result = array_val.array_values().map(|vals_opt| {
                        vals_opt.and_then(|vals| vals.iter().position(|val| val.eq(&item_val)))
                    });
                    match &result {
                        Ok(Some(i)) => output.push(*i as u64),
                        _ => output.push_null(),
                    }
                    result.map(|_| ()).map_err(|err| err.to_string())
                },
            ),
        );
    });

    registry.register_context_dependent(|registry| {
        registry
            .register_passthrough_nullable_2_arg::<VariantType, GenericType<0>, VariantType, _, _>(
                "array_remove",
                |_, _, _| FunctionDomain::MayThrow,
                try_vectorize_with_row_builder_2_arg::<
                    VariantType,
                    GenericType<0>,
                    VariantType,
                    String,
                >(
                    PartialEvalPolicy::SkipInactiveRows,
                    |val, item, output, ctx| {
                        let array_val = RawJsonb::new(val);
                        let mut item_buf = vec![];
                        try_cast_scalar_to_variant(
                            item.clone(),
                            &ctx.func_ctx.tz,
                            &mut item_buf,
                            None,
                        )
                        .map_err(|err| err.message())?;
                        let item_val = OwnedJsonb::new(item_buf);
                        let vals_opt = array_val.array_values().map_err(|err| err.to_string())?;
                        let vals = vals_opt.unwrap_or(vec![array_val.to_owned()]);
                        let mut new_vals = vec![];
                        for val in vals.into_iter() {
                            if !val.eq(&item_val) {
                                new_vals.push(val);
                            }
                        }
                        let owned_jsonb =
                            OwnedJsonb::build_array(new_vals.iter().map(|v| v.as_raw()))
                                .map_err(|err| err.to_string())?;
                        output.put_slice(owned_jsonb.as_ref());
                        Ok(())
                    },
                ),
            );
    });

    registry.register_passthrough_nullable_2_arg::<VariantType, VariantType, VariantType, _, _>(
        "array_concat",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_2_arg::<VariantType, VariantType, VariantType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |left, right, output, _| {
                let left_val = RawJsonb::new(left);
                let right_val = RawJsonb::new(right);
                let build_array = || {
                    let mut new_vals = left_val
                        .array_values()
                        .map(|vals_opt| vals_opt.unwrap_or(vec![left_val.to_owned()]))?;
                    let mut right_vals = right_val
                        .array_values()
                        .map(|vals_opt| vals_opt.unwrap_or(vec![right_val.to_owned()]))?;
                    new_vals.append(&mut right_vals);
                    OwnedJsonb::build_array(new_vals.iter().map(|v| v.as_raw()))
                };

                let owned_jsonb = build_array().map_err(|err| err.to_string())?;
                output.put_slice(owned_jsonb.as_ref());
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, VariantType, _>(
        "array_remove_first",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_1_arg::<VariantType, VariantType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                let val = RawJsonb::new(val);
                let vals_opt = val.array_values().map_err(|err| err.to_string())?;
                let vals = vals_opt.unwrap_or_default();
                let owned_jsonb = OwnedJsonb::build_array(vals.iter().skip(1).map(|v| v.as_raw()))
                    .map_err(|err| err.to_string())?;
                output.put_slice(owned_jsonb.as_ref());
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, VariantType, _>(
        "array_remove_last",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_1_arg::<VariantType, VariantType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                let val = RawJsonb::new(val);
                let vals_opt = val.array_values().map_err(|err| err.to_string())?;
                let mut vals = vals_opt.unwrap_or_default();
                let _ = vals.pop();
                let owned_jsonb = OwnedJsonb::build_array(vals.iter().map(|v| v.as_raw()))
                    .map_err(|err| err.to_string())?;
                output.put_slice(owned_jsonb.as_ref());
                Ok(())
            },
        ),
    );

    registry.register_context_dependent(|registry| {
        registry
            .register_2_arg_core::<GenericType<0>, NullableType<VariantType>, VariantType, _, _>(
                "array_prepend",
                |_, _, _| FunctionDomain::MayThrow,
                try_vectorize_with_row_builder_2_arg::<
                    GenericType<0>,
                    NullableType<VariantType>,
                    VariantType,
                    String,
                >(PartialEvalPolicy::EvaluateAll, |item, arr, output, ctx| {
                    let mut item_buf = vec![];
                    try_cast_scalar_to_variant(item.clone(), &ctx.func_ctx.tz, &mut item_buf, None)
                        .map_err(|err| err.message())?;
                    let item_val = OwnedJsonb::new(item_buf);
                    let new_vals = if let Some(arr) = arr {
                        let array_val = RawJsonb::new(arr);
                        let vals_opt = array_val.array_values().map_err(|err| err.to_string())?;
                        let mut vals = vals_opt.unwrap_or(vec![array_val.to_owned()]);
                        let mut new_vals = Vec::with_capacity(vals.len() + 1);
                        new_vals.push(item_val);
                        new_vals.append(&mut vals);
                        new_vals
                    } else {
                        vec![item_val]
                    };

                    let owned_jsonb = OwnedJsonb::build_array(new_vals.iter().map(|v| v.as_raw()))
                        .map_err(|err| err.to_string())?;
                    output.put_slice(owned_jsonb.as_ref());
                    Ok(())
                }),
            );
    });

    registry.register_context_dependent(|registry| {
        registry
            .register_2_arg_core::<NullableType<VariantType>, GenericType<0>, VariantType, _, _>(
                "array_append",
                |_, _, _| FunctionDomain::MayThrow,
                try_vectorize_with_row_builder_2_arg::<
                    NullableType<VariantType>,
                    GenericType<0>,
                    VariantType,
                    String,
                >(PartialEvalPolicy::EvaluateAll, |arr, item, output, ctx| {
                    let mut item_buf = vec![];
                    try_cast_scalar_to_variant(item.clone(), &ctx.func_ctx.tz, &mut item_buf, None)
                        .map_err(|err| err.message())?;
                    let item_val = OwnedJsonb::new(item_buf);
                    let new_vals = if let Some(arr) = arr {
                        let array_val = RawJsonb::new(arr);
                        let vals_opt = array_val.array_values().map_err(|err| err.to_string())?;
                        let mut new_vals = vals_opt.unwrap_or(vec![array_val.to_owned()]);
                        new_vals.push(item_val);
                        new_vals
                    } else {
                        vec![item_val]
                    };

                    let owned_jsonb = OwnedJsonb::build_array(new_vals.iter().map(|v| v.as_raw()))
                        .map_err(|err| err.to_string())?;
                    output.put_slice(owned_jsonb.as_ref());
                    Ok(())
                }),
            );
    });

    registry.register_passthrough_nullable_1_arg::<VariantType, VariantType, _>(
        "array_compact",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_1_arg::<VariantType, VariantType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                let val = RawJsonb::new(val);
                match val.array_values().map_err(|err| err.to_string())? {
                    Some(vals) => {
                        let mut new_vals = Vec::new();
                        for val in vals.into_iter() {
                            let raw_val = val.as_raw();
                            if matches!(raw_val.is_null(), Ok(true)) {
                                continue;
                            }
                            new_vals.push(val);
                        }
                        let owned_jsonb =
                            OwnedJsonb::build_array(new_vals.iter().map(|v| v.as_raw()))
                                .map_err(|err| err.to_string())?;
                        output.put_slice(owned_jsonb.as_ref());
                    }
                    None => {
                        return Err("Input argument ARRAY_COMPACT is not an array".to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, UInt64Type, _>(
        "array_unique",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<VariantType, UInt64Type, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                let val = RawJsonb::new(val);
                match val.array_values() {
                    Ok(Some(vals)) => {
                        let mut set = BTreeSet::new();
                        for val in vals.into_iter() {
                            set.insert(val);
                        }
                        output.push(set.len() as u64);
                    }
                    Ok(None) => {
                        output.push(1);
                    }
                    Err(err) => {
                        output.push(0);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, VariantType, _>(
        "array_flatten",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_1_arg::<VariantType, VariantType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                let val = RawJsonb::new(val);
                match val.array_values().map_err(|err| err.to_string())? {
                    Some(vals) => {
                        let mut new_vals = Vec::new();
                        for val in vals.into_iter() {
                            let raw_val = val.as_raw();
                            match raw_val.array_values().map_err(|err| err.to_string())? {
                                Some(inner_vals) => {
                                    for inner_val in inner_vals.into_iter() {
                                        new_vals.push(inner_val);
                                    }
                                }
                                None => {
                                    return Err(
                                        "Input argument ARRAY_FLATTEN is not an array of arrays"
                                            .to_string(),
                                    );
                                }
                            }
                        }
                        let owned_jsonb =
                            OwnedJsonb::build_array(new_vals.iter().map(|v| v.as_raw()))
                                .map_err(|err| err.to_string())?;
                        output.put_slice(owned_jsonb.as_ref());
                    }
                    None => {
                        return Err(
                            "Input argument ARRAY_FLATTEN is not an array of arrays".to_string()
                        );
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg::<VariantType, VariantType, _>(
        "array_reverse",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_1_arg::<VariantType, VariantType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |val, output, _| {
                let val = RawJsonb::new(val);
                let vals_opt = val.array_values().map_err(|err| err.to_string())?;
                let vals = vals_opt.unwrap_or(vec![val.to_owned()]);
                let owned_jsonb = OwnedJsonb::build_array(vals.iter().rev().map(|v| v.as_raw()))
                    .map_err(|err| err.to_string())?;
                output.put_slice(owned_jsonb.as_ref());
                Ok(())
            },
        ),
    );

    let delete_by_keypath = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        if args_type.len() != 2 {
            return None;
        }
        if (args_type[0].remove_nullable() != DataType::Variant && args_type[0] != DataType::Null)
            || (args_type[1].remove_nullable() != DataType::String
                && args_type[1] != DataType::Null)
        {
            return None;
        }
        Some(Arc::new(Function {
            signature: FunctionSignature {
                name: "delete_by_keypath".to_string(),
                args_type: args_type.to_vec(),
                return_type: DataType::Nullable(Box::new(DataType::Variant)),
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::MayThrow),
                eval: Box::new(delete_by_keypath_fn),
                derive_stat: None,
            },
        }))
    }));
    registry.register_function_factory("delete_by_keypath", delete_by_keypath);

    registry.register_passthrough_nullable_1_arg(
        "json_typeof",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_1_arg::<VariantType, StringType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                let result = RawJsonb::new(v).type_of().map_err(|err| err.to_string())?;
                output.put_str(result);
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_1_arg(
        "typeof",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_row_builder_1_arg::<VariantType, StringType, String>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, output, _| {
                let result = RawJsonb::new(v).type_of().map_err(|err| err.to_string())?;
                output.put_str(result);
                Ok(())
            },
        ),
    );

    let object_construct = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        Some(Arc::new(Function {
            signature: FunctionSignature {
                name: "object_construct".to_string(),
                args_type: (0..args_type.len()).map(DataType::Generic).collect(),
                return_type: DataType::Variant,
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::MayThrow),
                eval: Box::new(object_construct_fn),
                derive_stat: None,
            },
        }))
    }));
    registry.register_context_dependent(|registry| {
        registry.register_function_factory("object_construct", object_construct);
    });

    let try_object_construct = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        let f = Function {
            signature: FunctionSignature {
                name: "try_object_construct".to_string(),
                args_type: (0..args_type.len()).map(DataType::Generic).collect(),
                return_type: DataType::Variant,
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::Full),
                eval: Box::new(object_construct_fn),
                derive_stat: None,
            },
        };
        Some(Arc::new(f.error_to_null()))
    }));
    registry.register_context_dependent(|registry| {
        registry.register_function_factory("try_object_construct", try_object_construct);
    });

    let json_object_keep_null = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        Some(Arc::new(Function {
            signature: FunctionSignature {
                name: "object_construct_keep_null".to_string(),
                args_type: (0..args_type.len()).map(DataType::Generic).collect(),
                return_type: DataType::Variant,
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::MayThrow),
                eval: Box::new(object_construct_keep_null_fn),
                derive_stat: None,
            },
        }))
    }));
    registry.register_context_dependent(|registry| {
        registry.register_function_factory("object_construct_keep_null", json_object_keep_null);
    });

    let try_object_construct_keep_null = FunctionFactory::Closure(Box::new(|_, args_type| {
        let f = Function {
            signature: FunctionSignature {
                name: "try_object_construct_keep_null".to_string(),
                args_type: (0..args_type.len()).map(DataType::Generic).collect(),
                return_type: DataType::Variant,
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::Full),
                eval: Box::new(object_construct_keep_null_fn),
                derive_stat: None,
            },
        };
        Some(Arc::new(f.error_to_null()))
    }));
    registry.register_context_dependent(|registry| {
        registry.register_function_factory(
            "try_object_construct_keep_null",
            try_object_construct_keep_null,
        );
    });

    let array_construct = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        Some(Arc::new(Function {
            signature: FunctionSignature {
                name: "array_construct".to_string(),
                args_type: (0..args_type.len()).map(DataType::Generic).collect(),
                return_type: DataType::Variant,
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::MayThrow),
                eval: Box::new(array_construct_fn),
                derive_stat: None,
            },
        }))
    }));
    registry.register_context_dependent(|registry| {
        registry.register_function_factory("array_construct", array_construct);
    });

    registry.register_passthrough_nullable_2_arg(
        "json_contains_in_left",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<VariantType, VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |left, right, output, _| {
                let left_val = RawJsonb::new(left);
                let right_val = RawJsonb::new(right);
                match left_val.contains(&right_val) {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_2_arg(
        "json_contains_in_right",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<VariantType, VariantType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |left, right, output, _| {
                let left_val = RawJsonb::new(left);
                let right_val = RawJsonb::new(right);
                match right_val.contains(&left_val) {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    registry.register_passthrough_nullable_2_arg(
        "json_exists_any_keys",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<
            VariantType,
            ArrayType<StringType>,
            BooleanType,
            _,
        >(PartialEvalPolicy::SkipInactiveRows, |v, keys, output, _| {
            match RawJsonb::new(v).exists_any_keys(keys.iter()) {
                Ok(res) => output.push(res),
                Err(err) => {
                    output.push(false);
                    return Err(err.to_string());
                }
            }
            Ok(())
        }),
    );

    registry.register_passthrough_nullable_2_arg(
        "json_exists_all_keys",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<
            VariantType,
            ArrayType<StringType>,
            BooleanType,
            _,
        >(PartialEvalPolicy::SkipInactiveRows, |v, keys, output, _| {
            match RawJsonb::new(v).exists_all_keys(keys.iter()) {
                Ok(res) => output.push(res),
                Err(err) => {
                    output.push(false);
                    return Err(err.to_string());
                }
            }
            Ok(())
        }),
    );

    registry.register_passthrough_nullable_2_arg(
        "json_exists_key",
        |_, _, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_2_arg_with_policy::<VariantType, StringType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |v, key, output, _| {
                match RawJsonb::new(v).exists_all_keys(once(key)) {
                    Ok(res) => output.push(res),
                    Err(err) => {
                        output.push(false);
                        return Err(err.to_string());
                    }
                }
                Ok(())
            },
        ),
    );

    let object_insert = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        if args_type.len() != 3 && args_type.len() != 4 {
            return None;
        }
        if args_type[0].remove_nullable() != DataType::Variant && args_type[0] != DataType::Null {
            return None;
        }
        if args_type.len() == 4
            && args_type[3].remove_nullable() != DataType::Boolean
            && args_type[3] != DataType::Null
        {
            return None;
        }
        let is_nullable = args_type[0].is_nullable_or_null();
        let return_type = if is_nullable {
            DataType::Nullable(Box::new(DataType::Variant))
        } else {
            DataType::Variant
        };
        Some(Arc::new(Function {
            signature: FunctionSignature {
                name: "object_insert".to_string(),
                args_type: args_type.to_vec(),
                return_type,
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::MayThrow),
                eval: scalar_evaluator(move |args, ctx| object_insert_fn(args, ctx, is_nullable)),
                derive_stat: None,
            },
        }))
    }));
    registry.register_context_dependent(|registry| {
        registry.register_function_factory("object_insert", object_insert);
    });

    let object_pick = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        if args_type.len() < 2 {
            return None;
        }
        if args_type[0].remove_nullable() != DataType::Variant && args_type[0] != DataType::Null {
            return None;
        }
        for arg_type in args_type.iter().skip(1) {
            if arg_type.remove_nullable() != DataType::String && *arg_type != DataType::Null {
                return None;
            }
        }
        let is_nullable = args_type[0].is_nullable_or_null();
        let return_type = if is_nullable {
            DataType::Nullable(Box::new(DataType::Variant))
        } else {
            DataType::Variant
        };
        Some(Arc::new(Function {
            signature: FunctionSignature {
                name: "object_pick".to_string(),
                args_type: args_type.to_vec(),
                return_type,
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::MayThrow),
                eval: scalar_evaluator(move |args, ctx| {
                    object_pick_or_delete_fn(args, ctx, true, is_nullable)
                }),
                derive_stat: None,
            },
        }))
    }));
    registry.register_function_factory("object_pick", object_pick);

    let object_delete = FunctionFactory::Closure(Box::new(|_, args_type: &[DataType]| {
        if args_type.len() < 2 {
            return None;
        }
        if args_type[0].remove_nullable() != DataType::Variant && args_type[0] != DataType::Null {
            return None;
        }
        for arg_type in args_type.iter().skip(1) {
            if arg_type.remove_nullable() != DataType::String && *arg_type != DataType::Null {
                return None;
            }
        }
        let is_nullable = args_type[0].is_nullable_or_null();
        let return_type = if is_nullable {
            DataType::Nullable(Box::new(DataType::Variant))
        } else {
            DataType::Variant
        };
        Some(Arc::new(Function {
            signature: FunctionSignature {
                name: "object_delete".to_string(),
                args_type: args_type.to_vec(),
                return_type,
            },
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(FunctionDomain::MayThrow),
                eval: scalar_evaluator(move |args, ctx| {
                    object_pick_or_delete_fn(args, ctx, false, is_nullable)
                }),
                derive_stat: None,
            },
        }))
    }));
    registry.register_function_factory("object_delete", object_delete);

    registry
        .scalar_builder("strip_null_value")
        .function()
        .typed_1_arg::<NullableType<VariantType>, NullableType<VariantType>>()
        .calc_domain(|_, _| FunctionDomain::Full)
        .each_row(|val, _| {
            let v = val?;
            match RawJsonb::new(v).is_null() {
                Ok(true) => None,
                _ => Some(v.to_vec()),
            }
        })
        .register();
}

/// The parse options for the `parameter` argument of `parse_json` and
/// `try_parse_json`: `'s'`, the default, rejects a duplicate object key, and
/// `'d'` keeps the last value of a duplicate key. The parameter must be a
/// constant and is case-sensitive.
///
/// `parameter` is `None` when it is not a constant, and `Some(None)` when it is
/// NULL. It is checked once per call, before any row. An invalid, NULL or
/// non-constant parameter is an error of the whole call, which fails every
/// active row whatever the input, and the default options are returned.
fn parse_json_parameter(
    func_name: &str,
    parameter: Option<Option<&str>>,
    ctx: &mut EvalContext,
) -> ParseOptions {
    let error = match parameter {
        Some(Some("s")) => return ParseOptions::new(),
        Some(Some("d")) => return ParseOptions::new().allow_duplicate_keys(true),
        Some(Some(parameter)) => {
            format!("invalid parameter '{parameter}' to function {func_name}, expected 's' or 'd'")
        }
        Some(None) => {
            format!("invalid parameter NULL to function {func_name}, expected 's' or 'd'")
        }
        None => format!("argument `parameter` to function {func_name} needs to be constant"),
    };
    ctx.set_all_error(error);
    ParseOptions::new()
}

/// Parses JSON text into the row being built in `output`, which the caller commits. A failure
/// is returned, or stored as JSON null when variant checks are disabled.
fn parse_json_text(
    s: &[u8],
    options: ParseOptions,
    output: &mut BinaryColumnBuilder,
    ctx: &EvalContext,
) -> Result<(), jsonb::Error> {
    if let Err(err) = options.parse_owned_jsonb_with_buf(s, &mut output.data) {
        if !ctx.func_ctx.disable_variant_check {
            return Err(err);
        }
        // Store an unparsable value as JSON null: empty bytes are not valid JSONB.
        output.put_slice(JSONB_NULL);
    }
    Ok(())
}

/// `parse_json` of a variant: the value is kept, unless reparsing is enabled. Like
/// `parse_json_text`, the caller commits the row.
fn reparse_variant(
    s: &[u8],
    options: ParseOptions,
    output: &mut BinaryColumnBuilder,
    ctx: &EvalContext,
) -> Result<(), jsonb::Error> {
    if !ctx.func_ctx.enable_parse_json_variant_reparse {
        output.put_slice(s);
        return Ok(());
    }
    // Legacy behavior: variant value may be an invalid JSONB, convert it to string and
    // then parse.
    let val = RawJsonb::new(s).to_string();
    parse_json_text(val.as_bytes(), options, output, ctx)
}

/// Parses JSON text into a row of `output`, or pushes NULL on failure.
fn try_parse_json_text(
    s: &[u8],
    options: ParseOptions,
    output: &mut NullableColumnBuilder<VariantType>,
) {
    match options.parse_owned_jsonb_with_buf(s, &mut output.builder.data) {
        Ok(_) => {
            output.validity.push(true);
            output.builder.commit_row();
        }
        Err(_) => output.push_null(),
    }
}

/// `try_parse_json` of a variant: the value is kept, unless reparsing is
/// enabled.
fn try_reparse_variant(
    s: &[u8],
    options: ParseOptions,
    output: &mut NullableColumnBuilder<VariantType>,
    ctx: &EvalContext,
) {
    if !ctx.func_ctx.enable_parse_json_variant_reparse {
        output.push(s);
        return;
    }
    // Legacy behavior: variant value may be an invalid JSONB, convert it to string and
    // then parse.
    let val = RawJsonb::new(s).to_string();
    try_parse_json_text(val.as_bytes(), options, output);
}

/// Whether encoding a value in `domain` as JSONB can exceed the JSONB limits.
/// Only fixed-size scalars and empty arrays or maps are known to fit. Domains
/// without detail, such as variant, binary or geometry, are assumed to fail.
fn variant_encode_may_fail(domain: &Domain) -> bool {
    match domain {
        Domain::Number(_)
        | Domain::Decimal(_)
        | Domain::Boolean(_)
        | Domain::Timestamp(_)
        | Domain::TimestampTz(_)
        | Domain::TimestampNtz(_)
        | Domain::Date(_)
        | Domain::Interval(_)
        | Domain::Array(None)
        | Domain::Map(None) => false,
        Domain::Nullable(nullable_domain) => nullable_domain
            .value
            .as_ref()
            .is_some_and(|value| variant_encode_may_fail(value)),
        Domain::String(_)
        | Domain::Array(Some(_))
        | Domain::Map(Some(_))
        | Domain::Tuple(_)
        | Domain::Undefined => true,
    }
}

/// Encodes each row of `col` as JSONB. A row whose value exceeds the JSONB
/// limits holds JSON null and is passed to `on_error`.
fn try_cast_column_to_variants(
    col: &Column,
    tz: &Tz,
    mut on_error: impl FnMut(usize, ErrorCode),
) -> BinaryColumn {
    let mut builder = BinaryColumnBuilder::with_capacity(col.len(), 0);
    for (row, scalar) in col.iter().enumerate() {
        if let Err(err) = try_cast_scalar_to_variant(scalar, tz, &mut builder.data, None) {
            builder.put_slice(JSONB_NULL);
            on_error(row, err);
        }
        builder.commit_row();
    }
    builder.build()
}

/// The name and parameters of the function casting a nested value of `table_data_type` to
/// VARIANT with its STRUCT member names, or `None` if the type holds no STRUCT.
///
/// `nested_to_variant(<names>)(x)` (`try_nested_to_variant` for TRY_CAST) is how a cast of a
/// nested table column to VARIANT keeps the member names: the casts only see the positions.
/// The parameters are the member names of every STRUCT of the type, in the order a depth-first
/// walk meets them. A NULL value is a NULL VARIANT.
pub fn nested_to_variant_function(
    table_data_type: &TableDataType,
    is_try: bool,
) -> Option<(&'static str, Vec<Scalar>)> {
    if !table_type_contains_tuple(table_data_type) {
        return None;
    }
    let mut names = vec![];
    collect_tuple_names(table_data_type, &mut names);
    let name = if is_try {
        "try_nested_to_variant"
    } else {
        "nested_to_variant"
    };
    Some((name, names))
}

fn table_type_contains_tuple(table_data_type: &TableDataType) -> bool {
    match table_data_type {
        TableDataType::Tuple { .. } => true,
        TableDataType::Nullable(inner) | TableDataType::Array(inner) => {
            table_type_contains_tuple(inner)
        }
        // The entries of a MAP are (key, value) tuples, only a STRUCT value has member names.
        TableDataType::Map(entry) => match entry.as_ref() {
            TableDataType::Tuple { fields_type, .. } => {
                fields_type.iter().any(table_type_contains_tuple)
            }
            _ => false,
        },
        _ => false,
    }
}

fn collect_tuple_names(table_data_type: &TableDataType, names: &mut Vec<Scalar>) {
    match table_data_type {
        TableDataType::Tuple {
            fields_name,
            fields_type,
        } => {
            names.extend(fields_name.iter().cloned().map(Scalar::String));
            for field_type in fields_type {
                collect_tuple_names(field_type, names);
            }
        }
        TableDataType::Nullable(inner)
        | TableDataType::Array(inner)
        | TableDataType::Map(inner) => collect_tuple_names(inner, names),
        _ => {}
    }
}

/// The inverse of [`collect_tuple_names`]: names the STRUCT members of `table_data_type` after
/// `names`. Returns `false` if a name is missing or is not a string.
fn apply_tuple_names<'a>(
    table_data_type: &mut TableDataType,
    names: &mut impl Iterator<Item = &'a Scalar>,
) -> bool {
    match table_data_type {
        TableDataType::Tuple {
            fields_name,
            fields_type,
        } => {
            for field_name in fields_name.iter_mut() {
                let Some(Scalar::String(name)) = names.next() else {
                    return false;
                };
                field_name.clone_from(name);
            }
            fields_type
                .iter_mut()
                .all(|field_type| apply_tuple_names(field_type, names))
        }
        TableDataType::Nullable(inner)
        | TableDataType::Array(inner)
        | TableDataType::Map(inner) => apply_tuple_names(inner, names),
        _ => true,
    }
}

fn nested_to_variant(is_try: bool) -> FunctionFactory {
    FunctionFactory::Closure(Box::new(
        move |params: &[Scalar], args_type: &[DataType]| {
            let [arg_type] = args_type else {
                return None;
            };
            // The parameters can be written by hand in SQL: they have to name every STRUCT
            // member of the argument, no more and no less.
            let mut table_data_type = infer_schema_type(&arg_type.remove_nullable()).ok()?;
            let mut names = params.iter();
            if !table_type_contains_tuple(&table_data_type)
                || !apply_tuple_names(&mut table_data_type, &mut names)
                || names.next().is_some()
            {
                return None;
            }
            let (name, return_type) = if is_try {
                (
                    "try_nested_to_variant",
                    DataType::Nullable(Box::new(DataType::Variant)),
                )
            } else if arg_type.is_nullable_or_null() {
                (
                    "nested_to_variant",
                    DataType::Nullable(Box::new(DataType::Variant)),
                )
            } else {
                ("nested_to_variant", DataType::Variant)
            };
            Some(Arc::new(Function {
                signature: FunctionSignature {
                    name: name.to_string(),
                    args_type: vec![arg_type.clone()],
                    return_type,
                },
                eval: FunctionEval::Scalar {
                    calc_domain: domain_evaluator(move |_, args_domain| {
                        let may_fail = variant_encode_may_fail(&args_domain[0]);
                        match &args_domain[0] {
                            _ if may_fail && !is_try => FunctionDomain::MayThrow,
                            Domain::Nullable(nullable_domain) => {
                                FunctionDomain::Domain(Domain::Nullable(NullableDomain {
                                    has_null: nullable_domain.has_null || may_fail,
                                    value: Some(Box::new(Domain::Undefined)),
                                }))
                            }
                            _ if is_try => {
                                FunctionDomain::Domain(Domain::Nullable(NullableDomain {
                                    has_null: may_fail,
                                    value: Some(Box::new(Domain::Undefined)),
                                }))
                            }
                            _ => FunctionDomain::Domain(Domain::Undefined),
                        }
                    }),
                    eval: scalar_evaluator(move |args, ctx| {
                        eval_nested_to_variant(&args[0], &table_data_type, is_try, ctx)
                    }),
                    derive_stat: None,
                },
            }))
        },
    ))
}

fn eval_nested_to_variant(
    arg: &Value<AnyType>,
    table_data_type: &TableDataType,
    is_try: bool,
    ctx: &mut EvalContext,
) -> Value<AnyType> {
    let tz = ctx.func_ctx.tz;
    match arg {
        Value::Scalar(Scalar::Null) => Value::Scalar(Scalar::Null),
        Value::Scalar(scalar) => {
            let mut buf = Vec::new();
            match try_cast_scalar_to_variant(scalar.as_ref(), &tz, &mut buf, Some(table_data_type))
            {
                Ok(()) => Value::Scalar(Scalar::Variant(buf)),
                Err(_) if is_try => Value::Scalar(Scalar::Null),
                Err(err) => {
                    ctx.set_all_error(err.message());
                    Value::Scalar(Scalar::Variant(JSONB_NULL.to_vec()))
                }
            }
        }
        Value::Column(col) => {
            // NULL rows are written as JSON null by the encoder and masked by the validity.
            let mut failed = vec![];
            let encoded =
                try_cast_nested_column_to_variants(col, table_data_type, &tz, |row, err| {
                    if is_try {
                        failed.push(row);
                    } else {
                        ctx.set_error(row, err.message());
                    }
                });
            let validity = match col {
                Column::Nullable(nullable) => Some(nullable.validity().clone()),
                _ if is_try => Some(Bitmap::new_constant(true, col.len())),
                _ => None,
            };
            let validity = validity.map(|validity| {
                if failed.is_empty() {
                    return validity;
                }
                let mut validity: MutableBitmap = validity.iter().collect();
                for row in failed {
                    validity.set(row, false);
                }
                validity.into()
            });
            let encoded = Column::Variant(encoded);
            Value::Column(match validity {
                Some(validity) => encoded.wrap_nullable(Some(validity)),
                None => encoded,
            })
        }
    }
}

fn array_construct_fn(args: &[Value<AnyType>], ctx: &mut EvalContext) -> Value<AnyType> {
    let (columns, len) = prepare_args_columns(args, ctx);
    let cap = len.unwrap_or(1);
    let mut builder = BinaryColumnBuilder::with_capacity(cap, cap * 50);
    let mut items = Vec::with_capacity(columns.len());

    'rows: for idx in 0..cap {
        items.clear();
        for column in &columns {
            let v = unsafe { column.index_unchecked(idx) };
            let mut val = vec![];
            if let Err(err) = try_cast_scalar_to_variant(v, &ctx.func_ctx.tz, &mut val, None) {
                ctx.set_output_error(len.is_none(), idx, err.message());
                builder.commit_row();
                continue 'rows;
            }
            items.push(val);
        }
        match OwnedJsonb::build_array(items.iter().map(|v| RawJsonb::new(v))) {
            Ok(owned_jsonb) => {
                builder.put_slice(owned_jsonb.as_ref());
            }
            Err(err) => {
                ctx.set_output_error(len.is_none(), idx, &err);
            }
        }
        builder.commit_row();
    }
    match len {
        Some(_) => Value::Column(Column::Variant(builder.build())),
        None => Value::Scalar(Scalar::Variant(builder.build_scalar())),
    }
}

fn object_construct_fn(args: &[Value<AnyType>], ctx: &mut EvalContext) -> Value<AnyType> {
    object_construct_impl_fn(args, ctx, false)
}

fn object_construct_keep_null_fn(args: &[Value<AnyType>], ctx: &mut EvalContext) -> Value<AnyType> {
    object_construct_impl_fn(args, ctx, true)
}

fn object_construct_impl_fn(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    keep_null: bool,
) -> Value<AnyType> {
    let (columns, len) = prepare_args_columns(args, ctx);
    let cap = len.unwrap_or(1);
    let mut builder = BinaryColumnBuilder::with_capacity(cap, cap * 50);
    if columns.len() % 2 != 0 {
        ctx.set_all_error("The number of keys and values must be equal");
        for _ in 0..cap {
            builder.commit_row();
        }
    } else {
        let mut set = HashSet::new();
        let mut kvs = Vec::with_capacity(columns.len() / 2);
        for idx in 0..cap {
            set.clear();
            kvs.clear();
            let mut has_err = false;
            for i in (0..columns.len()).step_by(2) {
                let k = unsafe { columns[i].index_unchecked(idx) };
                if k == ScalarRef::Null {
                    continue;
                }
                let v = unsafe { columns[i + 1].index_unchecked(idx) };
                if v == ScalarRef::Null && !keep_null {
                    continue;
                }
                let key = match k {
                    ScalarRef::String(v) => v,
                    _ => {
                        has_err = true;
                        ctx.set_output_error(len.is_none(), idx, "Key must be a string value");
                        break;
                    }
                };
                if set.contains(&key) {
                    has_err = true;
                    ctx.set_output_error(len.is_none(), idx, "Keys have to be unique");
                    break;
                }
                set.insert(key);
                let mut val = vec![];
                if let Err(err) = try_cast_scalar_to_variant(v, &ctx.func_ctx.tz, &mut val, None) {
                    has_err = true;
                    ctx.set_output_error(len.is_none(), idx, err.message());
                    break;
                }
                kvs.push((key, val));
            }
            if !has_err {
                match OwnedJsonb::build_object(kvs.iter().map(|(k, v)| (k, RawJsonb::new(&v[..]))))
                {
                    Ok(owned_jsonb) => {
                        builder.put_slice(owned_jsonb.as_ref());
                    }
                    Err(err) => {
                        ctx.set_output_error(len.is_none(), idx, &err);
                    }
                }
            }
            builder.commit_row();
        }
    }
    match len {
        Some(_) => Value::Column(Column::Variant(builder.build())),
        None => Value::Scalar(Scalar::Variant(builder.build_scalar())),
    }
}

fn prepare_args_columns(
    args: &[Value<AnyType>],
    ctx: &EvalContext,
) -> (Vec<Column>, Option<usize>) {
    let len_opt = args.iter().find_map(|arg| match arg {
        Value::Column(col) => Some(col.len()),
        _ => None,
    });
    let len = len_opt.unwrap_or(1);
    let mut columns = Vec::with_capacity(args.len());
    for (i, arg) in args.iter().enumerate() {
        let column = match arg {
            Value::Column(column) => column.clone(),
            Value::Scalar(s) => {
                let column_builder = ColumnBuilder::repeat(&s.as_ref(), len, &ctx.generics[i]);
                column_builder.build()
            }
        };
        columns.push(column);
    }
    (columns, len_opt)
}

fn delete_by_keypath_fn(args: &[Value<AnyType>], ctx: &mut EvalContext) -> Value<AnyType> {
    let scalar_keypath = match &args[1] {
        Value::Scalar(Scalar::String(v)) => Some(parse_key_paths(v.as_bytes())),
        _ => None,
    };
    let len_opt = args.iter().find_map(|arg| match arg {
        Value::Column(col) => Some(col.len()),
        _ => None,
    });
    let len = len_opt.unwrap_or(1);

    let mut builder = BinaryColumnBuilder::with_capacity(len, len * 50);
    let mut validity = MutableBitmap::with_capacity(len);

    for idx in 0..len {
        let keypath = match &args[1] {
            Value::Scalar(_) => Cow::Borrowed(&scalar_keypath),
            Value::Column(col) => {
                let scalar = unsafe { col.index_unchecked(idx) };
                let path = match scalar {
                    ScalarRef::String(buf) => Some(parse_key_paths(buf.as_bytes())),
                    _ => None,
                };
                Cow::Owned(path)
            }
        };
        match keypath.as_ref() {
            Some(result) => match result {
                Ok(path) => {
                    let json_row = match &args[0] {
                        Value::Scalar(scalar) => scalar.as_ref(),
                        Value::Column(col) => unsafe { col.index_unchecked(idx) },
                    };
                    match json_row {
                        ScalarRef::Variant(v) => {
                            match RawJsonb::new(v).delete_by_keypath(path.paths.iter()) {
                                Ok(owned_jsonb) => {
                                    validity.push(true);
                                    builder.put_slice(owned_jsonb.as_ref());
                                }
                                Err(err) => {
                                    validity.push(false);
                                    ctx.set_output_error(len_opt.is_none(), idx, &err);
                                }
                            }
                        }
                        _ => validity.push(false),
                    }
                }
                Err(err) => {
                    validity.push(false);
                    ctx.set_output_error(len_opt.is_none(), idx, err);
                }
            },
            None => validity.push(false),
        }
        builder.commit_row();
    }

    let validity: Bitmap = validity.into();

    match len_opt {
        Some(_) => Value::Column(Column::Variant(builder.build())).wrap_nullable(Some(validity)),
        None => {
            if !validity.get_bit(0) {
                Value::Scalar(Scalar::Null)
            } else {
                Value::Scalar(Scalar::Variant(builder.build_scalar()))
            }
        }
    }
}

fn get_by_keypath_fn(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    string_res: bool,
) -> Value<AnyType> {
    let scalar_keypath = match &args[1] {
        Value::Scalar(Scalar::String(v)) => Some(parse_key_paths(v.as_bytes())),
        _ => None,
    };
    let len_opt = args.iter().find_map(|arg| match arg {
        Value::Column(col) => Some(col.len()),
        _ => None,
    });
    let len = len_opt.unwrap_or(1);

    let mut builder = if string_res {
        ColumnBuilder::String(StringColumnBuilder::with_capacity(len))
    } else {
        ColumnBuilder::Variant(BinaryColumnBuilder::with_capacity(len, len * 50))
    };

    let mut validity = MutableBitmap::with_capacity(len);

    for idx in 0..len {
        let keypath = match &args[1] {
            Value::Scalar(_) => Cow::Borrowed(&scalar_keypath),
            Value::Column(col) => {
                let scalar = unsafe { col.index_unchecked(idx) };
                let path = match scalar {
                    ScalarRef::String(buf) => Some(parse_key_paths(buf.as_bytes())),
                    _ => None,
                };
                Cow::Owned(path)
            }
        };

        match keypath.as_ref() {
            Some(result) => match result {
                Ok(path) => {
                    let json_row = match &args[0] {
                        Value::Scalar(scalar) => scalar.as_ref(),
                        Value::Column(col) => unsafe { col.index_unchecked(idx) },
                    };
                    match json_row {
                        ScalarRef::Variant(v) => {
                            match RawJsonb::new(v).get_by_keypath(path.paths.iter()) {
                                Ok(Some(res)) => match &mut builder {
                                    ColumnBuilder::String(builder) => {
                                        let raw_jsonb = res.as_raw();
                                        if raw_jsonb.is_null().unwrap_or_default() {
                                            validity.push(false);
                                        } else if let Ok(Some(s)) = raw_jsonb.as_str() {
                                            builder.put_str(&s);
                                            validity.push(true);
                                        } else {
                                            let json_str = raw_jsonb.to_string();
                                            builder.put_str(&json_str);
                                            validity.push(true);
                                        }
                                    }
                                    ColumnBuilder::Variant(builder) => {
                                        builder.put_slice(res.as_ref());
                                        validity.push(true);
                                    }
                                    _ => unreachable!(),
                                },
                                _ => validity.push(false),
                            }
                        }
                        _ => validity.push(false),
                    }
                }
                Err(err) => {
                    ctx.set_output_error(len_opt.is_none(), idx, err);
                    validity.push(false);
                }
            },
            None => validity.push(false),
        }

        match &mut builder {
            ColumnBuilder::String(builder) => {
                builder.commit_row();
            }
            ColumnBuilder::Variant(builder) => {
                builder.commit_row();
            }
            _ => unreachable!(),
        }
    }

    let builder = ColumnBuilder::Nullable(Box::new(NullableColumnBuilder { builder, validity }));

    match len_opt {
        Some(_) => Value::Column(builder.build()),
        None => Value::Scalar(builder.build_scalar()),
    }
}

fn path_predicate_fn<'a>(
    args: &'a [Value<AnyType>],
    ctx: &'a mut EvalContext,
    is_match: bool,
) -> Value<AnyType> {
    let scalar_jsonpath = match &args[1] {
        Value::Scalar(Scalar::String(v)) => {
            let res = parse_json_path(v.as_bytes()).map_err(|_| format!("Invalid JSON Path '{v}'"));
            Some(res)
        }
        _ => None,
    };

    let len_opt = args.iter().find_map(|arg| match arg {
        Value::Column(col) => Some(col.len()),
        _ => None,
    });
    let len = len_opt.unwrap_or(1);

    let mut output = MutableBitmap::with_capacity(len);
    let mut validity = MutableBitmap::with_capacity(len);

    for idx in 0..len {
        let jsonpath = match &args[1] {
            Value::Scalar(_) => scalar_jsonpath.clone(),
            Value::Column(col) => {
                let scalar = unsafe { col.index_unchecked(idx) };
                match scalar {
                    ScalarRef::String(buf) => {
                        let res = parse_json_path(buf.as_bytes())
                            .map_err(|_| format!("Invalid JSON Path '{buf}'"));
                        Some(res)
                    }
                    _ => None,
                }
            }
        };
        match jsonpath {
            Some(result) => match result {
                Ok(path) => {
                    let json_row = match &args[0] {
                        Value::Scalar(scalar) => scalar.as_ref(),
                        Value::Column(col) => unsafe { col.index_unchecked(idx) },
                    };
                    match json_row {
                        ScalarRef::Variant(v) => {
                            let jsonb = RawJsonb::new(v);
                            if is_match {
                                let res = jsonb.path_match(&path);
                                match res {
                                    Ok(Some(r)) => {
                                        output.push(r);
                                        validity.push(true);
                                    }
                                    Ok(None) => {
                                        output.push(false);
                                        validity.push(false);
                                    }
                                    Err(err) => {
                                        ctx.set_output_error(len_opt.is_none(), output.len(), &err);
                                        output.push(false);
                                        validity.push(false);
                                    }
                                }
                            } else {
                                let res = jsonb.path_exists(&path);
                                match res {
                                    Ok(r) => {
                                        output.push(r);
                                        validity.push(true);
                                    }
                                    Err(err) => {
                                        ctx.set_output_error(len_opt.is_none(), output.len(), &err);
                                        output.push(false);
                                        validity.push(false);
                                    }
                                }
                            }
                        }
                        _ => {
                            output.push(false);
                            validity.push(false);
                        }
                    }
                }
                Err(err) => {
                    ctx.set_output_error(len_opt.is_none(), idx, err);
                    output.push(false);
                    validity.push(false);
                }
            },
            None => {
                output.push(false);
                validity.push(false);
            }
        }
    }

    let validity: Bitmap = validity.into();

    match len_opt {
        Some(_) => Value::Column(Column::Boolean(output.into())).wrap_nullable(Some(validity)),
        None => {
            if !validity.get_bit(0) {
                Value::Scalar(Scalar::Null)
            } else {
                Value::Scalar(Scalar::Boolean(output.get(0)))
            }
        }
    }
}

fn object_insert_fn(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    is_nullable: bool,
) -> Value<AnyType> {
    let len_opt = args.iter().find_map(|arg| match arg {
        Value::Column(col) => Some(col.len()),
        _ => None,
    });
    let len = len_opt.unwrap_or(1);
    let mut validity = MutableBitmap::with_capacity(len);
    let mut builder = BinaryColumnBuilder::with_capacity(len, len * 50);
    for idx in 0..len {
        let value = match &args[0] {
            Value::Scalar(scalar) => scalar.as_ref(),
            Value::Column(col) => unsafe { col.index_unchecked(idx) },
        };
        if value == ScalarRef::Null {
            builder.commit_row();
            validity.push(false);
            continue;
        }
        let v = value.as_variant().unwrap();
        let value = RawJsonb::new(v);
        if !value.is_object().unwrap_or_default() {
            ctx.set_output_error(len_opt.is_none(), idx, "Invalid json object");
            builder.commit_row();
            validity.push(false);
            continue;
        }
        let new_key = match &args[1] {
            Value::Scalar(scalar) => scalar.as_ref(),
            Value::Column(col) => unsafe { col.index_unchecked(idx) },
        };
        let new_val = match &args[2] {
            Value::Scalar(scalar) => scalar.as_ref(),
            Value::Column(col) => unsafe { col.index_unchecked(idx) },
        };
        let update_flag = if args.len() == 4 {
            let v = match &args[3] {
                Value::Scalar(scalar) => scalar.as_ref(),
                Value::Column(col) => unsafe { col.index_unchecked(idx) },
            };
            match v {
                ScalarRef::Boolean(v) => v,
                _ => false,
            }
        } else {
            false
        };
        if new_key == ScalarRef::Null || (!update_flag && new_val == ScalarRef::Null) {
            builder.put(value.as_ref());
            builder.commit_row();
            validity.push(true);
            continue;
        }
        let new_key_str = scalar_ref_to_string(&new_key);
        let res = match new_val {
            ScalarRef::Null => {
                // if update_flag is true and value is NULL, remove the key.
                let mut delete_keys = BTreeSet::new();
                delete_keys.insert(new_key_str.as_str());
                value.object_delete(&delete_keys)
            }
            ScalarRef::Variant(new_val) => {
                let new_val = RawJsonb::new(new_val);
                value.object_insert(&new_key_str, &new_val, update_flag)
            }
            _ => {
                // if the new value is not a json value, cast it to json.
                let mut new_val_buf = vec![];
                match try_cast_scalar_to_variant(
                    new_val.clone(),
                    &ctx.func_ctx.tz,
                    &mut new_val_buf,
                    None,
                ) {
                    Ok(()) => {
                        let new_val = RawJsonb::new(new_val_buf.as_bytes());
                        value.object_insert(&new_key_str, &new_val, update_flag)
                    }
                    Err(err) => Err(jsonb::Error::Message(err.message())),
                }
            }
        };
        match res {
            Ok(owned_jsonb) => {
                validity.push(true);
                builder.put_slice(owned_jsonb.as_ref());
            }
            Err(err) => {
                validity.push(false);
                ctx.set_output_error(len_opt.is_none(), idx, &err);
            }
        }
        builder.commit_row();
    }
    if is_nullable {
        let validity: Bitmap = validity.into();
        match len_opt {
            Some(_) => {
                Value::Column(Column::Variant(builder.build())).wrap_nullable(Some(validity))
            }
            None => {
                if !validity.get_bit(0) {
                    Value::Scalar(Scalar::Null)
                } else {
                    Value::Scalar(Scalar::Variant(builder.build_scalar()))
                }
            }
        }
    } else {
        match len_opt {
            Some(_) => Value::Column(Column::Variant(builder.build())),
            None => Value::Scalar(Scalar::Variant(builder.build_scalar())),
        }
    }
}

fn object_pick_or_delete_fn(
    args: &[Value<AnyType>],
    ctx: &mut EvalContext,
    is_pick: bool,
    is_nullable: bool,
) -> Value<AnyType> {
    let len_opt = args.iter().find_map(|arg| match arg {
        Value::Column(col) => Some(col.len()),
        _ => None,
    });
    let len = len_opt.unwrap_or(1);
    let mut keys = BTreeSet::new();
    let mut validity = MutableBitmap::with_capacity(len);
    let mut builder = BinaryColumnBuilder::with_capacity(len, len * 50);
    for idx in 0..len {
        let value = match &args[0] {
            Value::Scalar(scalar) => scalar.as_ref(),
            Value::Column(col) => unsafe { col.index_unchecked(idx) },
        };
        if value == ScalarRef::Null {
            builder.commit_row();
            validity.push(false);
            continue;
        }
        let v = value.as_variant().unwrap();
        let value = RawJsonb::new(v);
        if !value.is_object().unwrap_or_default() {
            ctx.set_output_error(len_opt.is_none(), idx, "Invalid json object");
            builder.commit_row();
            validity.push(false);
            continue;
        }
        keys.clear();
        for arg in args.iter().skip(1) {
            let key = match &arg {
                Value::Scalar(scalar) => scalar.as_ref(),
                Value::Column(col) => unsafe { col.index_unchecked(idx) },
            };
            if key == ScalarRef::Null {
                continue;
            }
            let key = key.as_string().unwrap();
            keys.insert(*key);
        }
        let res = if is_pick {
            value.object_pick(&keys)
        } else {
            value.object_delete(&keys)
        };
        match res {
            Ok(owned_jsonb) => {
                validity.push(true);
                builder.put_slice(owned_jsonb.as_ref());
            }
            Err(err) => {
                validity.push(false);
                ctx.set_output_error(len_opt.is_none(), idx, &err);
            }
        }
        builder.commit_row();
    }
    if is_nullable {
        let validity: Bitmap = validity.into();
        match len_opt {
            Some(_) => {
                Value::Column(Column::Variant(builder.build())).wrap_nullable(Some(validity))
            }
            None => {
                if !validity.get_bit(0) {
                    Value::Scalar(Scalar::Null)
                } else {
                    Value::Scalar(Scalar::Variant(builder.build_scalar()))
                }
            }
        }
    } else {
        match len_opt {
            Some(_) => Value::Column(Column::Variant(builder.build())),
            None => Value::Scalar(Scalar::Variant(builder.build_scalar())),
        }
    }
}

fn cast_to_date(
    val: &[u8],
    tz: &Tz,
    enable_auto_detect_datetime_format: bool,
) -> Result<Option<i32>, jsonb::Error> {
    let value = jsonb::from_slice(val)?;
    match value {
        JsonbValue::Null => Ok(None),
        JsonbValue::Date(date) => Ok(Some(clamp_date(date.value as i64))),
        JsonbValue::String(s) => parse_date_with_auto(&s, tz, enable_auto_detect_datetime_format)
            .map(Some)
            .map_err(|e| {
                jsonb::Error::Message(format!("unable to cast to type `DATE` {}.", e.message()))
            }),
        _ => Err(jsonb::Error::InvalidJsonType),
    }
}

fn cast_to_timestamp(
    val: &[u8],
    tz: &Tz,
    enable_auto_detect_datetime_format: bool,
) -> Result<Option<i64>, jsonb::Error> {
    let value = jsonb::from_slice(val)?;
    match value {
        JsonbValue::Null => Ok(None),
        JsonbValue::Timestamp(ts) => {
            let mut value = ts.value;
            clamp_timestamp(&mut value);
            Ok(Some(value))
        }
        JsonbValue::String(s) => {
            parse_timestamp_with_auto(&s, tz, enable_auto_detect_datetime_format)
                .map(Some)
                .map_err(|e| {
                    jsonb::Error::Message(format!(
                        "unable to cast to type `TIMESTAMP` {}.",
                        e.message()
                    ))
                })
        }
        _ => Err(jsonb::Error::InvalidJsonType),
    }
}

fn cast_to_timestamp_tz(
    val: &[u8],
    tz: &Tz,
    enable_auto_detect_datetime_format: bool,
) -> Result<Option<timestamp_tz>, jsonb::Error> {
    let value = jsonb::from_slice(val)?;
    match value {
        JsonbValue::Null => Ok(None),
        JsonbValue::TimestampTz(ts) => {
            check_timestamp(ts.value).map_err(jsonb::Error::Message)?;
            Ok(Some(timestamp_tz::new(ts.value, ts.offset)))
        }
        JsonbValue::Timestamp(ts) => {
            // A VARIANT timestamp holds the UTC instant, as TIMESTAMP does, so the cast keeps
            // it and only takes the offset of the session time zone at that instant.
            let mut value = ts.value;
            clamp_timestamp(&mut value);
            let value = check_timestamp(value).map_err(jsonb::Error::Message)?;
            let offset = components_from_timestamp(value, tz).offset_seconds;
            Ok(Some(timestamp_tz::new(value, offset)))
        }
        JsonbValue::String(s) => {
            parse_timestamp_tz_with_auto(&s, tz, enable_auto_detect_datetime_format)
                .map(Some)
                .map_err(|e| {
                    jsonb::Error::Message(format!(
                        "unable to cast to type `TIMESTAMP_TZ` {}.",
                        e.message()
                    ))
                })
        }
        _ => Err(jsonb::Error::InvalidJsonType),
    }
}

fn cast_to_interval(val: &[u8]) -> Result<Option<Interval>, jsonb::Error> {
    let value = jsonb::from_slice(val)?;
    match value {
        JsonbValue::Null => Ok(None),
        JsonbValue::Interval(interval) => Ok(Some(Interval::new(
            interval.months,
            interval.days,
            interval.micros,
        ))),
        JsonbValue::String(s) => string_to_interval(&s)
            .map_err(|e| {
                jsonb::Error::Message(format!(
                    "unable to cast to type `INTERVAL` {}.",
                    e.message()
                ))
            })
            .map(Some),
        _ => Err(jsonb::Error::InvalidJsonType),
    }
}

fn cast_to_binary(val: &[u8]) -> Result<Option<Vec<u8>>, jsonb::Error> {
    let value = jsonb::from_slice(val)?;
    match value {
        JsonbValue::Null => Ok(None),
        JsonbValue::Binary(b) => Ok(Some(b.to_vec())),
        JsonbValue::String(s) => Ok(Some(s.to_string().as_bytes().to_vec())),
        _ => Err(jsonb::Error::InvalidJsonType),
    }
}
