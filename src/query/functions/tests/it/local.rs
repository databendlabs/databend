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

use databend_common_ast::Range;
use databend_common_ast::Span;
use databend_common_exception::Result;
use databend_common_expression::Cast;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::Expr;
use databend_common_expression::FromData;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionID;
use databend_common_expression::Scalar;
use databend_common_expression::Value;
use databend_common_expression::eval_function;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::ALL_NUMERICS_TYPES;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::VectorDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local::LocalFunction;
use databend_common_functions::local::resolve_local_functions;
use databend_common_functions::local_fn;

const INT32: DataType = DataType::Number(NumberDataType::Int32);
const INT64: DataType = DataType::Number(NumberDataType::Int64);
const UINT64: DataType = DataType::Number(NumberDataType::UInt64);
const SPAN: Span = Some(Range { start: 3, end: 7 });

/// Value types, without and with NULL.
fn data_types() -> Vec<DataType> {
    let types = ALL_NUMERICS_TYPES
        .iter()
        .map(|ty| DataType::Number(*ty))
        .chain([
            DataType::String,
            DataType::Boolean,
            DataType::Date,
            DataType::Timestamp,
            DataType::Variant,
            DataType::Bitmap,
            DataType::Decimal(DecimalSize::new_unchecked(10, 2)),
            DataType::Decimal(DecimalSize::new_unchecked(76, 5)),
            DataType::Array(Box::new(INT32)),
            DataType::Tuple(vec![INT32, DataType::String]),
        ])
        .collect::<Vec<_>>();
    let nullable = types
        .iter()
        .map(DataType::wrap_nullable)
        .collect::<Vec<_>>();
    types.into_iter().chain(nullable).collect()
}

fn column(id: usize, data_type: &DataType) -> Expr {
    Expr::ColumnRef(ColumnRef {
        span: None,
        id,
        data_type: data_type.clone(),
        display_name: format!("c{id}"),
    })
}

fn constant(data_type: &DataType) -> Expr {
    Expr::Constant(Constant {
        span: None,
        scalar: Scalar::default_value(data_type),
        data_type: data_type.clone(),
    })
}

fn int64(value: i64) -> Scalar {
    Scalar::Number(value.into())
}

fn number_constant(scalar: Scalar, ty: NumberDataType) -> Expr {
    Expr::Constant(Constant {
        span: None,
        scalar,
        data_type: DataType::Number(ty),
    })
}

/// What a check returns: the expression, or the code, message and span of the error. The
/// backtrace of an error is left out, as it differs with the call path under `RUST_BACKTRACE`.
fn check_outcome(result: Result<Expr>) -> std::result::Result<String, (u16, String, Span)> {
    match result {
        Ok(expr) => Ok(format!("{expr:?}")),
        Err(error) => Err((error.code(), error.message(), error.span())),
    }
}

/// `function` checks the call as `check_function` does: the overload, the casts and the
/// errors alike.
fn assert_as_check_function(function: &LocalFunction, args: Vec<Expr>) {
    assert_checks_as_check_function(function, &[], args);
}

/// [`assert_as_check_function`] with `params`, without and with a span.
fn assert_checks_as_check_function(function: &LocalFunction, params: &[Scalar], args: Vec<Expr>) {
    let types = args.iter().map(Expr::data_type).collect::<Vec<_>>();
    let name = function.name();
    for span in [None, SPAN] {
        let local = match span {
            None => function.check(params, args.clone()),
            span => function.check_with_span(span, params, args.clone()),
        };
        let checked = check_function(span, name, params, args.clone(), &BUILTIN_FUNCTIONS);
        assert_eq!(
            check_outcome(local),
            check_outcome(checked),
            "{name}({params:?}){types:?} at {span:?}"
        );
    }
}

#[test]
fn test_array_contains_decimal_overload() {
    let array = DataType::Array(Box::new(DataType::Number(NumberDataType::UInt8)));
    let decimal = DataType::Decimal(DecimalSize::new_unchecked(15, 2));
    let function = local_fn!("array_contains");
    for left in [constant(&array), column(0, &array)] {
        let args = vec![left, column(1, &decimal)];
        assert_as_check_function(function, args.clone());
        let expr = function.call(args).unwrap();
        let call = expr.as_function_call().unwrap();
        assert_eq!(call.args[1], column(1, &decimal));
        assert_eq!(call.return_type, DataType::Boolean);
    }
}

/// Parity with `check_function` for the temporary `preserve_column` debt in
/// `check_binary_overload_conflicts`; remove entries as those overloads are fixed.
#[test]
fn test_binary_overload_preferences() {
    let index = DataType::Number(NumberDataType::UInt8).wrap_nullable();
    for (function, left, right) in [
        (local_fn!("minus"), DataType::Variant, index.clone()),
        (local_fn!("get"), DataType::Null, index),
    ] {
        let family = BUILTIN_FUNCTIONS.family(function.name());
        let first = family
            .resolve(None, &[], [&left, &right].into_iter())
            .unwrap();
        let bind = |a, b| {
            let args = vec![a, b];
            assert_as_check_function(function, args.clone());
            let Expr::FunctionCall(call) = function.call(args).unwrap() else {
                panic!()
            };
            call
        };
        let both = bind(column(0, &left), column(1, &right));
        assert_eq!(*both.id, first.id);
        assert_eq!(both.return_type, first.signature.return_type);
        assert_eq!(*bind(constant(&left), constant(&right)).id, first.id);
        let mixed = bind(constant(&left), column(1, &right));
        assert_ne!(*mixed.id, first.id, "{}", function.name());
        assert_eq!(mixed.args[1], column(1, &right));
        for name in [family.name(), function.name()] {
            let upper = name.to_ascii_uppercase();
            let args = vec![constant(&left), column(1, &right)];
            let named =
                check_function(None, &upper, &[], args.clone(), &BUILTIN_FUNCTIONS).unwrap();
            assert_eq!(*named.as_function_call().unwrap().id, *mixed.id);
            assert_eq!(named.data_type(), &mixed.return_type);
            assert_eq!(
                LocalFunction::new(function.name()).call(args).unwrap(),
                named
            );
        }
        let cast = Expr::Cast(Cast {
            span: None,
            is_try: false,
            expr: Box::new(column(1, &right)),
            dest_type: right.clone(),
        });
        assert_eq!(*bind(constant(&left), cast).id, first.id);
        match family.name() {
            "minus" => {
                assert_eq!(both.return_type, DataType::Variant.wrap_nullable());
                assert_eq!(
                    mixed.return_type,
                    DataType::Number(NumberDataType::Int16).wrap_nullable()
                );
            }
            "get" => assert_eq!(mixed.return_type, DataType::Null),
            _ => unreachable!(),
        }
    }
}

#[test]
fn test_distance_factory_requires_vector_operand() {
    let null = DataType::Null;
    let vector = DataType::Vector(VectorDataType::Float32(3));
    let result = DataType::Number(NumberDataType::Float32).wrap_nullable();
    for function in [
        local_fn!("cosine_distance"),
        local_fn!("inner_product"),
        local_fn!("l1_distance"),
        local_fn!("l2_distance"),
    ] {
        let candidates = BUILTIN_FUNCTIONS
            .family(function.name())
            .candidates(&[], [&null, &null].into_iter());
        assert!(
            candidates
                .iter()
                .all(|c| matches!(c.0, FunctionID::Builtin { .. }))
        );
        for args in [vec![constant(&null), column(1, &null)], vec![
            column(0, &null),
            constant(&null),
        ]] {
            assert_as_check_function(function, args.clone());
            let checked = function.call(args).unwrap();
            assert_eq!(checked.data_type(), &result);
        }
        for types in [[&vector, &null], [&null, &vector]] {
            let resolved = BUILTIN_FUNCTIONS
                .family(function.name())
                .resolve(None, &[], types.into_iter())
                .unwrap();
            assert!(matches!(resolved.id, FunctionID::Factory { .. }));
            assert_eq!(resolved.signature.return_type, result);
        }
    }
}

#[test]
fn test_check_as_check_function() {
    for ty in &data_types() {
        assert_as_check_function(local_fn!("siphash"), vec![column(0, ty)]);
        assert_as_check_function(local_fn!("to_variant"), vec![column(0, ty)]);
        assert_as_check_function(local_fn!("try_to_variant"), vec![column(0, ty)]);
        assert_as_check_function(local_fn!("is_not_null"), vec![column(0, ty)]);
        assert_as_check_function(local_fn!("not"), vec![column(0, ty)]);
        assert_as_check_function(local_fn!("eq"), vec![column(0, ty), constant(ty)]);
        assert_as_check_function(local_fn!("eq"), vec![column(0, ty), column(1, ty)]);
        assert_as_check_function(local_fn!("if"), vec![
            column(0, &DataType::Boolean),
            column(1, ty),
            constant(ty),
        ]);
    }
    // Arguments that take casts.
    for (lhs, rhs) in [
        (INT32, INT64),
        (INT32.wrap_nullable(), INT32),
        (DataType::String, INT64),
        (DataType::Date, DataType::Timestamp),
        (DataType::Boolean, DataType::Boolean.wrap_nullable()),
        (DataType::Null, INT32),
    ] {
        for function in [local_fn!("eq"), local_fn!("and")] {
            assert_as_check_function(function, vec![column(0, &lhs), column(1, &rhs)]);
            assert_as_check_function(function, vec![column(0, &lhs), constant(&rhs)]);
        }
    }
    for source in [DataType::Variant, DataType::Variant.wrap_nullable()] {
        assert_as_check_function(local_fn!("get_by_keypath"), vec![
            column(0, &source),
            column(1, &DataType::String),
        ]);
    }
    assert_as_check_function(local_fn!("and_filters"), vec![
        column(0, &DataType::Boolean),
        column(1, &DataType::Boolean.wrap_nullable()),
        column(2, &DataType::Boolean),
    ]);
}

/// The other names that the code calls, with the arguments of their call sites.
#[test]
fn test_call_sites_as_check_function() {
    let strings = DataType::Array(Box::new(DataType::String));
    for ty in &data_types() {
        // `column_nullif.rs`: `contains(<string array constant>, expr)`.
        assert_as_check_function(local_fn!("contains"), vec![
            constant(&strings),
            column(0, ty),
        ]);
        // `expression_parser.rs`: `substr(expr, 1::Int64, <len>::UInt64)`.
        assert_as_check_function(local_fn!("substr"), vec![
            column(0, ty),
            number_constant(int64(1), NumberDataType::Int64),
            number_constant(Scalar::Number(8u64.into()), NumberDataType::UInt64),
        ]);
        // `hash_join/util.rs`: the min max filter of a probe key.
        for function in [local_fn!("gte"), local_fn!("lte")] {
            assert_as_check_function(function, vec![
                column(0, ty),
                constant(&ty.remove_nullable()),
            ]);
        }
        // `local_builder.rs`: `array_distinct(<array constant>)`.
        assert_as_check_function(local_fn!("array_distinct"), vec![constant(
            &DataType::Array(Box::new(ty.clone())),
        )]);
        // `projection.rs`: `tuple(<fields>)`.
        assert_as_check_function(local_fn!("tuple"), vec![column(0, ty)]);
        assert_as_check_function(local_fn!("tuple"), vec![
            column(0, ty),
            column(1, &DataType::String.wrap_nullable()),
            constant(ty),
        ]);
    }
    // `physical_mutation.rs`: `bit_and(bit_shift_right(row_id, <bits>), <mask>)`.
    for ty in [UINT64, UINT64.wrap_nullable(), INT64] {
        let shift = number_constant(Scalar::Number(31u64.into()), NumberDataType::UInt64);
        let mask = number_constant(Scalar::Number(0xffffu64.into()), NumberDataType::UInt64);
        assert_as_check_function(local_fn!("bit_shift_right"), vec![column(0, &ty), shift]);
        assert_as_check_function(local_fn!("bit_and"), vec![column(0, &ty), mask]);
    }
    // `ttl.rs`: `minus(<timestamp>, <interval>)`.
    assert_as_check_function(local_fn!("minus"), vec![
        constant(&DataType::Timestamp),
        constant(&DataType::Interval),
    ]);
    // `runtime_filter/convert.rs` and the lineage tables: `or_filters` of two or more predicates.
    for args in [
        vec![DataType::Boolean, DataType::Boolean],
        vec![DataType::Boolean.wrap_nullable(), DataType::Boolean],
        vec![
            DataType::Boolean,
            DataType::Boolean.wrap_nullable(),
            DataType::Boolean,
        ],
    ] {
        let args = args.iter().enumerate().map(|(id, ty)| column(id, ty));
        assert_as_check_function(local_fn!("or_filters"), args.collect());
    }
}

/// `projection.rs` and `physical_mutation_source.rs`: `get(<position>)(tuple)`, whose factory
/// takes the position as a parameter.
#[test]
fn test_check_with_params_as_check_function() {
    let tuple = DataType::Tuple(vec![INT32, DataType::String.wrap_nullable()]);
    let nested = DataType::Tuple(vec![tuple.clone(), DataType::Variant]);
    for ty in [tuple, nested] {
        for ty in [ty.clone(), ty.wrap_nullable()] {
            // Positions start at 1, and 0 and 3 are out of range, which are errors.
            for position in 0..=3 {
                assert_checks_as_check_function(local_fn!("get"), &[int64(position)], vec![
                    column(0, &ty),
                ]);
            }
        }
    }
    // A position that is not of the tuple type.
    assert_checks_as_check_function(local_fn!("get"), &[int64(1)], vec![column(0, &INT32)]);
}

#[test]
fn test_eval_as_eval_function() {
    let func_ctx = FunctionContext::default();
    let lhs = BooleanType::from_data(vec![true, true, false, false]);
    let rhs = BooleanType::from_data(vec![true, false, true, false]);
    let args = [
        (Value::Column(lhs), DataType::Boolean),
        (Value::Column(rhs), DataType::Boolean),
    ];
    let expected =
        eval_function(None, "and", args.clone(), &func_ctx, 4, &BUILTIN_FUNCTIONS).unwrap();
    assert_eq!(local_fn!("and").eval(args, &func_ctx, 4).unwrap(), expected);
}

#[test]
fn test_resolve_local_functions() {
    resolve_local_functions();
}
