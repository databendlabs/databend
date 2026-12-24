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

use std::sync::Arc;

use databend_common_expression::Domain;
use databend_common_expression::EvalContext;
use databend_common_expression::FromData;
use databend_common_expression::Function;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionEval;
use databend_common_expression::FunctionFactory;
use databend_common_expression::FunctionID;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::FunctionSignature;
use databend_common_expression::NullableInput;
use databend_common_expression::Scalar;
use databend_common_expression::Value;
use databend_common_expression::domain_evaluator;
use databend_common_expression::scalar_evaluator;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberDomain;
use databend_common_expression::types::SimpleDomain;
use databend_common_expression::types::StringType;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::vectorize_2_arg;

fn builtin(name: &str, id: usize) -> FunctionID {
    FunctionID::Builtin {
        name: name.to_string(),
        id,
    }
}

/// A factory of `pick`, returning its argument, for arguments that are
/// nullable or not as `nullable` says.
fn pick_factory(nullable: bool) -> FunctionFactory {
    FunctionFactory::Closure(Box::new(move |_, args_type: &[DataType]| {
        let [arg] = args_type else {
            return None;
        };
        (arg.is_nullable() == nullable).then(|| {
            Arc::new(Function {
                signature: FunctionSignature {
                    name: "pick".to_string(),
                    args_type: args_type.to_vec(),
                    return_type: arg.clone(),
                },
                eval: FunctionEval::Scalar {
                    calc_domain: domain_evaluator(|_, _| FunctionDomain::Full),
                    eval: scalar_evaluator(|_, _| Value::Scalar(Scalar::Null)),
                    derive_stat: None,
                },
            })
        })
    }))
}

fn registry() -> FunctionRegistry {
    let mut registry = FunctionRegistry::empty();
    registry.register_passthrough_nullable_2_arg::<Int32Type, Int32Type, Int32Type, _, _>(
        "plus32",
        |_, _, _| FunctionDomain::Full,
        |lhs, _, _| lhs,
    );
    registry.register_1_arg::<Int32Type, Int32Type, _>(
        "neg32",
        |_, _| FunctionDomain::Full,
        |value, _| value,
    );
    registry.register_combine_nullable_1_arg::<Int32Type, StringType, _, _>(
        "try_str",
        |_, _| FunctionDomain::MayThrow,
        |_, _| Value::Scalar(None),
    );
    registry.register_1_arg_core::<Int32Type, Int32Type, _, _>(
        "strict32",
        |_, _| FunctionDomain::Full,
        |value, _| value,
    );
    registry.register_nullable_variants(
        |registry| {
            registry.register_1_arg_core::<BooleanType, BooleanType, _, _>(
                "truthy",
                |_, _| FunctionDomain::Full,
                |value, _| value.to_owned(),
            );
            registry.register_function_factory("pick", pick_factory(false));
        },
        |registry| {
            registry.register_1_arg_core::<NullableType<BooleanType>, BooleanType, _, _>(
                "truthy",
                |_, _| FunctionDomain::Full,
                |_, _| Value::Scalar(false),
            );
            registry.register_function_factory("pick", pick_factory(true));
        },
    );
    registry.register_passthrough_nullable_factory("same", |_, args_type: &[DataType]| {
        let [arg] = args_type else {
            return None;
        };
        let arg = arg.remove_nullable();
        Some(Function {
            signature: FunctionSignature {
                name: "same".to_string(),
                args_type: vec![arg.clone()],
                return_type: arg,
            },
            eval: FunctionEval::Scalar {
                calc_domain: domain_evaluator(|_, _| FunctionDomain::Full),
                eval: scalar_evaluator(|args, _| args[0].clone()),
                derive_stat: None,
            },
        })
    });
    registry
}

#[test]
fn registration_records_how_overloads_take_nullable_arguments() {
    let registry = registry();
    assert_eq!(
        registry.nullable_input(&builtin("plus32", 0)),
        Some(&NullableInput::PassthroughVariant { variant: 1 })
    );
    // The nullable variant takes nullable arguments by its signature.
    assert_eq!(registry.nullable_input(&builtin("plus32", 1)), None);
    // A builder with `passthrough_nullable`.
    assert_eq!(
        registry.nullable_input(&builtin("neg32", 0)),
        Some(&NullableInput::PassthroughVariant { variant: 1 })
    );
    assert_eq!(
        registry.nullable_input(&builtin("try_str", 0)),
        Some(&NullableInput::CombineVariant { variant: 1 })
    );
    assert_eq!(registry.nullable_input(&builtin("strict32", 0)), None);
    assert_eq!(
        registry.nullable_input(&builtin("truthy", 0)),
        Some(&NullableInput::NullAwareVariant { variant: 1 })
    );
    assert_eq!(
        registry.nullable_input(&builtin("pick", 0)),
        Some(&NullableInput::NullAwareFactories { factories: vec![1] })
    );
    assert_eq!(
        registry.nullable_input(&builtin("same", 0)),
        Some(&NullableInput::PassthroughFactory { factory: 1 })
    );
}

/// The passthrough factory creates the passthrough nullable function of the
/// function of its factory.
#[test]
fn passthrough_factory_wraps_its_function() {
    let registry = registry();
    let int32 = DataType::Number(NumberDataType::Int32);
    let (_, function) = registry
        .create_factory_function("same", 1, &[], &[int32.wrap_nullable()])
        .unwrap();
    assert_eq!(function.signature.args_type, vec![int32.wrap_nullable()]);
    assert_eq!(function.signature.return_type, int32.wrap_nullable());
}

/// A nullable variant is the one whose arguments are those of its overload
/// made nullable, whatever order they are registered in.
#[test]
fn nullable_variants_pair_by_arguments() {
    let mut registry = FunctionRegistry::empty();
    registry.register_nullable_variants(
        |registry| {
            registry.register_1_arg_core::<BooleanType, BooleanType, _, _>(
                "flip",
                |_, _| FunctionDomain::Full,
                |value, _| value.to_owned(),
            );
            registry.register_1_arg_core::<Int32Type, BooleanType, _, _>(
                "flip",
                |_, _| FunctionDomain::Full,
                |_, _| Value::Scalar(false),
            );
        },
        |registry| {
            registry.register_1_arg_core::<NullableType<Int32Type>, BooleanType, _, _>(
                "flip",
                |_, _| FunctionDomain::Full,
                |_, _| Value::Scalar(false),
            );
            registry.register_1_arg_core::<NullableType<BooleanType>, BooleanType, _, _>(
                "flip",
                |_, _| FunctionDomain::Full,
                |_, _| Value::Scalar(false),
            );
        },
    );
    assert_eq!(
        registry.nullable_input(&builtin("flip", 0)),
        Some(&NullableInput::NullAwareVariant { variant: 3 })
    );
    assert_eq!(
        registry.nullable_input(&builtin("flip", 1)),
        Some(&NullableInput::NullAwareVariant { variant: 2 })
    );
}

/// A nullable variant takes the arguments of its overload, made nullable.
#[test]
#[should_panic(expected = "overload 0 of `flip` has no nullable variant")]
fn nullable_variant_needs_the_arguments_of_its_overload() {
    let mut registry = FunctionRegistry::empty();
    registry.register_nullable_variants(
        |registry| {
            registry.register_1_arg_core::<BooleanType, BooleanType, _, _>(
                "flip",
                |_, _| FunctionDomain::Full,
                |value, _| value.to_owned(),
            );
        },
        |registry| {
            registry.register_1_arg_core::<NullableType<Int32Type>, BooleanType, _, _>(
                "flip",
                |_, _| FunctionDomain::Full,
                |_, _| Value::Scalar(false),
            );
        },
    );
}

fn overload(registry: &FunctionRegistry, name: &str, id: usize) -> Arc<Function> {
    registry.get(&builtin(name, id)).unwrap()
}

fn int64_domain(min: i64, max: i64) -> Domain {
    Domain::Number(NumberDomain::Int64(SimpleDomain { min, max }))
}

fn nullable_domain(has_null: bool, value: Domain) -> Domain {
    Domain::Nullable(NullableDomain {
        has_null,
        value: Some(Box::new(value)),
    })
}

fn domain_eval(function: &Function, domains: &[Domain]) -> FunctionDomain<AnyType> {
    let (calc_domain, _, _) = function.eval.as_scalar().unwrap();
    calc_domain.domain_eval(&FunctionContext::default(), domains)
}

fn eval(function: &Function, args: &[Value<AnyType>], num_rows: usize) -> Value<AnyType> {
    let func_ctx = FunctionContext::default();
    let mut ctx = EvalContext {
        generics: &[],
        num_rows,
        func_ctx: &func_ctx,
        validity: None,
        errors: None,
        suppress_error: false,
        strict_eval: false,
    };
    let (_, _, eval) = function.eval.as_scalar().unwrap();
    let output = eval.eval(args, &mut ctx);
    assert_eq!(ctx.errors, None);
    output
}

fn rows(value: Value<AnyType>) -> Vec<Scalar> {
    let column = value.into_column().unwrap();
    (0..column.len())
        .map(|row| column.index(row).unwrap().to_owned())
        .collect()
}

fn int64_rows(rows: &[Option<i64>]) -> Vec<Scalar> {
    rows.iter()
        .map(|row| row.map_or(Scalar::Null, Scalar::from))
        .collect()
}

/// The domain that a function of `register_domain_functions` returns for the domain of its first
/// argument.
trait ResultDomain {
    fn domain(arg: SimpleDomain<i64>) -> FunctionDomain<Int64Type>;
}

struct Full;
struct MayThrow;
struct OfArg;

impl ResultDomain for Full {
    fn domain(_: SimpleDomain<i64>) -> FunctionDomain<Int64Type> {
        FunctionDomain::Full
    }
}

impl ResultDomain for MayThrow {
    fn domain(arg: SimpleDomain<i64>) -> FunctionDomain<Int64Type> {
        FunctionDomain::MayThrowDomain(arg)
    }
}

impl ResultDomain for OfArg {
    fn domain(arg: SimpleDomain<i64>) -> FunctionDomain<Int64Type> {
        FunctionDomain::Domain(arg)
    }
}

/// Registers, for each way to register a function with its nullable variant, a function whose
/// domain is `D`.
fn register_domain_functions<D: ResultDomain>(registry: &mut FunctionRegistry) {
    registry
        .scalar_builder("builder2")
        .function()
        .typed_2_arg::<Int64Type, Int64Type, Int64Type>()
        .passthrough_nullable()
        .calc_domain(|_, lhs, _| D::domain(*lhs))
        .each_row(|a, _, _| a)
        .register();
    registry.register_1_arg::<Int64Type, Int64Type, _>(
        "register1",
        |_, value| D::domain(*value),
        |a, _| a,
    );
    registry.register_2_arg::<Int64Type, Int64Type, Int64Type, _>(
        "register2",
        |_, lhs, _| D::domain(*lhs),
        |a, _, _| a,
    );
    registry.register_passthrough_nullable_1_arg::<Int64Type, Int64Type, _>(
        "passthrough1",
        |_, value| D::domain(*value),
        |a, _| a,
    );
    registry.register_passthrough_nullable_2_arg::<Int64Type, Int64Type, Int64Type, _, _>(
        "passthrough2",
        |_, lhs, _| D::domain(*lhs),
        |a, _, _| a,
    );
    registry.register_3_arg::<Int64Type, Int64Type, Int64Type, Int64Type, _, _>(
        "register3",
        |_, lhs, _, _| D::domain(*lhs),
        |a, _, _, _| a,
    );
    registry.register_4_arg::<Int64Type, Int64Type, Int64Type, Int64Type, Int64Type, _, _>(
        "register4",
        |_, lhs, _, _, _| D::domain(*lhs),
        |a, _, _, _, _| a,
    );
}

/// The functions of `register_domain_functions` and their arity.
const DOMAIN_FUNCTIONS: [(&str, usize); 7] = [
    ("builder2", 2),
    ("register1", 1),
    ("register2", 2),
    ("passthrough1", 1),
    ("passthrough2", 2),
    ("register3", 3),
    ("register4", 4),
];

/// Whatever the registration, the nullable variant of a call that may return any value takes
/// any value of the return type, and is NULL only where an argument is.
#[test]
fn nullable_variant_of_a_full_domain() {
    let mut registry = FunctionRegistry::empty();
    register_domain_functions::<Full>(&mut registry);

    let full = Domain::full(&DataType::Number(NumberDataType::Int64));
    for (name, arity) in DOMAIN_FUNCTIONS {
        let variant = overload(&registry, name, 1);
        for has_null in [false, true] {
            let mut domains = vec![nullable_domain(false, int64_domain(1, 2)); arity];
            domains[arity - 1] = nullable_domain(has_null, int64_domain(1, 2));
            assert_eq!(
                domain_eval(&variant, &domains),
                FunctionDomain::Domain(nullable_domain(has_null, full.clone())),
                "{name}"
            );
        }
    }
}

/// Whatever the registration, the nullable variant of a call that may fail keeps the domain of
/// the rows that do not fail.
#[test]
fn nullable_variant_of_a_call_that_may_throw() {
    let mut registry = FunctionRegistry::empty();
    register_domain_functions::<MayThrow>(&mut registry);

    for (name, arity) in DOMAIN_FUNCTIONS {
        let variant = overload(&registry, name, 1);
        for has_null in [false, true] {
            let domains = vec![nullable_domain(has_null, int64_domain(1, 2)); arity];
            assert_eq!(
                domain_eval(&variant, &domains),
                FunctionDomain::MayThrowDomain(nullable_domain(has_null, int64_domain(1, 2))),
                "{name}"
            );
        }
    }
}

/// Whatever the registration, the nullable variant of a call with a domain has the domain with
/// NULL where an argument is, and is NULL where an argument is always NULL.
#[test]
fn nullable_variant_of_a_domain() {
    let mut registry = FunctionRegistry::empty();
    register_domain_functions::<OfArg>(&mut registry);

    for (name, arity) in DOMAIN_FUNCTIONS {
        let variant = overload(&registry, name, 1);
        for has_null in [false, true] {
            let domains = vec![nullable_domain(has_null, int64_domain(1, 2)); arity];
            assert_eq!(
                domain_eval(&variant, &domains),
                FunctionDomain::Domain(nullable_domain(has_null, int64_domain(1, 2))),
                "{name}"
            );
        }
        let mut domains = vec![nullable_domain(false, int64_domain(1, 2)); arity];
        domains[0] = Domain::Nullable(NullableDomain {
            has_null: true,
            value: None,
        });
        assert_eq!(
            domain_eval(&variant, &domains),
            FunctionDomain::Domain(Domain::Nullable(NullableDomain {
                has_null: true,
                value: None,
            })),
            "{name}"
        );
    }
}

/// The combine nullable variant is NULL where an argument is NULL and where the function
/// returns NULL.
#[test]
fn combine_nullable_variant_keeps_the_nulls_of_the_result() {
    let mut registry = FunctionRegistry::empty();
    // NULL where the arguments are equal.
    registry.register_combine_nullable_2_arg::<Int64Type, Int64Type, Int64Type, _, _>(
        "c2",
        |_, lhs, _| {
            FunctionDomain::Domain(NullableDomain {
                has_null: true,
                value: Some(Box::new(*lhs)),
            })
        },
        vectorize_2_arg::<Int64Type, Int64Type, NullableType<Int64Type>>(|a, b, _| {
            (a != b).then_some(a)
        }),
    );

    let variant = overload(&registry, "c2", 1);
    let domains = vec![nullable_domain(false, int64_domain(1, 2)); 2];
    assert_eq!(
        domain_eval(&variant, &domains),
        FunctionDomain::Domain(nullable_domain(true, int64_domain(1, 2)))
    );

    let lhs = Value::Column(Int64Type::from_opt_data(vec![Some(1), None, Some(3)]));
    let rhs = Value::Scalar(Scalar::from(3_i64));
    assert_eq!(
        rows(eval(&variant, &[lhs, rhs], 3)),
        int64_rows(&[Some(1), None, None])
    );
}

/// The combine nullable variant of a call that may return any value may be NULL anywhere, and
/// that of a call that may fail keeps the domain of the rows that do not fail.
#[test]
fn combine_nullable_variant_of_a_full_domain_and_a_call_that_may_throw() {
    let mut registry = FunctionRegistry::empty();
    registry.register_combine_nullable_1_arg::<Int64Type, Int64Type, _, _>(
        "full",
        |_, _| FunctionDomain::Full,
        |_, _| Value::Scalar(None),
    );
    registry.register_combine_nullable_1_arg::<Int64Type, Int64Type, _, _>(
        "may_throw",
        |_, value| {
            FunctionDomain::MayThrowDomain(NullableDomain {
                has_null: false,
                value: Some(Box::new(*value)),
            })
        },
        |_, _| Value::Scalar(None),
    );

    let domains = [nullable_domain(false, int64_domain(1, 2))];
    assert_eq!(
        domain_eval(&overload(&registry, "full", 1), &domains),
        FunctionDomain::Domain(nullable_domain(
            true,
            Domain::full(&DataType::Number(NumberDataType::Int64))
        ))
    );
    assert_eq!(
        domain_eval(&overload(&registry, "may_throw", 1), &domains),
        FunctionDomain::MayThrowDomain(nullable_domain(false, int64_domain(1, 2)))
    );
}

/// A function of four arguments runs its kernel for each row of the columns among them, once for
/// arguments that are all scalars, and its nullable variant returns NULL where an argument is
/// NULL.
#[test]
fn function_of_four_arguments_evaluates_each_row() {
    let mut registry = FunctionRegistry::empty();
    registry.register_4_arg::<Int64Type, Int64Type, Int64Type, Int64Type, Int64Type, _, _>(
        "sum4",
        |_, _, _, _, _| FunctionDomain::Full,
        |a, b, c, d, _| a + b + c + d,
    );
    let scalar = |value: i64| Value::Scalar(Scalar::from(value));

    let function_of = |id| overload(&registry, "sum4", id);
    let args = [
        Value::Column(Int64Type::from_data(vec![1, 2, 3])),
        scalar(10),
        Value::Column(Int64Type::from_data(vec![100, 200, 300])),
        scalar(1000),
    ];
    assert_eq!(
        rows(eval(&function_of(0), &args, 3)),
        int64_rows(&[Some(1111), Some(1212), Some(1313)])
    );
    assert_eq!(
        eval(
            &function_of(0),
            &[scalar(1), scalar(10), scalar(100), scalar(1000)],
            3
        ),
        scalar(1111)
    );

    let args = [
        Value::Column(Int64Type::from_opt_data(vec![Some(1), None, Some(3)])),
        scalar(10),
        Value::Column(Int64Type::from_opt_data(vec![Some(100), Some(200), None])),
        scalar(1000),
    ];
    assert_eq!(
        rows(eval(&function_of(1), &args, 3)),
        int64_rows(&[Some(1111), None, None])
    );
    let args = [
        scalar(1),
        Value::Scalar(Scalar::Null),
        scalar(100),
        scalar(1000),
    ];
    assert_eq!(eval(&function_of(1), &args, 3), Value::Scalar(Scalar::Null));
}
