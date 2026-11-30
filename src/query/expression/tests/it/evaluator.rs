// Copyright 2026 Datafuse Labs.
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

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_column::bitmap::Bitmap;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::EvaluateOptions;
use databend_common_expression::Evaluator;
use databend_common_expression::FromData;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::PartialEvalPolicy;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::try_vectorize_with_builder_1_arg_with_policy;
use databend_common_expression::type_check;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::array::ArrayColumn;
use databend_common_expression::types::number::Int64Type;
use databend_common_expression::values::Column;
use databend_common_expression::values::Value;
use databend_common_expression_test_support::parse_raw_expr;
use databend_common_functions::BUILTIN_FUNCTIONS;

#[test]
fn test_run_lambda_ignores_physical_nullable_wrapper_for_non_nullable_array() {
    let block = DataBlock::empty();
    let func_ctx = FunctionContext::default();
    let fn_registry = FunctionRegistry::empty();
    let evaluator = Evaluator::new(&block, &func_ctx, &fn_registry);

    let inner_ty = DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int64)));
    let array_ty = DataType::Array(Box::new(inner_ty.clone()));
    let inner_column = Int64Type::from_data(vec![1i64, 2, 3]).wrap_nullable(None);
    let array_column = Column::Array(Box::new(ArrayColumn::new(
        inner_column,
        vec![0_u64, 3].into(),
    )));

    // Arrays with nullable elements may arrive wrapped physically, even when the
    // logical argument type is not nullable.
    let arg = Value::Column(array_column.wrap_nullable(None));
    let lambda_expr = RemoteExpr::ColumnRef {
        span: None,
        id: 0,
        data_type: inner_ty,
        display_name: "x".to_string(),
    };

    let result = evaluator
        .run_lambda(
            "array_transform",
            vec![arg],
            vec![array_ty.clone()],
            &lambda_expr,
            &array_ty,
            None,
        )
        .unwrap();

    let column = result.into_column().unwrap();
    assert_eq!(column.data_type(), array_ty);
    assert!(matches!(
        unsafe { column.index_unchecked(0) },
        ScalarRef::Array(_)
    ));
}

fn run_on(text: &str, block: &DataBlock) -> Result<Value<AnyType>> {
    let columns = [("x", DataType::Number(NumberDataType::Int32))];
    let raw_expr = parse_raw_expr(text, &columns, &BUILTIN_FUNCTIONS);
    let expr = type_check::check(&raw_expr, &BUILTIN_FUNCTIONS).unwrap();
    let func_ctx = FunctionContext::default();
    Evaluator::new(block, &func_ctx, &BUILTIN_FUNCTIONS).run(&expr)
}

/// A call on scalars runs once for the rows that evaluate it, and its error fails each of them.
#[test]
fn test_scalar_call_error_fails_its_rows() {
    let block = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![0, 1, 2, 3])]);
    let failing = "regexp_like('a', '(')";

    let err = run_on(failing, &block).unwrap_err();
    assert!(err.message().contains("regexp_like"), "{err}");
    assert_eq!(
        run_on(&format!("is_not_error({failing})"), &block).unwrap(),
        Value::Scalar(Scalar::Boolean(false))
    );
    // No row reaches the branch.
    assert!(run_on(&format!("if(x > 5, {failing}, false)"), &block).is_ok());

    // Only the rows of the branch fail, whether `is_not_error` is in the branch or not.
    for text in [
        format!("is_not_error(if(x > 1, {failing}, true))"),
        format!("if(x > 1, is_not_error({failing}), true)"),
    ] {
        let result = run_on(&text, &block).unwrap();
        assert_eq!(
            result.convert_to_full_column(&DataType::Boolean, 4),
            BooleanType::from_data(vec![true, true, false, false]),
            "{text}"
        );
    }
}

/// A block without rows evaluates nothing, so no call fails. A constant is evaluated by an
/// evaluator of constants instead, which reports the error.
#[test]
fn test_scalar_call_error_without_rows() {
    let block = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![])]);
    let func_ctx = FunctionContext::default();
    let constant = Evaluator::new_constant(&func_ctx, &BUILTIN_FUNCTIONS);
    for text in ["1 / 0", "CAST(300 AS UINT8)", "regexp_like('a', '(')"] {
        assert!(run_on(text, &block).is_ok(), "{text}");

        let raw_expr = parse_raw_expr(text, &[], &BUILTIN_FUNCTIONS);
        let expr = type_check::check(&raw_expr, &BUILTIN_FUNCTIONS).unwrap();
        assert!(constant.run(&expr).is_err(), "{text}");
    }

    let raw_expr = parse_raw_expr("TRY_CAST(300 AS UINT8)", &[], &BUILTIN_FUNCTIONS);
    let expr = type_check::check(&raw_expr, &BUILTIN_FUNCTIONS).unwrap();
    assert_eq!(constant.run(&expr).unwrap(), Value::Scalar(Scalar::Null));
}

/// An error of a whole call with a column argument, e.g. of a constant divisor, fails the active
/// rows of the call, which are not NULL.
#[test]
fn test_whole_call_error_fails_its_active_rows() {
    let block = DataBlock::new_from_columns(vec![
        Int32Type::from_data(vec![0, 1, 2, 3]),
        Int32Type::from_opt_data(vec![Some(0), None, Some(2), None]),
    ]);
    let columns = [
        ("x", DataType::Number(NumberDataType::Int32)),
        (
            "y",
            DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32))),
        ),
    ];
    let run = |text: &str| {
        let raw_expr = parse_raw_expr(text, &columns, &BUILTIN_FUNCTIONS);
        let expr = type_check::check(&raw_expr, &BUILTIN_FUNCTIONS).unwrap();
        let func_ctx = FunctionContext::default();
        Evaluator::new(&block, &func_ctx, &BUILTIN_FUNCTIONS).run(&expr)
    };

    assert!(run("x % 0").is_err());
    for (text, expected) in [
        ("is_not_error(x % 0)", [false, false, false, false]),
        ("is_not_error(y % 0)", [false, true, false, true]),
        ("is_not_error(if(x > 1, x % 0, 1))", [
            true, true, false, false,
        ]),
    ] {
        let result = run(text).unwrap();
        assert_eq!(
            result.convert_to_full_column(&DataType::Boolean, 4),
            BooleanType::from_data(expected.to_vec()),
            "{text}"
        );
    }
}

/// A call on scalars that may skip inactive rows runs once when some row is active, and not at
/// all when none is, also when the evaluator evaluates it for some rows only.
#[test]
fn test_scalar_call_skips_without_active_rows() {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let mut registry = FunctionRegistry::empty();
    registry.register_passthrough_nullable_1_arg::<BooleanType, BooleanType, _>(
        "probe",
        |_, _| FunctionDomain::MayThrow,
        try_vectorize_with_builder_1_arg_with_policy::<BooleanType, BooleanType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |value, output, _| {
                CALLS.fetch_add(1, Ordering::Relaxed);
                output.push(value);
                Err("probe failed")
            },
        ),
    );
    let expr =
        type_check::check(&parse_raw_expr("probe(true)", &[], &registry), &registry).unwrap();
    let block = DataBlock::empty_with_rows(4);
    let func_ctx = FunctionContext::default();
    let evaluator = Evaluator::new(&block, &func_ctx, &registry);

    for (validity, calls) in [
        (None, 1),
        (Some(Bitmap::from_iter([false, true, false, false])), 1),
        (Some(Bitmap::new_constant(false, 4)), 0),
    ] {
        CALLS.store(0, Ordering::Relaxed);
        let fails = validity.as_ref().is_none_or(|v| v.true_count() > 0);
        let result = evaluator.partial_run(&expr, validity, &mut EvaluateOptions::default(), false);
        assert_eq!(result.is_err(), fails);
        assert_eq!(CALLS.load(Ordering::Relaxed), calls);
    }
}
