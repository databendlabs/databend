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

use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnRef;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FromData;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::type_check;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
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
    let lambda_expr = Expr::ColumnRef(ColumnRef {
        span: None,
        id: 0,
        data_type: inner_ty,
        display_name: "x".to_string(),
    });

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
    let columns = [
        ("x", DataType::Number(NumberDataType::Int32)),
        (
            "y",
            DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32))),
        ),
        ("s", DataType::String),
        ("t", DataType::Nullable(Box::new(DataType::String))),
        ("c", DataType::Nullable(Box::new(DataType::String))),
    ];
    let raw_expr = parse_raw_expr(text, &columns, &BUILTIN_FUNCTIONS);
    let expr = type_check::check(&raw_expr, &BUILTIN_FUNCTIONS).unwrap();
    let func_ctx = FunctionContext::default();
    Evaluator::new(block, &func_ctx, &BUILTIN_FUNCTIONS).run(&expr)
}

fn scalar_at(value: &Value<AnyType>, row: usize) -> Scalar {
    match value {
        Value::Scalar(scalar) => scalar.clone(),
        Value::Column(column) => column.index(row).unwrap().to_owned(),
    }
}

/// The block of the row `row` of `block` alone, as columns or as constants.
fn row_alone(block: &DataBlock, row: usize, as_constants: bool) -> DataBlock {
    let block = block.slice(row..row + 1);
    if !as_constants {
        return block;
    }
    let entries = block
        .columns()
        .iter()
        .map(|entry| {
            let scalar = entry.index(0).unwrap().to_owned();
            BlockEntry::new_const_column(entry.data_type(), scalar, 1)
        })
        .collect();
    DataBlock::new(entries, 1)
}

/// Evaluating an expression on a block gives every row the value, or the failure, that the row
/// gets when it is evaluated alone, with its values as columns or as constants, also when a
/// call runs for some rows only. A strict call on a NULL argument is NULL and does not fail,
/// `is_not_error` tells the rows that fail, and a block without rows fails for none.
#[test]
fn test_rows_evaluate_as_if_alone() {
    // `c` is a constant of the block, which a call takes as a scalar.
    let c = BlockEntry::new_const_column(
        DataType::Nullable(Box::new(DataType::String)),
        Scalar::String("HEX".to_string()),
        4,
    );
    let block = DataBlock::new(
        vec![
            Int32Type::from_data(vec![0, 1, 2, 3]).into(),
            Int32Type::from_opt_data(vec![Some(0), None, Some(2), None]).into(),
            StringType::from_data(vec!["1", "a", "3", "b"]).into(),
            StringType::from_opt_data(vec![Some("1"), None, Some("b"), None]).into(),
            c,
        ],
        4,
    );
    // The rows of `y` and of `t` that are NULL.
    let null_rows = [false, true, false, true];
    // Each call, and whether it is strict on a NULL argument of `y` or `t`.
    let calls = [
        // A call that fails as a whole: on scalars, or for a constant argument.
        ("regexp_like('a', '(')", false),
        ("to_bitmap('a')", false),
        ("object_construct('a')", false),
        ("x % 0", false),
        ("y % 0", true),
        ("'a' = x", false),
        ("'a' = y", true),
        ("object_construct(s)", false),
        ("regexp_like(t, '(')", true),
        // A call that fails for some rows.
        ("1 / y", true),
        ("to_bitmap(s)", false),
        ("to_bitmap(t)", true),
        ("CAST(s AS INT32)", false),
        // A call whose argument must be a scalar, given the result of a call on scalars.
        ("to_binary('ff', lower(c))", false),
        // A call that takes as a column what it usually takes as a constant.
        (
            "is_topk_count_candidate(from_hex(if(x = 1, 'ff', '00')), x)",
            false,
        ),
        // Calls that turn their errors into NULL.
        ("TRY_CAST(s AS INT32)", false),
        ("try_inet_aton(s)", false),
    ];
    for (call, strict) in calls {
        check_rows_alone(&block, call, strict, &null_rows);
    }
}

/// Checks `call` on the rows of `block`, of which those of `null_rows` are NULL in the columns
/// of a strict call (see `test_rows_evaluate_as_if_alone`).
fn check_rows_alone(block: &DataBlock, call: &str, strict: bool, null_rows: &[bool]) {
    if strict {
        for (row, null) in null_rows.iter().enumerate() {
            if *null {
                let value = run_on(call, &row_alone(block, row, false));
                assert_eq!(
                    value.map(|v| scalar_at(&v, 0)).ok(),
                    Some(Scalar::Null),
                    "{call}"
                );
            }
        }
    }

    for text in [
        call.to_string(),
        format!("if(x > 1, {call}, NULL)"),
        format!("if(x > 1, is_not_error({call}), true)"),
    ] {
        let alone = (0..block.num_rows())
            .map(|row| {
                let [column, constant] = [false, true].map(|as_constants| {
                    run_on(&text, &row_alone(block, row, as_constants)).map(|v| scalar_at(&v, 0))
                });
                assert_eq!(column.is_ok(), constant.is_ok(), "{text}: row {row}");
                if let (Ok(column), Ok(constant)) = (&column, &constant) {
                    assert_eq!(column, constant, "{text}: row {row}");
                }
                column
            })
            .collect::<Vec<_>>();

        assert_eq!(
            run_on(&text, block).is_err(),
            alone.iter().any(|row| row.is_err()),
            "{text}"
        );
        let not_error = run_on(&format!("is_not_error({text})"), block).unwrap();
        let value = run_on(&format!("if(is_not_error({text}), {text}, NULL)"), block).unwrap();
        for (row, alone) in alone.iter().enumerate() {
            assert_eq!(
                scalar_at(&not_error, row),
                Scalar::Boolean(alone.is_ok()),
                "{text}: row {row}"
            );
            let expected = alone.as_ref().map_or(Scalar::Null, Scalar::clone);
            assert_eq!(scalar_at(&value, row), expected, "{text}: row {row}");
        }

        assert!(run_on(&text, &block.slice(0..0)).is_ok(), "{text}");
    }
}

/// `is_not_error` of a cast whose nested values fail tells the rows of the block that fail: a
/// row of a column fails when one of its values fails, and a scalar fails every row, also with
/// the errors of another argument of the same rows.
#[test]
fn test_is_not_error_of_nested_cast_values() {
    let block = DataBlock::new(
        vec![
            Int32Type::from_data(vec![0, 1, 2]).into(),
            Int32Type::from_opt_data(vec![Some(1), None, Some(1)]).into(),
            StringType::from_data(vec!["1", "a", "3"]).into(),
        ],
        3,
    );
    for (text, expected) in [
        ("CAST(['bad', '2'] AS ARRAY(INT32))", [false, false, false]),
        ("tuple(CAST(['bad', '2'] AS ARRAY(INT32)), 1 / x)", [
            false, false, false,
        ]),
        ("CAST([s, '1'] AS ARRAY(INT32))", [true, false, true]),
        ("tuple(CAST([s, '1'] AS ARRAY(INT32)), 1 / x)", [
            false, false, true,
        ]),
    ] {
        let result = run_on(&format!("is_not_error({text})"), &block).unwrap();
        let result = (0..3)
            .map(|row| scalar_at(&result, row))
            .collect::<Vec<_>>();
        assert_eq!(result, expected.map(Scalar::Boolean), "{text}");
    }
}

/// A block without rows evaluates nothing, so no call fails. A constant is evaluated by an
/// evaluator of constants instead, which reports the error.
#[test]
fn test_constant_errors_need_rows() {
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
