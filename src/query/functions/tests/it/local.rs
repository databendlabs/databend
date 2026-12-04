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

use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::Expr;
use databend_common_expression::FromData;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::Value;
use databend_common_expression::eval_function;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::ALL_NUMERICS_TYPES;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local::LocalFunction;
use databend_common_functions::local::resolve_local_functions;
use databend_common_functions::local_fn;

const INT32: DataType = DataType::Number(NumberDataType::Int32);
const INT64: DataType = DataType::Number(NumberDataType::Int64);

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

/// `function` checks the call as `check_function` does: the overload, the casts and the
/// errors alike.
fn assert_as_check_function(function: &LocalFunction, args: Vec<Expr>) {
    let local = function.call(args.clone());
    let checked = check_function(None, function.name(), &[], args.clone(), &BUILTIN_FUNCTIONS);
    let types = args.iter().map(Expr::data_type).collect::<Vec<_>>();
    assert_eq!(
        format!("{local:?}"),
        format!("{checked:?}"),
        "{}{types:?}",
        function.name()
    );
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
