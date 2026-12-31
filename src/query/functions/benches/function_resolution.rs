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
use databend_common_expression::Expr;
use databend_common_expression::Scalar;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local::LocalFunction;
use databend_common_functions::local_fn;

fn main() {
    divan::main();
}

const CASES: &[&str] = &[
    "not",
    "plus",
    "cast",
    "generic",
    "decimal",
    "contains",
    "nested_minus",
];

fn inputs(case: &str) -> (&'static LocalFunction, Vec<Expr>) {
    let column = |id, data_type| {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id,
            data_type,
            display_name: format!("c{id}"),
        })
    };
    let int = DataType::Number(NumberDataType::Int64);
    let byte = DataType::Number(NumberDataType::UInt8);
    let decimal = DataType::Decimal(DecimalSize::new_unchecked(15, 2));
    let array = DataType::Array(Box::new(byte.clone()));
    match case {
        "not" => (local_fn!("not"), vec![column(0, DataType::Boolean)]),
        "plus" => (local_fn!("plus"), vec![
            column(0, int.clone()),
            column(1, int),
        ]),
        "cast" => (local_fn!("eq"), vec![column(0, byte), column(1, int)]),
        "generic" => (local_fn!("array_get"), vec![
            column(0, array),
            column(1, DataType::Number(NumberDataType::UInt64)),
        ]),
        "decimal" => (local_fn!("plus"), vec![
            column(0, decimal.clone()),
            column(1, decimal),
        ]),
        "contains" => (local_fn!("contains"), vec![
            Expr::constant(Scalar::default_value(&array), None),
            column(1, decimal),
        ]),
        "nested_minus" => {
            let one = Expr::constant(Scalar::Number(1i64.into()), None);
            let mut expr = column(0, int);
            for _ in 0..16 {
                expr = local_fn!("minus").call(vec![expr, one.clone()]).unwrap();
            }
            (local_fn!("minus"), vec![expr, one])
        }
        _ => unreachable!(),
    }
}

#[divan::bench(args = CASES)]
fn named(bencher: divan::Bencher, case: &str) {
    let (function, args) = inputs(case);
    bencher.with_inputs(|| args.clone()).bench_values(|args| {
        check_function(None, function.name(), &[], args, &BUILTIN_FUNCTIONS).unwrap()
    });
}

#[divan::bench(args = CASES)]
fn cached(bencher: divan::Bencher, case: &str) {
    let (function, args) = inputs(case);
    bencher
        .with_inputs(|| args.clone())
        .bench_values(|args| function.call(args).unwrap());
}
