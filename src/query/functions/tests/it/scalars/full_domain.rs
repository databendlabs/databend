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

use databend_common_expression::Column;
use databend_common_expression::Domain;
use databend_common_expression::EvalContext;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionDomain;
use databend_common_expression::RandomOptions;
use databend_common_expression::Value;
use databend_common_functions::BUILTIN_FUNCTIONS;

/// Functions whose kernel panics on random input in a debug build: an integer overflow that
/// wraps in a release build, or an argument that must be a constant.
const PANICS_ON_RANDOM_INPUT: &[&str] = &[
    "bit_shift_left",
    "bit_shift_right",
    "city64withseed",
    "ilike",
    "like",
    "minus",
    "multiply",
    "plus",
];

/// `FunctionDomain::Full` promises that a call does not fail. The nullable variant of a function
/// relies on it: its domain has no NULL where no argument is NULL, so `f(x) IS NULL` folds to
/// FALSE and a range filter may prune a block without evaluating `f`. A function that may fail
/// must return `MayThrow` instead, or the error is lost.
///
/// Evaluates each builtin overload whose domain is `Full` on random columns, with fixed seeds,
/// and checks that no row fails.
#[test]
fn test_full_domain_functions_do_not_fail() {
    const NUM_ROWS: usize = 256;

    let func_ctx = FunctionContext::default();
    let mut failures = Vec::new();
    for (name, overloads) in &BUILTIN_FUNCTIONS.funcs {
        if PANICS_ON_RANDOM_INPUT.contains(&name.as_str()) {
            continue;
        }
        for (id, function) in overloads {
            let signature = &function.signature;
            // The nullable variants share the kernel of their base overload.
            if signature.return_type.has_generic()
                || signature
                    .args_type
                    .iter()
                    .any(|ty| ty.has_generic() || ty.is_nullable_or_null())
            {
                continue;
            }
            let (calc_domain, _, eval) = function.eval.as_scalar().unwrap();
            let domains = signature
                .args_type
                .iter()
                .map(Domain::full)
                .collect::<Vec<_>>();
            if calc_domain.domain_eval(&func_ctx, &domains) != FunctionDomain::Full {
                continue;
            }

            for seed in 0..8 {
                let args = signature
                    .args_type
                    .iter()
                    .enumerate()
                    .map(|(index, ty)| {
                        Value::Column(Column::random(
                            ty,
                            NUM_ROWS,
                            Some(RandomOptions {
                                seed: Some(seed * 31 + index as u64),
                                min_string_len: 0,
                                max_string_len: 12,
                                max_array_len: 3,
                            }),
                        ))
                    })
                    .collect::<Vec<_>>();
                let mut ctx = EvalContext {
                    generics: &[],
                    num_rows: NUM_ROWS,
                    func_ctx: &func_ctx,
                    validity: None,
                    errors: None,
                    suppress_error: false,
                    strict_eval: false,
                };
                eval.eval(&args, &mut ctx);
                if let Some(errors) = ctx.errors {
                    failures.push(format!(
                        "{name} (overload {}, {:?}): {}",
                        id.id(),
                        signature.args_type,
                        errors.message()
                    ));
                    break;
                }
            }
        }
    }
    failures.sort();
    assert!(
        failures.is_empty(),
        "functions with the domain `Full` that fail:\n{}",
        failures.join("\n")
    );
}
