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

use std::fmt::Debug;
use std::ops::BitAnd;
use std::sync::Arc;

use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;

use super::EvalContext;
use super::Function;
use super::FunctionContext;
use super::FunctionEval;
use super::FunctionFactory;
use super::FunctionFactoryClosure;
use super::ScalarFunction;
use super::ScalarFunctionDomain;
use crate::Domain;
use crate::FunctionDomain;
use crate::FunctionSignature;
use crate::Scalar;
use crate::Value;
use crate::function_stat::ScalarFunctionStat;
use crate::types::AnyType;
use crate::types::DataType;
use crate::types::NullableType;
use crate::types::ValueType;
use crate::types::nullable::NullableDomain;

impl<F> ScalarFunctionDomain for F
where F: Fn(&FunctionContext, &[Domain]) -> FunctionDomain<AnyType> + Send + Sync + 'static
{
    fn domain_eval(&self, ctx: &FunctionContext, domains: &[Domain]) -> FunctionDomain<AnyType> {
        (self)(ctx, domains)
    }
}

impl ScalarFunctionDomain for Box<dyn ScalarFunctionDomain> {
    fn domain_eval(&self, ctx: &FunctionContext, domains: &[Domain]) -> FunctionDomain<AnyType> {
        (**self).domain_eval(ctx, domains)
    }
}

impl<F> ScalarFunction for F
where F: Fn(&[Value<AnyType>], &mut EvalContext) -> Value<AnyType> + Send + Sync + 'static
{
    fn eval(&self, args: &[Value<AnyType>], ctx: &mut EvalContext) -> Value<AnyType> {
        (self)(args, ctx)
    }
}

impl ScalarFunction for Box<dyn ScalarFunction> {
    fn eval(&self, args: &[Value<AnyType>], ctx: &mut EvalContext) -> Value<AnyType> {
        (**self).eval(args, ctx)
    }

    fn accepts_encoded_args(&self) -> bool {
        (**self).accepts_encoded_args()
    }
}

impl ScalarFunctionDomain for FunctionDomain<AnyType> {
    fn domain_eval(&self, _ctx: &FunctionContext, _domains: &[Domain]) -> FunctionDomain<AnyType> {
        self.clone()
    }
}

pub fn domain_evaluator<F>(f: F) -> Box<dyn ScalarFunctionDomain>
where F: Fn(&FunctionContext, &[Domain]) -> FunctionDomain<AnyType> + Send + Sync + 'static {
    Box::new(f)
}

pub fn scalar_evaluator<F>(f: F) -> Box<dyn ScalarFunction>
where F: Fn(&[Value<AnyType>], &mut EvalContext) -> Value<AnyType> + Send + Sync + 'static {
    Box::new(f)
}

impl Function {
    pub fn passthrough_nullable(self) -> Self {
        let Function { signature, eval } = self;
        let (calc_domain, derive_stat, eval) = eval.into_scalar().unwrap();
        Function::with_passthrough_nullable(signature, calc_domain, eval, derive_stat, true)
    }

    pub fn with_passthrough_nullable(
        signature: FunctionSignature,
        calc_domain: impl ScalarFunctionDomain,
        eval: impl ScalarFunction,
        derive_stat: Option<Box<dyn ScalarFunctionStat>>,
        is_nullable: bool,
    ) -> Self {
        if !is_nullable {
            return Self {
                signature,
                eval: FunctionEval::Scalar {
                    calc_domain: Box::new(calc_domain),
                    eval: Box::new(eval),
                    derive_stat,
                },
            };
        }

        debug_assert!(
            signature
                .args_type
                .iter()
                .all(|ty| !ty.is_nullable_or_null())
        );

        let signature = FunctionSignature {
            name: signature.name.clone(),
            args_type: signature
                .args_type
                .iter()
                .map(|ty| ty.wrap_nullable())
                .collect(),
            return_type: signature.return_type.wrap_nullable(),
        };

        Function {
            signature,
            eval: FunctionEval::Scalar {
                calc_domain: Box::new(PassthroughNullableDomain(calc_domain)),
                eval: Box::new(PassthroughNullable(eval)),
                derive_stat,
            },
        }
    }

    /// Convert evaluation errors to NULL, preserving any NULLs in the original result.
    pub fn error_to_null(self) -> Self {
        let mut signature = self.signature;
        let return_type = signature.return_type.wrap_nullable();
        signature.return_type = return_type.clone();

        let (calc_domain, derive_stat, eval) = self.eval.into_scalar().unwrap();

        let new_calc_domain = Box::new(move |ctx: &FunctionContext, domains: &[Domain]| {
            let domain = calc_domain.domain_eval(ctx, domains);
            match domain {
                FunctionDomain::Domain(domain @ Domain::Nullable(_)) => {
                    FunctionDomain::Domain(domain)
                }
                FunctionDomain::Domain(domain) => {
                    let new_domain = NullableDomain {
                        has_null: false,
                        value: Some(Box::new(domain)),
                    };
                    FunctionDomain::Domain(NullableType::<AnyType>::upcast_domain_with_type(
                        new_domain,
                        &return_type,
                    ))
                }
                FunctionDomain::Full | FunctionDomain::MayThrow => FunctionDomain::Full,
                // A row that fails is NULL, and the others keep their domain.
                FunctionDomain::MayThrowDomain(domain) => {
                    let value = match domain {
                        Domain::Nullable(domain) => domain.value,
                        domain => Some(Box::new(domain)),
                    };
                    let new_domain = NullableDomain {
                        has_null: true,
                        value,
                    };
                    FunctionDomain::Domain(NullableType::<AnyType>::upcast_domain_with_type(
                        new_domain,
                        &return_type,
                    ))
                }
            }
        });
        let new_eval = Box::new(move |val: &[Value<AnyType>], ctx: &mut EvalContext| {
            let output = eval.eval(val, ctx);
            // An error of the whole call is not scoped to the active rows: it turns every row
            // into NULL, and an inactive row may hold any value.
            match (output, ctx.errors.take()) {
                (Value::Scalar(_), Some(_)) => Value::Scalar(Scalar::Null),
                (output, errors) => {
                    output.wrap_nullable(errors.map(|errors| errors.into_validity(ctx.num_rows)))
                }
            }
        });

        Function {
            signature,
            eval: FunctionEval::Scalar {
                calc_domain: new_calc_domain,
                eval: new_eval,
                derive_stat,
            },
        }
    }
}

pub struct PassthroughNullableDomain<T>(pub T);

impl<T> ScalarFunctionDomain for PassthroughNullableDomain<T>
where T: ScalarFunctionDomain
{
    fn domain_eval(&self, ctx: &FunctionContext, domains: &[Domain]) -> FunctionDomain<AnyType> {
        let mut args_has_null = false;
        let mut args_domain = Vec::with_capacity(domains.len());
        for domain in domains {
            match domain {
                Domain::Nullable(NullableDomain {
                    has_null,
                    value: Some(value),
                }) => {
                    args_has_null = args_has_null || *has_null;
                    args_domain.push(value.as_ref().clone());
                }
                Domain::Nullable(NullableDomain { value: None, .. }) => {
                    return FunctionDomain::Domain(Domain::Nullable(NullableDomain {
                        has_null: true,
                        value: None,
                    }));
                }
                _ => unreachable!(),
            }
        }

        self.0.domain_eval(ctx, &args_domain).map(|result_domain| {
            let (result_has_null, result_domain) = match result_domain {
                Domain::Nullable(NullableDomain { has_null, value }) => (has_null, value),
                domain => (false, Some(Box::new(domain))),
            };
            Domain::Nullable(NullableDomain {
                has_null: args_has_null || result_has_null,
                value: result_domain,
            })
        })
    }
}

pub struct PassthroughNullable<T>(pub T);

impl<T> ScalarFunction for PassthroughNullable<T>
where T: ScalarFunction
{
    fn eval<'a>(&self, args: &[Value<AnyType>], ctx: &mut EvalContext<'a>) -> Value<AnyType> {
        type T = NullableType<AnyType>;
        type Result = AnyType;

        let mut bitmap: Option<MutableBitmap> = None;
        let mut nonull_args: Vec<Value<Result>> = Vec::with_capacity(args.len());

        let mut len = ctx.num_rows;
        for arg in args {
            let arg = arg.try_downcast::<T>().unwrap();
            match arg {
                Value::Scalar(None) => return Value::Scalar(Scalar::Null),
                Value::Scalar(Some(s)) => {
                    nonull_args.push(Value::Scalar(s.clone()));
                }
                Value::Column(v) => {
                    len = v.len();
                    let (column, validity) = v.destructure();
                    nonull_args.push(Value::Column(column));
                    bitmap = match bitmap {
                        Some(m) => Some(m.bitand(&validity)),
                        None => Some(validity.make_mut()),
                    };
                }
            }
        }

        let bitmap = match bitmap {
            Some(bitmap) => bitmap.freeze(),
            None => Bitmap::new_trued(len),
        };
        let bitmap = match &ctx.validity {
            Some(validity) => validity & &bitmap,
            None => bitmap,
        };
        // The call runs for the rows that are not NULL. `validity` stays narrowed to them, so
        // that the driver of the call scopes its errors to them.
        ctx.validity = Some(bitmap.clone());
        let results = self.0.eval(&nonull_args, ctx);

        results.wrap_nullable(Some(bitmap))
    }
}

pub struct ImplByEvaluator(pub &'static str);

impl ScalarFunction for ImplByEvaluator {
    fn eval(&self, _args: &[Value<AnyType>], _ctx: &mut EvalContext) -> Value<AnyType> {
        unreachable!("`{}` should be handled by the `Evaluator`", self.0)
    }
}

pub struct FunctionFactoryHelper {
    fixed_arg_count: Option<usize>,
    passthrough_nullable: bool,
    pub(super) create: Box<dyn FunctionFactoryClosure>,
}

impl Debug for FunctionFactoryHelper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FunctionFactoryHelper")
            .field("fixed_arg_count", &self.fixed_arg_count)
            .field("passthrough_nullable", &self.passthrough_nullable)
            .finish()
    }
}

impl FunctionFactoryHelper {
    pub fn create_1_arg_passthrough_nullable(
        create: fn(&[Scalar], &DataType) -> Option<Function>,
    ) -> FunctionFactory {
        FunctionFactory::Helper(Self {
            fixed_arg_count: Some(1),
            passthrough_nullable: true,
            create: Box::new(move |params, args: &[DataType]| match args {
                [DataType::Nullable(deref!(arg0))] => {
                    create(params, arg0).map(|func| Arc::new(func.passthrough_nullable()))
                }
                [arg0] => create(params, arg0).map(Arc::new),
                _ => None,
            }),
        })
    }
}

#[cfg(test)]
mod scalar_broadcast_tests {
    use super::*;
    use crate::EvalErrors;
    use crate::FromData;
    use crate::types::Int64Type;
    use crate::types::NumberScalar;

    /// The wrapper only narrows the active rows of its call to the rows that are not NULL; the
    /// driver of the call scopes the error of the whole call to them and restores the active
    /// rows of the caller.
    #[test]
    fn nullable_wrapper_errors_are_scoped_by_the_driver() {
        let func_ctx = FunctionContext::default();
        let active = || Bitmap::from_iter([false, true, true]);
        let context = || EvalContext {
            generics: &[],
            num_rows: 3,
            func_ctx: &func_ctx,
            validity: Some(active()),
            errors: None,
            suppress_error: false,
            strict_eval: false,
        };
        let function = PassthroughNullable(|_: &[Value<AnyType>], ctx: &mut EvalContext| {
            ctx.set_all_error("error");
            Value::Scalar(Scalar::Number(NumberScalar::Int64(1)))
        });

        let scalar = Value::Scalar(Scalar::Number(NumberScalar::Int64(10)));
        let column = Value::Column(Int64Type::from_opt_data(vec![Some(1), None, Some(3)]));
        for (arg, failed) in [
            (scalar, [false, true, true]),
            (column, [false, false, true]),
        ] {
            let mut ctx = context();
            ctx.call_function(&function, "fails", &[arg]);
            let Some(EvalErrors::Rows(valid, message)) = ctx.errors else {
                panic!("the error must be scoped to the rows: {:?}", ctx.errors);
            };
            assert_eq!(message, "error");
            assert_eq!(valid.iter().map(|valid| !valid).collect::<Vec<_>>(), failed);
            assert_eq!(ctx.validity, Some(active()));
        }
    }
}
