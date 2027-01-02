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
use std::sync::Arc;

use databend_common_column::bitmap::Bitmap;
use smallvec::SmallVec;

use super::EvalContext;
use super::Function;
use super::FunctionContext;
use super::FunctionEval;
use super::FunctionFactory;
use super::FunctionFactoryClosure;
use super::ScalarFunction;
use super::ScalarFunctionDomain;
use crate::Column;
use crate::ColumnBuilder;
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

    fn into_boxed(self) -> Box<dyn ScalarFunctionDomain> {
        self
    }
}

impl ScalarFunctionDomain for Arc<dyn ScalarFunctionDomain> {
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

    fn into_boxed(self) -> Box<dyn ScalarFunction> {
        self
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
        Function::with_passthrough_nullable_boxed(signature, calc_domain, eval, derive_stat, true)
    }

    #[inline]
    pub fn with_passthrough_nullable(
        signature: FunctionSignature,
        calc_domain: impl ScalarFunctionDomain,
        eval: impl ScalarFunction,
        derive_stat: Option<Box<dyn ScalarFunctionStat>>,
        is_nullable: bool,
    ) -> Self {
        Self::with_passthrough_nullable_boxed(
            signature,
            calc_domain.into_boxed(),
            eval.into_boxed(),
            derive_stat,
            is_nullable,
        )
    }

    pub fn with_passthrough_nullable_boxed(
        signature: FunctionSignature,
        calc_domain: Box<dyn ScalarFunctionDomain>,
        eval: Box<dyn ScalarFunction>,
        derive_stat: Option<Box<dyn ScalarFunctionStat>>,
        is_nullable: bool,
    ) -> Self {
        if !is_nullable {
            return Self {
                signature,
                eval: FunctionEval::Scalar {
                    calc_domain,
                    eval,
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

        let return_type = signature.return_type.clone();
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
                calc_domain: Box::new(PassthroughNullableDomain(calc_domain, return_type.clone())),
                eval: Box::new(PassthroughNullable(eval, return_type)),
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

pub struct PassthroughNullableDomain(pub Box<dyn ScalarFunctionDomain>, pub DataType);

impl PassthroughNullableDomain {
    pub fn new(inner: impl ScalarFunctionDomain, return_type: DataType) -> Self {
        Self(inner.into_boxed(), return_type)
    }
}

impl ScalarFunctionDomain for PassthroughNullableDomain {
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

        expand_full(self.0.domain_eval(ctx, &args_domain), &self.1).map(|result_domain| {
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

/// `Full` as the full domain of `return_type`, so that the nullable variant is NULL only where an
/// argument is NULL.
fn expand_full(domain: FunctionDomain<AnyType>, return_type: &DataType) -> FunctionDomain<AnyType> {
    match domain {
        FunctionDomain::Full if !return_type.has_generic() => {
            FunctionDomain::Domain(Domain::full(return_type))
        }
        domain => domain,
    }
}

/// The nullable variant of a scalar function whose return type is `DataType`: the call runs for
/// the rows where no argument is NULL, and the result is NULL where an argument is.
pub struct PassthroughNullable(pub Box<dyn ScalarFunction>, pub DataType);

impl PassthroughNullable {
    pub fn new(inner: impl ScalarFunction, return_type: DataType) -> Self {
        Self(inner.into_boxed(), return_type)
    }
}

impl ScalarFunction for PassthroughNullable {
    fn eval<'a>(&self, args: &[Value<AnyType>], ctx: &mut EvalContext<'a>) -> Value<AnyType> {
        // The validity of the column arguments, `None` if all arguments are scalars. The bitmap
        // of the first column is shared, and a second column ANDs into a new one.
        let mut args_validity: Option<Bitmap> = None;
        let mut nonull_args: SmallVec<[Value<AnyType>; 4]> = SmallVec::with_capacity(args.len());
        for arg in args {
            match arg {
                Value::Scalar(Scalar::Null) => return Value::Scalar(Scalar::Null),
                Value::Scalar(scalar) => nonull_args.push(Value::Scalar(scalar.clone())),
                Value::Column(Column::Nullable(column)) => {
                    nonull_args.push(Value::Column(column.column().clone()));
                    let validity = column.validity();
                    args_validity = Some(match args_validity {
                        Some(merged) => &merged & validity,
                        None => validity.clone(),
                    });
                }
                Value::Column(column) => {
                    unreachable!("nullable variant expects nullable columns, got {column:?}")
                }
            }
        }

        // A call on scalars keeps its value as a scalar for every row, as the caller reads only
        // its active rows (see `passthrough_output` of the vectorized wrappers).
        let Some(args_validity) = args_validity else {
            return match self.0.eval(&nonull_args, ctx) {
                Value::Column(column) => Value::Column(column.wrap_nullable(None)),
                scalar => scalar,
            };
        };
        let validity = match &ctx.validity {
            Some(validity) => validity & &args_validity,
            None => args_validity,
        };
        // The call runs for the rows that are not NULL. `validity` stays narrowed to them, so
        // that the driver of the call scopes its errors to them.
        ctx.validity = Some(validity.clone());
        match self.0.eval(&nonull_args, ctx) {
            Value::Column(column) => Value::Column(column.wrap_nullable(Some(validity))),
            Value::Scalar(scalar) if scalar.is_null() || validity.null_count() == 0 => {
                Value::Scalar(scalar)
            }
            Value::Scalar(_) if validity.true_count() == 0 => Value::Scalar(Scalar::Null),
            // The column takes the declared return type, as the type of the scalar may not be
            // inferred from its value, e.g. an empty array.
            Value::Scalar(scalar) => {
                let data_type = self.1.remove_generics(ctx.generics);
                let column =
                    ColumnBuilder::repeat(&scalar.as_ref(), validity.len(), &data_type).build();
                Value::Column(column.wrap_nullable(Some(validity)))
            }
        }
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
