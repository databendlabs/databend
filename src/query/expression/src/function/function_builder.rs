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

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use super::Function;
use super::FunctionEval;
use super::FunctionFactory;
use super::FunctionProperty;
use super::FunctionRegistry;
use super::FunctionSignature;
use super::NullableInput;
use super::ScalarFunction;
use super::ScalarFunctionDomain;
use super::register_vectorize::*;
use crate::EvalContext;
use crate::FunctionContext;
use crate::FunctionDomain;
use crate::Scalar;
use crate::function_stat::DeriveStat;
use crate::function_stat::ScalarFunctionStat;
use crate::property::Domain;
use crate::stat_distribution::ReturnStat;
use crate::stat_distribution::StatBinaryArg;
use crate::stat_distribution::StatCardinality;
use crate::stat_distribution::StatUnaryArg;
use crate::types::AccessType;
use crate::types::AnyType;
use crate::types::ArgType;
use crate::types::DataType;
use crate::types::ReturnType;
use crate::values::Value;

impl FunctionRegistry {
    pub fn scalar_builder(&mut self, name: impl Into<String>) -> ScalarBuilder<'_> {
        ScalarBuilder::new(self, name.into())
    }

    pub fn factory_builder(&mut self, name: impl Into<String>) -> FactoryBuilder<'_> {
        FactoryBuilder::new(self, name.into())
    }
}

/// The overload that a typed function registers for its arguments nullable, see
/// [`NullableInput`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NullableVariant {
    /// The overload returns NULL where an argument is NULL, see
    /// [`NullableInput::PassthroughVariant`].
    Passthrough,
    /// As `Passthrough`, for a function that returns a nullable result, see
    /// [`NullableInput::CombineVariant`].
    Combine,
}

impl NullableVariant {
    /// How the overload whose nullable variant is the overload `variant` takes nullable
    /// arguments.
    fn input(self, variant: usize) -> NullableInput {
        match self {
            NullableVariant::Passthrough => NullableInput::PassthroughVariant { variant },
            NullableVariant::Combine => NullableInput::CombineVariant { variant },
        }
    }
}

pub struct FunctionBuilder<'a, const IS_FACTORY: bool> {
    registry: &'a mut FunctionRegistry,
    name: String,
    property: Option<FunctionProperty>,
    aliases: Vec<String>,
    functions: Vec<Function>,
    /// The positions in `functions` of the functions followed by their nullable variant.
    nullable_pairs: Vec<(usize, NullableVariant)>,
    factory: Option<FunctionFactory>,
}

pub type ScalarBuilder<'a> = FunctionBuilder<'a, false>;
pub type FactoryBuilder<'a> = FunctionBuilder<'a, true>;

impl<'a, const IS_FACTORY: bool> FunctionBuilder<'a, IS_FACTORY> {
    fn new(registry: &'a mut FunctionRegistry, name: String) -> Self {
        Self {
            registry,
            name,
            property: None,
            aliases: Vec::new(),
            functions: Vec::new(),
            nullable_pairs: Vec::new(),
            factory: None,
        }
    }

    pub fn property(mut self, property: FunctionProperty) -> Self {
        self.property = Some(property);
        self
    }

    pub fn aliases(mut self, aliases: &[&'static str]) -> Self {
        self.aliases
            .extend(aliases.iter().copied().map(str::to_string));
        self
    }

    fn register_common(
        registry: &mut FunctionRegistry,
        name: &str,
        property: Option<FunctionProperty>,
        aliases: Vec<String>,
    ) {
        if let Some(property) = property {
            registry.properties.insert(name.to_string(), property);
        }

        for alias in aliases {
            let previous = registry.aliases.insert(alias, name.to_string());
            if previous.is_some() {
                unreachable!();
            }
        }
    }
}

impl<'a> ScalarBuilder<'a> {
    pub fn function(self) -> ScalarFunctionArityBuilder<Self> {
        ScalarFunctionArityBuilder { builder: self }
    }

    /// Registers a non-nullable overload and its passthrough-nullable variant from type-erased
    /// evaluators without instantiating typed builder wrappers per signature.
    pub fn erased_passthrough_nullable(
        self,
        args_type: Vec<DataType>,
        return_type: DataType,
        calc_domain: Arc<dyn ScalarFunctionDomain>,
        eval_primary: Box<dyn ScalarFunction>,
        eval_nullable: Box<dyn ScalarFunction>,
    ) -> Self {
        self.erased_passthrough_nullable_with_stat(
            args_type,
            return_type,
            calc_domain,
            None,
            eval_primary,
            eval_nullable,
        )
    }

    /// Registers a non-nullable overload and its passthrough-nullable variant from type-erased
    /// evaluators with an optional type-erased stat derivation handler.
    pub fn erased_passthrough_nullable_with_stat(
        self,
        args_type: Vec<DataType>,
        return_type: DataType,
        calc_domain: Arc<dyn ScalarFunctionDomain>,
        derive_stat: Option<Arc<dyn ScalarFunctionStat>>,
        eval_primary: Box<dyn ScalarFunction>,
        eval_nullable: Box<dyn ScalarFunction>,
    ) -> Self {
        TypedFunctionSpec {
            builder: self,
            args_type,
            return_type,
            calc_domain: Some(calc_domain),
            derive_stat: derive_stat.map(StatSpec::Erased),
            nullable: None,
        }
        .passthrough_nullable()
        .finish(Some(eval_primary), Some(eval_nullable))
    }

    /// Registers a non-nullable overload returning a nullable result and its
    /// combine-nullable variant from type-erased evaluators.
    pub fn erased_combine_nullable(
        self,
        args_type: Vec<DataType>,
        return_type: DataType,
        calc_domain: Arc<dyn ScalarFunctionDomain>,
        eval_primary: Box<dyn ScalarFunction>,
        eval_nullable: Box<dyn ScalarFunction>,
    ) -> Self {
        TypedFunctionSpec {
            builder: self,
            args_type,
            return_type,
            calc_domain: Some(calc_domain),
            derive_stat: None,
            nullable: None,
        }
        .combine_nullable()
        .finish(Some(eval_primary), Some(eval_nullable))
    }

    pub fn register(self) -> &'a mut FunctionRegistry {
        let FunctionBuilder {
            registry,
            name,
            property,
            aliases,
            functions,
            nullable_pairs,
            ..
        } = self;

        assert!(
            !functions.is_empty(),
            "at least one function must be provided before registering"
        );

        let first = registry.next_function_id(&name);
        for function in functions {
            assert_eq!(function.signature.name, name);
            registry.register_function(function);
        }
        // Ids follow the order of `functions`, and a nullable variant comes right after its base.
        for (position, nullable) in nullable_pairs {
            let id = first + position;
            registry.record_nullable_input(&name, id, nullable.input(id + 1));
        }

        Self::register_common(registry, &name, property, aliases);

        registry
    }
}

impl<'a> FactoryBuilder<'a> {
    pub fn factory(
        mut self,
        create: impl Fn(
            &[Scalar],
            &[DataType],
            ScalarFunctionArityBuilder<InlineFunctionBuilder>,
        ) -> Option<InlineFunctionBuilder>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        let name = self.name.clone();
        self.factory = Some(FunctionFactory::Closure(Box::new(move |params, args| {
            create(params, args, ScalarFunctionArityBuilder {
                builder: InlineFunctionBuilder::new(name.clone()),
            })
            .map(|builder| Arc::new(builder.finish()))
        })));
        self
    }

    pub fn register(self) -> &'a mut FunctionRegistry {
        let FunctionBuilder {
            registry,
            name,
            property,
            aliases,
            factory,
            ..
        } = self;

        let factory = factory.expect("function factory must be set before registering");

        registry.register_function_factory(&name, factory);

        Self::register_common(registry, &name, property, aliases);

        registry
    }
}

pub struct InlineFunctionBuilder {
    name: String,
    function: Option<Function>,
}

pub trait ScalarFunctionCollect {
    const FOR_FACTORY: bool;
    fn name(&self) -> &str;
    fn collect(&mut self, function: Function);

    /// Collect the nullable variant of the function collected last, if any: a factory collects
    /// it alone.
    fn collect_nullable_variant(&mut self, function: Function, _nullable: NullableVariant) {
        self.collect(function);
    }
}

impl<'a> ScalarFunctionCollect for ScalarBuilder<'a> {
    const FOR_FACTORY: bool = false;

    fn name(&self) -> &str {
        &self.name
    }

    fn collect(&mut self, function: Function) {
        self.functions.push(function);
    }

    fn collect_nullable_variant(&mut self, function: Function, nullable: NullableVariant) {
        // `register` relies on the variant coming right after its base.
        let base = self
            .functions
            .len()
            .checked_sub(1)
            .expect("a nullable variant follows its function");
        self.nullable_pairs.push((base, nullable));
        self.functions.push(function);
    }
}

impl InlineFunctionBuilder {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            function: None,
        }
    }

    pub fn finish(self) -> Function {
        self.function
            .expect("typed builder must produce exactly one function")
    }
}

impl ScalarFunctionCollect for InlineFunctionBuilder {
    const FOR_FACTORY: bool = true;

    fn name(&self) -> &str {
        &self.name
    }

    fn collect(&mut self, function: Function) {
        assert!(self.function.is_none(), "function already built");
        self.function = Some(function);
    }
}

pub struct ScalarFunctionArityBuilder<B> {
    builder: B,
}

impl<B: ScalarFunctionCollect> ScalarFunctionArityBuilder<B> {
    pub fn typed_0_arg<O: ArgType>(self) -> TypedFunctionBuilder<(), O, B> {
        self.typed()
    }

    pub fn typed_1_arg<I: ArgType, O: ArgType>(self) -> TypedFunctionBuilder<(I,), O, B> {
        self.typed()
    }

    pub fn typed_2_arg<I1: ArgType, I2: ArgType, O: ArgType>(
        self,
    ) -> TypedFunctionBuilder<(I1, I2), O, B> {
        self.typed()
    }

    pub fn typed_3_arg<I1: ArgType, I2: ArgType, I3: ArgType, O: ArgType>(
        self,
    ) -> TypedFunctionBuilder<(I1, I2, I3), O, B> {
        self.typed()
    }

    pub fn typed_4_arg<I1: ArgType, I2: ArgType, I3: ArgType, I4: ArgType, O: ArgType>(
        self,
    ) -> TypedFunctionBuilder<(I1, I2, I3, I4), O, B> {
        self.typed()
    }

    /// A function of the arguments `A`, see [`TypedArgs`], that returns `O`.
    pub fn typed<A: TypedArgTypes, O: ArgType>(self) -> TypedFunctionBuilder<A, O, B> {
        TypedFunctionBuilder {
            spec: TypedFunctionSpec {
                builder: self.builder,
                args_type: A::data_types(),
                return_type: O::data_type(),
                calc_domain: None,
                derive_stat: None,
                nullable: None,
            },
            _marker: PhantomData,
        }
    }
}

enum StatSpec {
    Derive(DeriveStat),
    Erased(Arc<dyn ScalarFunctionStat>),
}

impl StatSpec {
    fn to_boxed(&self) -> Box<dyn ScalarFunctionStat> {
        match self {
            StatSpec::Derive(stat) => Box::new(*stat),
            StatSpec::Erased(stat) => Box::new(Arc::clone(stat)),
        }
    }
}

/// Type-erased builder state shared across all `(A, O, F)` typed scalar registrations so that
/// signature assembly, nullable-variant wrapping, and registry insertion are compiled once per
/// collector rather than once per signature.
struct TypedFunctionSpec<B: ScalarFunctionCollect> {
    builder: B,
    args_type: Vec<DataType>,
    return_type: DataType,
    calc_domain: Option<Arc<dyn ScalarFunctionDomain>>,
    derive_stat: Option<StatSpec>,
    nullable: Option<NullableVariant>,
}

impl<B: ScalarFunctionCollect> TypedFunctionSpec<B> {
    fn passthrough_nullable(self) -> Self {
        assert!(
            !self.return_type.is_nullable_or_null(),
            "function `{}` has nullable output, passthrough nullable requires non-nullable types",
            self.builder.name()
        );
        self.with_nullable_variant(NullableVariant::Passthrough)
    }

    fn combine_nullable(self) -> Self {
        assert!(
            self.return_type.is_nullable(),
            "function `{}` has non-nullable output, combine nullable requires nullable output",
            self.builder.name()
        );
        self.with_nullable_variant(NullableVariant::Combine)
    }

    fn with_nullable_variant(mut self, nullable: NullableVariant) -> Self {
        assert!(
            !self.args_type.is_empty() && self.args_type.iter().all(|ty| !ty.is_nullable_or_null()),
            "function `{}` has no or nullable arguments, a nullable variant requires non-nullable arguments",
            self.builder.name()
        );
        self.nullable = Some(nullable);
        self
    }

    fn with_calc_domain(mut self, calc_domain: Arc<dyn ScalarFunctionDomain>) -> Self {
        assert!(self.calc_domain.is_none(), "calc_domain already specified");
        self.calc_domain = Some(calc_domain);
        self
    }

    fn finish(
        self,
        primary_eval: Option<Box<dyn ScalarFunction>>,
        nullable_eval: Option<Box<dyn ScalarFunction>>,
    ) -> B {
        let Self {
            mut builder,
            args_type,
            return_type,
            calc_domain,
            derive_stat,
            nullable,
        } = self;

        let signature = FunctionSignature {
            name: builder.name().to_string(),
            args_type,
            return_type,
        };
        let make_domain = || -> Box<dyn ScalarFunctionDomain> {
            match &calc_domain {
                Some(domain) => Box::new(Arc::clone(domain)),
                None => Box::new(FunctionDomain::<AnyType>::MayThrow),
            }
        };
        let make_stat = || -> Option<Box<dyn ScalarFunctionStat>> {
            derive_stat.as_ref().map(StatSpec::to_boxed)
        };

        if let Some(eval) = primary_eval {
            builder.collect(Function {
                signature: signature.clone(),
                eval: FunctionEval::Scalar {
                    calc_domain: make_domain(),
                    eval,
                    derive_stat: make_stat(),
                },
            });
        }
        if let (Some(nullable), Some(eval)) = (nullable, nullable_eval) {
            let variant = Function::with_passthrough_nullable_boxed(
                signature,
                make_domain(),
                eval,
                make_stat(),
                true,
            );
            builder.collect_nullable_variant(variant, nullable);
        }
        builder
    }
}

/// Builds a function of the typed arguments `A` that returns `O`, and its nullable variant if
/// asked for. The methods that take the domain calculation and the kernel are those of the arity
/// of `A`.
pub struct TypedFunctionBuilder<A: TypedArgs, O: ReturnType, B: ScalarFunctionCollect> {
    spec: TypedFunctionSpec<B>,
    _marker: PhantomData<fn(A) -> O>,
}

impl<A: TypedArgs, O: ReturnType, B: ScalarFunctionCollect> TypedFunctionBuilder<A, O, B> {
    /// Also build the variant for the arguments nullable, which returns NULL where an argument
    /// is NULL, see [`Function::passthrough_nullable`].
    #[inline]
    pub fn passthrough_nullable(self) -> Self {
        Self {
            spec: self.spec.passthrough_nullable(),
            _marker: PhantomData,
        }
    }

    /// As `passthrough_nullable`, for a function that returns a nullable result: the variant
    /// keeps the NULLs of the result.
    #[inline]
    pub fn combine_nullable(self) -> Self {
        Self {
            spec: self.spec.combine_nullable(),
            _marker: PhantomData,
        }
    }

    fn finish_with<F>(self, eval: F) -> B
    where F: Fn(A::Values, &mut EvalContext) -> Value<O> + Copy + Send + Sync + 'static {
        let return_type = self.spec.return_type.clone();
        let make_eval = || -> Box<dyn ScalarFunction> {
            Box::new(TypedFunction::<A, O, F> {
                eval,
                return_type: return_type.clone(),
                _marker: PhantomData,
            })
        };
        let primary_eval = (self.spec.nullable.is_none() || !B::FOR_FACTORY).then(&make_eval);
        let nullable_eval = self.spec.nullable.is_some().then(&make_eval);
        self.spec.finish(primary_eval, nullable_eval)
    }
}

impl<O: ReturnType, B: ScalarFunctionCollect> TypedFunctionBuilder<(), O, B> {
    /// The domain of a call, `MayThrow` if not set. `Full` and `Domain` promise that the call
    /// never fails, see [`FunctionDomain::Full`].
    pub fn calc_domain(
        self,
        calc_domain: impl Fn(&FunctionContext) -> FunctionDomain<O> + Send + Sync + 'static,
    ) -> Self {
        let domain = Arc::new(TypedDomain::<(), O, _> {
            calc_domain: move |ctx: &FunctionContext, (): &()| calc_domain(ctx),
            return_type: self.spec.return_type.clone(),
            _marker: PhantomData,
        });
        Self {
            spec: self.spec.with_calc_domain(domain),
            _marker: PhantomData,
        }
    }

    pub fn derive_stat(
        mut self,
        func: fn(StatCardinality, ctx: &FunctionContext) -> Result<Option<ReturnStat>, String>,
    ) -> Self {
        self.spec.derive_stat = Some(StatSpec::Derive(DeriveStat::Nullary(func)));
        self
    }

    pub fn vectorized<F>(self, eval: F) -> B
    where F: VectorizedFn0<O> + 'static {
        self.finish_with(move |(), ctx| eval(ctx))
    }
}

impl<I: AccessType, O: ReturnType, B: ScalarFunctionCollect> TypedFunctionBuilder<(I,), O, B> {
    pub fn derive_stat(
        mut self,
        func: fn(StatUnaryArg, ctx: &FunctionContext) -> Result<Option<ReturnStat>, String>,
    ) -> Self {
        self.spec.derive_stat = Some(StatSpec::Derive(DeriveStat::Unary(func)));
        self
    }
}

impl<I1: AccessType, I2: AccessType, O: ReturnType, B: ScalarFunctionCollect>
    TypedFunctionBuilder<(I1, I2), O, B>
{
    pub fn derive_stat(
        mut self,
        func: fn(StatBinaryArg, ctx: &FunctionContext) -> Result<Option<ReturnStat>, String>,
    ) -> Self {
        self.spec.derive_stat = Some(StatSpec::Derive(DeriveStat::Binary(func)));
        self
    }
}

/// The methods of [`TypedFunctionBuilder`] that take the domain calculation and the kernel of a
/// function of 1 to 4 arguments, in the shape of that arity.
macro_rules! impl_typed_function_builder {
    (
        $VectorizedFn:ident,
        $vectorize:ident,
        $try_vectorize_with_builder:ident,
        $($I:ident $arg:ident $domain:ident),+
    ) => {
        impl<$($I: AccessType,)+ O: ReturnType, B: ScalarFunctionCollect>
            TypedFunctionBuilder<($($I,)+), O, B>
        {
            /// The domain of a call, `MayThrow` if not set. `Full` and `Domain` promise that the
            /// call never fails, see [`FunctionDomain::Full`].
            pub fn calc_domain(
                self,
                calc_domain: impl Fn(&FunctionContext, $(&$I::Domain),+) -> FunctionDomain<O>
                + Send
                + Sync
                + 'static,
            ) -> Self {
                let domain = Arc::new(TypedDomain::<($($I,)+), O, _> {
                    calc_domain: move |ctx: &FunctionContext, ($($domain,)+): &($($I::Domain,)+)| {
                        calc_domain(ctx, $($domain),+)
                    },
                    return_type: self.spec.return_type.clone(),
                    _marker: PhantomData,
                });
                Self {
                    spec: self.spec.with_calc_domain(domain),
                    _marker: PhantomData,
                }
            }

            pub fn vectorized<F>(self, func: F) -> B
            where F: $VectorizedFn<$($I,)+ O> + 'static {
                self.finish_with(move |($($arg,)+), ctx| func($($arg,)+ ctx))
            }

            pub fn each_row<F>(self, func: F) -> B
            where F: Fn($($I::ScalarRef<'_>,)+ &mut EvalContext) -> O::Scalar
                    + Send
                    + Sync
                    + Copy
                    + 'static {
                self.vectorized($vectorize(func))
            }

            /// As `each_row`, for a kernel that may fail, see `try_vectorize_with_builder_1_arg`.
            pub fn each_row_throw<F, E>(self, func: F) -> B
            where
                E: fmt::Display + 'static,
                F: Fn($($I::ScalarRef<'_>,)+ &mut EvalContext) -> Result<O::Scalar, E>
                    + Send
                    + Sync
                    + Copy
                    + 'static,
            {
                self.vectorized($try_vectorize_with_builder::<$($I,)+ O, E>(
                    move |$($arg,)+ output, ctx| match func($($arg,)+ ctx) {
                        Ok(value) => {
                            O::push_item(output, O::to_scalar_ref(&value));
                            Ok(())
                        }
                        Err(err) => {
                            O::push_default(output);
                            Err(err)
                        }
                    },
                ))
            }
        }
    };
}

impl_typed_function_builder!(
    VectorizedFn1,
    vectorize_1_arg,
    try_vectorize_with_builder_1_arg,
    I1 arg1 domain1
);
impl_typed_function_builder!(
    VectorizedFn2,
    vectorize_2_arg,
    try_vectorize_with_builder_2_arg,
    I1 arg1 domain1,
    I2 arg2 domain2
);
impl_typed_function_builder!(
    VectorizedFn3,
    vectorize_3_arg,
    try_vectorize_with_builder_3_arg,
    I1 arg1 domain1,
    I2 arg2 domain2,
    I3 arg3 domain3
);
impl_typed_function_builder!(
    VectorizedFn4,
    vectorize_4_arg,
    try_vectorize_with_builder_4_arg,
    I1 arg1 domain1,
    I2 arg2 domain2,
    I3 arg3 domain3,
    I4 arg4 domain4
);

/// The domain calculation of a typed function on the domains of [`AnyType`].
struct TypedDomain<A: TypedArgs, O: ReturnType, F> {
    calc_domain: F,
    return_type: DataType,
    _marker: PhantomData<fn(A) -> O>,
}

impl<A, O, F> ScalarFunctionDomain for TypedDomain<A, O, F>
where
    A: TypedArgs,
    O: ReturnType,
    F: Fn(&FunctionContext, &A::Domains) -> FunctionDomain<O> + Send + Sync + 'static,
{
    fn domain_eval(&self, ctx: &FunctionContext, domains: &[Domain]) -> FunctionDomain<AnyType> {
        (self.calc_domain)(ctx, &A::downcast_domains(domains))
            .map(|domain| O::upcast_domain_with_type(domain, &self.return_type))
    }
}

/// The kernel of a typed function on the values of [`AnyType`].
struct TypedFunction<A, O, F> {
    eval: F,
    return_type: DataType,
    _marker: PhantomData<fn(A) -> O>,
}

impl<A, O, F> ScalarFunction for TypedFunction<A, O, F>
where
    A: TypedArgs,
    O: ReturnType,
    F: Fn(A::Values, &mut EvalContext) -> Value<O> + Send + Sync + 'static,
{
    fn eval(&self, args: &[Value<AnyType>], ctx: &mut EvalContext) -> Value<AnyType> {
        let value = (self.eval)(A::downcast_values(args), ctx);
        Value::upcast_with_type(value, &self.return_type)
    }
}
