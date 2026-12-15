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

//! Shorthands for typed functions of the [`ScalarBuilder`](super::function_builder::ScalarBuilder).

use super::register_vectorize::*;
use crate::EvalContext;
use crate::FunctionContext;
use crate::FunctionDomain;
use crate::FunctionRegistry;
use crate::types::*;
use crate::values::Value;

/// `register_*` of a vectorized kernel `func` of the arguments `$I`, which returns `$Out`, built
/// with the builder methods `$method`.
macro_rules! register_vectorized {
    ($register:ident, [$($I:ident),+], $Out:ty $(, $method:ident)*) => {
        pub fn $register<$($I: ArgType,)+ O: ArgType, F, G>(
            &mut self,
            name: &str,
            calc_domain: F,
            func: G,
        ) where
            F: Fn(&FunctionContext, $(&$I::Domain),+) -> FunctionDomain<$Out>
                + 'static
                + Clone
                + Copy
                + Send
                + Sync,
            G: Fn($(Value<$I>,)+ &mut EvalContext) -> Value<$Out>
                + 'static
                + Clone
                + Copy
                + Send
                + Sync,
        {
            self.scalar_builder(name)
                .function()
                .typed::<($($I,)+), $Out>()
                $(.$method())*
                .calc_domain(calc_domain)
                .vectorized(func)
                .register();
        }
    };
}

impl FunctionRegistry {
    pub fn register_1_arg<I1: ArgType, O: ArgType, G>(
        &mut self,
        name: &str,
        calc_domain: fn(&FunctionContext, &I1::Domain) -> FunctionDomain<O>,
        func: G,
    ) where
        G: Fn(I1::ScalarRef<'_>, &mut EvalContext) -> O::Scalar
            + 'static
            + Clone
            + Copy
            + Send
            + Sync,
    {
        self.scalar_builder(name)
            .function()
            .typed_1_arg::<I1, O>()
            .passthrough_nullable()
            .calc_domain(calc_domain)
            .each_row(func)
            .register();
    }

    pub fn register_2_arg<I1: ArgType, I2: ArgType, O: ArgType, G>(
        &mut self,
        name: &str,
        calc_domain: fn(&FunctionContext, &I1::Domain, &I2::Domain) -> FunctionDomain<O>,
        func: G,
    ) where
        G: Fn(I1::ScalarRef<'_>, I2::ScalarRef<'_>, &mut EvalContext) -> O::Scalar
            + 'static
            + Clone
            + Copy
            + Send
            + Sync,
    {
        self.scalar_builder(name)
            .function()
            .typed_2_arg::<I1, I2, O>()
            .passthrough_nullable()
            .calc_domain(calc_domain)
            .each_row(func)
            .register();
    }

    pub fn register_3_arg<I1: ArgType, I2: ArgType, I3: ArgType, O: ArgType, F, G>(
        &mut self,
        name: &str,
        calc_domain: F,
        func: G,
    ) where
        F: Fn(&FunctionContext, &I1::Domain, &I2::Domain, &I3::Domain) -> FunctionDomain<O>
            + 'static
            + Clone
            + Copy
            + Send
            + Sync,
        G: Fn(
                I1::ScalarRef<'_>,
                I2::ScalarRef<'_>,
                I3::ScalarRef<'_>,
                &mut EvalContext,
            ) -> O::Scalar
            + 'static
            + Clone
            + Copy
            + Send
            + Sync,
    {
        self.register_passthrough_nullable_3_arg::<I1, I2, I3, O, _, _>(
            name,
            calc_domain,
            vectorize_3_arg(func),
        )
    }

    pub fn register_4_arg<I1: ArgType, I2: ArgType, I3: ArgType, I4: ArgType, O: ArgType, F, G>(
        &mut self,
        name: &str,
        calc_domain: F,
        func: G,
    ) where
        F: Fn(
                &FunctionContext,
                &I1::Domain,
                &I2::Domain,
                &I3::Domain,
                &I4::Domain,
            ) -> FunctionDomain<O>
            + 'static
            + Clone
            + Copy
            + Send
            + Sync,
        G: Fn(
                I1::ScalarRef<'_>,
                I2::ScalarRef<'_>,
                I3::ScalarRef<'_>,
                I4::ScalarRef<'_>,
                &mut EvalContext,
            ) -> O::Scalar
            + 'static
            + Clone
            + Copy
            + Send
            + Sync,
    {
        self.register_passthrough_nullable_4_arg::<I1, I2, I3, I4, O, _, _>(
            name,
            calc_domain,
            vectorize_4_arg(func),
        )
    }

    pub fn register_passthrough_nullable_1_arg<I1: ArgType, O: ArgType, G>(
        &mut self,
        name: &str,
        calc_domain: fn(&FunctionContext, &I1::Domain) -> FunctionDomain<O>,
        func: G,
    ) where
        G: Fn(Value<I1>, &mut EvalContext) -> Value<O> + 'static + Clone + Copy + Send + Sync,
    {
        self.scalar_builder(name)
            .function()
            .typed_1_arg::<I1, O>()
            .passthrough_nullable()
            .calc_domain(calc_domain)
            .vectorized(func)
            .register();
    }

    register_vectorized!(
        register_passthrough_nullable_2_arg,
        [I1, I2],
        O,
        passthrough_nullable
    );
    register_vectorized!(
        register_passthrough_nullable_3_arg,
        [I1, I2, I3],
        O,
        passthrough_nullable
    );
    register_vectorized!(
        register_passthrough_nullable_4_arg,
        [I1, I2, I3, I4],
        O,
        passthrough_nullable
    );

    // A function of a vectorized kernel that returns a nullable result, and its variant for the
    // arguments nullable, which keeps the NULLs of the result.
    register_vectorized!(
        register_combine_nullable_1_arg,
        [I1],
        NullableType<O>,
        combine_nullable
    );
    register_vectorized!(
        register_combine_nullable_2_arg,
        [I1, I2],
        NullableType<O>,
        combine_nullable
    );

    // A function of a vectorized kernel alone, whose signature may take nullable arguments.
    register_vectorized!(register_1_arg_core, [I1], O);
    register_vectorized!(register_2_arg_core, [I1, I2], O);
    register_vectorized!(register_3_arg_core, [I1, I2, I3], O);
    register_vectorized!(register_4_arg_core, [I1, I2, I3, I4], O);

    pub fn register_0_arg_core<O: ArgType, G>(
        &mut self,
        name: &str,
        calc_domain: fn(&FunctionContext) -> FunctionDomain<O>,
        func: G,
    ) where
        G: Fn(&mut EvalContext) -> Value<O> + 'static + Clone + Copy + Send + Sync,
    {
        self.scalar_builder(name)
            .function()
            .typed_0_arg::<O>()
            .calc_domain(calc_domain)
            .vectorized(func)
            .register();
    }
}
