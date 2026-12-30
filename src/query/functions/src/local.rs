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

//! Builtin functions that the code calls by a fixed name, see [`local_fn!`](crate::local_fn).

use std::sync::LazyLock;
use std::sync::OnceLock;

use databend_common_ast::Span;
use databend_common_exception::Result;
use databend_common_expression::ColumnIndex;
use databend_common_expression::Expr;
use databend_common_expression::FunctionCall;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionFamily;
use databend_common_expression::Scalar;
use databend_common_expression::Value;
use databend_common_expression::eval_function_call;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::DataType;
#[doc(hidden)]
pub use inventory;

use crate::BUILTIN_FUNCTIONS;

/// A fixed-name call site. Cache the family, never a particular overload:
/// the parameters and argument types can change from call to call.
pub struct LocalFunction {
    name: &'static str,
    family: OnceLock<FunctionFamily<'static>>,
}

#[doc(hidden)]
pub struct LocalFunctionRef(pub &'static LocalFunction);

inventory::collect!(LocalFunctionRef);

static LOCAL_FUNCTIONS: LazyLock<()> = LazyLock::new(|| {
    for function in inventory::iter::<LocalFunctionRef> {
        function.0.family();
    }
});

/// Collects the functions of every [`local_fn!`](crate::local_fn) call site linked into the
/// binary, panicking on the first one that does not exist.
pub fn resolve_local_functions() {
    LazyLock::force(&LOCAL_FUNCTIONS);
}

impl LocalFunction {
    #[doc(hidden)]
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            family: OnceLock::new(),
        }
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    fn family(&self) -> &FunctionFamily<'static> {
        self.family.get_or_init(|| {
            let family = BUILTIN_FUNCTIONS.family(self.name);
            assert!(
                BUILTIN_FUNCTIONS.contains(family.name()),
                "function `{}` does not exist",
                self.name
            );
            family
        })
    }

    /// [`Self::check`] without parameters.
    pub fn call<I: ColumnIndex>(&self, args: Vec<Expr<I>>) -> Result<Expr<I>> {
        self.check(&[], args)
    }

    /// [`Self::check_with_span`] without parameters.
    pub fn call_with_span<I: ColumnIndex>(
        &self,
        span: Span,
        args: Vec<Expr<I>>,
    ) -> Result<Expr<I>> {
        self.check_with_span(span, &[], args)
    }

    /// [`Self::check_with_span`] without a span.
    pub fn check<I: ColumnIndex>(&self, params: &[Scalar], args: Vec<Expr<I>>) -> Result<Expr<I>> {
        self.check_with_span(None, params, args)
    }

    /// Check the call using the same overloads and cast rules as a lookup by name.
    pub fn check_with_span<I: ColumnIndex>(
        &self,
        span: Span,
        params: &[Scalar],
        args: Vec<Expr<I>>,
    ) -> Result<Expr<I>> {
        resolve_local_functions();
        let family = self.family();
        // BUILTIN_FUNCTIONS is validated by check_ambiguity at registration.
        if let Some((id, function)) = family.exact_builtin(args.iter().map(Expr::data_type)) {
            return Ok(FunctionCall {
                span,
                id: Box::new(id.clone()),
                function: function.clone(),
                generics: vec![],
                args,
                return_type: function.signature.return_type.clone(),
            }
            .into());
        }
        family.check(span, params, args)
    }

    /// Evaluates the function on `args` of `num_rows` rows, as
    /// [`eval_function`](databend_common_expression::eval_function) does.
    pub fn eval(
        &self,
        args: impl IntoIterator<Item = (Value<AnyType>, DataType)>,
        func_ctx: &FunctionContext,
        num_rows: usize,
    ) -> Result<(Value<AnyType>, DataType)> {
        eval_function_call(None, args, func_ctx, num_rows, &BUILTIN_FUNCTIONS, |args| {
            self.call(args)
        })
    }
}

/// The builtin function of a fixed name, as a `&'static` [`LocalFunction`], e.g.
/// `local_fn!("eq").call(args)` or `local_fn!("siphash").eval(args, func_ctx, num_rows)`.
#[macro_export]
macro_rules! local_fn {
    ($name:expr $(,)?) => {{
        static FUNCTION: $crate::local::LocalFunction = $crate::local::LocalFunction::new($name);
        $crate::local::inventory::submit! { $crate::local::LocalFunctionRef(&FUNCTION) }
        &FUNCTION
    }};
}
