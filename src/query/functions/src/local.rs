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

use std::borrow::Borrow;
use std::borrow::Cow;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::OnceLock;

use databend_common_ast::Span;
use databend_common_exception::Result;
use databend_common_expression::AutoCastRules;
use databend_common_expression::ColumnIndex;
use databend_common_expression::DynamicCastRule;
use databend_common_expression::Expr;
use databend_common_expression::Function;
use databend_common_expression::FunctionCall;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionID;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::Scalar;
use databend_common_expression::Value;
use databend_common_expression::eval_function_call;
use databend_common_expression::type_check::ResolvedFunction;
use databend_common_expression::type_check::resolve_function_with_candidates;
use databend_common_expression::type_check::try_check_function;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::DataType;
#[doc(hidden)]
pub use inventory;
use itertools::Itertools;

use crate::BUILTIN_FUNCTIONS;

/// A builtin function that the code calls by a fixed name, with its overloads collected from
/// [`BUILTIN_FUNCTIONS`] once, so that a call does not look the function up by name.
///
/// The functions of all call sites are collected together at the first use of any of them.
pub struct LocalFunction {
    /// The name of the calls, which may be an alias.
    name: &'static str,
    overloads: OnceLock<Overloads>,
}

struct Overloads {
    /// The name that the overloads are registered under.
    canonical_name: &'static str,
    /// The builtins by their numbers of arguments, and then in the order of their IDs, so
    /// that the builtins of a number of arguments are in the order that candidate search
    /// finds them.
    builtins: Vec<(FunctionID, Arc<Function>)>,
    /// The IDs of the factories, in order. A factory may create the function for any number
    /// of arguments.
    factories: Vec<usize>,
    auto_cast_rules: AutoCastRules<'static>,
    dynamic_cast_rules: &'static [DynamicCastRule],
}

/// An overload of a number of arguments.
enum Candidate<'a> {
    Builtin(&'a (FunctionID, Arc<Function>)),
    Factory(usize),
}

#[doc(hidden)]
pub struct LocalFunctionRef(pub &'static LocalFunction);

inventory::collect!(LocalFunctionRef);

static LOCAL_FUNCTIONS: LazyLock<()> = LazyLock::new(|| {
    for function in inventory::iter::<LocalFunctionRef> {
        function.0.collect();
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
        LocalFunction {
            name,
            overloads: OnceLock::new(),
        }
    }

    pub fn name(&self) -> &'static str {
        self.name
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

    /// The call of the function on `args` at `span`, as [`check_function`] checks it.
    ///
    /// An overload that takes the arguments as they are is the one that `check_function`
    /// chooses, unless a generic builtin or a factory comes before it, see
    /// [`Overloads::take_as_is`]. Otherwise the call chooses among the overloads as
    /// `check_function` does, casting the arguments.
    ///
    /// [`check_function`]: databend_common_expression::type_check::check_function
    pub fn check_with_span<I: ColumnIndex>(
        &self,
        span: Span,
        params: &[Scalar],
        args: Vec<Expr<I>>,
    ) -> Result<Expr<I>> {
        let overloads = self.overloads();
        // The types of the arguments, which only the factories take.
        let mut args_type = None;
        // `check_function` takes the first overload of grouping whatever the arguments.
        if overloads.canonical_name != "grouping"
            && let Some((id, function, generics, return_type)) =
                overloads.take_as_is(params, &args, &mut args_type)
        {
            return Ok(Expr::FunctionCall(FunctionCall {
                span,
                id: Box::new(id),
                function,
                generics,
                args,
                return_type,
            }));
        }
        let builtins = overloads.builtins(args.len());
        if overloads.factories.is_empty() {
            return overloads.check_among(span, builtins, params, args);
        }
        // The builtins are borrowed, and the functions that the factories create are owned.
        let args_type = args_type.get_or_insert_with(|| arg_types(&args));
        let candidates = overloads
            .in_order(builtins)
            .filter_map(|candidate| match candidate {
                Candidate::Builtin(builtin) => Some(Cow::Borrowed(builtin)),
                Candidate::Factory(id) => overloads.create(id, params, args_type).map(Cow::Owned),
            })
            .collect::<Vec<_>>();
        overloads.check_among(span, &candidates, params, args)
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

    fn overloads(&self) -> &Overloads {
        LazyLock::force(&LOCAL_FUNCTIONS);
        self.collect()
    }

    fn collect(&self) -> &Overloads {
        self.overloads.get_or_init(|| {
            let name = self.name;
            let registry: &'static FunctionRegistry = &BUILTIN_FUNCTIONS;
            let canonical_name = registry.aliases.get(name).map_or(name, String::as_str);
            let builtins = registry
                .funcs
                .get(canonical_name)
                .into_iter()
                .flatten()
                .filter(|(_, function)| function.signature.name == canonical_name)
                .sorted_by_key(|(id, function)| (function.signature.args_type.len(), id.id()))
                .cloned()
                .collect::<Vec<_>>();
            let factories = registry
                .factories
                .get(canonical_name)
                .into_iter()
                .flatten()
                .map(|(_, id)| *id)
                .sorted()
                .collect::<Vec<_>>();
            assert!(
                !builtins.is_empty() || !factories.is_empty(),
                "function `{name}` does not exist"
            );
            Overloads {
                canonical_name,
                builtins,
                factories,
                auto_cast_rules: registry.get_auto_cast_rules(canonical_name),
                dynamic_cast_rules: registry.get_dynamic_cast_rules(canonical_name),
            }
        })
    }
}

impl Overloads {
    /// The overload that `check_function` would choose, when one takes `args` without a cast.
    ///
    /// `check_function` takes the first candidate that accepts the arguments, with casts. A
    /// builtin that takes them as they are is that one: `FunctionRegistry::check_ambiguity`
    /// rejects a registry where an earlier builtin accepts the arguments of a later one with
    /// casts. It does not check generic builtins and factories, so after one of them this gives
    /// up, and one of them is taken only as the first candidate.
    fn take_as_is<I: ColumnIndex>(
        &self,
        params: &[Scalar],
        args: &[Expr<I>],
        args_type: &mut Option<Vec<DataType>>,
    ) -> Option<(FunctionID, Arc<Function>, Vec<DataType>, DataType)> {
        // Whether a builtin that does not take the arguments as they are came before.
        let mut after_candidate = false;
        for candidate in self.in_order(self.builtins(args.len())) {
            match candidate {
                Candidate::Builtin((id, function)) => {
                    let generic = function
                        .signature
                        .args_type
                        .iter()
                        .any(DataType::has_generic);
                    if generic && after_candidate {
                        return None;
                    }
                    match without_cast(args, function) {
                        Some((generics, return_type)) => {
                            return Some((id.clone(), function.clone(), generics, return_type));
                        }
                        None if generic => return None,
                        None => after_candidate = true,
                    }
                }
                Candidate::Factory(id) => {
                    if after_candidate {
                        return None;
                    }
                    let args_type = args_type.get_or_insert_with(|| arg_types(args));
                    let Some((id, function)) = self.create(id, params, args_type) else {
                        continue;
                    };
                    let (generics, return_type) = without_cast(args, &function)?;
                    return Some((id, function, generics, return_type));
                }
            }
        }
        None
    }

    /// `check_function` among `candidates`, the overloads of the arguments.
    fn check_among<I: ColumnIndex>(
        &self,
        span: Span,
        candidates: &[impl Borrow<(FunctionID, Arc<Function>)>],
        params: &[Scalar],
        args: Vec<Expr<I>>,
    ) -> Result<Expr<I>> {
        let (index, signature) = resolve_function_with_candidates(
            span,
            self.canonical_name,
            params,
            &args,
            candidates,
            self.auto_cast_rules,
            self.dynamic_cast_rules,
            &BUILTIN_FUNCTIONS,
        )?;
        Ok(ResolvedFunction {
            candidate: Cow::Borrowed(candidates[index].borrow()),
            signature,
        }
        .into_expr(span, args))
    }

    /// The builtins of `arity` arguments.
    fn builtins(&self, arity: usize) -> &[(FunctionID, Arc<Function>)] {
        let len = |(_, function): &(FunctionID, Arc<Function>)| function.signature.args_type.len();
        let start = self
            .builtins
            .partition_point(|builtin| len(builtin) < arity);
        let end = self
            .builtins
            .partition_point(|builtin| len(builtin) <= arity);
        &self.builtins[start..end]
    }

    /// `builtins` and the factories, in the order of their IDs.
    fn in_order<'a>(
        &'a self,
        builtins: &'a [(FunctionID, Arc<Function>)],
    ) -> impl Iterator<Item = Candidate<'a>> {
        let builtins = builtins
            .iter()
            .map(|builtin| (builtin.0.id(), Candidate::Builtin(builtin)));
        let factories = self
            .factories
            .iter()
            .map(|id| (*id, Candidate::Factory(*id)));
        builtins
            .merge_by(factories, |(lhs, _), (rhs, _)| lhs < rhs)
            .map(|(_, candidate)| candidate)
    }

    fn create(
        &self,
        factory: usize,
        params: &[Scalar],
        args_type: &[DataType],
    ) -> Option<(FunctionID, Arc<Function>)> {
        BUILTIN_FUNCTIONS.create_factory_function(self.canonical_name, factory, params, args_type)
    }
}

fn arg_types<I: ColumnIndex>(args: &[Expr<I>]) -> Vec<DataType> {
    args.iter().map(|arg| arg.data_type().clone()).collect()
}

/// The generics and return type of `function` on `args`, when its signature takes them without
/// a cast.
fn without_cast<I: ColumnIndex>(
    args: &[Expr<I>],
    function: &Function,
) -> Option<(Vec<DataType>, DataType)> {
    let signature = &function.signature;
    // A factory may create a function of another number of arguments, which `zip` would not
    // notice.
    if signature.args_type.len() != args.len() {
        return None;
    }
    if !signature.args_type.iter().any(DataType::has_generic) {
        let same = args
            .iter()
            .zip(&signature.args_type)
            .all(|(arg, ty)| arg.data_type() == ty);
        return same.then(|| (vec![], signature.return_type.clone()));
    }
    let checked = try_check_function(args, signature, &[], &[], &BUILTIN_FUNCTIONS)?;
    let as_is = checked
        .arg_casts
        .iter()
        .all(|cast| cast.dest_type.is_none());
    as_is.then_some((checked.generics, checked.return_type))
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
