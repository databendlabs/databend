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

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::fmt::Debug;
use std::ops::Not;
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;

use chrono::DateTime;
use chrono::Utc;
use chrono_tz::Tz;
use databend_common_ast::Span;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_io::GeometryDataType;
use databend_common_io::prelude::BinaryDisplayFormat;
use databend_common_timezone::local_datetime_at;
use enum_as_inner::EnumAsInner;
use itertools::Itertools;
use serde::Deserialize;
use serde::Serialize;
use smallvec::SmallVec;

use self::function_factory::FunctionFactoryHelper;
use crate::ColumnIndex;
use crate::ContextDeps;
use crate::Expr;
use crate::FunctionDomain;
use crate::Scalar;
use crate::cast_plan::RegisteredCast;
use crate::cast_plan::resolve_registered_cast;
use crate::function_stat::DeriveStat;
use crate::function_stat::ScalarFunctionStat;
use crate::property::Domain;
use crate::property::EvaluationStability;
use crate::property::FunctionProperty;
use crate::type_check::try_unify_signature;
use crate::types::*;
use crate::utils::display::MAX_ERROR_ARG_CHARS;
use crate::utils::display::MAX_ERROR_MESSAGE_CHARS;
use crate::utils::display::truncated_display;
use crate::utils::serialize::uniform_date;
use crate::values::Value;

pub mod comparison;
pub mod function_builder;
pub mod function_factory;
pub mod function_stat;
pub mod register;
pub mod register_comparison;
pub mod register_vectorize;
pub mod stat_distribution;

pub type AutoCastRules<'a> = &'a [(DataType, DataType)];
pub type DynamicCastRule = Arc<dyn Fn(&DataType, &DataType) -> bool + Send + Sync>;
pub type DynamicCastRules = Vec<DynamicCastRule>;

/// A function to build function depending on the const parameters and the type of arguments (before coercion).
///
/// The first argument is the const parameters and the second argument is the types of arguments.
pub trait FunctionFactoryClosure =
    Fn(&[Scalar], &[DataType]) -> Option<Arc<Function>> + Send + Sync + 'static;

pub enum FunctionFactory {
    Closure(Box<dyn FunctionFactoryClosure>),
    Helper(FunctionFactoryHelper),
}

impl FunctionFactory {
    fn create(&self, params: &[Scalar], args: &[DataType]) -> Option<Arc<Function>> {
        match self {
            FunctionFactory::Closure(closure) => closure(params, args),
            FunctionFactory::Helper(factory) => (factory.create)(params, args),
        }
    }
}

pub struct Function {
    pub signature: FunctionSignature,
    pub eval: FunctionEval,
}

#[derive(Debug, Clone)]
pub struct FunctionSignature {
    pub name: String,
    pub args_type: Vec<DataType>,
    pub return_type: DataType,
}

pub trait ScalarFunctionDomain: Send + Sync + 'static {
    fn domain_eval(&self, ctx: &FunctionContext, domains: &[Domain]) -> FunctionDomain<AnyType>;

    fn into_boxed(self) -> Box<dyn ScalarFunctionDomain>
    where Self: Sized {
        Box::new(self)
    }
}

pub trait ScalarFunction: Send + Sync + 'static {
    fn eval(&self, args: &[Value<AnyType>], ctx: &mut EvalContext) -> Value<AnyType>;

    /// Whether `eval` accepts [`crate::Column::Encoded`] arguments. Column arguments
    /// of functions that return `false` are decoded before the call.
    fn accepts_encoded_args(&self) -> bool {
        false
    }

    fn into_boxed(self) -> Box<dyn ScalarFunction>
    where Self: Sized {
        Box::new(self)
    }
}

#[derive(EnumAsInner)]
pub enum FunctionEval {
    /// Scalar function that returns a single value.
    Scalar {
        /// Given the domains of the arguments, return the domain of the output value.
        calc_domain: Box<dyn ScalarFunctionDomain>,

        derive_stat: Option<Box<dyn ScalarFunctionStat>>,
        /// Given a set of arguments, return a single value.
        /// The result must be in the same length as the input arguments if its a column.
        eval: Box<dyn ScalarFunction>,
    },
    /// Set-returning-function that input a scalar and then return a set.
    SRF {
        /// Given multiple rows, return multiple sets of results
        /// for each input row, along with the number of rows in each set.
        eval: Box<
            dyn Fn(
                    &[Value<AnyType>],
                    &mut EvalContext,
                    &mut [usize],
                ) -> Vec<(Value<AnyType>, usize)>
                + Send
                + Sync,
        >,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct FunctionContext {
    pub tz: Tz,
    /// Instant the query started, used by `now()`, `today()` and friends.
    pub now: DateTime<Utc>,
    pub rounding_mode: bool,
    pub disable_variant_check: bool,
    /// Re-serialize and re-parse VARIANT inputs of `parse_json` to repair legacy invalid JSONB.
    pub enable_parse_json_variant_reparse: bool,
    pub enable_selector_executor: bool,

    pub geometry_output_format: GeometryDataType,
    pub binary_input_format: BinaryDisplayFormat,
    pub binary_output_format: BinaryDisplayFormat,
    pub parse_datetime_ignore_remainder: bool,
    pub enable_strict_datetime_parser: bool,
    pub enable_auto_detect_datetime_format: bool,
    pub random_function_seed: bool,
    pub week_start: u8,
    pub date_format_style: String,
    pub query_specific_values: QuerySpecificValues,
}

/// Records what the values computed for the current query depend on besides the data: either
/// nothing that could key them, so that a value is valid only for this query, such as that of
/// `now()` or `rand()`, or the `ContextDeps` that queries must agree on to share them, such as
/// the date of `today()`. The planner cache does not store a logical plan built while a value
/// of the first kind was computed, and keys one by the values of the context of the second.
///
/// Clones share one record, and the record is never cleared within a query. Comparisons
/// ignore it.
#[derive(Debug, Clone, Default)]
pub struct QuerySpecificValues(Option<Arc<AtomicU32>>);

impl QuerySpecificValues {
    /// Outside the bits of `ContextDep`.
    const QUERY: u32 = 1 << 31;

    pub fn tracked() -> Self {
        Self(Some(Arc::new(AtomicU32::new(0))))
    }

    /// Records that a value valid only for this query was computed.
    pub fn record(&self) {
        self.set(Self::QUERY);
    }

    /// Records that a value depending on `deps` was computed or bound.
    pub fn record_deps(&self, deps: impl Into<ContextDeps>) {
        self.set(deps.into().bits());
    }

    /// Whether a value valid only for this query was computed.
    pub fn recorded(&self) -> bool {
        self.get() & Self::QUERY != 0
    }

    /// The context the recorded values depend on.
    pub fn deps(&self) -> ContextDeps {
        ContextDeps::from_bits_truncate(self.get() & !Self::QUERY)
    }

    fn set(&self, bits: u32) {
        if bits == 0 {
            return;
        }
        if let Some(recorded) = &self.0 {
            recorded.fetch_or(bits, Ordering::Relaxed);
        }
    }

    fn get(&self) -> u32 {
        self.0
            .as_ref()
            .map_or(0, |recorded| recorded.load(Ordering::Relaxed))
    }
}

impl PartialEq for QuerySpecificValues {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl FunctionContext {
    /// The date the query started on in the session time zone, as days since the epoch: the
    /// value of `today()`.
    pub fn today(&self) -> i32 {
        let Some((local, _)) = local_datetime_at(&self.tz, self.now.timestamp()) else {
            return 0;
        };
        uniform_date(local.date())
    }

    /// A copy whose evaluations are not recorded, for values used only in estimates.
    pub fn untracked(&self) -> Self {
        Self {
            query_specific_values: QuerySpecificValues::default(),
            ..self.clone()
        }
    }
}

impl Default for FunctionContext {
    fn default() -> Self {
        FunctionContext {
            tz: Tz::UTC,
            now: DateTime::UNIX_EPOCH,
            rounding_mode: false,
            disable_variant_check: false,
            enable_parse_json_variant_reparse: true,
            enable_selector_executor: true,

            geometry_output_format: Default::default(),
            binary_input_format: BinaryDisplayFormat::Utf8,
            binary_output_format: BinaryDisplayFormat::Utf8,
            parse_datetime_ignore_remainder: false,
            enable_strict_datetime_parser: true,
            enable_auto_detect_datetime_format: false,
            random_function_seed: false,
            week_start: 0,
            date_format_style: "oracle".to_string(),
            query_specific_values: QuerySpecificValues::default(),
        }
    }
}

/// The state of one call of a scalar function, shared by its driver, the nullable wrappers, the
/// dispatchers and the kernel.
///
/// The context is compact: one `&mut` passes through every layer of the call, and some fields
/// mean different things at different points of the call instead of having a field each.
///
/// - `num_rows` is the row space of the call, which row indexes and error bitmaps refer to: the
///   rows of the block, or the entries of the dictionary in a dictionary evaluation, which the
///   evaluator sets for the call and resets after it. A call on scalars computes one value but
///   keeps the `num_rows` of the block.
/// - `validity` holds the active rows of the caller when the call starts. Inside the call, a
///   nullable wrapper narrows it to the active rows whose arguments are not NULL and leaves it
///   narrowed, so it then holds the rows the call runs for. Out of the call, the driver restores the rows of the
///   caller.
/// - `errors` is what the call reports. For `is_not_error` it is also the input: the evaluator
///   puts there the errors of its arguments. An error of a single row is dropped when its row is
///   not active at the time it is recorded (`Self::set_error`). An error of the whole call
///   (`EvalErrors::All`) is scoped to the rows the call ran for only when the call ends.
/// - Whether a call runs on scalars is not stored: each layer that needs it reads it from the
///   arguments.
///
/// This works because of the rules below. They are the current design, and may change while the
/// behaviors of an evaluation, tested in `tests/it/evaluator.rs`, stay. The tests of this module
/// and of `register_vectorize` check the driver and the dispatchers; the other rules are kept by
/// the code that uses the context.
///
/// - A wrapper only narrows `validity`, never widens it, so one field is enough for any nesting:
///   at the end of the call it holds the rows that the innermost call ran for.
/// - Only the driver of a call scopes the errors and restores `validity`, in that order:
///   `Self::call_function`, and the evaluator for a set-returning function. A wrapper or a kernel
///   only records errors and narrows the rows. Code that
///   calls a `ScalarFunction` without the driver sees errors of the whole call that are not
///   scoped yet.
/// - A call only adds errors, and the first message is kept. A call that must not change the
///   errors of its caller, e.g. a speculative conversion, runs on a context of its own.
/// - Nothing runs two calls one after the other on the same context: the second would see the
///   rows narrowed by the first, and its errors.
/// - The value of an inactive row may be anything, so a dispatcher pushes the default value for
///   a row that does not run, and `error_to_null` turns an error of the whole call into NULL for
///   every row without scoping it.
#[derive(Debug, Clone, PartialEq)]
pub struct EvalContext<'a> {
    pub generics: &'a GenericMap,
    /// The row space of the call (see `EvalContext`).
    pub num_rows: usize,

    pub func_ctx: &'a FunctionContext,
    /// The active rows: of the caller when the call starts, and the rows the call runs for once a
    /// nullable wrapper narrows them (see `EvalContext`). Functions evaluate all rows by default,
    /// but expensive functions may opt in to skipping inactive rows with
    /// `PartialEvalPolicy::SkipInactiveRows`.
    pub validity: Option<Bitmap>,
    /// The errors that the call reports, and for `is_not_error` the errors of its arguments (see
    /// `EvalContext`).
    pub errors: Option<EvalErrors>,
    pub suppress_error: bool,
    /// At the top level expressions require eval to have stricter behavior
    /// to ensure that some internal complexity is not leaking out
    pub strict_eval: bool,
}

/// The rows that failed in an evaluation, with the message of the first error.
///
/// A failed row still has a value in the result, so that every row has one, but the value is
/// undefined: a kernel may leave what it wrote before it failed, e.g. part of an array, of a
/// JSONB value or of decoded bytes. A failed row is invalid: the evaluation fails for it, or it
/// becomes NULL (e.g. `error_to_null`, `TRY_CAST`), and reading the value of an invalid row is
/// undefined behavior.
#[derive(Debug, Clone, PartialEq)]
pub enum EvalErrors {
    /// Every row that the evaluation ran for failed: a call on scalars runs once for all of them.
    All(String),
    /// The rows unset in the bitmap failed.
    Rows(MutableBitmap, String),
}

impl EvalErrors {
    pub fn message(&self) -> &str {
        match self {
            EvalErrors::All(message) | EvalErrors::Rows(_, message) => message,
        }
    }

    pub fn into_message(self) -> String {
        match self {
            EvalErrors::All(message) | EvalErrors::Rows(_, message) => message,
        }
    }

    pub fn is_failed(&self, row: usize) -> bool {
        match self {
            EvalErrors::All(_) => true,
            EvalErrors::Rows(valids, _) => {
                debug_assert!(row < valids.len(), "row {row} of {} rows", valids.len());
                !valids.get(row)
            }
        }
    }

    /// The errors out of a call that ran for the rows of `num_rows` that `validity` enables. An
    /// error of the whole call fails those rows only, and none without rows to run for.
    pub(crate) fn scoped(self, validity: Option<&Bitmap>, num_rows: usize) -> Option<Self> {
        match (self, validity) {
            (EvalErrors::Rows(valids, message), _) => Some(EvalErrors::Rows(valids, message)),
            (EvalErrors::All(_), _) if num_rows == 0 => None,
            (EvalErrors::All(message), None) => Some(EvalErrors::All(message)),
            (EvalErrors::All(message), Some(validity)) => match validity.null_count() {
                0 => Some(EvalErrors::All(message)),
                nulls if nulls == validity.len() => None,
                _ => Some(EvalErrors::Rows(validity.not().make_mut(), message)),
            },
        }
    }

    /// The rows, of `num_rows`, that did not fail.
    pub fn into_validity(self, num_rows: usize) -> Bitmap {
        match self {
            EvalErrors::All(_) => Bitmap::new_constant(false, num_rows),
            EvalErrors::Rows(valids, _) => valids.into(),
        }
    }
}

/// `FunctionID` is a unique identifier for a function in the registry. It's used to
/// construct the exactly same function in the remote execution nodes.
#[derive(Debug, Clone, PartialEq, Hash, Eq, Serialize, Deserialize)]
pub enum FunctionID {
    Builtin {
        name: String,
        id: usize,
    },
    Factory {
        name: String,
        id: usize,
        params: Vec<Scalar>,
        args_type: Vec<DataType>,
    },
}

/// `data_type` without the size of a decimal, as the key of a registered cast.
pub(crate) fn cast_key(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Decimal(_) => DataType::Decimal(DecimalSize::default()),
        data_type => data_type.clone(),
    }
}

#[derive(Default)]
pub struct FunctionRegistry {
    pub funcs: HashMap<String, Vec<(FunctionID, Arc<Function>)>>,
    #[allow(clippy::type_complexity)]
    pub factories: HashMap<String, Vec<(FunctionFactory, usize)>>,

    /// Aliases map from alias function name to original function name.
    pub aliases: HashMap<String, String>,

    /// Default cast rules for all functions.
    default_cast_rules: Vec<(DataType, DataType)>,
    /// Cast rules for specific functions, which will override the default cast rules.
    pub additional_cast_rules: HashMap<String, Vec<(DataType, DataType)>>,
    /// The registered casts, keyed by the source type, or `None` for any source, and the
    /// destination type, both non-nullable, with decimal sizes erased. A cast runs a function,
    /// or converts through an intermediate type.
    casts: HashMap<(Option<DataType>, DataType), RegisteredCast>,
    /// The function that converts values to a type, keyed by the type with decimal sizes erased.
    conversion_functions: HashMap<DataType, String>,
    pub dynamic_cast_rules: HashMap<String, DynamicCastRules>,
    pub properties: HashMap<String, FunctionProperty>,
    pub derive_stat: HashMap<String, DeriveStat>,
    /// Function overloads whose evaluation or domain calculation reads [`FunctionContext`].
    ///
    /// The key is the canonical function name and the registry-local function ID. Keeping this
    /// per overload avoids disabling context-free folding for unrelated overloads that share a
    /// name, such as numeric and timestamp arithmetic.
    context_dependent_functions: HashMap<String, HashSet<usize>>,
    /// Subset of `context_dependent_functions` whose evaluation or domain calculation reads
    /// [`FunctionContext`] *only* through `FunctionContext::rounding_mode`.
    rounding_dependent_functions: HashMap<String, HashSet<usize>>,
    /// How overloads take nullable arguments where their signatures do not,
    /// see [`NullableInput`]. The key is the canonical function name and the
    /// registry-local function ID, as for `context_dependent_functions`.
    nullable_inputs: HashMap<String, HashMap<usize, NullableInput>>,
}

/// How an overload takes arguments that are nullable where its signature is
/// not, as its registration implements it. A builtin overload whose signature
/// takes them, being nullable or a generic there, needs none, and a factory is
/// asked for a function for them first, as candidate search asks it; an
/// overload without one takes no such arguments otherwise.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NullableInput {
    /// The builtin overload `variant`, registered with it, takes every argument
    /// nullable and returns the result nullable, NULL where an argument is
    /// NULL: `register_passthrough_nullable_*` and builders with
    /// `passthrough_nullable`.
    PassthroughVariant { variant: usize },
    /// The builtin overload `variant`, registered with it, takes every argument
    /// nullable and returns the same nullable result, NULL where an argument
    /// is NULL: `register_combine_nullable_*`.
    CombineVariant { variant: usize },
    /// The builtin overload `variant`, registered with it, takes every argument
    /// nullable and handles NULL itself, e.g. `and` by three-valued logic.
    NullAwareVariant { variant: usize },
    /// The factory `factory` of the same name creates the function for
    /// nullable arguments that the factory declines or its function does not
    /// take, as the passthrough nullable function of this factory's:
    /// `register_passthrough_nullable_factory`.
    PassthroughFactory { factory: usize },
    /// The factories `factories` of the same name create the function for
    /// nullable arguments that the factory declines or its function does not
    /// take, tried in order, and may handle NULL themselves:
    /// `register_nullable_variants`.
    NullAwareFactories { factories: Vec<usize> },
}

impl FunctionRegistry {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn registered_names(&self) -> Vec<String> {
        self.funcs
            .keys()
            .chain(self.factories.keys())
            .chain(self.aliases.keys())
            .unique()
            .cloned()
            .collect()
    }

    pub fn contains(&self, func_name: &str) -> bool {
        self.funcs.contains_key(func_name)
            || self.factories.contains_key(func_name)
            || self.aliases.contains_key(func_name)
    }

    pub fn get(&self, id: &FunctionID) -> Option<Arc<Function>> {
        match id {
            FunctionID::Builtin { name, id } => self
                .funcs
                .get(name.as_str())?
                .iter()
                .find(|(func_id, _)| func_id.id() == *id)
                .map(|(_, func)| func.clone()),
            FunctionID::Factory {
                name,
                id,
                params,
                args_type,
            } => {
                let factory = self
                    .factories
                    .get(name.as_str())?
                    .iter()
                    .find(|(_, func_id)| func_id == id)
                    .map(|(func, _)| func)?;
                factory.create(params, args_type)
            }
        }
    }

    /// The function that the factory `id` of `name` creates for `params` and
    /// `args_type`, as candidate search creates it.
    pub fn create_factory_function(
        &self,
        name: &str,
        id: usize,
        params: &[Scalar],
        args_type: &[DataType],
    ) -> Option<(FunctionID, Arc<Function>)> {
        let (factory, _) = self
            .factories
            .get(name)?
            .iter()
            .find(|(_, factory_id)| *factory_id == id)?;
        Self::create_by_factory(factory, name, id, params, args_type)
    }

    /// A factory declines types that it accepts as their physical types, e.g.
    /// a Date as a number, so it is asked again for those.
    fn create_by_factory(
        factory: &FunctionFactory,
        name: &str,
        id: usize,
        params: &[Scalar],
        args_type: &[DataType],
    ) -> Option<(FunctionID, Arc<Function>)> {
        let mut factory_args_type = Cow::Borrowed(args_type);
        let mut func = factory.create(params, &factory_args_type);
        if func.is_none() {
            let physical_args_type = args_type
                .iter()
                .map(|data_type| data_type.physical_type().into_owned())
                .collect::<Vec<_>>();
            if physical_args_type != args_type {
                factory_args_type = Cow::Owned(physical_args_type);
                func = factory.create(params, &factory_args_type);
            }
        }

        func.map(|func| {
            (
                FunctionID::Factory {
                    name: name.to_string(),
                    id,
                    params: params.to_vec(),
                    args_type: factory_args_type.into_owned(),
                },
                func,
            )
        })
    }

    pub fn search_candidates<Index: ColumnIndex>(
        &self,
        name: &str,
        params: &[Scalar],
        args: &[Expr<Index>],
    ) -> SmallVec<[Cow<'_, (FunctionID, Arc<Function>)>; 1]> {
        let name = name.to_lowercase();

        let mut candidates: SmallVec<[Cow<'_, (FunctionID, Arc<Function>)>; 1]> = SmallVec::new();

        if let Some(funcs) = self.funcs.get(&name) {
            candidates.extend(
                funcs
                    .iter()
                    .filter(|(_, func)| {
                        func.signature.name == name && func.signature.args_type.len() == args.len()
                    })
                    .map(Cow::Borrowed),
            );
        }

        if let Some(factories) = self.factories.get(&name) {
            let args_type = args
                .iter()
                .map(Expr::data_type)
                .cloned()
                .collect::<Vec<_>>();
            candidates.extend(factories.iter().filter_map(|(factory, id)| {
                Self::create_by_factory(factory, &name, *id, params, &args_type).map(Cow::Owned)
            }));
        }

        candidates.sort_by_key(|candidate| candidate.0.id());

        candidates
    }

    /// The cast rules of functions without rules of their own. They also find the common type of
    /// values that are not arguments of one function, e.g. the rows of `VALUES` or the sides of
    /// `UNION`.
    pub fn default_cast_rules(&self) -> &[(DataType, DataType)] {
        &self.default_cast_rules
    }

    /// The cast rules of the comparison functions. They also find the common type of join keys.
    pub fn comparison_cast_rules(&self) -> &[(DataType, DataType)] {
        self.get_auto_cast_rules("eq")
    }

    // note that if additional_cast_rules is not empty, default cast rules will not be used.
    pub fn get_auto_cast_rules(&self, func_name: &str) -> &[(DataType, DataType)] {
        self.additional_cast_rules
            .get(func_name)
            .unwrap_or(&self.default_cast_rules)
    }

    pub fn get_property(&self, func_name: &str) -> Option<FunctionProperty> {
        let func_name = func_name.to_lowercase();
        if !self.contains(&func_name) {
            return None;
        }

        // Properties are stored under canonical function names, and aliases point directly to
        // their canonical functions.
        let canonical_name = self.aliases.get(&func_name).unwrap_or(&func_name);

        Some(
            self.properties
                .get(canonical_name)
                .cloned()
                .unwrap_or_default(),
        )
    }

    /// Whether a resolved scalar call is repeatable without matching execution settings.
    /// Does not check the call's arguments or any implicit casts.
    pub fn is_context_independent_scalar(&self, id: &FunctionID, sig_name: &str) -> bool {
        self.get_property(sig_name)
            .is_some_and(|p| p.kind == crate::FunctionKind::Scalar && p.is_deterministic())
            && !self.is_context_dependent(id)
    }

    /// Mark the overloads added by `register` as dependent on [`FunctionContext`].
    ///
    /// Only functions and factories added by `register` are marked. Existing overloads with the
    /// same name remain context independent.
    pub fn register_context_dependent(&mut self, register: impl FnOnce(&mut FunctionRegistry)) {
        let existing = self.registered_function_ids();
        register(self);

        for (name, id) in self.registered_function_ids().difference(&existing) {
            self.context_dependent_functions
                .entry(name.clone())
                .or_default()
                .insert(*id);
        }
    }

    /// Whether the overload can depend on [`FunctionContext`]: every overload of a query-stable
    /// function, and the overloads registered by `register_context_dependent`.
    pub fn is_context_dependent(&self, id: &FunctionID) -> bool {
        let name = id.name();
        self.is_query_stable(&name)
            || self
                .context_dependent_functions
                .get(name.as_ref())
                .is_some_and(|ids| ids.contains(&id.id()))
    }

    fn is_query_stable(&self, name: &str) -> bool {
        self.properties.get(name).is_some_and(|property| {
            matches!(
                property.evaluation_stability(),
                EvaluationStability::QueryStable(_)
            )
        })
    }

    /// Register a group of numeric/decimal conversion functions whose result or domain can
    /// depend on [`FunctionContext`] *only* through `FunctionContext::rounding_mode`.
    ///
    /// Registered overloads remain marked context-dependent for partition/cluster keys, while
    /// persisted `STORED` column routing can allow single-value conversions when the session
    /// uses the default `rounding_mode`.
    pub fn register_rounding_dependent(&mut self, register: impl FnOnce(&mut FunctionRegistry)) {
        let existing = self.registered_function_ids();
        register(self);

        for (name, id) in self.registered_function_ids().difference(&existing) {
            self.context_dependent_functions
                .entry(name.clone())
                .or_default()
                .insert(*id);
            self.rounding_dependent_functions
                .entry(name.clone())
                .or_default()
                .insert(*id);
        }
    }

    pub fn is_rounding_dependent(&self, id: &FunctionID) -> bool {
        self.rounding_dependent_functions
            .get(id.name().as_ref())
            .is_some_and(|ids| ids.contains(&id.id()))
    }

    /// Whether invoking `id` (`sig_name`, `args_type`) is deterministic and session-safe for
    /// transparent routing to a persisted `STORED` column in `func_ctx`.
    pub fn is_stored_eval_safe_function(
        &self,
        id: &FunctionID,
        sig_name: &str,
        args_type: &[DataType],
        func_ctx: &FunctionContext,
    ) -> bool {
        let Some(property) = self.get_property(sig_name) else {
            return false;
        };
        if property.kind != crate::FunctionKind::Scalar || !property.is_deterministic() {
            return false;
        }
        if !self.is_context_dependent(id) {
            return true;
        }
        func_ctx.rounding_mode
            && self.is_rounding_dependent(id)
            && args_type.len() == 1
            && matches!(
                args_type[0].remove_nullable(),
                DataType::String
                    | DataType::Number(_)
                    | DataType::Decimal(_)
                    | DataType::Boolean
                    | DataType::Variant
            )
    }

    fn registered_function_ids(&self) -> HashSet<(String, usize)> {
        self.funcs
            .iter()
            .flat_map(|(name, funcs)| funcs.iter().map(|(id, _)| (name.clone(), id.id())))
            .chain(
                self.factories
                    .iter()
                    .flat_map(|(name, funcs)| funcs.iter().map(|(_, id)| (name.clone(), *id))),
            )
            .collect()
    }

    pub fn register_function(&mut self, func: Function) {
        let name = func.signature.name.clone();
        let id = FunctionID::Builtin {
            name: name.clone(),
            id: self.next_function_id(&name),
        };
        self.funcs
            .entry(name)
            .or_default()
            .push((id, Arc::new(func)));
    }

    pub fn register_function_factory(&mut self, name: &str, factory: FunctionFactory) {
        let id = self.next_function_id(name);
        self.factories
            .entry(name.to_string())
            .or_default()
            .push((factory, id));
    }

    /// Register overloads by `register`, and by `register_nullable` the
    /// overloads of the same names that take their arguments nullable and may
    /// handle NULL themselves. A builtin that `register_nullable` adds is the
    /// variant of the builtin that `register` adds with the same arguments
    /// nullable, see `NullableInput::NullAwareVariant`; the factories it adds
    /// create the functions for nullable arguments of those that `register`
    /// adds, see `NullableInput::NullAwareFactories`. A factory whose nullable
    /// function passes the NULLs through is registered by
    /// `register_passthrough_nullable_factory` instead.
    pub fn register_nullable_variants(
        &mut self,
        register: impl FnOnce(&mut FunctionRegistry),
        register_nullable: impl FnOnce(&mut FunctionRegistry),
    ) {
        let existing = (self.registered_builtin_ids(), self.registered_factory_ids());
        register(self);
        let registered = (self.registered_builtin_ids(), self.registered_factory_ids());
        register_nullable(self);
        let added = |before: &HashSet<(String, usize)>, after: &HashSet<(String, usize)>| {
            let mut added = after.difference(before).cloned().collect::<Vec<_>>();
            added.sort();
            added
        };
        let builtins = added(&existing.0, &registered.0);
        let nullable_builtins = added(&registered.0, &self.registered_builtin_ids());
        let factories = added(&existing.1, &registered.1);
        let nullable_factories = added(&registered.1, &self.registered_factory_ids());

        let ids_of = |overloads: &[(String, usize)], name: &str| {
            overloads
                .iter()
                .filter(|(overload_name, _)| overload_name == name)
                .map(|(_, id)| *id)
                .collect::<Vec<_>>()
        };
        let names = |overloads: &[(String, usize)]| {
            overloads
                .iter()
                .map(|(name, _)| name.clone())
                .collect::<std::collections::BTreeSet<_>>()
        };
        assert!(
            names(&nullable_builtins).is_subset(&names(&builtins)),
            "a nullable variant has no overload of its name"
        );
        assert!(
            names(&nullable_factories).is_subset(&names(&factories)),
            "a nullable factory has no factory of its name"
        );

        let mut pairs = vec![];
        for name in &names(&builtins) {
            let args_type = |id: usize| {
                let id = FunctionID::Builtin {
                    name: name.clone(),
                    id,
                };
                self.get(&id).unwrap().signature.args_type.clone()
            };
            let mut variants = ids_of(&nullable_builtins, name);
            for base in ids_of(&builtins, name) {
                let nullable_args_type = args_type(base)
                    .iter()
                    .map(DataType::wrap_nullable)
                    .collect::<Vec<_>>();
                let position = variants
                    .iter()
                    .position(|variant| args_type(*variant) == nullable_args_type)
                    .unwrap_or_else(|| {
                        panic!("overload {base} of `{name}` has no nullable variant")
                    });
                pairs.push((name.clone(), base, variants.remove(position)));
            }
            assert!(
                variants.is_empty(),
                "nullable variants {variants:?} of `{name}` match no overload"
            );
        }
        for (name, base, variant) in pairs {
            self.record_nullable_input(&name, base, NullableInput::NullAwareVariant { variant });
        }
        for (name, id) in &factories {
            let variants = ids_of(&nullable_factories, name);
            assert!(
                !variants.is_empty(),
                "factory {id} of `{name}` has no nullable variant"
            );
            self.record_nullable_input(name, *id, NullableInput::NullAwareFactories {
                factories: variants,
            });
        }
    }

    /// Register `factory` as a factory of `name`, and a factory of `name` that
    /// creates the passthrough nullable function of its function for nullable
    /// arguments, see `NullableInput::PassthroughFactory`.
    pub fn register_passthrough_nullable_factory(
        &mut self,
        name: &str,
        factory: impl Fn(&[Scalar], &[DataType]) -> Option<Function> + Send + Sync + 'static,
    ) {
        let factory = Arc::new(factory);
        let base = self.next_function_id(name);
        let base_factory = factory.clone();
        self.register_function_factory(
            name,
            FunctionFactory::Closure(Box::new(move |params, args_type| {
                base_factory(params, args_type).map(Arc::new)
            })),
        );
        self.register_function_factory(
            name,
            FunctionFactory::Closure(Box::new(move |params, args_type| {
                Some(Arc::new(factory(params, args_type)?.passthrough_nullable()))
            })),
        );
        self.record_nullable_input(name, base, NullableInput::PassthroughFactory {
            factory: base + 1,
        });
    }

    /// How the overload `id` takes arguments that are nullable where its
    /// signature is not; `None` if its signature takes them or it takes none.
    pub fn nullable_input(&self, id: &FunctionID) -> Option<&NullableInput> {
        self.nullable_inputs.get(id.name().as_ref())?.get(&id.id())
    }

    pub(crate) fn record_nullable_input(&mut self, name: &str, id: usize, input: NullableInput) {
        let previous = self
            .nullable_inputs
            .entry(name.to_string())
            .or_default()
            .insert(id, input.clone());
        assert!(
            previous.is_none_or(|previous| previous == input),
            "overload {id} of `{name}` takes nullable arguments in two ways"
        );
    }

    fn registered_builtin_ids(&self) -> HashSet<(String, usize)> {
        self.funcs
            .iter()
            .flat_map(|(name, funcs)| funcs.iter().map(|(id, _)| (name.clone(), id.id())))
            .collect()
    }

    fn registered_factory_ids(&self) -> HashSet<(String, usize)> {
        self.factories
            .iter()
            .flat_map(|(name, factories)| factories.iter().map(|(_, id)| (name.clone(), *id)))
            .collect()
    }

    pub fn register_aliases(&mut self, fn_name: &str, aliases: &[&str]) {
        for alias in aliases {
            self.aliases.insert(alias.to_string(), fn_name.to_string());
        }
    }

    pub fn register_default_cast_rules(
        &mut self,
        default_cast_rules: impl IntoIterator<Item = (DataType, DataType)>,
    ) {
        self.default_cast_rules.extend(default_cast_rules);
    }

    // Note that, if additional_cast_rules is not empty, the default cast rules will not be used
    pub fn register_additional_cast_rules(
        &mut self,
        fn_name: &str,
        additional_cast_rules: impl IntoIterator<Item = (DataType, DataType)>,
    ) {
        self.additional_cast_rules
            .entry(fn_name.to_string())
            .or_default()
            .extend(additional_cast_rules);
    }

    /// Registers a rule that decides an automatic cast of an argument of `fn_name` by its types.
    /// It applies together with the static rules of the function.
    pub fn register_dynamic_cast_rules(
        &mut self,
        fn_name: &str,
        rule: Arc<dyn Fn(&DataType, &DataType) -> bool + Send + Sync>,
    ) {
        self.dynamic_cast_rules
            .entry(fn_name.to_string())
            .or_default()
            .push(rule);
    }

    pub fn get_dynamic_cast_rules(&self, fn_name: &str) -> &[DynamicCastRule] {
        self.dynamic_cast_rules
            .get(fn_name)
            .map_or(&[], Vec::as_slice)
    }

    /// Registers that a cast step from `src` to `dest` runs the conversion function of `dest`;
    /// `None` stands for any source.
    pub fn register_cast(&mut self, src: Option<DataType>, dest: DataType) {
        let function_name = self
            .get_conversion_function(&dest)
            .unwrap_or_else(|| panic!("no conversion function to {dest}"))
            .to_string();
        self.register_cast_with(src, dest, &function_name);
    }

    /// Registers that a cast step from `src` to `dest` runs the function `function_name`;
    /// `None` stands for any source. The function must already be registered with an overload
    /// that takes `src` as it is, and its domain is the domain of the step.
    pub fn register_cast_with(
        &mut self,
        src: Option<DataType>,
        dest: DataType,
        function_name: &str,
    ) {
        let function = resolve_registered_cast(self, src.as_ref(), &dest, function_name);
        self.insert_cast(src, dest, RegisteredCast::Function(function));
    }

    /// Registers that a cast from `src` to `dest` converts to `via` first.
    pub fn register_cast_chain(&mut self, src: DataType, via: DataType, dest: DataType) {
        debug_assert!(!src.is_nullable_or_null() && !via.is_nullable_or_null());
        debug_assert!(!dest.is_nullable_or_null());
        self.insert_cast(Some(src), dest, RegisteredCast::Chain { via });
    }

    fn insert_cast(&mut self, src: Option<DataType>, dest: DataType, cast: RegisteredCast) {
        let key = (src.as_ref().map(cast_key), cast_key(&dest));
        let previous = self.casts.insert(key, cast);
        assert!(
            previous.is_none(),
            "cast from {src:?} to {dest} registered twice"
        );
    }

    /// The cast registered from `src` to `dest`, or from any source to `dest`.
    pub fn get_cast(&self, src: &DataType, dest: &DataType) -> Option<&RegisteredCast> {
        let dest = cast_key(&dest.remove_nullable());
        let src = cast_key(&src.remove_nullable());
        self.casts
            .get(&(Some(src), dest.clone()))
            .or_else(|| self.casts.get(&(None, dest)))
    }

    /// Registers `function_name` as the function that converts values to `dest`: `to_x(a)` of a
    /// value of type X is the cast of `a` to its own type.
    pub fn register_conversion_function(&mut self, dest: DataType, function_name: &str) {
        let previous = self
            .conversion_functions
            .insert(cast_key(&dest), function_name.to_string());
        assert!(
            previous.is_none(),
            "conversion function to {dest} registered twice"
        );
    }

    /// The function that converts values to `dest`.
    pub fn get_conversion_function(&self, dest: &DataType) -> Option<&str> {
        self.conversion_functions
            .get(&cast_key(&dest.remove_nullable()))
            .map(String::as_str)
    }

    pub fn get_derive_stat(&self, func_name: &str) -> Option<&DeriveStat> {
        self.derive_stat.get(func_name)
    }

    pub fn next_function_id(&self, name: &str) -> usize {
        self.funcs.get(name).map(|funcs| funcs.len()).unwrap_or(0)
            + self.factories.get(name).map(|f| f.len()).unwrap_or(0)
    }

    pub fn all_function_names(&self) -> Vec<String> {
        self.aliases
            .keys()
            .chain(self.funcs.keys())
            .chain(self.factories.keys())
            .map(|s| s.to_string())
            .sorted()
            .dedup()
            .collect()
    }

    pub fn check_ambiguity(&self) {
        for (name, funcs) in &self.funcs {
            let auto_cast_rules = self.get_auto_cast_rules(name);
            let dynamic_cast_rules = self.get_dynamic_cast_rules(name);
            for (former_id, former) in funcs {
                let former_id = former_id.id();
                for latter in funcs
                    .iter()
                    .filter(|(id, _)| id.id() > former_id)
                    .map(|(_, func)| func.clone())
                    .chain(
                        self.factories
                            .get(name)
                            .map(Vec::as_slice)
                            .unwrap_or(&[])
                            .iter()
                            .filter(|(_, id)| *id > former_id)
                            .filter_map(|(factory, _)| {
                                factory.create(&[], &former.signature.args_type)
                            }),
                    )
                {
                    if former.signature.args_type.len() == latter.signature.args_type.len() {
                        if let Some(subst) = try_unify_signature(
                            latter.signature.args_type.iter(),
                            former.signature.args_type.iter(),
                            auto_cast_rules,
                            dynamic_cast_rules,
                        ) {
                            if subst.apply(&former.signature.return_type).is_some()
                                && former
                                    .signature
                                    .args_type
                                    .iter()
                                    .all(|sig_ty| subst.apply(sig_ty).is_some())
                            {
                                panic!(
                                    "Ambiguous signatures for function:\n- {}\n- {}\n\
                                        Suggestion: swap the order of the overloads.",
                                    former.signature, latter.signature
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}

impl FunctionID {
    pub fn id(&self) -> usize {
        match self {
            FunctionID::Builtin { id, .. } => *id,
            FunctionID::Factory { id, .. } => *id,
        }
    }

    pub fn name(&self) -> Cow<'_, str> {
        match self {
            FunctionID::Builtin { name, .. } => Cow::Borrowed(name),
            FunctionID::Factory { name, .. } => Cow::Borrowed(name),
        }
    }

    pub fn params(&self) -> &[Scalar] {
        match self {
            FunctionID::Builtin { .. } => &[],
            FunctionID::Factory { params, .. } => params.as_slice(),
        }
    }
}

impl EvalContext<'_> {
    /// Records an error of the single row `row` of the call. An error of the whole call, e.g. of
    /// a call on scalars, is [`Self::set_all_error`].
    ///
    /// Only the message of the first error is kept, cut to [`MAX_ERROR_MESSAGE_CHARS`]
    /// characters; it is formatted only then, so a caller that passes `format_args!` or an error
    /// value instead of a `String` never formats a huge input in full.
    #[inline]
    pub fn set_error(&mut self, row: usize, error_msg: impl fmt::Display) {
        debug_assert!(
            row < self.num_rows,
            "error of row {row} of {} rows: {error_msg}",
            self.num_rows
        );
        if row >= self.num_rows {
            // A kernel computed a row the call does not have: its row errors cannot be trusted,
            // so the whole call fails rather than return a wrong value for some row.
            self.set_all_error(error_msg);
            return;
        }

        // If the row is NULL, we don't need to set error.
        if self
            .validity
            .as_ref()
            .map(|b| !b.get_bit(row))
            .unwrap_or(false)
        {
            return;
        }

        match self.errors.as_mut() {
            Some(EvalErrors::Rows(valids, _)) => {
                valids.set(row, false);
            }
            Some(EvalErrors::All(_)) => {}
            None => {
                let mut valids = Bitmap::new_constant(true, self.num_rows).make_mut();
                valids.set(row, false);
                let error_msg = truncated_display(&error_msg, MAX_ERROR_MESSAGE_CHARS);
                self.errors = Some(EvalErrors::Rows(valids, error_msg));
            }
        }
    }

    /// Records an error of the whole call, which fails every active row of the call, e.g. an
    /// invalid constant argument. The first recorded message is kept, cut like the one of
    /// [`Self::set_error`].
    pub fn set_all_error(&mut self, error_msg: impl fmt::Display) {
        self.errors = Some(EvalErrors::All(match self.errors.take() {
            Some(errors) => errors.into_message(),
            None => truncated_display(&error_msg, MAX_ERROR_MESSAGE_CHARS),
        }));
    }

    /// Records an error of the value at `row` of a column result, or of a scalar result, which is
    /// the value of every row of the call. For an implementation that builds both shapes with the
    /// same loop.
    pub fn set_output_error(
        &mut self,
        scalar_output: bool,
        row: usize,
        error_msg: impl fmt::Display,
    ) {
        if scalar_output {
            self.set_all_error(error_msg);
        } else {
            self.set_error(row, error_msg);
        }
    }

    /// Scopes an error of the whole call to the active rows of the call: it fails them, and no
    /// row when none is active. For a driver of a call (see `Self::call_function`).
    pub(crate) fn scope_errors(&mut self) {
        self.errors = self
            .errors
            .take()
            .and_then(|errors| errors.scoped(self.validity.as_ref(), self.num_rows));
    }

    /// Drives a call of the scalar function `name` on its evaluated arguments, for the active
    /// rows of the context. The driver scopes the errors of the call and restores the active
    /// rows, so a function and its nullable wrappers only record errors and narrow the rows.
    ///
    /// Inside the call, a nullable wrapper narrows `validity` to its rows that are not NULL and
    /// leaves it narrowed, and a call on scalars reports an error of the whole call. Out of the
    /// call, an error of the whole call fails the rows that the call ran for, and `validity` is
    /// the one of the caller again.
    pub(crate) fn call_function(
        &mut self,
        eval: &dyn ScalarFunction,
        name: &str,
        args: &[Value<AnyType>],
    ) -> Value<AnyType> {
        let validity = self.validity.clone();
        let result = eval.eval(args, self);
        debug_assert!(
            args.iter().any(|arg| matches!(arg, Value::Column(_)))
                || !matches!(self.errors, Some(EvalErrors::Rows(..))),
            "`{name}` on scalars reports the error of a row instead of the whole call"
        );
        self.scope_errors();
        self.validity = validity;
        result
    }

    pub fn has_error(&self, index: usize) -> bool {
        !self.suppress_error
            && self
                .errors
                .as_ref()
                .is_some_and(|errors| errors.is_failed(index))
    }

    /// Returns the error of the first failed row among the rows of `selection`, or of all the
    /// rows without a selection.
    pub fn render_error(
        span: Span,
        errors: &Option<EvalErrors>,
        params: &[Scalar],
        args: &[Value<AnyType>],
        func_name: &str,
        expr_name: &str,
        selection: Option<&[u32]>,
    ) -> Result<()> {
        let Some(errors) = errors else {
            return Ok(());
        };

        let first_error_row = match (errors, selection) {
            // `EvalErrors::All` is only recorded for an evaluation that ran for some row.
            (EvalErrors::All(_), None) => 0,
            (EvalErrors::All(_), Some(selection)) => {
                let Some(row) = selection.first() else {
                    return Ok(());
                };
                *row as usize
            }
            (EvalErrors::Rows(valids, _), None) => {
                let Some((row, _)) = valids.iter().enumerate().find(|(_, valid)| !valid) else {
                    return Ok(());
                };
                row
            }
            (EvalErrors::Rows(valids, _), Some(selection)) => {
                debug_assert!(selection.iter().all(|idx| (*idx as usize) < valids.len()));
                let Some(first_invalid) = selection.iter().find(|idx| !valids.get(**idx as usize))
                else {
                    return Ok(());
                };

                *first_invalid as usize
            }
        };
        let error = errors.message();

        let args = args
            .iter()
            .map(|arg| truncated_display(&arg.index(first_error_row).unwrap(), MAX_ERROR_ARG_CHARS))
            .join(", ");

        let err_msg = if params.is_empty() {
            format!("{error} while evaluating function `{func_name}({args})` in expr `{expr_name}`")
        } else {
            format!(
                "{error} while evaluating function `{func_name}({params})({args})` in expr `{expr_name}`",
                params = params.iter().join(", ")
            )
        };

        Err(ErrorCode::BadArguments(err_msg).set_span(span))
    }
}

pub fn error_to_null<I1: AccessType, O: ArgType>(
    func: impl Fn(Value<I1>, &mut EvalContext) -> Value<O> + Copy + Send + Sync,
) -> impl Fn(Value<I1>, &mut EvalContext) -> Value<NullableType<O>> + Copy + Send + Sync {
    debug_assert!(!O::data_type().is_nullable_or_null());
    move |val, ctx| {
        let output = func(val, ctx);
        // An error of the whole call is not scoped to the active rows: it turns every row into
        // NULL, and an inactive row may hold any value.
        match (output, ctx.errors.take()) {
            (Value::Scalar(_), Some(_)) => Value::Scalar(None),
            (Value::Scalar(scalar), None) => Value::Scalar(Some(scalar)),
            (Value::Column(column), errors) => {
                let validity = match errors {
                    Some(errors) => errors.into_validity(ctx.num_rows),
                    None => Bitmap::new_constant(true, ctx.num_rows),
                };
                NullableType::<O>::wrap_value(Value::Column(column), validity, ctx.generics)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_column::bitmap::Bitmap;
    use databend_common_column::bitmap::MutableBitmap;

    use super::EvalContext;
    use super::EvalErrors;
    use super::FunctionContext;
    use super::FunctionID;
    use super::FunctionRegistry;
    use super::ScalarFunction;
    use crate::Constant;
    use crate::Expr;
    use crate::FromData;
    use crate::FunctionDomain;
    use crate::Scalar;
    use crate::function::function_factory::PassthroughNullable;
    use crate::scalar_evaluator;
    use crate::types::AnyType;
    use crate::types::DataType;
    use crate::types::Int64Type;
    use crate::types::NumberDataType;
    use crate::types::NumberScalar;
    use crate::utils::display::MAX_ERROR_ARG_CHARS;
    use crate::utils::display::MAX_ERROR_MESSAGE_CHARS;
    use crate::utils::display::error_value;
    use crate::utils::display::truncated_display;
    use crate::values::Value;

    fn context(func_ctx: &FunctionContext, num_rows: usize) -> EvalContext<'_> {
        EvalContext {
            generics: &[],
            num_rows,
            func_ctx,
            validity: None,
            errors: None,
            suppress_error: false,
            strict_eval: false,
        }
    }

    #[test]
    fn set_all_error_keeps_the_first_message() {
        let func_ctx = FunctionContext::default();
        let mut ctx = context(&func_ctx, 3);
        ctx.set_error(1, "row");
        ctx.set_all_error("all");
        assert_eq!(ctx.errors, Some(EvalErrors::All("row".to_string())));
        ctx.set_error(2, "row again");
        assert_eq!(ctx.errors, Some(EvalErrors::All("row".to_string())));
    }

    fn failed_rows(ctx: &EvalContext) -> Vec<bool> {
        (0..ctx.num_rows)
            .map(|row| {
                ctx.errors
                    .as_ref()
                    .is_some_and(|errors| errors.is_failed(row))
            })
            .collect()
    }

    /// The driver of a call scopes an error of the whole call to the rows the call ran for,
    /// which the nullable wrappers narrow to the rows that are not NULL, and restores the active
    /// rows of the caller.
    #[test]
    fn call_function_scopes_errors_to_the_rows_that_ran() {
        let mut registry = FunctionRegistry::empty();
        registry.register_passthrough_nullable_1_arg::<Int64Type, Int64Type, _>(
            "passthrough",
            |_, _| FunctionDomain::Full,
            |value, ctx| {
                ctx.set_all_error("error");
                value
            },
        );
        registry.register_combine_nullable_1_arg::<Int64Type, Int64Type, _, _>(
            "combine",
            |_, _| FunctionDomain::Full,
            |_, ctx| {
                ctx.set_all_error("error");
                Value::Scalar(Some(1))
            },
        );
        // The overload 1 of a function registered with its nullable variant is the variant.
        let nullable_variant = |name: &str| {
            registry
                .get(&FunctionID::Builtin {
                    name: name.to_string(),
                    id: 1,
                })
                .unwrap()
        };
        let passthrough = nullable_variant("passthrough");
        let combine = nullable_variant("combine");
        let wrappers: [(&str, &dyn ScalarFunction); 3] = [
            (
                "PassthroughNullable",
                &PassthroughNullable::new(
                    |_: &[Value<AnyType>], ctx: &mut EvalContext| {
                        ctx.set_all_error("error");
                        Value::Scalar(Scalar::Number(NumberScalar::Int64(1)))
                    },
                    DataType::Number(NumberDataType::Int64),
                ),
            ),
            (
                "register_passthrough_nullable_1_arg",
                passthrough.eval.as_scalar().unwrap().2.as_ref(),
            ),
            (
                "register_combine_nullable_1_arg",
                combine.eval.as_scalar().unwrap().2.as_ref(),
            ),
        ];
        let scalar = || Value::Scalar(Scalar::Number(NumberScalar::Int64(10)));
        let column = || Value::Column(Int64Type::from_opt_data(vec![Some(1), None, Some(3)]));
        let func_ctx = FunctionContext::default();
        for (name, function) in wrappers {
            for (arg, not_null) in [(scalar(), [true; 3]), (column(), [true, false, true])] {
                for validity in [
                    None,
                    Some(Bitmap::from_iter([false, true, true])),
                    Some(Bitmap::new_constant(false, 3)),
                ] {
                    let mut ctx = context(&func_ctx, 3);
                    ctx.validity = validity.clone();
                    ctx.call_function(function, name, std::slice::from_ref(&arg));
                    let expected = (0..3)
                        .map(|row| {
                            not_null[row] && validity.as_ref().is_none_or(|v| v.get_bit(row))
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(failed_rows(&ctx), expected, "{name}: {arg:?} {validity:?}");
                    assert_eq!(ctx.validity, validity, "{name}");
                }
            }

            let mut ctx = context(&func_ctx, 0);
            ctx.call_function(function, name, &[scalar()]);
            assert_eq!(
                ctx.errors, None,
                "{name}: a call without rows fails for none"
            );
        }
    }

    /// A kernel that returns a scalar on a column with NULLs: the column of the result takes the
    /// declared return type, which the type inferred from the scalar is not.
    #[test]
    fn passthrough_nullable_builds_the_declared_return_type() {
        let return_type = DataType::Tuple(vec![
            DataType::Number(NumberDataType::Int64).wrap_nullable(),
        ]);
        let function = PassthroughNullable::new(
            |_: &[Value<AnyType>], _: &mut EvalContext| {
                Value::Scalar(Scalar::Tuple(vec![Scalar::Null]))
            },
            return_type.clone(),
        );
        let func_ctx = FunctionContext::default();
        let mut ctx = context(&func_ctx, 3);
        let arg = Value::Column(Int64Type::from_opt_data(vec![Some(1), None, Some(3)]));
        let column = function.eval(&[arg], &mut ctx).into_column().unwrap();
        assert_eq!(column.data_type(), return_type.wrap_nullable());
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "error of row 3 of 3 rows")]
    fn set_error_rejects_a_row_out_of_the_call() {
        let func_ctx = FunctionContext::default();
        context(&func_ctx, 3).set_error(3, "error");
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "on scalars reports the error of a row")]
    fn call_function_rejects_a_row_error_of_a_call_on_scalars() {
        let func_ctx = FunctionContext::default();
        let function = scalar_evaluator(|_, ctx| {
            ctx.set_error(0, "error");
            Value::Scalar(Scalar::Null)
        });
        context(&func_ctx, 3)
            .call_function(function.as_ref(), "fails", &[Value::Scalar(Scalar::Null)]);
    }

    fn rows(valids: MutableBitmap) -> Option<EvalErrors> {
        Some(EvalErrors::Rows(valids, "error".to_string()))
    }

    #[test]
    fn render_error_ignores_error_channel_without_invalid_rows() {
        let errors = rows(MutableBitmap::from_len_set(2));

        assert!(EvalContext::render_error(None, &errors, &[], &[], "fn", "expr", None).is_ok());
    }

    #[test]
    fn render_error_ignores_empty_selection() {
        for errors in [
            rows(MutableBitmap::from_len_zeroed(1)),
            Some(EvalErrors::All("error".to_string())),
        ] {
            assert!(
                EvalContext::render_error(None, &errors, &[], &[], "fn", "expr", Some(&[])).is_ok()
            );
        }
    }

    /// A failed row outside the selection is not an error of the selected rows.
    #[test]
    fn render_error_ignores_unselected_failed_rows() {
        let mut valids = MutableBitmap::from_len_set(3);
        valids.set(0, false);

        let errors = rows(valids);
        assert!(
            EvalContext::render_error(None, &errors, &[], &[], "fn", "expr", Some(&[1, 2])).is_ok()
        );
    }

    #[test]
    fn render_error_returns_sql_error_for_invalid_row() {
        for (errors, selection) in [
            (rows(MutableBitmap::from_len_zeroed(1)), None),
            (Some(EvalErrors::All("error".to_string())), None),
            (Some(EvalErrors::All("error".to_string())), Some(&[2][..])),
        ] {
            let err = EvalContext::render_error(None, &errors, &[], &[], "fn", "expr", selection)
                .expect_err("an invalid row must be reported as a SQL error");
            assert_eq!(err.code(), 1006);
            assert!(
                err.message()
                    .contains("error while evaluating function `fn()`")
            );
        }
    }

    #[test]
    fn set_error_and_render_error_are_bounded() {
        let func_ctx = FunctionContext::default();
        let mut ctx = EvalContext {
            generics: &[],
            num_rows: 2,
            func_ctx: &func_ctx,
            validity: None,
            errors: None,
            suppress_error: false,
            strict_eval: true,
        };
        let path = "[".repeat(2 * MAX_ERROR_MESSAGE_CHARS);
        ctx.set_error(0, format_args!("Invalid JSON Path '{path}'"));
        // Only the first message is kept.
        ctx.set_error(1, "second");

        let Some(EvalErrors::Rows(valids, message)) = ctx.errors.as_ref() else {
            panic!("the errors of rows must be recorded");
        };
        assert!(!valids.get(0) && !valids.get(1));
        let prefix = "Invalid JSON Path '";
        let expected = format!(
            "{prefix}{}...",
            "[".repeat(MAX_ERROR_MESSAGE_CHARS - prefix.len())
        );
        assert_eq!(message, &expected);

        // Each argument is cut to 256 characters, its leading quote included.
        let args = [Value::Scalar(Scalar::String("a".repeat(1000)))];
        let err = EvalContext::render_error(None, &ctx.errors, &[], &args, "fn", "expr", None)
            .expect_err("an invalid row must be reported as a SQL error");
        let arg = format!("'{}...", "a".repeat(MAX_ERROR_ARG_CHARS - 1));
        assert!(err.message().contains(&format!("`fn({arg})`")));
    }

    #[test]
    fn error_value_cuts_only_the_quoted_value() {
        let path = "!".repeat(2 * MAX_ERROR_ARG_CHARS);
        let message = format!("Invalid JSON Path '{}' at {}", error_value(&path), 1);
        let cut = "!".repeat(MAX_ERROR_ARG_CHARS);
        assert_eq!(message, format!("Invalid JSON Path '{cut}...' at 1"));

        assert_eq!(format!("'{}'", error_value("é")), "'é'");
    }

    #[test]
    fn truncated_display_cuts_at_the_char_limit() {
        // Exactly at the limit nothing is cut; one more character is cut
        // without splitting a multi-byte character.
        let exact = "é".repeat(MAX_ERROR_ARG_CHARS);
        assert_eq!(truncated_display(&exact, MAX_ERROR_ARG_CHARS), exact);
        let long = format!("{exact}é");
        assert_eq!(
            truncated_display(&long, MAX_ERROR_ARG_CHARS),
            format!("{exact}...")
        );

        // A binary value is shown as hex and cut the same way.
        let binary = Scalar::Binary(vec![0xAB; 100_000]);
        assert_eq!(
            truncated_display(&binary, MAX_ERROR_ARG_CHARS),
            format!("{}...", "AB".repeat(MAX_ERROR_ARG_CHARS / 2))
        );

        // An expression in an error cuts its constants, while EXPLAIN keeps
        // them whole.
        let expr: Expr = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::String("a".repeat(1000)),
            data_type: DataType::String,
        });
        let cut = format!("'{}...", "a".repeat(MAX_ERROR_ARG_CHARS - 1));
        assert_eq!(expr.error_display(), cut);
        assert_eq!(expr.sql_display(), format!("'{}'", "a".repeat(1000)));
    }
}
