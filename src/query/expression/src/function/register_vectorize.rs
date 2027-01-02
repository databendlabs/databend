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

use std::convert::Infallible;
use std::fmt::Display;

use databend_common_column::bitmap::Bitmap;

use crate::EvalContext;
use crate::property::Domain;
use crate::types::array::ArrayColumnBuilder;
use crate::types::binary::BinaryColumnBuilder;
use crate::types::string::StringColumnBuilder;
use crate::types::*;
use crate::values::Value;

pub trait VectorizedFn0<O: AccessType> = Fn(&mut EvalContext) -> Value<O> + Copy + Send + Sync;

pub trait VectorizedFn1<I1, O: AccessType> =
    Fn(Value<I1>, &mut EvalContext) -> Value<O> + Copy + Send + Sync;

pub trait VectorizedFn2<I1, I2, O: AccessType> =
    Fn(Value<I1>, Value<I2>, &mut EvalContext) -> Value<O> + Copy + Send + Sync;

pub trait VectorizedFn3<I1, I2, I3, O: AccessType> =
    Fn(Value<I1>, Value<I2>, Value<I3>, &mut EvalContext) -> Value<O> + Copy + Send + Sync;

pub trait VectorizedFn4<I1, I2, I3, I4, O: AccessType> = Fn(Value<I1>, Value<I2>, Value<I3>, Value<I4>, &mut EvalContext) -> Value<O>
    + Copy
    + Send
    + Sync;

/// The argument types of a typed scalar function, as a tuple: `()`, `(I1,)`, `(I1, I2)`,
/// `(I1, I2, I3)` or `(I1, I2, I3, I4)`. The dispatchers of `register_vectorize` and the typed
/// builders of `function_builder` are written once over it instead of once per arity.
pub trait TypedArgs: 'static {
    const ARITY: usize;

    /// The values of the arguments: `(Value<I1>, ...)`.
    type Values;
    /// The values of the arguments in one row: `(I1::ScalarRef<'a>, ...)`.
    type ScalarRefs<'a>;
    /// The domains of the arguments: `(I1::Domain, ...)`.
    type Domains;

    fn downcast_values(args: &[Value<AnyType>]) -> Self::Values;

    fn downcast_domains(domains: &[Domain]) -> Self::Domains;

    /// Whether every argument is a scalar, so that a call computes one row for all the rows.
    fn all_scalars(values: &Self::Values) -> bool;

    /// The values of the arguments in the row `row`, a scalar argument being the same in
    /// every row.
    ///
    /// # Safety
    ///
    /// `row` is in bounds of every column argument.
    unsafe fn index_unchecked(values: &Self::Values, row: usize) -> Self::ScalarRefs<'_>;
}

/// [`TypedArgs`] whose types are [`ArgType`]s, so that they have their data types.
pub trait TypedArgTypes: TypedArgs {
    fn data_types() -> Vec<DataType>;
}

fn downcast_value<T: AccessType>(index: usize, value: &Value<AnyType>) -> Value<T> {
    value.try_downcast().unwrap_or_else(|_| match value {
        Value::Scalar(scalar) => {
            unreachable!("can't downcast argument {index} from {scalar:?}")
        }
        Value::Column(column) => unreachable!(
            "can't downcast argument {index} from {}",
            column.data_type()
        ),
    })
}

macro_rules! impl_typed_args {
    ($($I:ident $index:tt),*) => {
        #[allow(unused_variables, unused_unsafe, clippy::unused_unit)]
        impl<$($I: AccessType),*> TypedArgs for ($($I,)*) {
            const ARITY: usize = 0 $(+ { let _ = $index; 1 })*;

            type Values = ($(Value<$I>,)*);
            type ScalarRefs<'a> = ($($I::ScalarRef<'a>,)*);
            type Domains = ($($I::Domain,)*);

            fn downcast_values(args: &[Value<AnyType>]) -> Self::Values {
                debug_assert_eq!(args.len(), Self::ARITY, "wrong number of arguments");
                ($(downcast_value::<$I>($index, &args[$index]),)*)
            }

            fn downcast_domains(domains: &[Domain]) -> Self::Domains {
                debug_assert_eq!(domains.len(), Self::ARITY, "wrong number of argument domains");
                ($($I::try_downcast_domain(&domains[$index]).unwrap(),)*)
            }

            #[inline(always)]
            fn all_scalars(values: &Self::Values) -> bool {
                true $(&& values.$index.as_scalar().is_some())*
            }

            #[inline(always)]
            unsafe fn index_unchecked(values: &Self::Values, row: usize) -> Self::ScalarRefs<'_> {
                unsafe { ($(values.$index.index_unchecked(row),)*) }
            }
        }

        impl<$($I: ArgType),*> TypedArgTypes for ($($I,)*) {
            fn data_types() -> Vec<DataType> {
                vec![$($I::data_type()),*]
            }
        }
    };
}

impl_typed_args!();
impl_typed_args!(I1 0);
impl_typed_args!(I1 0, I2 1);
impl_typed_args!(I1 0, I2 1, I3 2);
impl_typed_args!(I1 0, I2 1, I3 2, I4 3);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PartialEvalPolicy {
    /// Evaluate every row regardless of `EvalContext::validity`.
    #[default]
    EvaluateAll,
    /// Skip rows excluded by `EvalContext::validity` and write the output type's default payload.
    /// This is only valid when inactive payloads and skipped function calls are unobservable.
    SkipInactiveRows,
}

impl PartialEvalPolicy {
    /// Return a sparse active-row bitmap when row-level evaluation can be skipped.
    pub fn active_rows(self, ctx: &EvalContext) -> Option<Bitmap> {
        match self {
            PartialEvalPolicy::EvaluateAll => None,
            PartialEvalPolicy::SkipInactiveRows if ctx.num_rows == 0 => Some(Bitmap::new()),
            PartialEvalPolicy::SkipInactiveRows => ctx
                .validity
                .as_ref()
                .filter(|validity| validity.null_count() > 0)
                .cloned(),
        }
    }
}

pub fn vectorize_1_arg<I1: AccessType, O: ReturnType>(
    func: impl Fn(I1::ScalarRef<'_>, &mut EvalContext) -> O::Scalar + Copy + Send + Sync,
) -> impl VectorizedFn1<I1, O> {
    move |arg1, ctx| match arg1 {
        Value::Scalar(arg1) => Value::Scalar(func(I1::to_scalar_ref(&arg1), ctx)),
        Value::Column(arg1) => {
            let generics = ctx.generics;
            let iter = I1::iter_column(&arg1).map(|arg1| func(arg1, ctx));
            Value::Column(O::column_from_iter(iter, generics))
        }
    }
}

pub fn vectorize_1_arg_with_policy<I1: AccessType, O: ReturnType>(
    policy: PartialEvalPolicy,
    func: impl Fn(I1::ScalarRef<'_>, &mut EvalContext) -> O::Scalar + Copy + Send + Sync,
) -> impl VectorizedFn1<I1, O> {
    move |arg1, ctx| match arg1 {
        Value::Scalar(arg1) => {
            if !runs_row(policy.active_rows(ctx).as_ref(), true, 0) {
                let mut builder = O::create_builder(1, ctx.generics);
                O::push_default(&mut builder);
                Value::Scalar(O::build_scalar(builder))
            } else {
                let result = func(I1::to_scalar_ref(&arg1), ctx);
                Value::Scalar(result)
            }
        }
        Value::Column(arg1) => {
            let Some(active_rows) = policy.active_rows(ctx) else {
                let generics = ctx.generics;
                let iter = I1::iter_column(&arg1).map(|arg1| func(arg1, ctx));
                let col = O::column_from_iter(iter, generics);
                return Value::Column(col);
            };

            let mut builder = O::create_builder(ctx.num_rows, ctx.generics);
            for (index, arg1) in I1::iter_column(&arg1).enumerate() {
                if active_rows.get_bit(index) {
                    let result = func(arg1, ctx);
                    O::push_item(&mut builder, O::to_scalar_ref(&result));
                } else {
                    O::push_default(&mut builder);
                }
            }
            Value::Column(O::build_column(builder))
        }
    }
}

pub fn vectorize_2_arg<I1: AccessType, I2: AccessType, O: ReturnType>(
    func: impl Fn(I1::ScalarRef<'_>, I2::ScalarRef<'_>, &mut EvalContext) -> O::Scalar
    + Copy
    + Send
    + Sync,
) -> impl VectorizedFn2<I1, I2, O> {
    move |arg1, arg2, ctx| match (arg1, arg2) {
        (Value::Scalar(arg1), Value::Scalar(arg2)) => Value::Scalar(func(
            I1::to_scalar_ref(&arg1),
            I2::to_scalar_ref(&arg2),
            ctx,
        )),
        (Value::Scalar(arg1), Value::Column(arg2)) => {
            let generics = ctx.generics;
            let iter = I2::iter_column(&arg2).map(|arg2| func(I1::to_scalar_ref(&arg1), arg2, ctx));
            Value::Column(O::column_from_iter(iter, generics))
        }
        (Value::Column(arg1), Value::Scalar(arg2)) => {
            let generics = ctx.generics;
            let iter = I1::iter_column(&arg1).map(|arg1| func(arg1, I2::to_scalar_ref(&arg2), ctx));
            Value::Column(O::column_from_iter(iter, generics))
        }
        (Value::Column(arg1), Value::Column(arg2)) => {
            let generics = ctx.generics;
            let iter = I1::iter_column(&arg1)
                .zip(I2::iter_column(&arg2))
                .map(|(arg1, arg2)| func(arg1, arg2, ctx));
            Value::Column(O::column_from_iter(iter, generics))
        }
    }
}

pub fn vectorize_2_arg_with_policy<I1: AccessType, I2: AccessType, O: ReturnType>(
    policy: PartialEvalPolicy,
    func: impl Fn(I1::ScalarRef<'_>, I2::ScalarRef<'_>, &mut EvalContext) -> O::Scalar
    + Copy
    + Send
    + Sync,
) -> impl VectorizedFn2<I1, I2, O> {
    move |arg1, arg2, ctx| match (arg1, arg2) {
        (Value::Scalar(arg1), Value::Scalar(arg2)) => {
            if !runs_row(policy.active_rows(ctx).as_ref(), true, 0) {
                let mut builder = O::create_builder(1, ctx.generics);
                O::push_default(&mut builder);
                Value::Scalar(O::build_scalar(builder))
            } else {
                let result = func(I1::to_scalar_ref(&arg1), I2::to_scalar_ref(&arg2), ctx);
                Value::Scalar(result)
            }
        }
        (Value::Scalar(arg1), Value::Column(arg2)) => {
            let active_rows = policy.active_rows(ctx);
            let generics = ctx.generics;
            if let Some(active_rows) = active_rows {
                let mut builder = O::create_builder(ctx.num_rows, generics);
                for (index, arg2) in I2::iter_column(&arg2).enumerate() {
                    if active_rows.get_bit(index) {
                        let arg1 = I1::to_scalar_ref(&arg1);
                        let result = func(arg1, arg2, ctx);
                        O::push_item(&mut builder, O::to_scalar_ref(&result));
                    } else {
                        O::push_default(&mut builder);
                    }
                }
                Value::Column(O::build_column(builder))
            } else {
                let iter = I2::iter_column(&arg2).map(|arg2| {
                    let arg1 = I1::to_scalar_ref(&arg1);
                    func(arg1, arg2, ctx)
                });
                let col = O::column_from_iter(iter, generics);
                Value::Column(col)
            }
        }
        (Value::Column(arg1), Value::Scalar(arg2)) => {
            let active_rows = policy.active_rows(ctx);
            let generics = ctx.generics;
            if let Some(active_rows) = active_rows {
                let mut builder = O::create_builder(ctx.num_rows, generics);
                for (index, arg1) in I1::iter_column(&arg1).enumerate() {
                    if active_rows.get_bit(index) {
                        let arg2 = I2::to_scalar_ref(&arg2);
                        let result = func(arg1, arg2, ctx);
                        O::push_item(&mut builder, O::to_scalar_ref(&result));
                    } else {
                        O::push_default(&mut builder);
                    }
                }
                Value::Column(O::build_column(builder))
            } else {
                let iter = I1::iter_column(&arg1).map(|arg1| {
                    let arg2 = I2::to_scalar_ref(&arg2);
                    func(arg1, arg2, ctx)
                });
                let col = O::column_from_iter(iter, generics);
                Value::Column(col)
            }
        }
        (Value::Column(arg1), Value::Column(arg2)) => {
            let active_rows = policy.active_rows(ctx);
            let generics = ctx.generics;
            if let Some(active_rows) = active_rows {
                let mut builder = O::create_builder(ctx.num_rows, generics);
                for (index, (arg1, arg2)) in I1::iter_column(&arg1)
                    .zip(I2::iter_column(&arg2))
                    .enumerate()
                {
                    if active_rows.get_bit(index) {
                        let result = func(arg1, arg2, ctx);
                        O::push_item(&mut builder, O::to_scalar_ref(&result));
                    } else {
                        O::push_default(&mut builder);
                    }
                }
                Value::Column(O::build_column(builder))
            } else {
                let iter = I1::iter_column(&arg1)
                    .zip(I2::iter_column(&arg2))
                    .map(|(arg1, arg2)| func(arg1, arg2, ctx));
                let col = O::column_from_iter(iter, generics);
                Value::Column(col)
            }
        }
    }
}

trait RowKernel<A: TypedArgs, O: ReturnType, E>: Copy + Send + Sync {
    fn call(
        &self,
        row: A::ScalarRefs<'_>,
        builder: &mut O::ColumnBuilder,
        ctx: &mut EvalContext,
    ) -> Result<(), E>;
}

fn try_vectorize_rows<A: TypedArgs, O: ReturnType, E: Display>(
    policy: PartialEvalPolicy,
    func: impl RowKernel<A, O, E>,
) -> impl Fn(A::Values, &mut EvalContext) -> Value<O> + Copy + Send + Sync {
    move |args, ctx| {
        let generics = ctx.generics;
        let active_rows = policy.active_rows(ctx);

        if A::all_scalars(&args) {
            let mut builder = O::create_builder(1, generics);
            if !runs_row(active_rows.as_ref(), true, 0) {
                O::push_default(&mut builder);
            } else {
                let row = unsafe { A::index_unchecked(&args, 0) };
                if let Err(err) = func.call(row, &mut builder, ctx) {
                    ctx.set_all_error(err);
                }
                debug_assert_pushed_row::<O>(&builder, 0);
            }
            return Value::Scalar(O::build_scalar(builder));
        }

        let mut builder = O::create_builder(ctx.num_rows, generics);
        for index in 0..ctx.num_rows {
            if !runs_row(active_rows.as_ref(), false, index) {
                O::push_default(&mut builder);
                continue;
            }
            let row = unsafe { A::index_unchecked(&args, index) };
            if let Err(err) = func.call(row, &mut builder, ctx) {
                ctx.set_error(index, err);
            }
            debug_assert_pushed_row::<O>(&builder, index);
        }
        Value::Column(O::build_column(builder))
    }
}

/// Like `try_vectorize_with_builder_1_arg`, running the kernel only for the rows `policy` keeps.
/// The kernel of one argument iterates a column rather than indexing it, as it is the most common
/// one.
pub fn try_vectorize_with_builder_1_arg_with_policy<I1: AccessType, O: ReturnType, E: Display>(
    policy: PartialEvalPolicy,
    func: impl Fn(I1::ScalarRef<'_>, &mut O::ColumnBuilder, &mut EvalContext) -> Result<(), E>
    + Copy
    + Send
    + Sync,
) -> impl VectorizedFn1<I1, O> {
    move |arg1, ctx| {
        let generics = ctx.generics;
        let active_rows = policy.active_rows(ctx);
        match arg1 {
            Value::Scalar(arg1) => {
                let mut builder = O::create_builder(1, generics);
                if !runs_row(active_rows.as_ref(), true, 0) {
                    O::push_default(&mut builder);
                } else {
                    if let Err(err) = func(I1::to_scalar_ref(&arg1), &mut builder, ctx) {
                        ctx.set_all_error(err);
                    }
                    debug_assert_pushed_row::<O>(&builder, 0);
                }
                Value::Scalar(O::build_scalar(builder))
            }
            Value::Column(arg1) => {
                let mut builder = O::create_builder(ctx.num_rows, generics);
                for (row, arg1) in I1::iter_column(&arg1).enumerate() {
                    if !runs_row(active_rows.as_ref(), false, row) {
                        O::push_default(&mut builder);
                    } else {
                        if let Err(err) = func(arg1, &mut builder, ctx) {
                            ctx.set_error(row, err);
                        }
                        debug_assert_pushed_row::<O>(&builder, row);
                    }
                }
                Value::Column(O::build_column(builder))
            }
        }
    }
}

pub fn vectorize_with_builder_1_arg<I1: AccessType, O: ReturnType>(
    func: impl Fn(I1::ScalarRef<'_>, &mut O::ColumnBuilder, &mut EvalContext) + Copy + Send + Sync,
) -> impl VectorizedFn1<I1, O> {
    move |arg1, ctx| {
        let generics = ctx.generics;
        match arg1 {
            Value::Scalar(arg1) => {
                let mut builder = O::create_builder(1, generics);
                func(I1::to_scalar_ref(&arg1), &mut builder, ctx);
                debug_assert_pushed_row::<O>(&builder, 0);
                Value::Scalar(O::build_scalar(builder))
            }
            Value::Column(arg1) => {
                let mut builder = O::create_builder(ctx.num_rows, generics);
                for (row, arg1) in I1::iter_column(&arg1).enumerate() {
                    func(arg1, &mut builder, ctx);
                    debug_assert_pushed_row::<O>(&builder, row);
                }
                Value::Column(O::build_column(builder))
            }
        }
    }
}

pub fn vectorize_with_builder_1_arg_with_policy<I1: AccessType, O: ReturnType>(
    policy: PartialEvalPolicy,
    func: impl Fn(I1::ScalarRef<'_>, &mut O::ColumnBuilder, &mut EvalContext) + Copy + Send + Sync,
) -> impl VectorizedFn1<I1, O> {
    try_vectorize_with_builder_1_arg_with_policy::<I1, O, Infallible>(
        policy,
        move |arg1, builder, ctx| {
            func(arg1, builder, ctx);
            Ok(())
        },
    )
}

pub fn try_vectorize_with_builder_1_arg<I1: AccessType, O: ReturnType, E: Display>(
    func: impl Fn(I1::ScalarRef<'_>, &mut O::ColumnBuilder, &mut EvalContext) -> Result<(), E>
    + Copy
    + Send
    + Sync,
) -> impl VectorizedFn1<I1, O> {
    move |arg1, ctx| {
        let generics = ctx.generics;
        match arg1 {
            Value::Scalar(arg1) => {
                let mut builder = O::create_builder(1, generics);
                if let Err(err) = func(I1::to_scalar_ref(&arg1), &mut builder, ctx) {
                    ctx.set_all_error(err);
                }
                debug_assert_pushed_row::<O>(&builder, 0);
                Value::Scalar(O::build_scalar(builder))
            }
            Value::Column(arg1) => {
                let mut builder = O::create_builder(ctx.num_rows, generics);
                for (row, arg1) in I1::iter_column(&arg1).enumerate() {
                    if let Err(err) = func(arg1, &mut builder, ctx) {
                        ctx.set_error(row, err);
                    }
                    debug_assert_pushed_row::<O>(&builder, row);
                }
                Value::Column(O::build_column(builder))
            }
        }
    }
}

pub fn try_vectorize_with_row_builder_1_arg<
    I1: AccessType,
    O: ReturnType<ColumnBuilder: RowBuilder>,
    E: Display,
>(
    policy: PartialEvalPolicy,
    func: impl Fn(I1::ScalarRef<'_>, &mut O::ColumnBuilder, &mut EvalContext) -> Result<(), E>
    + Copy
    + Send
    + Sync,
) -> impl VectorizedFn1<I1, O> {
    try_vectorize_with_builder_1_arg_with_policy::<I1, O, E>(policy, move |arg1, builder, ctx| {
        let result = func(arg1, builder, ctx);
        builder.commit_row();
        result
    })
}

/// The dispatchers of a kernel of fixed arity, all of them views of
/// `try_vectorize_with_builder_N_arg_with_policy`:
///
/// - `vectorize_with_builder_N_arg[_with_policy]` for a kernel that pushes its row into the
///   builder and never fails.
/// - `try_vectorize_with_builder_N_arg[_with_policy]` for a kernel that may fail, see
///   [`try_vectorize_rows`].
/// - `try_vectorize_with_row_builder_N_arg` for a kernel whose output builder builds a row in
///   steps (`StringType`, `VariantType`, `ArrayType`, `MapType`, ...). The row is committed
///   after the kernel returns, also when it fails, so a kernel that fails midway leaves no row
///   open.
macro_rules! impl_vectorize_with_builder {
    (
        $VectorizedFn:ident,
        $vectorize_with_builder:ident,
        $vectorize_with_builder_with_policy:ident,
        $try_vectorize_with_builder:ident,
        $try_vectorize_with_builder_with_policy:ident,
        $try_vectorize_with_row_builder:ident,
        $($I:ident $arg:ident),+
    ) => {
        pub fn $vectorize_with_builder<$($I: AccessType,)+ O: ReturnType>(
            func: impl Fn($($I::ScalarRef<'_>,)+ &mut O::ColumnBuilder, &mut EvalContext)
            + Copy
            + Send
            + Sync,
        ) -> impl $VectorizedFn<$($I,)+ O> {
            $vectorize_with_builder_with_policy(PartialEvalPolicy::EvaluateAll, func)
        }

        pub fn $vectorize_with_builder_with_policy<$($I: AccessType,)+ O: ReturnType>(
            policy: PartialEvalPolicy,
            func: impl Fn($($I::ScalarRef<'_>,)+ &mut O::ColumnBuilder, &mut EvalContext)
            + Copy
            + Send
            + Sync,
        ) -> impl $VectorizedFn<$($I,)+ O> {
            $try_vectorize_with_builder_with_policy::<$($I,)+ O, Infallible>(
                policy,
                move |$($arg,)+ builder, ctx| {
                    func($($arg,)+ builder, ctx);
                    Ok(())
                },
            )
        }

        pub fn $try_vectorize_with_builder<$($I: AccessType,)+ O: ReturnType, E: Display>(
            func: impl Fn($($I::ScalarRef<'_>,)+ &mut O::ColumnBuilder, &mut EvalContext)
                -> Result<(), E>
            + Copy
            + Send
            + Sync,
        ) -> impl $VectorizedFn<$($I,)+ O> {
            $try_vectorize_with_builder_with_policy(PartialEvalPolicy::EvaluateAll, func)
        }

        pub fn $try_vectorize_with_row_builder<
            $($I: AccessType,)+
            O: ReturnType<ColumnBuilder: RowBuilder>,
            E: Display,
        >(
            policy: PartialEvalPolicy,
            func: impl Fn($($I::ScalarRef<'_>,)+ &mut O::ColumnBuilder, &mut EvalContext)
                -> Result<(), E>
            + Copy
            + Send
            + Sync,
        ) -> impl $VectorizedFn<$($I,)+ O> {
            $try_vectorize_with_builder_with_policy::<$($I,)+ O, E>(
                policy,
                move |$($arg,)+ builder, ctx| {
                    let result = func($($arg,)+ builder, ctx);
                    builder.commit_row();
                    result
                },
            )
        }
    };
}

impl_vectorize_with_builder!(
    VectorizedFn2,
    vectorize_with_builder_2_arg,
    vectorize_with_builder_2_arg_with_policy,
    try_vectorize_with_builder_2_arg,
    try_vectorize_with_builder_2_arg_with_policy,
    try_vectorize_with_row_builder_2_arg,
    I1 arg1,
    I2 arg2
);
impl_vectorize_with_builder!(
    VectorizedFn3,
    vectorize_with_builder_3_arg,
    vectorize_with_builder_3_arg_with_policy,
    try_vectorize_with_builder_3_arg,
    try_vectorize_with_builder_3_arg_with_policy,
    try_vectorize_with_row_builder_3_arg,
    I1 arg1,
    I2 arg2,
    I3 arg3
);
impl_vectorize_with_builder!(
    VectorizedFn4,
    vectorize_with_builder_4_arg,
    vectorize_with_builder_4_arg_with_policy,
    try_vectorize_with_builder_4_arg,
    try_vectorize_with_builder_4_arg_with_policy,
    try_vectorize_with_row_builder_4_arg,
    I1 arg1,
    I2 arg2,
    I3 arg3,
    I4 arg4
);

/// `try_vectorize_with_builder_N_arg_with_policy` of [`try_vectorize_rows`], for 2 to 4
/// arguments.
macro_rules! impl_try_vectorize_with_builder_with_policy {
    ($VectorizedFn:ident, $try_vectorize_with_builder_with_policy:ident, $($I:ident $arg:ident),+) => {
        impl<F, $($I: AccessType,)+ O: ReturnType, E> RowKernel<($($I,)+), O, E> for F
        where F: Fn($($I::ScalarRef<'_>,)+ &mut O::ColumnBuilder, &mut EvalContext) -> Result<(), E>
                + Copy
                + Send
                + Sync
        {
            #[inline(always)]
            fn call(
                &self,
                ($($arg,)+): ($($I::ScalarRef<'_>,)+),
                builder: &mut O::ColumnBuilder,
                ctx: &mut EvalContext,
            ) -> Result<(), E> {
                self($($arg,)+ builder, ctx)
            }
        }

        /// Like `try_vectorize_with_builder_1_arg_with_policy`, for more arguments.
        pub fn $try_vectorize_with_builder_with_policy<
            $($I: AccessType,)+
            O: ReturnType,
            E: Display,
        >(
            policy: PartialEvalPolicy,
            func: impl Fn($($I::ScalarRef<'_>,)+ &mut O::ColumnBuilder, &mut EvalContext)
                -> Result<(), E>
            + Copy
            + Send
            + Sync,
        ) -> impl $VectorizedFn<$($I,)+ O> {
            let eval = try_vectorize_rows::<($($I,)+), O, E>(policy, func);
            move |$($arg,)+ ctx| eval(($($arg,)+), ctx)
        }
    };
}

impl_try_vectorize_with_builder_with_policy!(
    VectorizedFn2,
    try_vectorize_with_builder_2_arg_with_policy,
    I1 arg1,
    I2 arg2
);
impl_try_vectorize_with_builder_with_policy!(
    VectorizedFn3,
    try_vectorize_with_builder_3_arg_with_policy,
    I1 arg1,
    I2 arg2,
    I3 arg3
);
impl_try_vectorize_with_builder_with_policy!(
    VectorizedFn4,
    try_vectorize_with_builder_4_arg_with_policy,
    I1 arg1,
    I2 arg2,
    I3 arg3,
    I4 arg4
);

pub fn vectorize_3_arg<I1: AccessType, I2: AccessType, I3: AccessType, O: ReturnType>(
    func: impl Fn(
        I1::ScalarRef<'_>,
        I2::ScalarRef<'_>,
        I3::ScalarRef<'_>,
        &mut EvalContext,
    ) -> O::Scalar
    + Copy
    + Send
    + Sync,
) -> impl VectorizedFn3<I1, I2, I3, O> {
    move |arg1, arg2, arg3, ctx| {
        let generics = ctx.generics;

        let input_all_scalars =
            arg1.as_scalar().is_some() && arg2.as_scalar().is_some() && arg3.as_scalar().is_some();
        let process_rows = if input_all_scalars { 1 } else { ctx.num_rows };

        let iter = (0..process_rows).map(|index| {
            let arg1 = unsafe { arg1.index_unchecked(index) };
            let arg2 = unsafe { arg2.index_unchecked(index) };
            let arg3 = unsafe { arg3.index_unchecked(index) };
            func(arg1, arg2, arg3, ctx)
        });
        let col = O::column_from_iter(iter, generics);
        if input_all_scalars {
            Value::Scalar(unsafe { O::index_column_unchecked_scalar(&col, 0) })
        } else {
            Value::Column(col)
        }
    }
}

pub fn vectorize_4_arg<
    I1: AccessType,
    I2: AccessType,
    I3: AccessType,
    I4: AccessType,
    O: ReturnType,
>(
    func: impl Fn(
        I1::ScalarRef<'_>,
        I2::ScalarRef<'_>,
        I3::ScalarRef<'_>,
        I4::ScalarRef<'_>,
        &mut EvalContext,
    ) -> O::Scalar
    + Copy
    + Send
    + Sync,
) -> impl VectorizedFn4<I1, I2, I3, I4, O> {
    move |arg1, arg2, arg3, arg4, ctx| {
        let generics = ctx.generics;

        let input_all_scalars = arg1.as_scalar().is_some()
            && arg2.as_scalar().is_some()
            && arg3.as_scalar().is_some()
            && arg4.as_scalar().is_some();
        let process_rows = if input_all_scalars { 1 } else { ctx.num_rows };

        let iter = (0..process_rows).map(|index| {
            let arg1 = unsafe { arg1.index_unchecked(index) };
            let arg2 = unsafe { arg2.index_unchecked(index) };
            let arg3 = unsafe { arg3.index_unchecked(index) };
            let arg4 = unsafe { arg4.index_unchecked(index) };
            func(arg1, arg2, arg3, arg4, ctx)
        });
        let col = O::column_from_iter(iter, generics);
        if input_all_scalars {
            Value::Scalar(unsafe { O::index_column_unchecked_scalar(&col, 0) })
        } else {
            Value::Column(col)
        }
    }
}

/// A call on scalars runs once, if any row is active.
pub fn runs_row(active_rows: Option<&Bitmap>, input_all_scalars: bool, index: usize) -> bool {
    match active_rows {
        None => true,
        Some(rows) if input_all_scalars => rows.null_count() < rows.len(),
        Some(rows) => rows.get_bit(index),
    }
}

/// A kernel pushes one value per row, also when it fails, or later rows shift.
fn debug_assert_pushed_row<O: ReturnType>(builder: &O::ColumnBuilder, index: usize) {
    debug_assert_eq!(
        O::builder_len(builder),
        index + 1,
        "the kernel must push one value for row {index}, also when it fails"
    );
}

/// A column builder that builds a row in steps and ends it with `commit_row`.
pub trait RowBuilder {
    fn commit_row(&mut self);
}

impl RowBuilder for BinaryColumnBuilder {
    fn commit_row(&mut self) {
        BinaryColumnBuilder::commit_row(self)
    }
}

impl RowBuilder for StringColumnBuilder {
    fn commit_row(&mut self) {
        StringColumnBuilder::commit_row(self)
    }
}

impl<T: ValueType> RowBuilder for ArrayColumnBuilder<T> {
    fn commit_row(&mut self) {
        ArrayColumnBuilder::commit_row(self)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_column::bitmap::MutableBitmap;

    use super::*;
    use crate::EvalErrors;
    use crate::FunctionContext;

    fn eval_context<'a>(func_ctx: &'a FunctionContext, validity: Bitmap) -> EvalContext<'a> {
        EvalContext {
            generics: &[],
            num_rows: validity.len(),
            func_ctx,
            validity: Some(validity),
            errors: None,
            suppress_error: false,
            strict_eval: false,
        }
    }

    fn assert_boolean_column(value: Value<BooleanType>, expected: &[bool]) {
        let Value::Column(column) = value else {
            unreachable!()
        };
        assert_eq!(column.iter().collect::<Vec<_>>(), expected);
    }

    #[test]
    fn test_partial_eval_policy_controls_row_evaluation() {
        let calls = AtomicUsize::new(0);
        let func = |value: bool, _ctx: &mut EvalContext| {
            calls.fetch_add(1, Ordering::Relaxed);
            !value
        };
        let func_ctx = FunctionContext::default();
        let input = Value::<BooleanType>::Column(Bitmap::new_constant(false, 4));

        let mut evaluate_all_ctx =
            eval_context(&func_ctx, Bitmap::from_iter([true, false, true, false]));
        let evaluate_all = vectorize_1_arg_with_policy::<BooleanType, BooleanType>(
            PartialEvalPolicy::EvaluateAll,
            func,
        )(input.clone(), &mut evaluate_all_ctx);
        assert_boolean_column(evaluate_all, &[true, true, true, true]);
        assert_eq!(calls.load(Ordering::Relaxed), 4);

        calls.store(0, Ordering::Relaxed);
        let mut skip_inactive_ctx =
            eval_context(&func_ctx, Bitmap::from_iter([true, false, true, false]));
        let skip_inactive = vectorize_1_arg_with_policy::<BooleanType, BooleanType>(
            PartialEvalPolicy::SkipInactiveRows,
            func,
        )(input, &mut skip_inactive_ctx);
        assert_boolean_column(skip_inactive, &[true, false, true, false]);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_skip_inactive_rows_for_binary_function() {
        let func_ctx = FunctionContext::default();
        let validity = Bitmap::from_iter([true, false, true, false]);
        let column = || Value::<BooleanType>::Column(Bitmap::new_constant(false, 4));
        let scalar = || Value::<BooleanType>::Scalar(false);

        let calls = AtomicUsize::new(0);
        let mut ctx = eval_context(&func_ctx, validity.clone());
        let result = vectorize_2_arg_with_policy::<BooleanType, BooleanType, BooleanType>(
            PartialEvalPolicy::SkipInactiveRows,
            |_, _, _| {
                calls.fetch_add(1, Ordering::Relaxed);
                true
            },
        )(column(), scalar(), &mut ctx);
        assert_boolean_column(result, &[true, false, true, false]);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_partial_eval_policy_handles_scalar_inputs() {
        let calls = AtomicUsize::new(0);
        let func = |value: bool, _ctx: &mut EvalContext| {
            calls.fetch_add(1, Ordering::Relaxed);
            !value
        };
        let func_ctx = FunctionContext::default();
        let vectorized = vectorize_1_arg_with_policy::<BooleanType, BooleanType>(
            PartialEvalPolicy::SkipInactiveRows,
            func,
        );

        let mut partially_active_ctx =
            eval_context(&func_ctx, Bitmap::from_iter([false, true, false]));
        let partially_active = vectorized(
            Value::<BooleanType>::Scalar(false),
            &mut partially_active_ctx,
        );
        assert_eq!(partially_active, Value::Scalar(true));
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        calls.store(0, Ordering::Relaxed);
        let mut inactive_ctx = eval_context(&func_ctx, Bitmap::new_constant(false, 3));
        let inactive = vectorized(Value::<BooleanType>::Scalar(false), &mut inactive_ctx);
        assert_eq!(inactive, Value::Scalar(false));
        assert_eq!(calls.load(Ordering::Relaxed), 0);

        let mut empty_ctx = eval_context(&func_ctx, Bitmap::new());
        empty_ctx.validity = None;
        let empty = vectorized(Value::<BooleanType>::Scalar(false), &mut empty_ctx);
        assert_eq!(empty, Value::Scalar(false));
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }
    /// A failing kernel returns its error; the dispatcher reports it for the row of the value, or
    /// for the whole call on scalars, also in a block without rows.
    #[test]
    fn test_try_vectorize_reports_returned_errors() {
        let kernel = |value: bool, output: &mut MutableBitmap, _: &mut EvalContext| {
            output.push(value);
            if value { Err("failed") } else { Ok(()) }
        };
        let func_ctx = FunctionContext::default();

        let mut ctx = eval_context(&func_ctx, Bitmap::new_constant(true, 3));
        let input = Value::<BooleanType>::Column(Bitmap::from_iter([false, true, false]));
        let output = try_vectorize_with_builder_1_arg::<BooleanType, BooleanType, _>(kernel)(
            input, &mut ctx,
        );
        assert_boolean_column(output, &[false, true, false]);
        let Some(EvalErrors::Rows(valids, message)) = ctx.errors else {
            panic!("the error is of its row: {:?}", ctx.errors);
        };
        assert_eq!(message, "failed");
        assert_eq!(valids.iter().collect::<Vec<_>>(), vec![true, false, true]);

        for num_rows in [0, 3] {
            let mut ctx = eval_context(&func_ctx, Bitmap::new_constant(true, num_rows));
            let output = try_vectorize_with_builder_2_arg::<BooleanType, BooleanType, BooleanType, _>(
                |a, b, output, ctx| kernel(a && b, output, ctx),
            )(Value::Scalar(true), Value::Scalar(true), &mut ctx);
            assert_eq!(output, Value::Scalar(true));
            assert_eq!(ctx.errors, Some(EvalErrors::All("failed".to_string())));
        }
    }

    /// With `SkipInactiveRows`, a builder dispatcher pushes the default for an inactive row
    /// without running the kernel, so an inactive row neither runs nor fails. A call on scalars
    /// runs when any row is active.
    #[test]
    fn test_try_vectorize_with_builder_skips_inactive_rows() {
        let calls = AtomicUsize::new(0);
        let kernel = |a: bool, b: bool, output: &mut MutableBitmap, _: &mut EvalContext| {
            calls.fetch_add(1, Ordering::Relaxed);
            output.push(a || b);
            Err("failed")
        };
        let dispatch = try_vectorize_with_builder_2_arg_with_policy::<
            BooleanType,
            BooleanType,
            BooleanType,
            _,
        >(PartialEvalPolicy::SkipInactiveRows, kernel);
        let func_ctx = FunctionContext::default();

        let mut ctx = eval_context(&func_ctx, Bitmap::from_iter([true, false, true, false]));
        let column = Value::<BooleanType>::Column(Bitmap::new_constant(true, 4));
        let output = dispatch(column, Value::Scalar(false), &mut ctx);
        assert_boolean_column(output, &[true, false, true, false]);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        let Some(EvalErrors::Rows(valids, _)) = ctx.errors else {
            panic!("the errors are of the active rows: {:?}", ctx.errors);
        };
        assert_eq!(valids.iter().collect::<Vec<_>>(), vec![
            false, true, false, true
        ]);

        calls.store(0, Ordering::Relaxed);
        let mut ctx = eval_context(&func_ctx, Bitmap::from_iter([false, true, false]));
        let output = dispatch(Value::Scalar(true), Value::Scalar(false), &mut ctx);
        assert_eq!(output, Value::Scalar(true));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(ctx.errors, Some(EvalErrors::All("failed".to_string())));

        calls.store(0, Ordering::Relaxed);
        for validity in [Bitmap::new_constant(false, 3), Bitmap::new()] {
            let mut ctx = eval_context(&func_ctx, validity);
            let output = dispatch(Value::Scalar(true), Value::Scalar(false), &mut ctx);
            assert_eq!(output, Value::Scalar(false));
            assert_eq!(ctx.errors, None);
        }
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    /// The row of a kernel is committed after it returns, also when it fails, so a kernel that
    /// fails midway leaves no row open.
    #[test]
    fn test_try_vectorize_with_row_builder_commits_after_return() {
        let func_ctx = FunctionContext::default();
        let mut ctx = eval_context(&func_ctx, Bitmap::new_constant(true, 3));
        let input = Value::<BooleanType>::Column(Bitmap::from_iter([true, false, true]));
        let output = try_vectorize_with_row_builder_1_arg::<BooleanType, StringType, _>(
            PartialEvalPolicy::EvaluateAll,
            |value, builder, _| {
                builder.put_str("a");
                if !value {
                    return Err("failed");
                }
                builder.put_str("b");
                Ok(())
            },
        )(input, &mut ctx);
        let Value::Column(column) = output else {
            unreachable!()
        };
        assert_eq!(column.iter().collect::<Vec<_>>(), vec!["ab", "a", "ab"]);
        let Some(EvalErrors::Rows(valids, _)) = ctx.errors else {
            panic!("the error is of its row: {:?}", ctx.errors);
        };
        assert_eq!(valids.iter().collect::<Vec<_>>(), vec![true, false, true]);
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "the kernel must push one value for row 0")]
    fn test_try_vectorize_rejects_a_kernel_that_pushes_no_value() {
        let func_ctx = FunctionContext::default();
        let mut ctx = eval_context(&func_ctx, Bitmap::new_constant(true, 2));
        let input = Value::<BooleanType>::Column(Bitmap::new_constant(true, 2));
        try_vectorize_with_builder_1_arg::<BooleanType, BooleanType, &str>(|_, _, _| Err("failed"))(
            input, &mut ctx,
        );
    }

    /// The rows of a call skipped by `ctx.validity` are not evaluated by a kernel with the
    /// `SkipInactiveRows` policy, see `PartialEvalPolicy`.
    #[test]
    fn test_try_vectorize_with_builder_3_arg_skips_inactive_rows() {
        let kernel = try_vectorize_with_builder_3_arg_with_policy::<
            Int64Type,
            Int64Type,
            Int64Type,
            Int64Type,
            &str,
        >(
            PartialEvalPolicy::SkipInactiveRows,
            |a, b, c, builder, _| {
                builder.push(a + b + c);
                if a == 2 { Err("failed") } else { Ok(()) }
            },
        );
        let func_ctx = FunctionContext::default();
        let mut ctx = eval_context(&func_ctx, Bitmap::from_iter([true, false, true]));
        let output = kernel(
            Value::Column(vec![1, 2, 3].into()),
            Value::Scalar(10),
            Value::Column(vec![100, 200, 300].into()),
            &mut ctx,
        );
        assert_eq!(output, Value::Column(vec![111, 0, 313].into()));
        assert_eq!(ctx.errors, None);
    }
}
