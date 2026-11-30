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

//! Builder-based vectorization that skips rows excluded by
//! `EvalContext::validity` (`PartialEvalPolicy::SkipInactiveRows`), for kernels that may fail.
//! A kernel returns its error, which the dispatcher reports for the row of the value, or for
//! the whole call when the arguments are scalars: those are evaluated once, for all the active
//! rows.
//!
//! The expression framework only offers this policy for non-builder
//! vectorizers; these belong there eventually.

use std::fmt::Display;

use databend_common_expression::EvalContext;
use databend_common_expression::Value;
use databend_common_expression::try_vectorize_with_builder_1_arg;
use databend_common_expression::try_vectorize_with_builder_2_arg;
use databend_common_expression::types::*;

// Callers must be pure. Only the masked path differs from the framework's
// default builder loop; all-visible columns retain that loop unchanged.
fn inactive_output<O: ReturnType>(ctx: &EvalContext, scalar: bool) -> Value<O> {
    let rows = if scalar { 1 } else { ctx.num_rows };
    let mut builder = O::create_builder(rows, ctx.generics);
    for _ in 0..rows {
        O::push_default(&mut builder);
    }
    if scalar {
        Value::Scalar(O::build_scalar(builder))
    } else {
        Value::Column(O::build_column(builder))
    }
}

pub(crate) fn skip_inactive_with_builder_1_arg<I: AccessType, O: ReturnType, E: Display>(
    func: impl Fn(I::ScalarRef<'_>, &mut O::ColumnBuilder, &mut EvalContext) -> Result<(), E>
    + Copy
    + Send
    + Sync,
) -> impl Fn(Value<I>, &mut EvalContext) -> Value<O> + Copy + Send + Sync {
    move |arg, ctx| {
        let scalar = arg.as_scalar().is_some();
        if ctx.num_rows == 0 && scalar {
            return inactive_output::<O>(ctx, true);
        }
        let Some(active) = ctx
            .validity
            .as_ref()
            .filter(|v| v.null_count() != 0)
            .cloned()
        else {
            return try_vectorize_with_builder_1_arg::<I, O, E>(func)(arg, ctx);
        };
        if active.null_count() == active.len() {
            return inactive_output::<O>(ctx, scalar);
        }
        if scalar {
            return try_vectorize_with_builder_1_arg::<I, O, E>(func)(arg, ctx);
        }
        let Value::Column(column) = arg else {
            unreachable!()
        };
        let mut builder = O::create_builder(ctx.num_rows, ctx.generics);
        for (row, value) in I::iter_column(&column).enumerate() {
            if active.get_bit(row) {
                if let Err(err) = func(value, &mut builder, ctx) {
                    ctx.set_error(row, err);
                }
            } else {
                O::push_default(&mut builder);
            }
        }
        Value::Column(O::build_column(builder))
    }
}

pub(crate) fn skip_inactive_with_builder_2_arg<
    I: AccessType,
    J: AccessType,
    O: ReturnType,
    E: Display,
>(
    func: impl Fn(
        I::ScalarRef<'_>,
        J::ScalarRef<'_>,
        &mut O::ColumnBuilder,
        &mut EvalContext,
    ) -> Result<(), E>
    + Copy
    + Send
    + Sync,
) -> impl Fn(Value<I>, Value<J>, &mut EvalContext) -> Value<O> + Copy + Send + Sync {
    move |a, b, ctx| {
        let scalar = a.as_scalar().is_some() && b.as_scalar().is_some();
        if ctx.num_rows == 0 && scalar {
            return inactive_output::<O>(ctx, true);
        }
        let Some(active) = ctx
            .validity
            .as_ref()
            .filter(|v| v.null_count() != 0)
            .cloned()
        else {
            return try_vectorize_with_builder_2_arg::<I, J, O, E>(func)(a, b, ctx);
        };
        if active.null_count() == active.len() {
            return inactive_output::<O>(ctx, scalar);
        }
        if scalar {
            return try_vectorize_with_builder_2_arg::<I, J, O, E>(func)(a, b, ctx);
        }
        let mut builder = O::create_builder(ctx.num_rows, ctx.generics);
        for row in 0..ctx.num_rows {
            if active.get_bit(row) {
                let result = func(
                    a.index(row).unwrap(),
                    b.index(row).unwrap(),
                    &mut builder,
                    ctx,
                );
                if let Err(err) = result {
                    ctx.set_error(row, err);
                }
            } else {
                O::push_default(&mut builder);
            }
        }
        Value::Column(O::build_column(builder))
    }
}
