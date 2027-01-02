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

use databend_common_expression::FunctionRegistry;
use databend_functions_scalar_numeric_basic_arithmetic::numeric_basic_arithmetic::register_divide;
use databend_functions_scalar_numeric_basic_arithmetic::numeric_basic_arithmetic::register_intdiv;
use databend_functions_scalar_numeric_basic_arithmetic::numeric_basic_arithmetic::register_minus;
use databend_functions_scalar_numeric_basic_arithmetic::numeric_basic_arithmetic::register_modulo;
use databend_functions_scalar_numeric_basic_arithmetic::numeric_basic_arithmetic::register_multiply_ordered;
use databend_functions_scalar_numeric_basic_arithmetic::numeric_basic_arithmetic::register_plus_ordered;

/// Expands all 64 `(L, R)` integer pairs in exact `ALL_INTEGER_TYPES x ALL_INTEGER_TYPES`
/// registration order while routing commutative operations (`plus`, `multiply`) to only the
/// 36 upper-triangle `(CL, CR)` pairs at compile time so the 28 reversed pairs are never
/// monomorphized.
macro_rules! register_int_row {
    ($registry:expr, $l:ty; lt: [$($lt:ty),*]; ge: [$($ge:ty),*]) => {
        $(
            register_plus_ordered::<$lt, $l>($registry, true);
            register_minus::<$l, $lt>($registry);
            register_multiply_ordered::<$lt, $l>($registry, true);
            register_divide::<$l, $lt>($registry);
            register_intdiv::<$l, $lt>($registry);
            register_modulo::<$l, $lt>($registry);
        )*
        $(
            register_plus_ordered::<$l, $ge>($registry, false);
            register_minus::<$l, $ge>($registry);
            register_multiply_ordered::<$l, $ge>($registry, false);
            register_divide::<$l, $ge>($registry);
            register_intdiv::<$l, $ge>($registry);
            register_modulo::<$l, $ge>($registry);
        )*
    };
}

pub fn register_integer_basic_arithmetic(registry: &mut FunctionRegistry) {
    register_int_row!(registry, u8;  lt: []; ge: [u8, u16, u32, u64, i8, i16, i32, i64]);
    register_int_row!(registry, u16; lt: [u8]; ge: [u16, u32, u64, i8, i16, i32, i64]);
    register_int_row!(registry, u32; lt: [u8, u16]; ge: [u32, u64, i8, i16, i32, i64]);
    register_int_row!(registry, u64; lt: [u8, u16, u32]; ge: [u64, i8, i16, i32, i64]);
    register_int_row!(registry, i8;  lt: [u8, u16, u32, u64]; ge: [i8, i16, i32, i64]);
    register_int_row!(registry, i16; lt: [u8, u16, u32, u64, i8]; ge: [i16, i32, i64]);
    register_int_row!(registry, i32; lt: [u8, u16, u32, u64, i8, i16]; ge: [i32, i64]);
    register_int_row!(registry, i64; lt: [u8, u16, u32, u64, i8, i16, i32]; ge: [i64]);
}
