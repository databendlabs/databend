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

pub mod math_func {
    pub use databend_functions_scalar_math::*;
}
mod array;
mod array_contains;
mod binary;
mod bitmap;
mod boolean;
mod comparison;
mod control;

pub mod geo_func {
    pub use databend_functions_scalar_geo::*;
}

mod hash;

pub mod dt_func {
    pub use databend_functions_scalar_datetime::*;
}

mod map;

mod obfuscator;
mod other;
mod stored_value_eq;
mod string;
mod string_multi_args;
mod topk_count;
mod tuple;
mod variant;
mod variant_jsonb;
mod vector;

pub use comparison::ALL_COMP_FUNC_NAMES;
use databend_functions_scalar_arithmetic::arithmetic;
pub use databend_functions_scalar_decimal::strict_decimal_data_type;
use databend_functions_scalar_numeric_basic_arithmetic::register_numeric_basic_arithmetic;
pub use hash::CityHasher64;
pub use hash::DFHash;
pub use other::SANITIZE_NULLABLE;
pub use string::ALL_STRING_FUNC_NAMES;
pub use string::PURE_STRING_FUNC_NAMES;
pub use variant::nested_to_variant_function;

pub fn register(registry: &mut FunctionRegistry) {
    // Only the variant functions that read the session are context dependent.
    variant::register(registry);
    // Variant index deletion competes with numeric subtraction.
    registry.register_preserve_column("minus");
    databend_functions_scalar_decimal::register_decimal_minus(registry);
    arithmetic::register(registry);
    // register basic arithmetic operation (+ - * / %)
    databend_functions_scalar_decimal::register_decimal_arithmetic(registry);
    databend_functions_scalar_integer_basic_arithmetic::register_integer_basic_arithmetic(registry);
    register_numeric_basic_arithmetic(registry);
    arithmetic::register_binary_arithmetic(registry);
    arithmetic::register_unary_arithmetic(registry);
    array::register(registry);
    array_contains::register(registry);
    boolean::register(registry);
    control::register(registry);
    comparison::register(registry);
    stored_value_eq::register(registry);
    dt_func::datetime::register(registry);
    math_func::math::register(registry);
    map::register(registry);
    string::register(registry);
    binary::register(registry);
    string_multi_args::register(registry);
    tuple::register(registry);
    geo_func::geo::register(registry);
    geo_func::geo_h3::register(registry);
    hash::register(registry);
    other::register(registry);
    registry.register_rounding_dependent(databend_functions_scalar_decimal::register_to_decimal);
    vector::register(registry);
    bitmap::register(registry);
    geo_func::geometry::register(registry);
    geo_func::geography::register(registry);
    registry.register_context_dependent(dt_func::interval::register);
    obfuscator::register(registry);
    topk_count::register(registry);
}
