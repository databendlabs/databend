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

use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::Value;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::GenericType;

/// Registers `same_stored_value(lhs, rhs) -> Boolean`: NULL-safe physical stored-representation
/// equality (`NULL` matches `NULL`, `1 month` differs from `30 days`, JSONB `25` differs from
/// `25.00`, `TimestampTz` `+00:00` differs from `+08:00`, `-0.0` differs from `+0.0`).
pub fn register(registry: &mut FunctionRegistry) {
    registry.register_2_arg_core::<GenericType<0>, GenericType<0>, BooleanType, _, _>(
        "same_stored_value",
        |_, _, _| FunctionDomain::Full,
        |lhs, rhs, _| match (lhs, rhs) {
            (Value::Scalar(l), Value::Scalar(r)) => {
                Value::Scalar(l.as_ref().same_stored_value(&r.as_ref()))
            }
            (Value::Column(l), Value::Column(r)) => Value::Column(l.same_stored_values(&r)),
            (Value::Column(l), Value::Scalar(r)) => {
                Value::Column(l.same_stored_values_with_scalar(&r.as_ref()))
            }
            (Value::Scalar(l), Value::Column(r)) => {
                Value::Column(r.same_stored_values_with_scalar(&l.as_ref()))
            }
        },
    );
}
