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

macro_rules! with_simple_no_number_mapped_type {
    (| $t:tt | $($tail:tt)*) => {
        match_template::match_template! {
            $t = [
                String => StringType,
                Boolean => BooleanType,
                Timestamp => TimestampType,
                Null => NullType,
                EmptyArray => EmptyArrayType,
                EmptyMap => EmptyMapType,
                Date => DateType,
            ],
            $($tail)*
        }
    }
}

mod adaptors;
mod approx_count_distinct;
mod arg_min_max;
mod array_agg;
mod array_moving;
mod avg;
mod bitmap;
mod boolean;
mod count;
mod covariance;
mod geographic;
mod histogram;
mod json_array_agg;
mod json_object_agg;
mod markov_train;
mod min_max_any;
mod mode;
mod moments;
mod quantile_cont;
mod quantile_disc;
mod quantile_tdigest;
mod quantile_tdigest_weighted;
mod range_bound;
mod retention;
mod stddev;
mod string_agg;
mod sum;
mod uniq;
mod window_funnel;

use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ScalarRef;
use databend_common_expression::aggregate_function::AggregateRegistry;
use databend_common_expression::types::number::F64;

/// Wrapping addition for integer sum/avg accumulators (`i64`, `u64`) and
/// standard addition for `F64`. Matches `[profile.release]` (`overflow-checks = false`)
/// in `dev`/`test`/`ci` builds so associative re-grouping (parallel hash
/// aggregation and sliding-window SWAG) never panics on intermediate signed
/// sums whose final result is in range.
pub(crate) trait SumAdd: Copy {
    fn sum_add(self, rhs: Self) -> Self;
}

impl SumAdd for i64 {
    #[inline(always)]
    fn sum_add(self, rhs: Self) -> Self {
        self.wrapping_add(rhs)
    }
}

impl SumAdd for u64 {
    #[inline(always)]
    fn sum_add(self, rhs: Self) -> Self {
        self.wrapping_add(rhs)
    }
}

impl SumAdd for F64 {
    #[inline(always)]
    fn sum_add(self, rhs: Self) -> Self {
        self + rhs
    }
}

struct AggregateRegistration {
    register: fn(&mut AggregateRegistry),
}

inventory::collect!(AggregateRegistration);

pub(super) fn register_functions(registry: &mut AggregateRegistry) {
    for factory in inventory::iter::<AggregateRegistration> {
        (factory.register)(registry);
    }
}

fn serialized_scalar_at(state: &BlockEntry, row: usize, field: usize) -> ScalarRef<'_> {
    // Index the field column alone: indexing the tuple builds a scalar of every field.
    if let BlockEntry::Column(Column::Tuple(fields)) = state {
        return fields[field].index(row).unwrap();
    }
    let scalar = state.index(row).unwrap();
    match scalar {
        ScalarRef::Tuple(fields) => fields[field].clone(),
        _ => {
            debug_assert_eq!(field, 0);
            scalar
        }
    }
}
