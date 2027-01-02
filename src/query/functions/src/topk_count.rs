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

//! Support for `GROUP BY key ORDER BY COUNT(*) DESC LIMIT n`.
//!
//! [`buckets`] holds the two-pass hash-bucket kernels of the adaptive executor.
//! The rest decodes the arguments of the scalar function
//! [`IS_TOPK_COUNT_CANDIDATE`], which no plan uses but SQL can still call.

pub mod buckets;

use std::borrow::Borrow;
use std::hash::Hash;

use borsh::BorshDeserialize;
pub use buckets::is_topk_bucket_key_type;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::simple_type::SimpleType;
use databend_common_expression::types::simple_type::SimpleValueType;

/// Scalar function `is_topk_count_candidate(candidates, key)`.
pub const IS_TOPK_COUNT_CANDIDATE: &str = "is_topk_count_candidate";

/// A key type a candidate set can hash without allocating per row.
pub(crate) trait TopKCountKey: AccessType {
    type Key: Hash + Eq + BorshDeserialize + Borrow<Self::Lookup> + 'static;
    type Lookup: ?Sized + Hash + Eq;

    fn lookup<'a>(value: &'a Self::ScalarRef<'_>) -> &'a Self::Lookup;
}

impl<T> TopKCountKey for SimpleValueType<T>
where
    T: SimpleType,
    T::Scalar: Hash + BorshDeserialize,
{
    type Key = T::Scalar;
    type Lookup = T::Scalar;

    fn lookup(value: &T::Scalar) -> &T::Scalar {
        value
    }
}

impl TopKCountKey for StringType {
    type Key = String;
    type Lookup = str;

    fn lookup<'a>(value: &'a &str) -> &'a str {
        value
    }
}

/// Calls `$body` with `$key` bound to the [`TopKCountKey`] type of a
/// non-nullable data type, or evaluates `$otherwise` for unsupported types.
///
/// Keys whose equality differs from their bytes, such as floats, are not
/// supported.
macro_rules! with_topk_count_key_type {
    ($data_type:expr, | $key:ident | $body:expr, $otherwise:expr) => {{
        use databend_common_expression::types::DataType as __DataType;
        use databend_common_expression::types::NumberDataType as __NumberDataType;
        match $data_type {
            __DataType::Number(number) => {
                databend_common_expression::with_integer_mapped_type!(|NUM| match number {
                    __NumberDataType::NUM => {
                        type $key = databend_common_expression::types::NumberType<NUM>;
                        $body
                    }
                    _ => $otherwise,
                })
            }
            __DataType::String => {
                type $key = databend_common_expression::types::StringType;
                $body
            }
            __DataType::Date => {
                type $key = databend_common_expression::types::DateType;
                $body
            }
            __DataType::Timestamp => {
                type $key = databend_common_expression::types::TimestampType;
                $body
            }
            _ => $otherwise,
        }
    }};
}

pub(crate) use with_topk_count_key_type;

/// Decodes a borsh-encoded candidate set; `None` keeps every key.
pub(crate) fn decode_candidates<K: BorshDeserialize>(
    mut data: &[u8],
) -> std::io::Result<Option<Vec<K>>> {
    Option::<Vec<K>>::deserialize_reader(&mut data)
}
