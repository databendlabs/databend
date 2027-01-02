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

use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_sql::ColumnBindingBuilder;
use databend_common_sql::Symbol;
use databend_common_sql::Visibility;
use databend_common_sql::plans::BoundColumnRef;
use databend_common_sql::plans::CastExpr;
use databend_common_sql::plans::JoinKeyType;
use databend_common_sql::plans::ScalarExpr;
use databend_common_sql::plans::has_exact_equality;
use databend_common_sql::plans::same_hash_partitioning;

fn number(number: NumberDataType) -> DataType {
    DataType::Number(number)
}

fn column(index: usize, data_type: DataType) -> ScalarExpr {
    let column = ColumnBindingBuilder::new(
        index.to_string(),
        Symbol::from_field_index(index),
        Box::new(data_type),
        Visibility::Visible,
    )
    .build();
    ScalarExpr::BoundColumnRef(BoundColumnRef { span: None, column })
}

#[test]
fn test_equality_compares_as_the_comparison_does() {
    use NumberDataType::*;

    // A comparison of UInt64 and Int64 casts to Int64, unlike the lossless common type of
    // equality inference.
    let key_type = JoinKeyType::equality(&number(UInt64), &number(Int64)).unwrap();
    assert_eq!(key_type.compare_type(), &number(Int64));

    let nullable_uint8 = number(UInt8).wrap_nullable();
    let key_type = JoinKeyType::equality(&number(Int32), &nullable_uint8).unwrap();
    assert_eq!(key_type.compare_type(), &number(Int32).wrap_nullable());

    assert!(JoinKeyType::equality(&DataType::Boolean, &DataType::Date).is_none());
}

#[test]
fn test_cast_scalar_casts_only_a_key_of_another_type() {
    use NumberDataType::*;

    let key_type = JoinKeyType::equality(&number(Int32), &number(Int64)).unwrap();
    let int32 = column(0, number(Int32));
    let int64 = column(1, number(Int64));

    let cast = key_type.cast_scalar(&int32);
    assert!(matches!(&cast, ScalarExpr::CastExpr(cast) if *cast.argument == int32));
    assert_eq!(cast.data_type().as_ref(), &number(Int64));
    assert_eq!(key_type.cast_scalar(&int64), int64);
}

#[test]
fn test_hash_partitioning_only_ignores_lossless_casts() {
    use NumberDataType::*;

    for (source, target, is_try, equivalent) in [
        (number(Int32), number(Int64).wrap_nullable(), false, true),
        (number(UInt32), number(Int64), false, true),
        (number(Int64), number(Int32), false, false),
        (number(UInt64), number(Int64), false, false),
        (number(Int32).wrap_nullable(), number(Int32), false, false),
        (number(Int64), number(Int32).wrap_nullable(), true, false),
    ] {
        let key = column(0, source);
        let cast = ScalarExpr::CastExpr(CastExpr {
            span: None,
            is_try,
            argument: Box::new(key.clone()),
            target_type: Box::new(target),
        });
        assert_eq!(same_hash_partitioning(&[cast], &[key]), equivalent);
    }
}

#[test]
fn test_has_exact_equality() {
    assert!(has_exact_equality(&DataType::Number(NumberDataType::Int64)));
    assert!(!has_exact_equality(&DataType::Number(
        NumberDataType::Float64
    )));
    assert!(has_exact_equality(&DataType::Timestamp.wrap_nullable()));
    assert!(has_exact_equality(&DataType::String));
    assert!(has_exact_equality(&DataType::Binary));
    assert!(has_exact_equality(&DataType::Binary.wrap_nullable()));
    assert!(!has_exact_equality(&DataType::TimestampTz));
}
