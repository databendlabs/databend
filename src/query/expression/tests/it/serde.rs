// Copyright 2022 Datafuse Labs.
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

use std::vec;

use borsh::BorshDeserialize;
use borsh::BorshSerialize;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::types::months_days_micros;
use databend_common_column::types::timestamp_tz;
use databend_common_expression::Column;
use databend_common_expression::FromData;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::arrow::deserialize_column;
use databend_common_expression::arrow::serialize_column;
use databend_common_expression::reset_null_values;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::ArrayColumn;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DictColumn;
use databend_common_expression::types::EncodedColumn;
use databend_common_expression::types::Float64Type;
use databend_common_expression::types::NarrowBuffer;
use databend_common_expression::types::StringColumn;
use databend_common_expression::types::StringType;
use databend_common_expression::types::VariantType;
use databend_common_expression::types::variant::JSONB_NULL;
use databend_common_io::prelude::bincode_deserialize_from_slice;
use databend_common_io::prelude::bincode_serialize_into_buf;
use databend_common_io::prelude::borsh_deserialize_from_slice;
use databend_common_io::prelude::borsh_serialize_into_buf;

#[test]
fn test_serde_column() -> anyhow::Result<()> {
    #[derive(serde::Serialize, serde::Deserialize, Eq, PartialEq, Debug)]
    struct Plan {
        column: Column,
    }

    let column = StringType::from_data(vec!["SM CASE", "a", "b", "e", "f", "g"]);
    let plan = Plan { column };

    {
        let json = serde_json::to_vec(&plan).unwrap();
        let new_plan = serde_json::from_slice::<Plan>(&json).unwrap();
        assert_eq!(plan, new_plan);
    }

    {
        let mut vs = vec![];
        bincode_serialize_into_buf(&mut vs, &plan).unwrap();
        let vs = vs.as_slice();
        let new_plan: Plan = bincode_deserialize_from_slice(vs).unwrap();
        assert_eq!(plan, new_plan);
    }
    Ok(())
}

#[test]
fn test_serde_expr() -> anyhow::Result<()> {
    let column = StringType::from_data(vec!["SM CASE", "a", "b", "e", "f", "g"]);
    let expr = RemoteExpr::<usize>::Constant {
        span: None,
        scalar: Scalar::Array(column),
        data_type: DataType::Array(Box::new(DataType::String)),
    };

    let json = serde_json::to_vec(&expr).unwrap();
    let new_expr = serde_json::from_slice::<RemoteExpr>(&json).unwrap();

    assert!(expr == new_expr);
    Ok(())
}

#[test]
fn test_serde_bin_column() -> anyhow::Result<()> {
    let columns = vec![
        StringType::from_data(vec!["SM CASE", "a", "b", "e", "f", "g"]),
        StringType::from_data(vec!["SM CASE", "axx", "bxx", "xxe", "eef", "fg"]),
    ];

    for col in &columns {
        let data = serialize_column(col);
        let t = deserialize_column(&data).unwrap();
        assert_eq!(col, &t);
    }
    Ok(())
}

/// A column is serialized without the strings that its rows do not show: those of the rows a
/// slice left out, of the dictionary entries no row uses, and of NULL rows.
#[test]
fn test_serialize_column_drops_unreferenced_strings() -> anyhow::Result<()> {
    // Longer than a view inlines, so the bytes are in the data buffers.
    let kept = "kept row, longer than an inlined view";
    let dropped = "dropped row, longer than an inlined view";
    let strings = StringType::from_data(vec![kept, dropped]);
    let array = Column::Array(Box::new(ArrayColumn::<AnyType>::new(
        strings.clone(),
        vec![0u64, 1, 2].into(),
    )));
    // Two rows that reference the same string.
    let col = strings.as_string().unwrap();
    let repeated = Column::String(StringColumn::new_unchecked(
        vec![col.views()[0]; 2].into(),
        col.data_buffers().clone(),
        None,
        Some(col.total_buffer_len()),
    ));
    let dict = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
        NarrowBuffer::pack([0u64, 0].into_iter(), 1),
        strings.clone(),
    ))));
    let null_row = StringType::from_data_with_validity(vec![kept, dropped], vec![true, false]);

    fn string_buffers(col: &Column, out: &mut Vec<Vec<u8>>) {
        match col {
            Column::String(col) => out.extend(col.data_buffers().iter().map(|b| b.to_vec())),
            Column::Nullable(col) => string_buffers(col.column(), out),
            Column::Array(col) => string_buffers(col.values(), out),
            _ => {}
        }
    }

    for col in [
        strings.slice(0..1),
        array.slice(0..1),
        repeated,
        dict,
        null_row,
    ] {
        let read = deserialize_column(&serialize_column(&col))?;
        let mut buffers = vec![];
        string_buffers(&read, &mut buffers);
        assert_eq!(buffers.concat(), kept.as_bytes(), "{:?}", col.data_type());
    }
    Ok(())
}

/// A NULL row is reset when its stored bytes are not those of the default value, even if it
/// compares equal to it.
#[test]
fn test_reset_null_values() {
    let validity = Bitmap::from(vec![false]);

    let float = Float64Type::from_data(vec![-0.0f64]);
    let encoded = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
        NarrowBuffer::pack([0u64].into_iter(), 0),
        float.clone(),
    ))));
    for col in [float, encoded] {
        let reset = reset_null_values(col, &validity);
        let values = reset.as_number().unwrap().as_float64().unwrap();
        assert_eq!(values[0].0.to_bits(), 0);
    }

    // The same instant as the default, in another time zone.
    let col = Column::TimestampTz(vec![timestamp_tz::new(0, 3600)].into());
    let reset = reset_null_values(col, &validity);
    assert_eq!(reset.as_timestamp_tz().unwrap()[0].0, 0);

    // As long as the default: one month less thirty days.
    let col = Column::Interval(vec![months_days_micros::new(1, -30, 0)].into());
    let reset = reset_null_values(col, &validity);
    assert_eq!(reset.as_interval().unwrap()[0].0, 0);

    // A VARIANT value becomes a JSON null, which is valid JSONB.
    let value = jsonb::parse_value(b"{\"a\":1}").unwrap().to_vec().unwrap();
    let reset = reset_null_values(VariantType::from_data(vec![value]), &validity);
    assert_eq!(reset.as_variant().unwrap().index(0), Some(JSONB_NULL));
}

#[test]
fn test_borsh_serde_column() -> anyhow::Result<()> {
    #[derive(BorshSerialize, BorshDeserialize, Eq, PartialEq, Debug)]
    struct Plan {
        column: Column,
    }

    let column = StringType::from_data(vec!["SM CASE", "a", "b", "e", "f", "g"]);
    let plan = Plan { column };

    {
        let json = borsh::to_vec(&plan).unwrap();
        let new_plan = borsh::from_slice::<Plan>(&json).unwrap();
        assert!(plan == new_plan);
    }

    {
        let mut vs = vec![];
        borsh_serialize_into_buf(&mut vs, &plan).unwrap();
        let vs = vs.as_slice();
        let new_plan: Plan = borsh_deserialize_from_slice(vs).unwrap();
        assert!(plan == new_plan);
    }
    Ok(())
}
