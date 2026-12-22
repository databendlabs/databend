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

use arrow_array::Array;
use arrow_array::StringViewArray;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::types::months_days_micros;
use databend_common_column::types::timestamp_tz;
use databend_common_expression::Column;
use databend_common_expression::FromData;
use databend_common_expression::reset_null_values;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::ArrayColumn;
use databend_common_expression::types::DictColumn;
use databend_common_expression::types::EncodedColumn;
use databend_common_expression::types::Float64Type;
use databend_common_expression::types::NarrowBuffer;
use databend_common_expression::types::NullableColumn;
use databend_common_expression::types::StringColumn;
use databend_common_expression::types::StringType;
use databend_common_expression::types::VariantType;
use databend_common_expression::types::variant::JSONB_NULL;

/// A NULL row is reset when its stored bytes are not those of the default value, even if it
/// compares equal to it.
#[test]
fn test_reset_null_values() {
    // One NULL row, whose value is reset.
    let reset_null_row = |col: Column| {
        let col = Column::Nullable(Box::new(NullableColumn::new(
            col,
            Bitmap::from(vec![false]),
        )));
        reset_null_values(col).remove_nullable()
    };

    let float = Float64Type::from_data(vec![-0.0f64]);
    let encoded = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
        NarrowBuffer::pack([0u64].into_iter(), 0),
        float.clone(),
    ))));
    for col in [float, encoded] {
        let reset = reset_null_row(col);
        let values = reset.as_number().unwrap().as_float64().unwrap();
        assert_eq!(values[0].0.to_bits(), 0);
    }

    // The same instant as the default, in another time zone.
    let col = Column::TimestampTz(vec![timestamp_tz::new(0, 3600)].into());
    let reset = reset_null_row(col);
    assert_eq!(reset.as_timestamp_tz().unwrap()[0].0, 0);

    // As long as the default: one month less thirty days.
    let col = Column::Interval(vec![months_days_micros::new(1, -30, 0)].into());
    let reset = reset_null_row(col);
    assert_eq!(reset.as_interval().unwrap()[0].0, 0);
}

/// A NULL row of a VARIANT holds a JSON null, which is valid JSONB, whatever it held: nothing,
/// a value, or a JSON null already.
#[test]
fn test_reset_null_values_of_variant() {
    let value = jsonb::parse_value(b"{\"a\":1}").unwrap().to_vec().unwrap();
    let col = VariantType::from_data_with_validity(
        vec![value.clone(), vec![], value.clone(), JSONB_NULL.to_vec()],
        vec![true, false, false, false],
    );
    let reset = reset_null_values(col).remove_nullable();
    let reset = reset.as_variant().unwrap();
    assert_eq!(reset.index(0), Some(value.as_slice()));
    for row in 1..4 {
        assert_eq!(reset.index(row), Some(JSONB_NULL), "row {row}");
    }
}

/// The string of a NULL row is dropped from the data buffers that Arrow gets, also when the
/// other rows reference the same string, which stays shared: their lengths add up to the
/// length of the buffer, though they cover only half of it.
#[test]
fn test_reset_null_values_drops_string_from_shared_buffers() {
    let shown = "shown, longer than an inlined view..";
    let hidden = "hidden, longer than an inlined view.";
    assert_eq!(shown.len(), hidden.len());
    let strings = StringType::from_data(vec![shown, hidden]);
    let validity = Bitmap::from(vec![true, true, false]);

    // Views [shown, shown, hidden] over the buffer that holds both strings.
    let col = strings.as_string().unwrap();
    assert_eq!(col.total_buffer_len(), shown.len() + hidden.len());
    let (shown_view, hidden_view) = (col.views()[0], col.views()[1]);
    let repeated = Column::String(StringColumn::new_unchecked(
        vec![shown_view, shown_view, hidden_view].into(),
        col.data_buffers().clone(),
        None,
        Some(col.total_buffer_len()),
    ));
    // The same rows, as a dictionary, which is decoded before the buffers are compacted.
    let dict = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
        NarrowBuffer::pack([0u64, 0, 1].into_iter(), 1),
        strings.clone(),
    ))));

    for col in [repeated, dict] {
        let col = Column::Nullable(Box::new(NullableColumn::new(col, validity.clone())));
        let reset = reset_null_values(col).remove_nullable();
        let array = reset.into_arrow_rs();
        let array = array.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(array.iter().collect::<Vec<_>>(), vec![
            Some(shown),
            Some(shown),
            Some("")
        ]);
        let data = array
            .data_buffers()
            .iter()
            .flat_map(|buffer| buffer.as_slice().to_vec())
            .collect::<Vec<_>>();
        assert_eq!(data, shown.as_bytes());
    }
}

/// The NULL rows of the nullable values of an array are reset too, and the string of one of
/// them is dropped from the data buffers.
#[test]
fn test_reset_null_values_in_array() {
    let hidden = "hidden, longer than an inlined view";
    let values = StringType::from_data_with_validity(vec!["shown", hidden], vec![true, false]);
    let array = Column::Array(Box::new(ArrayColumn::<AnyType>::new(
        values,
        vec![0u64, 2].into(),
    )));
    let reset = reset_null_values(array);
    let values = reset
        .as_array()
        .unwrap()
        .values()
        .as_nullable()
        .unwrap()
        .column();
    let values = values.as_string().unwrap();
    assert_eq!(values.iter().collect::<Vec<_>>(), vec!["shown", ""]);
    assert_eq!(values.total_buffer_len(), 0);
}
