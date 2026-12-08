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
use databend_common_expression::Column;
use databend_common_expression::FromData;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::arrow::deserialize_column;
use databend_common_expression::arrow::gc_column;
use databend_common_expression::arrow::serialize_column;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::ArrayColumn;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::StringType;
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

/// A column that shares the string buffers of a larger one, as a filtered or sliced column does,
/// is serialized without the strings of the rows it left out.
#[test]
fn test_serialize_column_drops_unreferenced_strings() -> anyhow::Result<()> {
    // Longer than a view inlines, so the bytes are in the data buffers.
    let kept = "kept row, longer than an inlined view";
    let dropped = "dropped row, longer than an inlined view";
    let strings = StringType::from_data(vec![kept, dropped]);
    let nullable = strings.clone().wrap_nullable(None);
    let array = Column::Array(Box::new(ArrayColumn::<AnyType>::new(
        strings.clone(),
        vec![0u64, 1, 2].into(),
    )));
    let tuple = Column::Tuple(vec![strings.clone(), nullable.clone()]);

    fn string_buffers(col: &Column, out: &mut Vec<Vec<u8>>) {
        match col {
            Column::String(col) => out.extend(col.data_buffers().iter().map(|b| b.to_vec())),
            Column::Nullable(col) => string_buffers(col.column(), out),
            Column::Array(col) | Column::Map(col) => string_buffers(col.values(), out),
            Column::Tuple(fields) => fields.iter().for_each(|f| string_buffers(f, out)),
            _ => {}
        }
    }

    for col in [strings, nullable, array, tuple] {
        let sliced = col.slice(0..1);
        let read = deserialize_column(&serialize_column(&sliced))?;
        assert_eq!(read, sliced);
        let mut buffers = vec![];
        string_buffers(&read, &mut buffers);
        assert!(!buffers.is_empty());
        for buffer in buffers {
            assert!(
                !buffer
                    .windows(dropped.len())
                    .any(|bytes| bytes == dropped.as_bytes()),
                "{:?} is serialized with a row it left out",
                sliced.data_type()
            );
        }
    }
    Ok(())
}

/// The value under a NULL row is replaced by the default value of its type.
#[test]
fn test_gc_column_resets_null_values() {
    let validity = vec![true, false];
    let hidden = "hidden, longer than an inlined view";
    for (col, expected) in [
        (
            Int32Type::from_data_with_validity(vec![1, 2], validity.clone()),
            Int32Type::from_data(vec![1, 0]),
        ),
        (
            StringType::from_data_with_validity(vec!["shown", hidden], validity.clone()),
            StringType::from_data(vec!["shown", ""]),
        ),
    ] {
        let shown = gc_column(col);
        let values = shown.as_nullable().unwrap().column();
        assert_eq!(values, &expected);
        if let Column::String(values) = values {
            assert_eq!(values.total_buffer_len(), 0);
        }
    }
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
