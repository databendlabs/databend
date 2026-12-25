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

//! Validated zero-copy view over a virtual-column sidecar shared `Map(UInt32, V)` slot,
//! unifying single-key materialization, JSONB object entry extraction, and `null_only`
//! validity evaluation.

use std::collections::HashMap;
use std::collections::HashSet;
use std::ops::Range;

use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::FunctionContext;
use databend_common_expression::ScalarRef;
use databend_common_expression::Value;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::variant::cast_scalar_to_variant;
use databend_storages_common_index::VirtualColumnSharedDataType;

pub(super) fn shared_data_type_from_physical(
    data_type: &DataType,
) -> Result<VirtualColumnSharedDataType> {
    match data_type.remove_nullable() {
        DataType::Boolean => Ok(VirtualColumnSharedDataType::Boolean),
        DataType::Number(NumberDataType::UInt64) => Ok(VirtualColumnSharedDataType::UInt64),
        DataType::Number(NumberDataType::Int64) => Ok(VirtualColumnSharedDataType::Int64),
        DataType::Number(NumberDataType::Float64) => Ok(VirtualColumnSharedDataType::Float64),
        DataType::String => Ok(VirtualColumnSharedDataType::String),
        DataType::Variant => Ok(VirtualColumnSharedDataType::Jsonb),
        other => Err(ErrorCode::Internal(format!(
            "unsupported virtual shared slot type: {other:?}"
        ))),
    }
}

fn shared_value_data_type(data_type: VirtualColumnSharedDataType) -> DataType {
    match data_type {
        VirtualColumnSharedDataType::Boolean => DataType::Boolean,
        VirtualColumnSharedDataType::UInt64 => DataType::Number(NumberDataType::UInt64),
        VirtualColumnSharedDataType::Int64 => DataType::Number(NumberDataType::Int64),
        VirtualColumnSharedDataType::Float64 => DataType::Number(NumberDataType::Float64),
        VirtualColumnSharedDataType::String => DataType::String,
        VirtualColumnSharedDataType::Jsonb => DataType::Variant,
    }
}

pub(super) struct SharedMapView<'a> {
    keys: &'a [u32],
    values: &'a Column,
    offsets: &'a [u64],
}

impl<'a> SharedMapView<'a> {
    pub(super) fn try_new(
        column: &'a Column,
        data_type: &DataType,
        num_rows: usize,
    ) -> Result<Self> {
        let Column::Map(map) = column else {
            return Err(ErrorCode::Internal(format!(
                "Virtual column shared data should be Map, but got {data_type:?}"
            )));
        };
        if map.len() != num_rows {
            return Err(ErrorCode::Internal(format!(
                "Virtual column shared map row count mismatch, expected {num_rows}, got {}",
                map.len()
            )));
        }
        let Column::Tuple(fields) = map.values() else {
            return Err(ErrorCode::Internal(
                "Virtual column shared map values should be Tuple(key, value)",
            ));
        };
        if fields.len() != 2 {
            return Err(ErrorCode::Internal(format!(
                "Virtual column shared map tuple should have 2 fields, but got {}",
                fields.len()
            )));
        }
        let Column::Number(NumberColumn::UInt32(keys)) = &fields[0] else {
            return Err(ErrorCode::Internal(
                "Virtual column shared map key should be UInt32",
            ));
        };
        Ok(Self {
            keys,
            values: &fields[1],
            offsets: map.offsets(),
        })
    }

    #[inline]
    fn row_range(&self, row: usize) -> Range<usize> {
        self.offsets[row] as usize..self.offsets[row + 1] as usize
    }

    pub(super) fn materialize_value(
        &self,
        shared_data_type: VirtualColumnSharedDataType,
        index: u32,
        num_rows: usize,
    ) -> (Value<AnyType>, DataType) {
        let output_type = shared_value_data_type(shared_data_type).wrap_nullable();
        let mut builder = ColumnBuilder::with_capacity(&output_type, num_rows);
        for row in 0..num_rows {
            let value = self
                .row_range(row)
                .rev()
                .find(|&pos| self.keys[pos] == index)
                .and_then(|pos| self.values.index(pos))
                .unwrap_or(ScalarRef::Null);
            builder.push(value);
        }
        (Value::Column(builder.build()), output_type)
    }

    pub(super) fn append_object_entries<'k>(
        &self,
        row: usize,
        keys_by_index: &HashMap<u32, Vec<&'k str>>,
        kvs: &mut Vec<(&'k str, Vec<u8>)>,
        func_ctx: &FunctionContext,
    ) {
        for pos in self.row_range(row) {
            let Some(object_keys) = keys_by_index.get(&self.keys[pos]) else {
                continue;
            };
            let value = self.values.index(pos).unwrap_or(ScalarRef::Null);
            if value == ScalarRef::Null {
                continue;
            }
            let mut value_buf = Vec::new();
            cast_scalar_to_variant(value, &func_ctx.tz, &mut value_buf, None);
            for &object_key in object_keys {
                kvs.push((object_key, value_buf.clone()));
            }
        }
    }

    pub(super) fn eval_single_key_validity(&self, index: u32, num_rows: usize) -> Bitmap {
        let mut bitmap = MutableBitmap::with_capacity(num_rows);
        for row in 0..num_rows {
            let present = self
                .row_range(row)
                .rev()
                .find(|&pos| self.keys[pos] == index)
                .is_some_and(|pos| !matches!(self.values.index(pos), None | Some(ScalarRef::Null)));
            bitmap.push(present);
        }
        bitmap.into()
    }

    pub(super) fn eval_object_keys_validity(
        &self,
        target_keys: &HashSet<u32>,
        num_rows: usize,
    ) -> Bitmap {
        let mut bitmap = MutableBitmap::with_capacity(num_rows);
        for row in 0..num_rows {
            let present = self.row_range(row).any(|pos| {
                target_keys.contains(&self.keys[pos])
                    && !matches!(self.values.index(pos), None | Some(ScalarRef::Null))
            });
            bitmap.push(present);
        }
        bitmap.into()
    }
}

#[cfg(test)]
mod tests {
    use databend_common_column::buffer::Buffer;
    use databend_common_expression::types::ArrayColumn;
    use databend_common_expression::types::NumberScalar;

    use super::*;

    #[test]
    fn test_shared_map_view_materialize_and_validity() -> Result<()> {
        let dt = DataType::Map(Box::new(DataType::Tuple(vec![
            DataType::Number(NumberDataType::UInt32),
            DataType::Number(NumberDataType::UInt64),
        ])));
        let map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Number(NumberColumn::UInt32(Buffer::from(vec![1, 2, 2]))),
                Column::Number(NumberColumn::UInt64(Buffer::from(vec![10, 20, 30]))),
            ]),
            Buffer::from(vec![0, 2, 3]),
        )));
        let view = SharedMapView::try_new(&map, &dt, 2)?;

        let (Value::Column(col), out_ty) =
            view.materialize_value(VirtualColumnSharedDataType::UInt64, 2, 2)
        else {
            unreachable!();
        };
        assert_eq!(
            out_ty,
            DataType::Number(NumberDataType::UInt64).wrap_nullable()
        );
        assert_eq!(
            col.index(0),
            Some(ScalarRef::Number(NumberScalar::UInt64(20)))
        );
        assert_eq!(
            col.index(1),
            Some(ScalarRef::Number(NumberScalar::UInt64(30)))
        );

        let (Value::Column(missing), _) =
            view.materialize_value(VirtualColumnSharedDataType::UInt64, 3, 2)
        else {
            unreachable!();
        };
        assert_eq!(missing.index(0), Some(ScalarRef::Null));
        assert_eq!(missing.index(1), Some(ScalarRef::Null));

        let bm = view.eval_single_key_validity(1, 2);
        assert_eq!((bm.get_bit(0), bm.get_bit(1)), (true, false));
        Ok(())
    }
}
