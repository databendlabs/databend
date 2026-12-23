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

//! Validity-only sidecar evaluation for `Nullable(Variant)` virtual columns whose sole
//! consumers are SQL null checks (`IS NULL` / `IS NOT NULL`), skipping JSONB re-encoding.

use std::collections::BTreeMap;
use std::collections::HashSet;

use arrow_array::RecordBatch;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableSchema;
use databend_common_expression::Value;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::binary::BinaryColumn;
use databend_common_expression::types::number::NumberColumn;
use databend_storages_common_pruner::VirtualFieldReadPlan;
use databend_storages_common_pruner::VirtualReadSlot;
use databend_storages_common_pruner::VirtualReadSlotId;

use super::virtual_column_reader_parquet::column_from_record_batch;
use super::virtual_column_reader_parquet::eval_read_plan;
use super::virtual_column_reader_parquet::validate_shared_map_column;

/// Canonical 4-byte JSONB `null` header (`JEntry` null tag), used as a constant non-SQL-NULL
/// `Variant` placeholder when every row in the block is present.
const JSONB_NULL_PLACEHOLDER: [u8; 4] = [0x20, 0x00, 0x00, 0x00];

enum RowValidity {
    AllNull,
    AllValid,
    Bitmap(Bitmap),
}

impl RowValidity {
    fn from_bitmap(bitmap: Bitmap, num_rows: usize) -> Self {
        let nulls = bitmap.null_count();
        if nulls == 0 {
            Self::AllValid
        } else if nulls == num_rows {
            Self::AllNull
        } else {
            Self::Bitmap(bitmap)
        }
    }

    fn or(self, other: Self, num_rows: usize) -> Self {
        match (self, other) {
            (Self::AllValid, _) | (_, Self::AllValid) => Self::AllValid,
            (Self::AllNull, rhs) => rhs,
            (lhs, Self::AllNull) => lhs,
            (Self::Bitmap(a), Self::Bitmap(b)) => Self::from_bitmap(&a | &b, num_rows),
        }
    }
}

pub(super) fn eval_null_only_variant_plan(
    plan: &VirtualFieldReadPlan,
    record_batch: Option<&RecordBatch>,
    orig_schema: &TableSchema,
    read_slots: &[VirtualReadSlot],
    func_ctx: &FunctionContext,
    num_rows: usize,
) -> Result<(Value<AnyType>, DataType)> {
    let output_type = DataType::Nullable(Box::new(DataType::Variant));
    if matches!(plan, VirtualFieldReadPlan::Missing) {
        return Ok((Value::Scalar(Scalar::Null), output_type));
    }
    let record_batch = record_batch.ok_or_else(|| {
        ErrorCode::Internal("virtual sidecar record batch is missing for a read plan")
    })?;
    let validity = eval_validity(
        plan,
        record_batch,
        orig_schema,
        read_slots,
        func_ctx,
        num_rows,
    )?;
    let value = match validity {
        RowValidity::AllNull => Value::Scalar(Scalar::Null),
        RowValidity::AllValid => Value::Scalar(Scalar::Variant(JSONB_NULL_PLACEHOLDER.to_vec())),
        RowValidity::Bitmap(bitmap) => {
            let empty_variant = Column::Variant(BinaryColumn::new(
                Vec::<u8>::new().into(),
                vec![0u64; num_rows + 1].into(),
            ));
            Value::Column(empty_variant.wrap_nullable(Some(bitmap)))
        }
    };
    Ok((value, output_type))
}

fn eval_validity(
    plan: &VirtualFieldReadPlan,
    record_batch: &RecordBatch,
    orig_schema: &TableSchema,
    read_slots: &[VirtualReadSlot],
    func_ctx: &FunctionContext,
    num_rows: usize,
) -> Result<RowValidity> {
    match plan {
        VirtualFieldReadPlan::Missing => Ok(RowValidity::AllNull),
        VirtualFieldReadPlan::Direct { slot } => {
            let slot_name = slot.0.to_string();
            let Some(array) = record_batch.column_by_name(&slot_name) else {
                return Err(ErrorCode::Internal(format!(
                    "virtual read slot {} is missing from the sidecar record batch",
                    slot.0
                )));
            };
            if orig_schema.field_with_name(&slot_name).is_err() {
                return Err(ErrorCode::Internal(format!(
                    "virtual read slot {} is missing from the sidecar schema",
                    slot.0
                )));
            }
            let nulls = array.null_count();
            if nulls == 0 {
                Ok(RowValidity::AllValid)
            } else if nulls == array.len() {
                Ok(RowValidity::AllNull)
            } else {
                Ok(RowValidity::Bitmap(Bitmap::from_null_buffer(
                    array.nulls().unwrap().clone(),
                )))
            }
        }
        VirtualFieldReadPlan::Shared {
            key_slot, index, ..
        } => eval_shared_keys_validity(
            *key_slot,
            &HashSet::from([*index]),
            record_batch,
            orig_schema,
            num_rows,
        ),
        VirtualFieldReadPlan::Coalesce { plans } => {
            if plans.is_empty() {
                return Err(ErrorCode::Internal("virtual coalesce read plan is empty"));
            }
            let mut acc = RowValidity::AllNull;
            for child in plans {
                let v = eval_validity(
                    child,
                    record_batch,
                    orig_schema,
                    read_slots,
                    func_ctx,
                    num_rows,
                )?;
                acc = acc.or(v, num_rows);
                if matches!(acc, RowValidity::AllValid) {
                    break;
                }
            }
            Ok(acc)
        }
        VirtualFieldReadPlan::Object { entries } => {
            if entries.is_empty() {
                return Err(ErrorCode::Internal("virtual object read plan is empty"));
            }
            let mut acc = RowValidity::AllNull;
            let mut shared_groups: BTreeMap<VirtualReadSlotId, HashSet<u32>> = BTreeMap::new();
            for (_key, child) in entries {
                if let VirtualFieldReadPlan::Shared {
                    key_slot, index, ..
                } = child
                {
                    shared_groups.entry(*key_slot).or_default().insert(*index);
                    continue;
                }
                let v = eval_validity(
                    child,
                    record_batch,
                    orig_schema,
                    read_slots,
                    func_ctx,
                    num_rows,
                )?;
                acc = acc.or(v, num_rows);
                if matches!(acc, RowValidity::AllValid) {
                    return Ok(RowValidity::AllValid);
                }
            }
            for (key_slot, target_keys) in shared_groups {
                let v = eval_shared_keys_validity(
                    key_slot,
                    &target_keys,
                    record_batch,
                    orig_schema,
                    num_rows,
                )?;
                acc = acc.or(v, num_rows);
                if matches!(acc, RowValidity::AllValid) {
                    break;
                }
            }
            Ok(acc)
        }
        VirtualFieldReadPlan::FromParent {
            parent,
            suffix_path,
        } => {
            if suffix_path.is_empty() {
                return eval_validity(
                    parent,
                    record_batch,
                    orig_schema,
                    read_slots,
                    func_ctx,
                    num_rows,
                );
            }
            let (val, _) = eval_read_plan(
                plan,
                record_batch,
                orig_schema,
                read_slots,
                func_ctx,
                num_rows,
            )?;
            Ok(validity_of_value(&val, num_rows))
        }
    }
}

fn eval_shared_keys_validity(
    key_slot: VirtualReadSlotId,
    target_keys: &HashSet<u32>,
    record_batch: &RecordBatch,
    orig_schema: &TableSchema,
    num_rows: usize,
) -> Result<RowValidity> {
    let (column, data_type) =
        column_from_record_batch(record_batch, orig_schema, &key_slot.0.to_string(), None)?
            .ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "virtual shared key slot {} is missing from the sidecar record batch",
                    key_slot.0
                ))
            })?;
    validate_shared_map_column(&column, &data_type, num_rows)?;
    let Column::Map(map) = &column else {
        unreachable!();
    };
    let Column::Tuple(fields) = map.values() else {
        unreachable!();
    };
    let Column::Number(NumberColumn::UInt32(keys)) = &fields[0] else {
        unreachable!();
    };
    let values = &fields[1];
    let offsets = map.offsets();

    let single_key = (target_keys.len() == 1).then(|| *target_keys.iter().next().unwrap());
    let mut bitmap = MutableBitmap::with_capacity(num_rows);
    for row in 0..num_rows {
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        let present = if let Some(target) = single_key {
            // Scan in reverse so duplicate keys follow last-write-wins semantics.
            (start..end)
                .rev()
                .find(|&pos| keys[pos] == target)
                .is_some_and(|pos| !matches!(values.index(pos), None | Some(ScalarRef::Null)))
        } else {
            let mut seen = HashSet::new();
            let mut any_non_null = false;
            for pos in (start..end).rev() {
                let k = keys[pos];
                if target_keys.contains(&k) && seen.insert(k) {
                    if !matches!(values.index(pos), None | Some(ScalarRef::Null)) {
                        any_non_null = true;
                        break;
                    }
                }
            }
            any_non_null
        };
        bitmap.push(present);
    }
    Ok(RowValidity::from_bitmap(bitmap.into(), num_rows))
}

fn validity_of_value(value: &Value<AnyType>, num_rows: usize) -> RowValidity {
    match value {
        Value::Scalar(Scalar::Null) => RowValidity::AllNull,
        Value::Scalar(_) => RowValidity::AllValid,
        Value::Column(Column::Null { .. }) => RowValidity::AllNull,
        Value::Column(Column::Nullable(col)) => {
            RowValidity::from_bitmap(col.validity().clone(), num_rows)
        }
        Value::Column(_) => RowValidity::AllValid,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::ArrayRef;
    use arrow_array::Int64Array;
    use arrow_array::StringArray;
    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field as ArrowField;
    use arrow_schema::Schema as ArrowSchema;
    use databend_common_expression::TableDataType;
    use databend_common_expression::types::ArrayColumn;
    use databend_common_expression::types::NumberDataType;

    use super::*;

    fn validity_vec(value: &Value<AnyType>, num_rows: usize) -> Vec<bool> {
        match value {
            Value::Scalar(Scalar::Null) => vec![false; num_rows],
            Value::Scalar(Scalar::Variant(bytes)) => {
                assert_eq!(bytes.as_slice(), &JSONB_NULL_PLACEHOLDER);
                vec![true; num_rows]
            }
            Value::Column(Column::Nullable(col)) => {
                if let Column::Variant(bin) = col.column() {
                    assert!(
                        bin.data().is_empty(),
                        "null-only variant must allocate 0 payload bytes"
                    );
                } else {
                    panic!("expected inner Column::Variant");
                }
                (0..num_rows).map(|i| col.validity().get_bit(i)).collect()
            }
            other => panic!("unexpected null-only output: {other:?}"),
        }
    }

    #[test]
    fn test_eval_null_only_direct_coalesce_shared_and_object() -> Result<()> {
        let func_ctx = FunctionContext::default();
        // 4 rows:
        // slot 0 (String): ["a", NULL, "c", NULL]
        // slot 1 (Int64):  [NULL, 10, 20, NULL]
        // slot 2 (Shared Map<UInt32, Nullable(String)>):
        //   row 0: [(7, "x"), (7, NULL)] -> duplicate key overwritten by NULL -> false!
        //   row 1: []                    -> false
        //   row 2: [(8, "y")]            -> key 8 true, key 7 false
        //   row 3: [(7, "z")]            -> key 7 true
        let s0: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None, Some("c"), None]));
        let s1: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(10), Some(20), None]));

        let map_keys = Column::Number(NumberColumn::UInt32(vec![7u32, 7, 8, 7].into()));
        let map_vals = Column::from_arrow_rs(
            Arc::new(StringArray::from(vec![
                Some("x"),
                None,
                Some("y"),
                Some("z"),
            ])),
            &DataType::String.wrap_nullable(),
        )?;
        let map_col = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![map_keys, map_vals]),
            vec![0u64, 2, 2, 3, 4].into(),
        )));
        let s2 = map_col.into_arrow_rs();
        let map_field = ArrowField::new("2", s2.data_type().clone(), false);

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("0", ArrowDataType::Utf8, true),
            ArrowField::new("1", ArrowDataType::Int64, true),
            map_field,
        ]));
        let batch = RecordBatch::try_new(arrow_schema, vec![s0, s1, s2]).unwrap();

        let mut orig_schema = TableSchema::empty();
        orig_schema.add_internal_field("0", TableDataType::String.wrap_nullable(), 0);
        orig_schema.add_internal_field(
            "1",
            TableDataType::Number(NumberDataType::Int64).wrap_nullable(),
            1,
        );
        orig_schema.add_internal_field(
            "2",
            TableDataType::Map(Box::new(TableDataType::Tuple {
                fields_name: vec!["key".into(), "value".into()],
                fields_type: vec![
                    TableDataType::Number(NumberDataType::UInt32),
                    TableDataType::String.wrap_nullable(),
                ],
            })),
            2,
        );

        let direct_0 = VirtualFieldReadPlan::Direct {
            slot: VirtualReadSlotId(0),
        };
        let direct_1 = VirtualFieldReadPlan::Direct {
            slot: VirtualReadSlotId(1),
        };
        let shared_7 = VirtualFieldReadPlan::Shared {
            key_slot: VirtualReadSlotId(2),
            value_slot: VirtualReadSlotId(3),
            index: 7,
        };
        let shared_8 = VirtualFieldReadPlan::Shared {
            key_slot: VirtualReadSlotId(2),
            value_slot: VirtualReadSlotId(3),
            index: 8,
        };

        // Missing -> AllNull Scalar
        let (v, _) = eval_null_only_variant_plan(
            &VirtualFieldReadPlan::Missing,
            Some(&batch),
            &orig_schema,
            &[],
            &func_ctx,
            4,
        )?;
        assert_eq!(validity_vec(&v, 4), vec![false, false, false, false]);

        // Direct
        let (v, _) =
            eval_null_only_variant_plan(&direct_0, Some(&batch), &orig_schema, &[], &func_ctx, 4)?;
        assert_eq!(validity_vec(&v, 4), vec![true, false, true, false]);

        // Coalesce([Direct(0), Direct(1)]) -> [true, true, true, false]
        let coalesce = VirtualFieldReadPlan::Coalesce {
            plans: vec![direct_0.clone(), direct_1],
        };
        let (v, _) =
            eval_null_only_variant_plan(&coalesce, Some(&batch), &orig_schema, &[], &func_ctx, 4)?;
        assert_eq!(validity_vec(&v, 4), vec![true, true, true, false]);

        // Shared(7) with duplicate-key overwrite by NULL on row 0 -> [false, false, false, true]
        let (v, _) =
            eval_null_only_variant_plan(&shared_7, Some(&batch), &orig_schema, &[], &func_ctx, 4)?;
        assert_eq!(validity_vec(&v, 4), vec![false, false, false, true]);

        // Object combining Direct(0) + Shared(7) + Shared(8) -> [true, false, true, true]
        let obj = VirtualFieldReadPlan::Object {
            entries: vec![
                ("a".into(), direct_0),
                ("b".into(), shared_7.clone()),
                ("c".into(), shared_8),
            ],
        };
        let (v, _) =
            eval_null_only_variant_plan(&obj, Some(&batch), &orig_schema, &[], &func_ctx, 4)?;
        assert_eq!(validity_vec(&v, 4), vec![true, false, true, true]);

        // Coalesce([coalesce, shared_7]) -> AllValid Scalar!
        let all_valid = VirtualFieldReadPlan::Coalesce {
            plans: vec![coalesce, shared_7],
        };
        let (v, _) =
            eval_null_only_variant_plan(&all_valid, Some(&batch), &orig_schema, &[], &func_ctx, 4)?;
        assert!(matches!(v, Value::Scalar(Scalar::Variant(_))));
        assert_eq!(validity_vec(&v, 4), vec![true, true, true, true]);

        Ok(())
    }
}
