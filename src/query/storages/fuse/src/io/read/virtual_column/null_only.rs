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
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchema;
use databend_common_expression::Value;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::binary::BinaryColumn;
use databend_storages_common_pruner::VirtualFieldReadPlan;
use databend_storages_common_pruner::VirtualReadSlot;
use databend_storages_common_pruner::VirtualReadSlotId;

use super::plan_eval::eval_read_plan;
use super::plan_eval::load_shared_map_column;
use super::shared_map::SharedMapView;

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
        match bitmap.null_count() {
            0 => Self::AllValid,
            n if n == num_rows => Self::AllNull,
            _ => Self::Bitmap(bitmap),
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
    let value = match eval_validity(
        plan,
        record_batch,
        orig_schema,
        read_slots,
        func_ctx,
        num_rows,
    )? {
        RowValidity::AllNull => Value::Scalar(Scalar::Null),
        RowValidity::AllValid => Value::Scalar(Scalar::Variant(JSONB_NULL_PLACEHOLDER.to_vec())),
        RowValidity::Bitmap(bitmap) => Value::Column(
            Column::Variant(BinaryColumn::new(
                Vec::<u8>::new().into(),
                vec![0u64; num_rows + 1].into(),
            ))
            .wrap_nullable(Some(bitmap)),
        ),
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
            let array = record_batch.column_by_name(&slot_name).ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "virtual read slot {} is missing from the sidecar record batch",
                    slot.0
                ))
            })?;
            if orig_schema.field_with_name(&slot_name).is_err() {
                return Err(ErrorCode::Internal(format!(
                    "virtual read slot {} is missing from the sidecar schema",
                    slot.0
                )));
            }
            Ok(match array.null_count() {
                0 => RowValidity::AllValid,
                n if n == array.len() => RowValidity::AllNull,
                _ => RowValidity::Bitmap(Bitmap::from_null_buffer(array.nulls().unwrap().clone())),
            })
        }
        VirtualFieldReadPlan::Shared {
            key_slot, index, ..
        } => {
            let (col, dt) = load_shared_map_column(*key_slot, record_batch, orig_schema)?;
            let view = SharedMapView::try_new(&col, &dt, num_rows)?;
            Ok(RowValidity::from_bitmap(
                view.eval_single_key_validity(*index, num_rows),
                num_rows,
            ))
        }
        VirtualFieldReadPlan::Coalesce { plans } => {
            if plans.is_empty() {
                return Err(ErrorCode::Internal("virtual coalesce read plan is empty"));
            }
            let mut acc = RowValidity::AllNull;
            for child in plans {
                acc = acc.or(
                    eval_validity(
                        child,
                        record_batch,
                        orig_schema,
                        read_slots,
                        func_ctx,
                        num_rows,
                    )?,
                    num_rows,
                );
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
            for (_, child) in entries {
                if let VirtualFieldReadPlan::Shared {
                    key_slot, index, ..
                } = child
                {
                    shared_groups.entry(*key_slot).or_default().insert(*index);
                    continue;
                }
                acc = acc.or(
                    eval_validity(
                        child,
                        record_batch,
                        orig_schema,
                        read_slots,
                        func_ctx,
                        num_rows,
                    )?,
                    num_rows,
                );
                if matches!(acc, RowValidity::AllValid) {
                    return Ok(RowValidity::AllValid);
                }
            }
            for (key_slot, target_keys) in shared_groups {
                let (col, dt) = load_shared_map_column(key_slot, record_batch, orig_schema)?;
                let view = SharedMapView::try_new(&col, &dt, num_rows)?;
                acc = acc.or(
                    RowValidity::from_bitmap(
                        view.eval_object_keys_validity(&target_keys, num_rows),
                        num_rows,
                    ),
                    num_rows,
                );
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
            Ok(match &val {
                Value::Scalar(Scalar::Null) | Value::Column(Column::Null { .. }) => {
                    RowValidity::AllNull
                }
                Value::Column(Column::Nullable(col)) => {
                    RowValidity::from_bitmap(col.validity().clone(), num_rows)
                }
                Value::Scalar(_) | Value::Column(_) => RowValidity::AllValid,
            })
        }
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
    use databend_common_expression::types::number::NumberColumn;

    use super::*;

    fn validity_vec(value: &Value<AnyType>, num_rows: usize) -> Vec<bool> {
        match value {
            Value::Scalar(Scalar::Null) => vec![false; num_rows],
            Value::Scalar(Scalar::Variant(bytes)) => {
                assert_eq!(bytes.as_slice(), &JSONB_NULL_PLACEHOLDER);
                vec![true; num_rows]
            }
            Value::Column(Column::Nullable(col)) => {
                let Column::Variant(bin) = col.column() else {
                    panic!("expected inner Column::Variant");
                };
                assert!(bin.data().is_empty());
                (0..num_rows).map(|i| col.validity().get_bit(i)).collect()
            }
            other => panic!("unexpected null-only output: {other:?}"),
        }
    }

    #[test]
    fn test_eval_null_only_direct_coalesce_shared_and_object() -> Result<()> {
        let func_ctx = FunctionContext::default();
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
        let s2 = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![map_keys, map_vals]),
            vec![0u64, 2, 2, 3, 4].into(),
        )))
        .into_arrow_rs();
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("0", ArrowDataType::Utf8, true),
                ArrowField::new("1", ArrowDataType::Int64, true),
                ArrowField::new("2", s2.data_type().clone(), false),
            ])),
            vec![s0, s1, s2],
        )
        .unwrap();

        let mut schema = TableSchema::empty();
        for (id, ty) in [
            (0, TableDataType::String.wrap_nullable()),
            (
                1,
                TableDataType::Number(NumberDataType::Int64).wrap_nullable(),
            ),
            (
                2,
                TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: vec!["key".into(), "value".into()],
                    fields_type: vec![
                        TableDataType::Number(NumberDataType::UInt32),
                        TableDataType::String.wrap_nullable(),
                    ],
                })),
            ),
        ] {
            schema.add_internal_field(&id.to_string(), ty, id);
        }

        let eval = |p: &VirtualFieldReadPlan| -> Result<Vec<bool>> {
            let (v, _) = eval_null_only_variant_plan(p, Some(&batch), &schema, &[], &func_ctx, 4)?;
            Ok(validity_vec(&v, 4))
        };
        let d0 = VirtualFieldReadPlan::Direct {
            slot: VirtualReadSlotId(0),
        };
        let d1 = VirtualFieldReadPlan::Direct {
            slot: VirtualReadSlotId(1),
        };
        let sh7 = VirtualFieldReadPlan::Shared {
            key_slot: VirtualReadSlotId(2),
            value_slot: VirtualReadSlotId(3),
            index: 7,
        };
        let sh8 = VirtualFieldReadPlan::Shared {
            key_slot: VirtualReadSlotId(2),
            value_slot: VirtualReadSlotId(3),
            index: 8,
        };

        assert_eq!(eval(&VirtualFieldReadPlan::Missing)?, [
            false, false, false, false
        ]);
        assert_eq!(eval(&d0)?, [true, false, true, false]);
        // Single-key Shared(7) uses last-write-wins: row 0 `[(7,"x"), (7,NULL)]` -> false.
        assert_eq!(eval(&sh7)?, [false, false, false, true]);
        let coalesce = VirtualFieldReadPlan::Coalesce {
            plans: vec![d0.clone(), d1],
        };
        assert_eq!(eval(&coalesce)?, [true, true, true, false]);
        // Object keeps any non-null entry (`build_object_column`), so row 0 is true.
        let obj = VirtualFieldReadPlan::Object {
            entries: vec![
                ("a".into(), d0),
                ("b".into(), sh7.clone()),
                ("c".into(), sh8),
            ],
        };
        assert_eq!(eval(&obj)?, [true, false, true, true]);
        let all_valid = VirtualFieldReadPlan::Coalesce {
            plans: vec![coalesce, sh7],
        };
        assert_eq!(eval(&all_valid)?, [true, true, true, true]);
        Ok(())
    }
}
