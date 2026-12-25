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

//! Validation, materialization, and target-type casting of `VirtualFieldReadPlan` trees.

use std::collections::BTreeMap;
use std::collections::HashMap;

use arrow_array::RecordBatch;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnRef;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableSchema;
use databend_common_expression::Value;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::variant::cast_scalar_to_variant;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_storages_common_pruner::VirtualFieldReadPlan;
use databend_storages_common_pruner::VirtualReadSlot;
use databend_storages_common_pruner::VirtualReadSlotId;
use jsonb::OwnedJsonb;
use jsonb::RawJsonb;

use super::shared_map::SharedMapView;
use super::shared_map::shared_data_type_from_physical;
use crate::io::read::block::parquet::ColumnEncoding;

/// Cast a virtual-column value to the user-requested target type when the stored type differs.
///
/// Casting *to* `Variant` always uses `to_variant` / `try_to_variant` so stored scalar strings
/// (e.g. `"smith"`) are encoded as JSONB scalar values rather than parsed as JSON text.
pub(super) fn cast_to_target_type(
    value: Value<AnyType>,
    data_type: DataType,
    target_type: &DataType,
    is_try: bool,
    func_ctx: &FunctionContext,
    num_rows: usize,
) -> Result<(Value<AnyType>, DataType)> {
    if data_type.remove_nullable() == target_type.remove_nullable() {
        return Ok((value, data_type));
    }
    if target_type.remove_nullable() == DataType::Variant {
        let function = if is_try {
            local_fn!("try_to_variant")
        } else {
            local_fn!("to_variant")
        };
        return function.eval([(value, data_type)], func_ctx, num_rows);
    }

    let src_expr = Expr::ColumnRef(ColumnRef {
        span: None,
        id: 0,
        data_type: data_type.clone(),
        display_name: String::new(),
    });
    let cast_expr = check_cast(None, is_try, src_expr, target_type, &BUILTIN_FUNCTIONS)?;
    let block = DataBlock::new(
        vec![BlockEntry::new(value, || (data_type, num_rows))],
        num_rows,
    );
    let evaluator = Evaluator::new(&block, func_ctx, &BUILTIN_FUNCTIONS);
    let cast_value = evaluator.run(&cast_expr)?;
    Ok((cast_value, cast_expr.data_type().clone()))
}

pub(super) fn column_from_record_batch(
    record_batch: &RecordBatch,
    orig_schema: &TableSchema,
    name: &str,
    dictionary_ndv_ratio: Option<u64>,
) -> Result<Option<(Column, DataType)>> {
    let Some(arrow_array) = record_batch.column_by_name(name).cloned() else {
        return Ok(None);
    };
    let Ok(orig_field) = orig_schema.field_with_name(name) else {
        return Ok(None);
    };
    let orig_type: DataType = orig_field.data_type().into();
    let column = match dictionary_ndv_ratio {
        Some(ratio) if orig_type.remove_nullable().is_string() => {
            ColumnEncoding::Dictionary.encode(arrow_array, &orig_type, ratio, false)?
        }
        _ => Column::from_arrow_rs(arrow_array, &orig_type)?,
    };
    Ok(Some((column, orig_type)))
}

pub(super) fn read_direct_slot(
    slot: VirtualReadSlotId,
    record_batch: &RecordBatch,
    orig_schema: &TableSchema,
    dictionary_ndv_ratio: Option<u64>,
) -> Result<(Value<AnyType>, DataType)> {
    let (column, data_type) = column_from_record_batch(
        record_batch,
        orig_schema,
        &slot.0.to_string(),
        dictionary_ndv_ratio,
    )?
    .ok_or_else(|| {
        ErrorCode::Internal(format!(
            "virtual read slot {} is missing from the sidecar record batch",
            slot.0
        ))
    })?;
    Ok((Value::Column(column), data_type))
}

pub(super) fn load_shared_map_column(
    key_slot: VirtualReadSlotId,
    record_batch: &RecordBatch,
    orig_schema: &TableSchema,
) -> Result<(Column, DataType)> {
    column_from_record_batch(record_batch, orig_schema, &key_slot.0.to_string(), None)?.ok_or_else(
        || {
            ErrorCode::Internal(format!(
                "virtual shared key slot {} is missing from the sidecar record batch",
                key_slot.0
            ))
        },
    )
}

pub(super) fn validate_read_plan(
    plan: &VirtualFieldReadPlan,
    read_slots: &[VirtualReadSlot],
) -> bool {
    match plan {
        VirtualFieldReadPlan::Missing => true,
        VirtualFieldReadPlan::Direct { slot } => slot.as_usize() < read_slots.len(),
        VirtualFieldReadPlan::Shared {
            key_slot,
            value_slot,
            ..
        } => {
            let (Some(key), Some(value)) = (
                read_slots.get(key_slot.as_usize()),
                read_slots.get(value_slot.as_usize()),
            ) else {
                return false;
            };
            value_slot.0 == key_slot.0 + 1
                && key.data_type.remove_nullable() == DataType::Number(NumberDataType::UInt32)
                && key.num_values == value.num_values
                && shared_data_type_from_physical(&value.data_type).is_ok()
        }
        VirtualFieldReadPlan::FromParent { parent, .. } => validate_read_plan(parent, read_slots),
        VirtualFieldReadPlan::Coalesce { plans } => {
            !plans.is_empty() && plans.iter().all(|p| validate_read_plan(p, read_slots))
        }
        VirtualFieldReadPlan::Object { entries } => {
            !entries.is_empty()
                && entries
                    .iter()
                    .all(|(_, p)| validate_read_plan(p, read_slots))
        }
    }
}

pub(super) fn collect_shared_slots(
    plan: &VirtualFieldReadPlan,
    shared_slots: &mut HashMap<VirtualReadSlotId, VirtualReadSlotId>,
) {
    match plan {
        VirtualFieldReadPlan::Shared {
            key_slot,
            value_slot,
            ..
        } => {
            shared_slots.insert(*key_slot, *value_slot);
        }
        VirtualFieldReadPlan::FromParent { parent, .. } => {
            collect_shared_slots(parent, shared_slots);
        }
        VirtualFieldReadPlan::Coalesce { plans } => {
            for p in plans {
                collect_shared_slots(p, shared_slots);
            }
        }
        VirtualFieldReadPlan::Object { entries } => {
            for (_, p) in entries {
                collect_shared_slots(p, shared_slots);
            }
        }
        VirtualFieldReadPlan::Missing | VirtualFieldReadPlan::Direct { .. } => {}
    }
}

pub(super) fn eval_read_plan(
    plan: &VirtualFieldReadPlan,
    record_batch: &RecordBatch,
    orig_schema: &TableSchema,
    read_slots: &[VirtualReadSlot],
    func_ctx: &FunctionContext,
    num_rows: usize,
) -> Result<(Value<AnyType>, DataType)> {
    match plan {
        VirtualFieldReadPlan::Missing => Ok((Value::Scalar(Scalar::Null), DataType::Null)),
        VirtualFieldReadPlan::Direct { slot } => {
            read_direct_slot(*slot, record_batch, orig_schema, None)
        }
        VirtualFieldReadPlan::FromParent {
            parent,
            suffix_path,
        } => {
            let (value, data_type) = eval_read_plan(
                parent,
                record_batch,
                orig_schema,
                read_slots,
                func_ctx,
                num_rows,
            )?;
            if suffix_path.is_empty() {
                return Ok((value, data_type));
            }
            local_fn!("get_by_keypath").eval(
                [
                    (value, data_type),
                    (
                        Value::Scalar(Scalar::String(suffix_path.clone())),
                        DataType::String,
                    ),
                ],
                func_ctx,
                num_rows,
            )
        }
        VirtualFieldReadPlan::Shared {
            key_slot,
            value_slot,
            index,
        } => {
            let value_slot = read_slots
                .get(value_slot.as_usize())
                .ok_or_else(|| ErrorCode::Internal("virtual shared value slot is out of bounds"))?;
            let shared_data_type = shared_data_type_from_physical(&value_slot.data_type)?;
            let (column, data_type) = load_shared_map_column(*key_slot, record_batch, orig_schema)?;
            let view = SharedMapView::try_new(&column, &data_type, num_rows)?;
            Ok(view.materialize_value(shared_data_type, *index, num_rows))
        }
        VirtualFieldReadPlan::Coalesce { plans } => {
            if plans.is_empty() {
                return Err(ErrorCode::Internal("virtual coalesce read plan is empty"));
            }
            let mut args = plans
                .iter()
                .map(|p| {
                    eval_read_plan(p, record_batch, orig_schema, read_slots, func_ctx, num_rows)
                })
                .collect::<Result<Vec<_>>>()?;
            if args.len() == 1 {
                return Ok(args.pop().unwrap());
            }
            materialize_coalesce_values(&args, func_ctx, num_rows)
        }
        VirtualFieldReadPlan::Object { entries } => materialize_object_read_plan(
            entries,
            record_batch,
            orig_schema,
            read_slots,
            func_ctx,
            num_rows,
        ),
    }
}

fn materialize_coalesce_values(
    args: &[(Value<AnyType>, DataType)],
    func_ctx: &FunctionContext,
    num_rows: usize,
) -> Result<(Value<AnyType>, DataType)> {
    let output_type = DataType::Nullable(Box::new(DataType::Variant));
    let mut builder = ColumnBuilder::with_capacity(&output_type, num_rows);
    for row in 0..num_rows {
        let mut pushed = false;
        for (value, _) in args {
            let scalar = value.index(row).unwrap_or(ScalarRef::Null);
            if scalar == ScalarRef::Null {
                continue;
            }
            let mut value_buf = Vec::new();
            cast_scalar_to_variant(scalar, &func_ctx.tz, &mut value_buf, None);
            builder.push(ScalarRef::Variant(value_buf.as_slice()));
            pushed = true;
            break;
        }
        if !pushed {
            builder.push(ScalarRef::Null);
        }
    }
    Ok((Value::Column(builder.build()), output_type))
}

type SharedObjectGroup<'a> = (Column, DataType, HashMap<u32, Vec<&'a str>>);

fn materialize_object_read_plan(
    entries: &[(String, VirtualFieldReadPlan)],
    record_batch: &RecordBatch,
    orig_schema: &TableSchema,
    read_slots: &[VirtualReadSlot],
    func_ctx: &FunctionContext,
    num_rows: usize,
) -> Result<(Value<AnyType>, DataType)> {
    if entries.is_empty() {
        return Err(ErrorCode::Internal("virtual object read plan is empty"));
    }
    let mut child_values = Vec::with_capacity(entries.len());
    let mut shared_groups: BTreeMap<VirtualReadSlotId, Vec<(usize, u32)>> = BTreeMap::new();

    for (entry_idx, (_key, plan)) in entries.iter().enumerate() {
        if let VirtualFieldReadPlan::Shared {
            key_slot, index, ..
        } = plan
        {
            shared_groups
                .entry(*key_slot)
                .or_default()
                .push((entry_idx, *index));
            continue;
        }
        let (value, _) = eval_read_plan(
            plan,
            record_batch,
            orig_schema,
            read_slots,
            func_ctx,
            num_rows,
        )?;
        child_values.push((entries[entry_idx].0.as_str(), value));
    }

    let mut groups = Vec::with_capacity(shared_groups.len());
    for (key_slot, requests) in shared_groups {
        let (column, data_type) = load_shared_map_column(key_slot, record_batch, orig_schema)?;
        let mut keys_by_index: HashMap<u32, Vec<&str>> = HashMap::with_capacity(requests.len());
        for (entry_idx, index) in requests {
            keys_by_index
                .entry(index)
                .or_default()
                .push(entries[entry_idx].0.as_str());
        }
        groups.push((column, data_type, keys_by_index));
    }

    build_object_column(&child_values, &groups, func_ctx, num_rows)
}

fn build_object_column<'a>(
    child_values: &[(&'a str, Value<AnyType>)],
    shared_groups: &'a [SharedObjectGroup<'a>],
    func_ctx: &FunctionContext,
    num_rows: usize,
) -> Result<(Value<AnyType>, DataType)> {
    let views: Vec<_> = shared_groups
        .iter()
        .map(|(col, dt, keys)| Ok((SharedMapView::try_new(col, dt, num_rows)?, keys)))
        .collect::<Result<_>>()?;
    let output_type = DataType::Nullable(Box::new(DataType::Variant));
    let mut builder = ColumnBuilder::with_capacity(&output_type, num_rows);
    let shared_cap: usize = views
        .iter()
        .map(|(_, k)| k.values().map(Vec::len).sum::<usize>())
        .sum();
    let mut kvs: Vec<(&str, Vec<u8>)> = Vec::with_capacity(child_values.len() + shared_cap);

    for row in 0..num_rows {
        kvs.clear();
        for (key, value) in child_values {
            let scalar = value.index(row).unwrap_or(ScalarRef::Null);
            if scalar == ScalarRef::Null {
                continue;
            }
            let mut value_buf = Vec::new();
            cast_scalar_to_variant(scalar, &func_ctx.tz, &mut value_buf, None);
            kvs.push((*key, value_buf));
        }
        for (view, keys_by_index) in &views {
            view.append_object_entries(row, keys_by_index, &mut kvs, func_ctx);
        }
        if kvs.is_empty() {
            builder.push(ScalarRef::Null);
            continue;
        }
        let object = OwnedJsonb::build_object(
            kvs.iter()
                .map(|(key, value)| (*key, RawJsonb::new(value.as_slice()))),
        )
        .map_err(|err| {
            ErrorCode::Internal(format!("failed to build virtual column object: {err}"))
        })?;
        builder.push(ScalarRef::Variant(object.as_ref()));
    }
    Ok((Value::Column(builder.build()), output_type))
}

#[cfg(test)]
mod tests {
    use databend_common_column::buffer::Buffer;
    use databend_common_expression::types::ArrayColumn;
    use databend_common_expression::types::NumberColumn;
    use databend_common_expression::types::NumberScalar;

    use super::*;

    #[test]
    fn test_build_object_column_child_shared_and_coalesce() -> Result<()> {
        let func_ctx = FunctionContext::default();
        let u64_null = DataType::Number(NumberDataType::UInt64).wrap_nullable();
        let mut b = ColumnBuilder::with_capacity(&u64_null, 2);
        b.push(ScalarRef::Number(NumberScalar::UInt64(10)));
        b.push(ScalarRef::Null);

        let (Value::Column(col), dt) =
            build_object_column(&[("a", Value::Column(b.build()))], &[], &func_ctx, 2)?
        else {
            unreachable!();
        };
        assert_eq!(dt, DataType::Nullable(Box::new(DataType::Variant)));
        let Some(ScalarRef::Variant(bytes)) = col.index(0) else {
            unreachable!();
        };
        assert_eq!(RawJsonb::new(bytes).to_string(), r#"{"a":10}"#);
        assert_eq!(col.index(1), Some(ScalarRef::Null));

        let map_dt = DataType::Map(Box::new(DataType::Tuple(vec![
            DataType::Number(NumberDataType::UInt32),
            DataType::Number(NumberDataType::UInt64),
        ])));
        let map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Number(NumberColumn::UInt32(Buffer::from(vec![1, 2, 2, 1]))),
                Column::Number(NumberColumn::UInt64(Buffer::from(vec![10, 20, 30, 40]))),
            ]),
            Buffer::from(vec![0, 2, 4]),
        )));
        let groups = vec![(map, map_dt, HashMap::from([(1, vec!["a"]), (2, vec!["b"])]))];
        let (Value::Column(col), _) = build_object_column(&[], &groups, &func_ctx, 2)? else {
            unreachable!();
        };
        let Some(ScalarRef::Variant(r0)) = col.index(0) else {
            unreachable!();
        };
        let Some(ScalarRef::Variant(r1)) = col.index(1) else {
            unreachable!();
        };
        assert_eq!(RawJsonb::new(r0).to_string(), r#"{"a":10,"b":20}"#);
        assert_eq!(RawJsonb::new(r1).to_string(), r#"{"a":40,"b":30}"#);

        let var_ty = DataType::Nullable(Box::new(DataType::Variant));
        let mut miss = ColumnBuilder::with_capacity(&var_ty, 1);
        miss.push(ScalarRef::Null);
        let payload = r#"{"msg":"ok","statusCode":200}"#.parse::<OwnedJsonb>().unwrap().to_vec();
        let mut hit = ColumnBuilder::with_capacity(&var_ty, 1);
        hit.push(ScalarRef::Variant(payload.as_slice()));
        let (coalesced, _) = materialize_coalesce_values(
            &[
                (Value::Column(miss.build()), var_ty.clone()),
                (Value::Column(hit.build()), var_ty),
            ],
            &func_ctx,
            1,
        )?;
        let (Value::Column(col), _) =
            build_object_column(&[("response", coalesced)], &[], &func_ctx, 1)?
        else {
            unreachable!();
        };
        let Some(ScalarRef::Variant(bytes)) = col.index(0) else {
            unreachable!();
        };
        assert_eq!(
            RawJsonb::new(bytes).to_string(),
            r#"{"response":{"msg":"ok","statusCode":200}}"#
        );
        Ok(())
    }
}
