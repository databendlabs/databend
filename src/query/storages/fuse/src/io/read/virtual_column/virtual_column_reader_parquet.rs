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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::RecordBatch;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnId;
use databend_common_expression::ColumnRef;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::Value;
use databend_common_expression::format_runtime_keypaths;
use databend_common_expression::infer_schema_type;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::variant::cast_scalar_to_variant;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::kinds::column;
use databend_storages_common_index::VirtualColumnSharedDataType;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_pruner::VirtualBlockMetaIndex;
use databend_storages_common_pruner::VirtualFieldReadPlan;
use databend_storages_common_pruner::VirtualReadSlot;
use databend_storages_common_pruner::VirtualReadSlotId;
use databend_storages_common_table_meta::meta::Compression;
use jsonb::OwnedJsonb;
use jsonb::RawJsonb;
use log::warn;
use parquet::arrow::arrow_reader::RowSelection;

use super::VirtualColumnReader;
use crate::BlockReadResult;
use crate::io::read::block::parquet::ColumnEncoding;
use crate::io::read::block::parquet::FieldLevelsCache;
use crate::io::read::block::parquet::ParquetReadSchema;
use crate::io::read::block::parquet::column_chunks_to_record_batch;
use crate::io::read::block::parquet::column_chunks_to_record_batch_with_codecs;
use crate::io::read::block::parquet::dictionary_hint_fields;

const MAX_VIRTUAL_SCHEMA_CACHE_ENTRIES: usize = 16;

type VirtualSchemaCacheKey = (Vec<(ColumnId, String, TableDataType)>, Vec<ColumnId>);

/// Per-processor cache of `ParquetReadSchema` + `FieldLevelsCache` for virtual column sidecar
/// files, avoiding rebuilding wide Arrow/Parquet schemas and field levels on every block.
#[derive(Default)]
pub struct VirtualParquetSchemaCache {
    entries: Vec<(
        VirtualSchemaCacheKey,
        Arc<ParquetReadSchema>,
        FieldLevelsCache,
    )>,
}

impl VirtualParquetSchemaCache {
    fn get_or_try_init(
        &mut self,
        schema: &TableSchema,
        hint_slots: &[ColumnId],
        dictionary_ndv_ratio: Option<u64>,
    ) -> Result<Option<(&Arc<ParquetReadSchema>, &mut FieldLevelsCache)>> {
        let key: VirtualSchemaCacheKey = (
            schema
                .fields()
                .iter()
                .map(|f| (f.column_id(), f.name().clone(), f.data_type().clone()))
                .collect(),
            hint_slots.to_vec(),
        );
        if let Some(pos) = self.entries.iter().position(|(k, _, _)| k == &key) {
            let (_, read_schema, field_levels) = &mut self.entries[pos];
            return Ok(Some((read_schema, field_levels)));
        }
        if self.entries.len() >= MAX_VIRTUAL_SCHEMA_CACHE_ENTRIES {
            return Ok(None);
        }
        let hint_fields = dictionary_ndv_ratio
            .and_then(|_| dictionary_hint_fields(schema, hint_slots.iter().copied()));
        let read_schema = Arc::new(ParquetReadSchema::try_new(
            schema,
            hint_fields,
            dictionary_ndv_ratio,
        )?);
        let field_levels = FieldLevelsCache::new(read_schema.clone());
        self.entries.push((key, read_schema, field_levels));
        let (_, read_schema, field_levels) = self.entries.last_mut().unwrap();
        Ok(Some((read_schema, field_levels)))
    }
}

pub struct VirtualBlockReadResult {
    pub virtual_block_location: String,
    pub num_rows: usize,
    pub compression: Compression,
    pub data: BlockReadResult,
    pub schema: TableSchemaRef,
    pub fields: BTreeMap<ColumnId, VirtualFieldReadPlan>,
    pub read_slots: Vec<VirtualReadSlot>,
    // Source columns that can be ignored without reading
    pub ignore_column_ids: Option<HashSet<ColumnId>>,
}

impl VirtualBlockReadResult {
    pub fn create(
        virtual_block_location: String,
        num_rows: usize,
        compression: Compression,
        data: BlockReadResult,
        schema: TableSchemaRef,
        fields: BTreeMap<ColumnId, VirtualFieldReadPlan>,
        read_slots: Vec<VirtualReadSlot>,
        ignore_column_ids: Option<HashSet<ColumnId>>,
    ) -> VirtualBlockReadResult {
        VirtualBlockReadResult {
            virtual_block_location,
            num_rows,
            compression,
            data,
            schema,
            fields,
            read_slots,
            ignore_column_ids,
        }
    }
}

impl VirtualColumnReader {
    /// Physical read schema of the sidecar: one field per read slot, keyed by slot id.
    ///
    /// A shared key slot becomes a `Map<UInt32, T>` whose value slot is folded in as the map
    /// value, so the value slot itself contributes no top-level field. Returns `None` when a slot
    /// type has no parquet representation; callers fall back to the source column.
    pub(crate) fn read_schema(
        virtual_block_meta: &VirtualBlockMetaIndex,
    ) -> Option<TableSchemaRef> {
        let mut schema = TableSchema::empty();
        let mut shared_slots = HashMap::new();
        for plan in virtual_block_meta.fields.values() {
            collect_shared_slots(plan, &mut shared_slots);
        }
        let shared_value_slots: HashSet<_> = shared_slots.values().copied().collect();

        for (slot_index, slot) in virtual_block_meta.read_slots.iter().enumerate() {
            let slot_id = VirtualReadSlotId(slot_index as u32);
            if shared_value_slots.contains(&slot_id) {
                continue;
            }
            if let Some(value_slot_id) = shared_slots.get(&slot_id) {
                let value_slot = virtual_block_meta
                    .read_slots
                    .get(value_slot_id.as_usize())?;
                let data_type = TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: vec!["key".to_string(), "value".to_string()],
                    fields_type: vec![
                        TableDataType::Number(NumberDataType::UInt32),
                        infer_schema_type(&value_slot.data_type.remove_nullable()).ok()?,
                    ],
                }));
                schema.add_internal_field(&slot_id.0.to_string(), data_type, slot_id.0);
            } else {
                schema.add_internal_field(
                    &slot_id.0.to_string(),
                    infer_schema_type(&slot.data_type).ok()?,
                    slot_id.0,
                );
            }
        }
        Some(Arc::new(schema))
    }

    /// Returns the source columns that will be skipped from the base Parquet block if the
    /// virtual sidecar read succeeds, allowing base and sidecar reads to run concurrently.
    pub fn planned_ignore_column_ids(
        &self,
        virtual_block_meta: Option<&VirtualBlockMetaIndex>,
    ) -> Option<HashSet<ColumnId>> {
        let meta = virtual_block_meta?;
        if meta.fields.is_empty()
            || meta.ignored_source_column_ids.is_empty()
            || !meta
                .fields
                .values()
                .all(|plan| validate_read_plan(plan, &meta.read_slots))
        {
            return None;
        }
        Some(meta.ignored_source_column_ids.clone())
    }

    pub async fn read_parquet_data_by_merge_io(
        &self,
        read_settings: &ReadSettings,
        virtual_block_meta: &Option<&VirtualBlockMetaIndex>,
        num_rows: usize,
    ) -> Option<VirtualBlockReadResult> {
        let Some(virtual_block_meta) = virtual_block_meta else {
            return None;
        };
        // A stats-only index intentionally carries no sidecar read plan. Keep
        // the source column authoritative and avoid issuing an empty sidecar read.
        if virtual_block_meta.fields.is_empty() {
            return None;
        }

        let virtual_loc = &virtual_block_meta.virtual_block_location;
        if !virtual_block_meta
            .fields
            .values()
            .all(|plan| validate_read_plan(plan, &virtual_block_meta.read_slots))
        {
            warn!(
                "failed to prepare virtual sidecar read, fallback to source columns: stage=validate_plan, location={}, query_column_ids={:?}, slot_count={}",
                virtual_loc,
                virtual_block_meta.fields.keys().collect::<Vec<_>>(),
                virtual_block_meta.read_slots.len()
            );
            return None;
        }

        let schema = Self::read_schema(virtual_block_meta)?;
        let mut ranges = Vec::with_capacity(virtual_block_meta.read_slots.len());
        for (slot_index, slot) in virtual_block_meta.read_slots.iter().enumerate() {
            let slot_id = VirtualReadSlotId(slot_index as u32);
            ranges.push((slot_id.0, slot.offset..(slot.offset + slot.len)));
        }

        // Sidecar column chunks, from the virtual block meta, are units of the disk cache.
        let units = DiskCachedStorage::new(self.dal.clone())
            .read_units(
                CacheKind::of::<column::Data>(),
                virtual_loc,
                &ranges,
                self.policy.disk,
                read_settings,
            )
            .await;
        let block_read_res = match units {
            Ok(units) => {
                for (id, range) in &ranges {
                    if !units.cached.contains_key(id) {
                        Profile::record_usize_profile(
                            ProfileStatisticsName::ScanBytesFromRemote,
                            (range.end - range.start) as usize,
                        );
                    }
                }
                BlockReadResult::from(units)
            }
            Err(error) => {
                warn!(
                    "failed to read virtual sidecar, fallback to source columns: stage=merge_io, location={}, range_count={}, error={}",
                    virtual_loc,
                    ranges.len(),
                    error
                );
                return None;
            }
        };
        // The planner already excluded source columns that the scan needs for their own
        // values, so the ignored set from the pruner can be used directly.
        let ignore_column_ids = (!virtual_block_meta.ignored_source_column_ids.is_empty())
            .then(|| virtual_block_meta.ignored_source_column_ids.clone());

        Some(VirtualBlockReadResult::create(
            virtual_loc.clone(),
            num_rows,
            self.compression.into(),
            block_read_res,
            schema,
            virtual_block_meta.fields.clone(),
            virtual_block_meta.read_slots.clone(),
            ignore_column_ids,
        ))
    }

    pub fn deserialize_virtual_columns(
        &self,
        data_block: DataBlock,
        source_schema: &DataSchema,
        virtual_data: Option<VirtualBlockReadResult>,
        row_selection: Option<RowSelection>,
    ) -> Result<DataBlock> {
        self.deserialize_virtual_columns_with_cache(
            data_block,
            source_schema,
            virtual_data,
            row_selection,
            None,
        )
    }

    pub fn deserialize_virtual_columns_with_cache(
        &self,
        mut data_block: DataBlock,
        source_schema: &DataSchema,
        virtual_data: Option<VirtualBlockReadResult>,
        row_selection: Option<RowSelection>,
        schema_cache: Option<&mut VirtualParquetSchemaCache>,
    ) -> Result<DataBlock> {
        GlobalIORuntime::debug_assert_not_on_io_runtime("virtual column deserialize");
        let has_row_selection = row_selection.is_some();
        if data_block.num_rows() == 0
            || row_selection
                .as_ref()
                .is_some_and(|sel| sel.row_count() == 0)
        {
            for virtual_column_field in self.virtual_column_info.virtual_column_fields.iter() {
                let target_type: DataType = virtual_column_field.data_type.as_ref().into();
                let empty_col = ColumnBuilder::with_capacity(&target_type, 0).build();
                data_block.add_value(Value::Column(empty_col), target_type);
            }
            return Ok(data_block);
        }
        let orig_schema = virtual_data
            .as_ref()
            .map(|virtual_data| virtual_data.schema.clone())
            .unwrap_or_default();
        let virtual_fields = virtual_data
            .as_ref()
            .map(|virtual_data| virtual_data.fields.clone())
            .unwrap_or_default();
        let virtual_read_slots = virtual_data
            .as_ref()
            .map(|virtual_data| virtual_data.read_slots.clone())
            .unwrap_or_default();
        let record_batch = virtual_data
            .filter(|virtual_data| !virtual_data.schema.fields().is_empty())
            .map(|virtual_data| {
                let columns_chunks = virtual_data.data.columns_chunks()?;
                // Slot IDs (not query column IDs) identify physical sidecar fields.
                // Only request codes for strings projected directly as strings.
                let hint_slots: Vec<ColumnId> = if self.dictionary_ndv_ratio.is_some() {
                    self.virtual_column_info
                        .virtual_column_fields
                        .iter()
                        .filter(|field| field.data_type.remove_nullable() == TableDataType::String)
                        .filter_map(|field| match virtual_fields.get(&field.query_column_id)? {
                            VirtualFieldReadPlan::Direct { slot } => Some(slot.0),
                            _ => None,
                        })
                        .collect()
                } else {
                    Vec::new()
                };
                if let Some(cache) = schema_cache
                    && let Some((read_schema, field_levels)) = cache.get_or_try_init(
                        &virtual_data.schema,
                        &hint_slots,
                        self.dictionary_ndv_ratio,
                    )?
                {
                    column_chunks_to_record_batch_with_codecs(
                        &virtual_data.schema,
                        read_schema,
                        Some(field_levels),
                        virtual_data.num_rows,
                        &columns_chunks,
                        virtual_data.compression,
                        |_| virtual_data.compression,
                        row_selection,
                    )
                } else {
                    let hint = self.dictionary_ndv_ratio.and_then(|ratio| {
                        dictionary_hint_fields(&virtual_data.schema, hint_slots.iter().copied())
                            .map(|fields| (fields, ratio))
                    });
                    column_chunks_to_record_batch(
                        &virtual_data.schema,
                        virtual_data.num_rows,
                        &columns_chunks,
                        &virtual_data.compression,
                        row_selection,
                        hint,
                    )
                }
            })
            .transpose()?;

        // If the virtual column has already generated, add it directly,
        // otherwise extract it from the source column.
        // Stored virtual columns carry a concrete type (bool/uint64/int64/float64/string/jsonb);
        // when it differs from the type requested by the user, cast to the target type via
        // `check_cast` (handles Decimal params and try/strict cast semantics).
        let func_ctx = self.ctx.get_function_context()?;
        for virtual_column_field in self.virtual_column_info.virtual_column_fields.iter() {
            let target_type: DataType = virtual_column_field.data_type.as_ref().into();
            let is_try = virtual_column_field.is_try;

            if let Some(plan) = virtual_fields.get(&virtual_column_field.query_column_id) {
                let (value, data_type) = match plan {
                    VirtualFieldReadPlan::Missing => {
                        (Value::Scalar(Scalar::Null), target_type.wrap_nullable())
                    }
                    _ => {
                        let record_batch = record_batch.as_ref().ok_or_else(|| {
                            ErrorCode::Internal(
                                "virtual sidecar record batch is missing for a read plan",
                            )
                        })?;
                        if let VirtualFieldReadPlan::Direct { slot } = plan
                            && target_type.remove_nullable().is_string()
                        {
                            read_direct_slot(
                                *slot,
                                record_batch,
                                &orig_schema,
                                self.dictionary_ndv_ratio,
                            )?
                        } else {
                            eval_read_plan(
                                plan,
                                record_batch,
                                &orig_schema,
                                &virtual_read_slots,
                                &func_ctx,
                                data_block.num_rows(),
                            )?
                        }
                    }
                };
                let (value, data_type) = cast_to_target_type(
                    value,
                    data_type,
                    &target_type,
                    is_try,
                    &func_ctx,
                    data_block.num_rows(),
                )?;
                data_block.add_value(value, data_type);
                continue;
            }

            let src_index = source_schema.index_of(&virtual_column_field.source_name)?;
            let source = data_block.get_by_offset(src_index);
            let src_arg = (source.value(), source.data_type());
            let path_arg = (
                Value::Scalar(Scalar::String(format_runtime_keypaths(
                    &virtual_column_field.key_paths,
                ))),
                DataType::String,
            );

            let (value, data_type) = local_fn!("get_by_keypath").eval(
                [src_arg, path_arg],
                &func_ctx,
                data_block.num_rows(),
            )?;

            // `get_by_keypath` returns Variant; cast to the user-requested type when needed.
            let (value, data_type) = cast_to_target_type(
                value,
                data_type,
                &target_type,
                is_try,
                &func_ctx,
                data_block.num_rows(),
            )?;
            data_block.add_value(value, data_type);
        }

        // Compact sparse StringView/BinaryView/Variant buffers retained from Parquet data pages
        // when `row_selection` kept only a small subset of the block's rows.
        if has_row_selection {
            data_block = data_block.maybe_gc();
        }
        Ok(data_block)
    }
}

/// Cast a virtual-column value to the user-requested target type when the stored type differs.
///
/// Uses `check_cast` + `Evaluator` so that:
/// - Decimal targets get the required precision/scale params via the cast machinery
/// - `is_try` controls try_cast vs cast semantics (NULL on failure vs error)
///
/// Special case: casting *to* Variant always goes through `to_variant` / `try_to_variant`.
/// The generic cast path maps `String → Variant` to `parse_json`, which treats the stored
/// string as JSON text. Virtual-column storage keeps the raw scalar value (e.g. `smith`),
/// not a JSON document, so `parse_json` would fail and yield NULL under try semantics.
fn cast_to_target_type(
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

    // Prefer to_variant for Variant targets so stored scalars (string/number/bool)
    // are encoded as jsonb values rather than parsed as JSON text.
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

fn column_from_record_batch(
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
        // Sidecar arrays are not cached. Preserve existing dictionary codes, but
        // do not build a new dictionary by hashing a plain string column per scan.
        Some(ratio) if orig_type.remove_nullable().is_string() => {
            ColumnEncoding::Dictionary.encode(arrow_array, &orig_type, ratio, false)?
        }
        _ => Column::from_arrow_rs(arrow_array, &orig_type)?,
    };
    Ok(Some((column, orig_type)))
}

fn read_direct_slot(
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

fn validate_read_plan(plan: &VirtualFieldReadPlan, read_slots: &[VirtualReadSlot]) -> bool {
    match plan {
        VirtualFieldReadPlan::Missing => true,
        VirtualFieldReadPlan::Direct { slot } => slot.as_usize() < read_slots.len(),
        VirtualFieldReadPlan::Shared {
            key_slot,
            value_slot,
            ..
        } => {
            let Some(key) = read_slots.get(key_slot.as_usize()) else {
                return false;
            };
            let Some(value) = read_slots.get(value_slot.as_usize()) else {
                return false;
            };
            value_slot.0 == key_slot.0 + 1
                && key.data_type.remove_nullable() == DataType::Number(NumberDataType::UInt32)
                && key.num_values == value.num_values
                && shared_data_type_from_physical(&value.data_type).is_ok()
        }
        VirtualFieldReadPlan::FromParent { parent, .. } => validate_read_plan(parent, read_slots),
        VirtualFieldReadPlan::Coalesce { plans } => {
            !plans.is_empty()
                && plans
                    .iter()
                    .all(|plan| validate_read_plan(plan, read_slots))
        }
        VirtualFieldReadPlan::Object { entries } => {
            !entries.is_empty()
                && entries
                    .iter()
                    .all(|(_, plan)| validate_read_plan(plan, read_slots))
        }
    }
}

fn collect_shared_slots(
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
            for plan in plans {
                collect_shared_slots(plan, shared_slots);
            }
        }
        VirtualFieldReadPlan::Object { entries } => {
            for (_, plan) in entries {
                collect_shared_slots(plan, shared_slots);
            }
        }
        VirtualFieldReadPlan::Missing | VirtualFieldReadPlan::Direct { .. } => {}
    }
}

fn shared_data_type_from_physical(data_type: &DataType) -> Result<VirtualColumnSharedDataType> {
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

fn eval_read_plan(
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
            let (value, value_type) = local_fn!("get_by_keypath").eval(
                [
                    (value, data_type),
                    (
                        Value::Scalar(Scalar::String(suffix_path.clone())),
                        DataType::String,
                    ),
                ],
                func_ctx,
                num_rows,
            )?;
            Ok((value, value_type))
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
            let (column, data_type) =
                column_from_record_batch(record_batch, orig_schema, &key_slot.0.to_string(), None)?
                    .ok_or_else(|| {
                        ErrorCode::Internal(format!(
                            "virtual shared key slot {} is missing from the sidecar record batch",
                            key_slot.0
                        ))
                    })?;
            materialize_shared_map_value(column, data_type, shared_data_type, *index, num_rows)
        }
        VirtualFieldReadPlan::Coalesce { plans } => materialize_coalesce_read_plan(
            plans,
            record_batch,
            orig_schema,
            read_slots,
            func_ctx,
            num_rows,
        ),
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

fn materialize_coalesce_read_plan(
    plans: &[VirtualFieldReadPlan],
    record_batch: &RecordBatch,
    orig_schema: &TableSchema,
    read_slots: &[VirtualReadSlot],
    func_ctx: &FunctionContext,
    num_rows: usize,
) -> Result<(Value<AnyType>, DataType)> {
    if plans.is_empty() {
        return Err(ErrorCode::Internal("virtual coalesce read plan is empty"));
    }
    let mut args = Vec::with_capacity(plans.len());
    for plan in plans {
        args.push(eval_read_plan(
            plan,
            record_batch,
            orig_schema,
            read_slots,
            func_ctx,
            num_rows,
        )?);
    }

    if args.len() == 1 {
        return Ok(args.pop().unwrap());
    }

    materialize_coalesce_values(&args, func_ctx, num_rows)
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
    let mut shared_groups: BTreeMap<(VirtualReadSlotId, VirtualReadSlotId), Vec<(usize, u32)>> =
        BTreeMap::new();

    for (entry_idx, (_key, plan)) in entries.iter().enumerate() {
        if let VirtualFieldReadPlan::Shared {
            key_slot,
            value_slot,
            index,
        } = plan
        {
            shared_groups
                .entry((*key_slot, *value_slot))
                .or_default()
                .push((entry_idx, *index));
            continue;
        }

        let (value, _data_type) = eval_read_plan(
            plan,
            record_batch,
            orig_schema,
            read_slots,
            func_ctx,
            num_rows,
        )?;
        child_values.push((entries[entry_idx].0.as_str(), value));
    }

    let mut shared_object_groups = Vec::with_capacity(shared_groups.len());
    for ((key_slot, _value_slot), requests) in shared_groups {
        let (column, data_type) =
            column_from_record_batch(record_batch, orig_schema, &key_slot.0.to_string(), None)?
                .ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "virtual shared key slot {} is missing from the sidecar record batch",
                        key_slot.0
                    ))
                })?;
        validate_shared_map_column(&column, &data_type, num_rows)?;

        let mut keys_by_index: HashMap<u32, Vec<&str>> = HashMap::with_capacity(requests.len());
        for (entry_idx, index) in requests {
            keys_by_index
                .entry(index)
                .or_default()
                .push(entries[entry_idx].0.as_str());
        }
        shared_object_groups.push(SharedObjectGroup {
            column,
            keys_by_index,
        });
    }

    build_object_column(&child_values, &shared_object_groups, func_ctx, num_rows)
}

struct SharedObjectGroup<'a> {
    column: Column,
    keys_by_index: HashMap<u32, Vec<&'a str>>,
}

fn build_object_column(
    child_values: &[(&str, Value<AnyType>)],
    shared_object_groups: &[SharedObjectGroup],
    func_ctx: &FunctionContext,
    num_rows: usize,
) -> Result<(Value<AnyType>, DataType)> {
    let output_type = DataType::Nullable(Box::new(DataType::Variant));
    let mut builder = ColumnBuilder::with_capacity(&output_type, num_rows);
    let shared_entry_count = shared_object_groups
        .iter()
        .map(|group| group.keys_by_index.values().map(Vec::len).sum::<usize>())
        .sum::<usize>();
    let mut kvs: Vec<(&str, Vec<u8>)> = Vec::with_capacity(child_values.len() + shared_entry_count);
    for row in 0..num_rows {
        kvs.clear();
        for (key, value) in child_values.iter() {
            let scalar = value.index(row).unwrap_or(ScalarRef::Null);
            if scalar == ScalarRef::Null {
                continue;
            }

            let mut value_buf = Vec::new();
            cast_scalar_to_variant(scalar, &func_ctx.tz, &mut value_buf, None);
            kvs.push((*key, value_buf));
        }
        for group in shared_object_groups {
            append_shared_object_group_values(group, row, &mut kvs, func_ctx)?;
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

fn append_shared_object_group_values<'a>(
    group: &'a SharedObjectGroup<'a>,
    row: usize,
    kvs: &mut Vec<(&'a str, Vec<u8>)>,
    func_ctx: &FunctionContext,
) -> Result<()> {
    let Column::Map(map) = &group.column else {
        return Err(ErrorCode::Internal(
            "Virtual column shared data should be Map",
        ));
    };
    let Column::Tuple(fields) = map.values() else {
        return Err(ErrorCode::Internal(
            "Virtual column shared map values should be Tuple(key, value)",
        ));
    };
    let Column::Number(NumberColumn::UInt32(keys)) = &fields[0] else {
        return Err(ErrorCode::Internal(
            "Virtual column shared map key should be UInt32",
        ));
    };
    let values = &fields[1];
    let offsets = map.offsets();
    let start = offsets[row] as usize;
    let end = offsets[row + 1] as usize;

    for pos in start..end {
        let Some(object_keys) = group.keys_by_index.get(&keys[pos]) else {
            continue;
        };
        let value = values.index(pos).unwrap_or(ScalarRef::Null);
        if value == ScalarRef::Null {
            continue;
        }

        let mut value_buf = Vec::new();
        cast_scalar_to_variant(value, &func_ctx.tz, &mut value_buf, None);
        for object_key in object_keys {
            kvs.push((*object_key, value_buf.clone()));
        }
    }

    Ok(())
}

fn materialize_shared_map_value(
    column: Column,
    data_type: DataType,
    shared_data_type: VirtualColumnSharedDataType,
    index: u32,
    num_rows: usize,
) -> Result<(Value<AnyType>, DataType)> {
    let mut values = materialize_shared_map_values(
        column,
        data_type,
        shared_data_type,
        &[(0, index)],
        num_rows,
    )?;
    let Some((_entry_idx, value, data_type)) = values.pop() else {
        return Err(ErrorCode::Internal(
            "Virtual column shared value is missing",
        ));
    };
    Ok((value, data_type))
}

fn materialize_shared_map_values(
    column: Column,
    data_type: DataType,
    shared_data_type: VirtualColumnSharedDataType,
    requests: &[(usize, u32)],
    num_rows: usize,
) -> Result<Vec<(usize, Value<AnyType>, DataType)>> {
    let Column::Map(map) = column else {
        return Err(ErrorCode::Internal(format!(
            "Virtual column shared data should be Map, but got {:?}",
            data_type
        )));
    };
    if map.len() != num_rows {
        return Err(ErrorCode::Internal(format!(
            "Virtual column shared map row count mismatch, expected {}, got {}",
            num_rows,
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
    let values = &fields[1];
    let offsets = map.offsets();
    let value_type = shared_value_data_type(shared_data_type);
    let output_type = value_type.wrap_nullable();
    let mut request_positions: HashMap<u32, Vec<usize>> = HashMap::with_capacity(requests.len());
    for (request_pos, (_entry_idx, index)) in requests.iter().enumerate() {
        request_positions
            .entry(*index)
            .or_default()
            .push(request_pos);
    }

    let mut builders = (0..requests.len())
        .map(|_| ColumnBuilder::with_capacity(&output_type, num_rows))
        .collect::<Vec<_>>();
    let mut row_values = vec![ScalarRef::Null; requests.len()];

    for row in 0..num_rows {
        row_values.fill(ScalarRef::Null);
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        for pos in start..end {
            if let Some(positions) = request_positions.get(&keys[pos]) {
                let value = values.index(pos).unwrap_or(ScalarRef::Null);
                for request_pos in positions {
                    row_values[*request_pos] = value.clone();
                }
            }
        }
        for (builder, value) in builders.iter_mut().zip(row_values.iter()) {
            builder.push(value.clone());
        }
    }

    Ok(requests
        .iter()
        .zip(builders)
        .map(|((entry_idx, _index), builder)| {
            (
                *entry_idx,
                Value::Column(builder.build()),
                output_type.clone(),
            )
        })
        .collect())
}

fn validate_shared_map_column(
    column: &Column,
    data_type: &DataType,
    num_rows: usize,
) -> Result<()> {
    let Column::Map(map) = column else {
        return Err(ErrorCode::Internal(format!(
            "Virtual column shared data should be Map, but got {:?}",
            data_type
        )));
    };
    if map.len() != num_rows {
        return Err(ErrorCode::Internal(format!(
            "Virtual column shared map row count mismatch, expected {}, got {}",
            num_rows,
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
    let Column::Number(NumberColumn::UInt32(_keys)) = &fields[0] else {
        return Err(ErrorCode::Internal(
            "Virtual column shared map key should be UInt32",
        ));
    };

    Ok(())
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

#[cfg(test)]
mod tests {
    use databend_common_column::buffer::Buffer;
    use databend_common_expression::ScalarRef;
    use databend_common_expression::types::ArrayColumn;
    use databend_common_expression::types::NumberColumn;
    use databend_common_expression::types::NumberScalar;

    use super::*;

    #[test]
    fn test_materialize_shared_map_value() -> Result<()> {
        let map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Number(NumberColumn::UInt32(Buffer::from(vec![1, 2, 2]))),
                Column::Number(NumberColumn::UInt64(Buffer::from(vec![10, 20, 30]))),
            ]),
            Buffer::from(vec![0, 2, 3]),
        )));

        let (value, data_type) = materialize_shared_map_value(
            map,
            DataType::Map(Box::new(DataType::Tuple(vec![
                DataType::Number(NumberDataType::UInt32),
                DataType::Number(NumberDataType::UInt64),
            ]))),
            VirtualColumnSharedDataType::UInt64,
            2,
            2,
        )?;
        assert_eq!(
            data_type,
            DataType::Nullable(Box::new(DataType::Number(NumberDataType::UInt64)))
        );
        let Value::Column(column) = value else {
            unreachable!()
        };
        assert_eq!(
            column.index(0),
            Some(ScalarRef::Number(NumberScalar::UInt64(20)))
        );
        assert_eq!(
            column.index(1),
            Some(ScalarRef::Number(NumberScalar::UInt64(30)))
        );

        let map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Number(NumberColumn::UInt32(Buffer::from(vec![1, 2, 2]))),
                Column::Number(NumberColumn::UInt64(Buffer::from(vec![10, 20, 30]))),
            ]),
            Buffer::from(vec![0, 2, 3]),
        )));
        let (value, _) = materialize_shared_map_value(
            map,
            DataType::Map(Box::new(DataType::Tuple(vec![
                DataType::Number(NumberDataType::UInt32),
                DataType::Number(NumberDataType::UInt64),
            ]))),
            VirtualColumnSharedDataType::UInt64,
            3,
            2,
        )?;
        let Value::Column(column) = value else {
            unreachable!()
        };
        assert_eq!(column.index(0), Some(ScalarRef::Null));
        assert_eq!(column.index(1), Some(ScalarRef::Null));

        Ok(())
    }

    #[test]
    fn test_build_object_column_skips_null_values() -> Result<()> {
        let nullable_type = DataType::Nullable(Box::new(DataType::Number(NumberDataType::UInt64)));
        let mut builder = ColumnBuilder::with_capacity(&nullable_type, 2);
        builder.push(ScalarRef::Number(NumberScalar::UInt64(10)));
        builder.push(ScalarRef::Null);

        let (value, data_type) = build_object_column(
            &[("a", Value::Column(builder.build()))],
            &[],
            &FunctionContext::default(),
            2,
        )?;
        assert_eq!(data_type, DataType::Nullable(Box::new(DataType::Variant)));

        let Value::Column(column) = value else {
            unreachable!()
        };
        let Some(ScalarRef::Variant(bytes)) = column.index(0) else {
            unreachable!()
        };
        assert_eq!(RawJsonb::new(bytes).to_string(), r#"{"a":10}"#);
        assert_eq!(column.index(1), Some(ScalarRef::Null));

        Ok(())
    }

    #[test]
    fn test_build_object_column_reads_shared_group_directly() -> Result<()> {
        let map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Number(NumberColumn::UInt32(Buffer::from(vec![1, 2, 2, 1]))),
                Column::Number(NumberColumn::UInt64(Buffer::from(vec![10, 20, 30, 40]))),
            ]),
            Buffer::from(vec![0, 2, 4]),
        )));
        let mut keys_by_index = HashMap::new();
        keys_by_index.insert(1, vec!["a"]);
        keys_by_index.insert(2, vec!["b"]);

        let group = SharedObjectGroup {
            column: map,
            keys_by_index,
        };
        let (value, data_type) =
            build_object_column(&[], &[group], &FunctionContext::default(), 2)?;
        assert_eq!(data_type, DataType::Nullable(Box::new(DataType::Variant)));

        let Value::Column(column) = value else {
            unreachable!()
        };
        let Some(ScalarRef::Variant(bytes)) = column.index(0) else {
            unreachable!()
        };
        assert_eq!(RawJsonb::new(bytes).to_string(), r#"{"a":10,"b":20}"#);
        let Some(ScalarRef::Variant(bytes)) = column.index(1) else {
            unreachable!()
        };
        assert_eq!(RawJsonb::new(bytes).to_string(), r#"{"a":40,"b":30}"#);

        Ok(())
    }

    #[test]
    fn test_build_object_column_keeps_coalesced_child_value() -> Result<()> {
        let variant_type = DataType::Nullable(Box::new(DataType::Variant));

        let mut missing_builder = ColumnBuilder::with_capacity(&variant_type, 1);
        missing_builder.push(ScalarRef::Null);

        let response = r#"{"msg":"ok","responseData":[2690218847],"statusCode":200}"#
            .parse::<OwnedJsonb>()
            .unwrap()
            .to_vec();
        let mut response_builder = ColumnBuilder::with_capacity(&variant_type, 1);
        response_builder.push(ScalarRef::Variant(response.as_slice()));

        let coalesced_response = materialize_coalesce_values(
            &[
                (Value::Column(missing_builder.build()), variant_type.clone()),
                (Value::Column(response_builder.build()), variant_type),
            ],
            &FunctionContext::default(),
            1,
        )?;

        let (value, _) = build_object_column(
            &[("response", coalesced_response.0)],
            &[],
            &FunctionContext::default(),
            1,
        )?;

        let Value::Column(column) = value else {
            unreachable!()
        };
        let Some(ScalarRef::Variant(bytes)) = column.index(0) else {
            unreachable!()
        };
        assert_eq!(
            RawJsonb::new(bytes).to_string(),
            r#"{"response":{"msg":"ok","responseData":[2690218847],"statusCode":200}}"#
        );

        Ok(())
    }

    #[test]
    fn test_materialize_shared_map_values() -> Result<()> {
        let map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                Column::Number(NumberColumn::UInt32(Buffer::from(vec![1, 2, 2, 1]))),
                Column::Number(NumberColumn::UInt64(Buffer::from(vec![10, 20, 30, 40]))),
            ]),
            Buffer::from(vec![0, 2, 4]),
        )));

        let values = materialize_shared_map_values(
            map,
            DataType::Map(Box::new(DataType::Tuple(vec![
                DataType::Number(NumberDataType::UInt32),
                DataType::Number(NumberDataType::UInt64),
            ]))),
            VirtualColumnSharedDataType::UInt64,
            &[(10, 1), (11, 2)],
            2,
        )?;
        assert_eq!(values.len(), 2);
        assert_eq!(values[0].0, 10);
        assert_eq!(values[1].0, 11);

        let Value::Column(column) = &values[0].1 else {
            unreachable!()
        };
        assert_eq!(
            column.index(0),
            Some(ScalarRef::Number(NumberScalar::UInt64(10)))
        );
        assert_eq!(
            column.index(1),
            Some(ScalarRef::Number(NumberScalar::UInt64(40)))
        );

        let Value::Column(column) = &values[1].1 else {
            unreachable!()
        };
        assert_eq!(
            column.index(0),
            Some(ScalarRef::Number(NumberScalar::UInt64(20)))
        );
        assert_eq!(
            column.index(1),
            Some(ScalarRef::Number(NumberScalar::UInt64(30)))
        );

        Ok(())
    }
}
