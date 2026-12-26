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

//! Parquet sidecar I/O, schema caching, and per-block column decoding for virtual columns.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::Value;
use databend_common_expression::format_runtime_keypaths;
use databend_common_expression::infer_schema_type;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::local_fn;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::kinds::column;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_pruner::VirtualBlockMetaIndex;
use databend_storages_common_pruner::VirtualFieldReadPlan;
use databend_storages_common_pruner::VirtualReadSlot;
use databend_storages_common_pruner::VirtualReadSlotId;
use databend_storages_common_table_meta::meta::Compression;
use log::warn;
use parquet::arrow::arrow_reader::RowSelection;

use super::VirtualColumnReader;
use super::null_only::eval_null_only_variant_plan;
use super::plan_eval::cast_to_target_type;
use super::plan_eval::collect_shared_slots;
use super::plan_eval::eval_read_plan;
use super::plan_eval::read_direct_slot;
use super::plan_eval::validate_read_plan;
use crate::BlockReadResult;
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
    ) -> Self {
        Self {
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
            let data_type = if let Some(value_slot_id) = shared_slots.get(&slot_id) {
                let value_slot = virtual_block_meta
                    .read_slots
                    .get(value_slot_id.as_usize())?;
                TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: vec!["key".to_string(), "value".to_string()],
                    fields_type: vec![
                        TableDataType::Number(NumberDataType::UInt32),
                        infer_schema_type(&value_slot.data_type.remove_nullable()).ok()?,
                    ],
                }))
            } else {
                infer_schema_type(&slot.data_type).ok()?
            };
            schema.add_internal_field(&slot_id.0.to_string(), data_type, slot_id.0);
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
        let virtual_block_meta = (*virtual_block_meta)?;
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
            for field in &self.virtual_column_info.virtual_column_fields {
                let target_type: DataType = field.data_type.as_ref().into();
                let empty_col = ColumnBuilder::with_capacity(&target_type, 0).build();
                data_block.add_value(Value::Column(empty_col), target_type);
            }
            return Ok(data_block);
        }

        let orig_schema = virtual_data
            .as_ref()
            .map(|d| d.schema.clone())
            .unwrap_or_default();
        let virtual_fields = virtual_data
            .as_ref()
            .map(|d| d.fields.clone())
            .unwrap_or_default();
        let virtual_read_slots = virtual_data
            .as_ref()
            .map(|d| d.read_slots.clone())
            .unwrap_or_default();
        let record_batch = virtual_data
            .filter(|d| !d.schema.fields().is_empty())
            .map(|virtual_data| {
                let columns_chunks = virtual_data.data.columns_chunks()?;
                let hint_slots: Vec<ColumnId> = if self.dictionary_ndv_ratio.is_some() {
                    self.virtual_column_info
                        .virtual_column_fields
                        .iter()
                        .filter(|f| f.data_type.remove_nullable() == TableDataType::String)
                        .filter_map(|f| match virtual_fields.get(&f.query_column_id)? {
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

        let func_ctx = self.ctx.get_function_context()?;
        let num_rows = data_block.num_rows();
        for field in &self.virtual_column_info.virtual_column_fields {
            let target_type: DataType = field.data_type.as_ref().into();
            if let Some(plan) = virtual_fields.get(&field.query_column_id)
                && field.null_only
                && target_type.remove_nullable() == DataType::Variant
            {
                let (value, data_type) = eval_null_only_variant_plan(
                    plan,
                    record_batch.as_ref(),
                    &orig_schema,
                    &virtual_read_slots,
                    &func_ctx,
                    num_rows,
                )?;
                data_block.add_value(value, data_type);
                continue;
            }

            let (value, data_type) = match virtual_fields.get(&field.query_column_id) {
                Some(VirtualFieldReadPlan::Missing) => {
                    (Value::Scalar(Scalar::Null), target_type.wrap_nullable())
                }
                Some(plan) => {
                    let batch = record_batch.as_ref().ok_or_else(|| {
                        ErrorCode::Internal(
                            "virtual sidecar record batch is missing for a read plan",
                        )
                    })?;
                    if let VirtualFieldReadPlan::Direct { slot } = plan
                        && target_type.remove_nullable().is_string()
                    {
                        read_direct_slot(*slot, batch, &orig_schema, self.dictionary_ndv_ratio)?
                    } else {
                        eval_read_plan(
                            plan,
                            batch,
                            &orig_schema,
                            &virtual_read_slots,
                            &func_ctx,
                            num_rows,
                        )?
                    }
                }
                None => {
                    let source =
                        data_block.get_by_offset(source_schema.index_of(&field.source_name)?);
                    let path_arg = (
                        Value::Scalar(Scalar::String(format_runtime_keypaths(&field.key_paths))),
                        DataType::String,
                    );
                    local_fn!("get_by_keypath").eval(
                        [(source.value(), source.data_type()), path_arg],
                        &func_ctx,
                        num_rows,
                    )?
                }
            };
            let (value, data_type) = cast_to_target_type(
                value,
                data_type,
                &target_type,
                field.is_try,
                &func_ctx,
                num_rows,
            )?;
            data_block.add_value(value, data_type);
        }

        if has_row_selection {
            data_block = data_block.maybe_gc();
        }
        Ok(data_block)
    }
}
