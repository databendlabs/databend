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

//! Row- and page-level Join Runtime Filter (`ExactKeyFilter` + `RuntimeBloomFilter`) prewhere
//! stage for `ParquetReader` / `ParquetSource`.
//!
//! Executes strictly with `Event::Async` column-chunk fetching (`RowGroupRead::fetch`) and
//! `Event::Sync` (`QueryWorkerPool`) decoding + hash/bloom evaluation (`RowGroupRead::advance`),
//! narrowing `RowSelection` (or skipping the entire row group) before heavy `ReadStage::Filter`
//! (e.g. `Variant` lambdas) and `ReadStage::Output` columns are fetched or decoded.

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::VirtualColumnField;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::types::Bitmap;
use databend_storages_common_pruner::BloomRuntimeFilterRef;
use databend_storages_common_pruner::eval_bloom_runtime_filters;
use databend_storages_common_pruner::project_runtime_filter_entry;
use databend_storages_common_pruner::select_usable_runtime_filters;
use parquet::arrow::FieldLevels;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::arrow::parquet_to_arrow_field_levels;
use parquet::schema::types::SchemaDescriptor;

use crate::parquet_reader::read_all;
use crate::parquet_reader::row_group::InMemoryRowGroup;
use crate::parquet_reader::selected_rows;
use crate::parquet_reader::utils::BatchReadPlan;
use crate::parquet_reader::utils::compute_output_read_plan_with_virtual_columns;
use crate::read_schema::ParquetReadSchema;
use crate::read_schema::project_schema;
use crate::variant::shredding::project_variant_virtual_leaves;

pub(crate) enum RuntimeFilterEval {
    /// Zero rows in this row group matched the join runtime filter.
    SkipAll,
    /// All currently selected rows matched (or all runtime filters were adaptively disabled).
    KeepAll,
    /// Subset of selected rows matched (`filter` has one bit per currently selected row).
    Filtered(Bitmap),
}

pub(crate) struct ParquetRuntimeFilter {
    func_ctx: FunctionContext,
    projection: ProjectionMask,
    field_levels: FieldLevels,
    read_plan: Option<BatchReadPlan>,
    data_schema: DataSchemaRef,
    filters: Vec<BloomRuntimeFilterRef>,
}

impl ParquetRuntimeFilter {
    #[allow(clippy::too_many_arguments)]
    pub fn try_build(
        ctx: &Arc<dyn TableContext>,
        scan_id: usize,
        table_schema: &TableSchema,
        push_downs: Option<&PushDownInfo>,
        schema_desc: &SchemaDescriptor,
        arrow_schema: Option<&arrow_schema::Schema>,
        read_schema: Option<&ParquetReadSchema>,
    ) -> Result<Option<Arc<Self>>> {
        let entries = ctx.get_runtime_filters(scan_id);
        if entries.is_empty() {
            return Ok(None);
        }

        let virtual_fields = push_downs
            .and_then(|p| p.virtual_column.as_ref())
            .map(|vc| vc.virtual_column_fields.as_slice())
            .unwrap_or(&[]);
        let virtual_by_name: HashMap<&str, &VirtualColumnField> = virtual_fields
            .iter()
            .map(|vc| (vc.name.as_str(), vc))
            .collect();

        let (selected, needed_names) = select_usable_runtime_filters(entries, |name| {
            if let Ok(field) = table_schema.field_with_name(name) {
                return !matches!(
                    field.data_type().remove_nullable(),
                    TableDataType::Tuple { .. } | TableDataType::Map(_)
                );
            }
            if let Some(vc) = virtual_by_name.get(name)
                && read_schema.is_some()
                && let Ok(src_field) = table_schema.field_with_name(&vc.source_name)
            {
                return matches!(
                    src_field.data_type().remove_nullable(),
                    TableDataType::Variant
                );
            }
            false
        });

        if selected.is_empty() || needed_names.is_empty() {
            return Ok(None);
        }

        let mut base_indices = Vec::new();
        let mut rf_virtual_fields = Vec::new();
        for name in &needed_names {
            if let Ok(idx) = table_schema.index_of(name) {
                if !base_indices.contains(&idx) {
                    base_indices.push(idx);
                }
            } else if let Some(vc) = virtual_by_name.get(name.as_str()) {
                rf_virtual_fields.push((*vc).clone());
            }
        }
        base_indices.sort_unstable();

        let base_proj = Projection::Columns(base_indices);
        let base_schema = base_proj.project_schema(table_schema);
        let (_, mut leaves) = project_schema(&base_proj, table_schema, schema_desc, read_schema)?;
        if !rf_virtual_fields.is_empty()
            && let Some(rs) = read_schema
        {
            leaves.extend(project_variant_virtual_leaves(
                rs,
                &rf_virtual_fields,
                schema_desc,
            )?);
            leaves.sort_unstable();
            leaves.dedup();
        }
        if leaves.is_empty() {
            return Ok(None);
        }

        let func_ctx = ctx.get_function_context()?;
        let projection = ProjectionMask::leaves(schema_desc, leaves.iter().copied());
        let read_plan = compute_output_read_plan_with_virtual_columns(
            schema_desc,
            &projection,
            &base_schema,
            &rf_virtual_fields,
            func_ctx.clone(),
            false,
            read_schema,
            arrow_schema,
        )?;
        let field_levels = parquet_to_arrow_field_levels(
            schema_desc,
            projection.clone(),
            arrow_schema.map(|s| &s.fields),
        )?;

        let mut full_schema = base_schema;
        for vc in &rf_virtual_fields {
            full_schema.add_internal_field(&vc.name, *vc.data_type.clone(), vc.query_column_id);
        }
        let data_schema = Arc::new(DataSchema::from(&full_schema));

        let filters: Vec<BloomRuntimeFilterRef> = selected
            .iter()
            .filter_map(|(entry, use_exact)| {
                project_runtime_filter_entry(entry, *use_exact, &data_schema)
            })
            .collect();
        if filters.is_empty() {
            return Ok(None);
        }

        Ok(Some(Arc::new(Self {
            func_ctx,
            projection,
            field_levels,
            read_plan,
            data_schema,
            filters,
        })))
    }

    #[inline]
    pub fn projection(&self) -> &ProjectionMask {
        &self.projection
    }

    #[inline]
    pub fn all_disabled(&self) -> bool {
        self.filters.iter().all(|rf| rf.stats.bloom_disabled())
    }

    pub fn evaluate(
        &self,
        row_group: &InMemoryRowGroup,
        selection: &Option<RowSelection>,
    ) -> Result<RuntimeFilterEval> {
        GlobalIORuntime::debug_assert_not_on_io_runtime("evaluate parquet join runtime filter");

        let num_rows = selected_rows(row_group, selection);
        if num_rows == 0 {
            return Ok(RuntimeFilterEval::SkipAll);
        }
        if self.all_disabled() {
            return Ok(RuntimeFilterEval::KeepAll);
        }

        let block = read_all(
            &self.data_schema,
            row_group,
            &self.field_levels,
            selection.clone(),
            &self.read_plan,
            num_rows,
        )?;
        let Some(bitmap) =
            eval_bloom_runtime_filters(&self.filters, &self.func_ctx, &block, num_rows)?
        else {
            return Ok(RuntimeFilterEval::KeepAll);
        };
        let bitmap: Bitmap = bitmap.into();
        let filtered_out = bitmap.null_count();
        if filtered_out == num_rows {
            Ok(RuntimeFilterEval::SkipAll)
        } else if filtered_out == 0 {
            Ok(RuntimeFilterEval::KeepAll)
        } else {
            Ok(RuntimeFilterEval::Filtered(bitmap))
        }
    }
}
