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

use std::any::Any;
use std::sync::Arc;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::row_fetch::BlockIdPartitionExchange;
use databend_common_catalog::table_context::TableContextTableFactory;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline_transforms::create_dummy_item;
use databend_common_settings::Settings;
use itertools::Itertools;

use crate::physical_plans::explain::PlanStatsInfo;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::format::RowFetchFormatter;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;

/// Selects which pipeline lanes receive `TransformRowsFetcher`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RowFetchBranch {
    /// Every lane receives `TransformRowsFetcher`, with optional local `BlockIdPartitionExchange`.
    #[default]
    All,
    /// Post-`MutationSplit` interleaved ports: even ports (`i % 2 == 0`, matched) fetch; odd pass through.
    MatchedOnly,
    /// Post-`MutationSplit` interleaved ports: odd ports (`i % 2 == 1`, unmatched) fetch; even pass through.
    UnmatchedOnly,
    /// Post-`MutationSplit` interleaved ports: every port fetches in-place without repartitioning,
    /// preserving even/odd lane interleaving and sharing one segment cache.
    MatchedAndUnmatched,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct RowFetch {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    // cloned from `input`.
    pub source: Box<DataSourcePlan>,
    // projection on the source table schema.
    pub cols_to_fetch: Projection,
    pub row_id_col_offset: usize,
    pub fetched_fields: Vec<DataField>,
    pub need_wrap_nullable: bool,
    /// How the fetched blocks are read; nodes without it in the plan read as queries do.
    #[serde(default)]
    pub cache_policy: CachePolicy,
    /// When true, a block_id repartition is inserted before RowFetch to reduce
    /// duplicate block reads. Applicable to join-based mutation paths (MERGE INTO,
    /// UPDATE...FROM). Not applicable to SELECT+LIMIT where the exchange would
    /// destroy sort order.
    pub enable_block_id_repartition: bool,
    /// Optional target `_row_id` column offset used to preserve `MutationSplit` even (matched) /
    /// odd (unmatched) port parity when repartitioning post-split `RowFetch` lanes by block_id.
    #[serde(default)]
    pub split_row_id_col_offset: Option<usize>,
    #[serde(default)]
    pub branch: RowFetchBranch,
    /// Optional explicit branch schema before this RowFetch (used when sibling MatchedOnly /
    /// UnmatchedOnly RowFetch operators stack above MutationSplit so EXPLAIN output_schema
    /// stays accurate for this branch).
    #[serde(default)]
    pub base_input_schema: Option<DataSchemaRef>,

    /// Only used for explain
    pub stat_info: Option<PlanStatsInfo>,
}

impl RowFetch {
    /// Checks that the columns of `cols_to_fetch` match `fetched_fields` in number and types.
    ///
    /// The row fetcher reads `cols_to_fetch` from `table_schema` and appends them to the input
    /// block, while the output schema of [`RowFetch`] appends `fetched_fields`, whose types
    /// come from the bound columns.
    pub fn check_fetched_fields(
        table_schema: &TableSchema,
        cols_to_fetch: &Projection,
        fetched_fields: &[DataField],
        need_wrap_nullable: bool,
    ) -> Result<()> {
        let projected_schema = cols_to_fetch.project_schema(table_schema);
        let fetched_types = projected_schema.fields().iter().map(|field| {
            let data_type = DataType::from(field.data_type());
            match need_wrap_nullable {
                true => data_type.wrap_nullable(),
                false => data_type,
            }
        });
        if projected_schema.num_fields() != fetched_fields.len()
            || fetched_types
                .zip(fetched_fields)
                .any(|(data_type, field)| &data_type != field.data_type())
        {
            return Err(ErrorCode::TableSchemaMismatch(format!(
                "columns to fetch [{}] do not match the bound columns [{}]",
                projected_schema
                    .fields()
                    .iter()
                    .map(|field| format!("{} {}", field.name(), field.data_type()))
                    .join(", "),
                fetched_fields
                    .iter()
                    .map(|field| format!("{} {}", field.name(), field.data_type()))
                    .join(", "),
            )));
        }
        Ok(())
    }
}

#[typetag::serde]
impl IPhysicalPlan for RowFetch {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    #[recursive::recursive]
    fn output_schema(&self) -> Result<DataSchemaRef> {
        let base = match &self.base_input_schema {
            Some(schema) => schema.clone(),
            None => self.input.output_schema()?,
        };
        let mut fields = base.fields().clone();
        fields.extend_from_slice(&self.fetched_fields);
        Ok(DataSchemaRefExt::create(fields))
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        Ok(RowFetchFormatter::create(self))
    }

    #[recursive::recursive]
    fn try_find_single_data_source(&self) -> Option<&DataSourcePlan> {
        self.input.try_find_single_data_source()
    }

    fn get_desc(&self) -> Result<String> {
        let table_schema = self.source.source_info.schema();
        let projected_schema = self.cols_to_fetch.project_schema(&table_schema);
        Ok(projected_schema.fields.iter().map(|f| f.name()).join(", "))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        let input = children.pop().unwrap();
        PhysicalPlan::new(RowFetch {
            meta: self.meta.clone(),
            input,
            source: self.source.clone(),
            cols_to_fetch: self.cols_to_fetch.clone(),
            row_id_col_offset: self.row_id_col_offset,
            fetched_fields: self.fetched_fields.clone(),
            need_wrap_nullable: self.need_wrap_nullable,
            cache_policy: self.cache_policy,
            enable_block_id_repartition: self.enable_block_id_repartition,
            split_row_id_col_offset: self.split_row_id_col_offset,
            branch: self.branch,
            base_input_schema: self.base_input_schema.clone(),
            stat_info: self.stat_info.clone(),
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;

        let max_threads = builder.settings.get_max_threads()? as usize;
        let max_io_requests = row_fetch_io_concurrency(&builder.settings)?;
        let semaphores = builder
            .ctx
            .get_row_fetch_semaphores(max_io_requests, max_threads);
        let table = builder.ctx.build_table_from_source_plan(&self.source)?;
        let processor = table.create_row_fetcher(
            builder.ctx.clone(),
            self.row_id_col_offset,
            &self.source,
            self.cols_to_fetch.clone(),
            self.need_wrap_nullable,
            self.cache_policy,
            semaphores,
        )?;

        match self.branch {
            RowFetchBranch::All => {
                // For MatchedOnly / NotMatchedOnly MERGE INTO, add block_id repartition before
                // RowFetch to reduce duplicate block reads.
                // Not applicable to SELECT+LIMIT: pipeline.exchange() merges partitions
                // with non-deterministic output order, which would destroy the sort
                // order produced by Sort+Limit.
                if self.enable_block_id_repartition
                    && max_threads > 1
                    && builder
                        .settings
                        .get_enable_mutation_block_id_repartition()?
                {
                    let exchange =
                        Arc::new(BlockIdPartitionExchange::create(self.row_id_col_offset));
                    builder.main_pipeline.exchange(max_threads, exchange)?;
                }
                builder.main_pipeline.add_transform(processor)?;
            }
            RowFetchBranch::MatchedAndUnmatched => {
                // MixedMatched path: MutationSplit is upstream. Repartition by block_id while
                // preserving even (matched) vs odd (unmatched) port parity when enabled.
                if self.enable_block_id_repartition
                    && max_threads > 1
                    && builder
                        .settings
                        .get_enable_mutation_block_id_repartition()?
                    && let Some(split_offset) = self.split_row_id_col_offset
                {
                    let width = builder.main_pipeline.output_len();
                    if width >= 2 && width.is_multiple_of(2) {
                        let exchange = Arc::new(BlockIdPartitionExchange::create_branched(
                            self.row_id_col_offset,
                            split_offset,
                        ));
                        builder.main_pipeline.exchange(width, exchange)?;
                    }
                }
                builder.main_pipeline.add_transform(processor)?;
            }
            RowFetchBranch::MatchedOnly | RowFetchBranch::UnmatchedOnly => {
                // MixedMatched path: MutationSplit is upstream.
                if self.enable_block_id_repartition
                    && max_threads > 1
                    && builder
                        .settings
                        .get_enable_mutation_block_id_repartition()?
                    && let Some(split_offset) = self.split_row_id_col_offset
                {
                    let width = builder.main_pipeline.output_len();
                    if width >= 2 && width.is_multiple_of(2) {
                        let exchange = Arc::new(BlockIdPartitionExchange::create_branched(
                            self.row_id_col_offset,
                            split_offset,
                        ));
                        builder.main_pipeline.exchange(width, exchange)?;
                    }
                }
                let fetch_even = matches!(self.branch, RowFetchBranch::MatchedOnly);
                let output_len = builder.main_pipeline.output_len();
                let mut pipe_items = Vec::with_capacity(output_len);
                for i in 0..output_len {
                    if (i % 2 == 0) == fetch_even {
                        let input = InputPort::create();
                        let output = OutputPort::create();
                        let processor_ptr = processor(input.clone(), output.clone())?;
                        pipe_items.push(PipeItem::create(processor_ptr, vec![input], vec![output]));
                    } else {
                        pipe_items.push(create_dummy_item());
                    }
                }
                builder
                    .main_pipeline
                    .add_pipe(Pipe::create(output_len, output_len, pipe_items));
            }
        }

        Ok(())
    }
}

pub(crate) fn row_fetch_io_concurrency(settings: &Settings) -> Result<usize> {
    Ok((settings.get_max_storage_io_requests()? as usize).max(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_row_fetch_io_concurrency_uses_storage_io_requests() -> Result<()> {
        let s = Settings::create(databend_common_meta_app::tenant::Tenant::new_literal("t"));
        s.set_max_threads(16)?;
        s.set_max_storage_io_requests(64)?;
        assert_eq!(row_fetch_io_concurrency(&s)?, 64);
        s.set_max_threads(32)?;
        s.set_max_storage_io_requests(8)?;
        assert_eq!(row_fetch_io_concurrency(&s)?, 8);
        Ok(())
    }
}
