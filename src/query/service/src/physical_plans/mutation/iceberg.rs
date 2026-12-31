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

//! Iceberg v2 Merge-on-Read `RowDelta` physical plans ([`IcebergMutation`] and
//! [`IcebergRowDeltaCommit`]), reusing Databend's shared relational `MutationSplit` /
//! `RowFetch` / `MutationManipulate` / `MutationOrganize` pipeline across standalone and
//! distributed MPP execution.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FieldIndex;
use databend_common_expression::ICEBERG_ROW_ID_COLUMN_ID;
use databend_common_expression::RemoteExpr;
use databend_common_meta_app::schema::TableInfo;
use databend_common_sql::binder::MutationStrategy;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::plans::SourceLazyTable;
use databend_common_storages_iceberg::IcebergRowDeltaSink;
use databend_common_storages_iceberg::IcebergTable;
use databend_common_storages_iceberg::TransformIcebergRowIdPack;
use databend_common_storages_iceberg::append_iceberg_row_id_write_field;
use databend_common_storages_parquet::extract_row_id_file_paths;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use super::row_id_pipeline::RowIdMutationPrefix;
use super::row_id_pipeline::build_source_row_fetch_all;
use super::row_id_pipeline::build_source_row_fetch_split;
use crate::physical_plans::Exchange;
use crate::physical_plans::MutationBuildInfo;
use crate::physical_plans::MutationManipulate;
use crate::physical_plans::MutationOrganize;
use crate::physical_plans::MutationSplit;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::format::IcebergMutationFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct IcebergMutation {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub table_info: TableInfo,
    pub unmatched: Vec<(DataSchemaRef, Option<RemoteExpr>, Vec<RemoteExpr>)>,
    pub strategy: MutationStrategy,
    pub target_table_index: usize,
    pub need_match: bool,
    pub table_meta_timestamps: TableMetaTimestamps,
    #[serde(default)]
    pub preserve_iceberg_row_id: bool,
}

#[typetag::serde]
impl IPhysicalPlan for IcebergMutation {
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
        Ok(DataSchemaRef::default())
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        Ok(IcebergMutationFormatter::create(self))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        let input = children.pop().unwrap();
        PhysicalPlan::new(IcebergMutation {
            meta: self.meta.clone(),
            input,
            table_info: self.table_info.clone(),
            unmatched: self.unmatched.clone(),
            strategy: self.strategy.clone(),
            target_table_index: self.target_table_index,
            need_match: self.need_match,
            table_meta_timestamps: self.table_meta_timestamps,
            preserve_iceberg_row_id: self.preserve_iceberg_row_id,
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;

        let tbl = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;

        let data_start = usize::from(self.need_match);
        let output_len = builder.main_pipeline.output_len();
        if data_start < output_len {
            builder.build_iceberg_mutation_append(
                &tbl,
                data_start..output_len,
                &self.unmatched,
                self.table_meta_timestamps,
                self.preserve_iceberg_row_id,
            )?;
        }
        if !self.need_match {
            return Ok(());
        }

        builder.main_pipeline.build_on_outputs(0..1, |pipeline| {
            pipeline.add_transform(TransformIcebergRowIdPack::create)
        })
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct IcebergRowDeltaCommit {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub table_info: TableInfo,
    pub base_snapshot_id: Option<i64>,
    pub target_files: Vec<String>,
}

#[typetag::serde]
impl IPhysicalPlan for IcebergRowDeltaCommit {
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
        Ok(DataSchemaRef::default())
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        let input = children.pop().unwrap();
        PhysicalPlan::new(IcebergRowDeltaCommit {
            meta: self.meta.clone(),
            input,
            table_info: self.table_info.clone(),
            base_snapshot_id: self.base_snapshot_id,
            target_files: self.target_files.clone(),
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;

        let tbl = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let iceberg_table = IcebergTable::try_from_table(tbl.as_ref())?;

        builder.main_pipeline.try_resize(1)?;
        let ctx = builder.ctx.clone();
        let base_snapshot_id = self.base_snapshot_id;
        let target_files = Arc::new(self.target_files.clone());
        builder.main_pipeline.add_sink(|input| {
            IcebergRowDeltaSink::try_create(
                input,
                ctx.clone(),
                iceberg_table,
                base_snapshot_id,
                target_files.clone(),
            )
        })
    }
}

impl PhysicalPlanBuilder {
    pub(super) fn build_iceberg_mutation(
        &self,
        plan: PhysicalPlan,
        mutation: &databend_common_sql::plans::Mutation,
        iceberg_table: &IcebergTable,
        mutation_build_info: MutationBuildInfo,
        all_matched_guarded: bool,
        active_source_lazy_tables: &[SourceLazyTable],
    ) -> Result<PhysicalPlan> {
        let RowIdMutationPrefix {
            mut plan,
            input_schema,
            row_id_offset,
            post_split_matched_guard,
            single_matched_pre_filtered,
            matched_needed_cols,
            unmatched_needed_cols,
            ..
        } = self.prepare_row_id_mutation_prefix(
            plan,
            mutation,
            all_matched_guarded,
            active_source_lazy_tables,
            None,
        )?;

        let direct_update_without_predicate =
            single_matched_pre_filtered && mutation.matched_evaluators[0].update.is_some();

        if matches!(mutation.strategy, MutationStrategy::MixedMatched) {
            plan = PhysicalPlan::new(MutationSplit {
                input: plan,
                split_index: row_id_offset,
                has_row_fetch: false,
                matched_guard: post_split_matched_guard,
                meta: PhysicalPlanMeta::new("MutationSplit"),
            });
        }

        let mut matched_schema = input_schema.clone();
        let mut unmatched_schema = input_schema;
        match mutation.strategy {
            MutationStrategy::NotMatchedOnly => {
                (plan, unmatched_schema) = build_source_row_fetch_all(
                    plan,
                    &mutation.metadata,
                    unmatched_schema,
                    active_source_lazy_tables,
                    &unmatched_needed_cols,
                )?;
            }
            MutationStrategy::MatchedOnly => {
                (plan, matched_schema) = build_source_row_fetch_all(
                    plan,
                    &mutation.metadata,
                    matched_schema,
                    active_source_lazy_tables,
                    &matched_needed_cols,
                )?;
            }
            MutationStrategy::MixedMatched => {
                (plan, matched_schema, unmatched_schema, _) = build_source_row_fetch_split(
                    plan,
                    &mutation.metadata,
                    matched_schema,
                    unmatched_schema,
                    row_id_offset,
                    active_source_lazy_tables,
                    &matched_needed_cols,
                    &unmatched_needed_cols,
                )?;
            }
            MutationStrategy::Direct => {}
        }

        let has_matched_update = !matches!(mutation.strategy, MutationStrategy::NotMatchedOnly)
            && mutation
                .matched_evaluators
                .iter()
                .any(|ev| ev.update.is_some());
        let preserve_iceberg_row_id =
            has_matched_update && iceberg_table.preserves_iceberg_row_id_on_update();

        let base_schema = iceberg_table.schema_with_stream();
        let write_schema = if preserve_iceberg_row_id {
            Arc::new(append_iceberg_row_id_write_field(base_schema.as_ref()))
        } else {
            base_schema.clone()
        };

        let mut field_index_of_input_schema = HashMap::<FieldIndex, usize>::new();
        if has_matched_update {
            for (&field_index, &symbol) in &mutation.target_field_symbols {
                if let Ok(offset) = matched_schema.index_of(&symbol.to_string()) {
                    field_index_of_input_schema.insert(field_index, offset);
                }
            }
            if preserve_iceberg_row_id {
                let row_id_sym = mutation
                    .metadata
                    .read()
                    .internal_column_index(mutation.target_table_index, ICEBERG_ROW_ID_COLUMN_ID)
                    .ok_or_else(|| {
                        ErrorCode::Internal(
                            "Missing bound `_iceberg_row_id` column for Iceberg v3 UPDATE/MERGE"
                                .to_string(),
                        )
                    })?;
                let row_id_col_offset =
                    matched_schema
                        .index_of(&row_id_sym.to_string())
                        .map_err(|_| {
                            ErrorCode::Internal(format!(
                                "Missing `_iceberg_row_id` symbol {row_id_sym} in matched schema"
                            ))
                        })?;
                field_index_of_input_schema.insert(base_schema.fields().len(), row_id_col_offset);
            }
        }

        let unmatched =
            self.compile_unmatched_exprs(&mutation.unmatched_evaluators, &unmatched_schema)?;
        let matched = self.compile_matched_exprs(
            write_schema.as_ref(),
            &mutation.matched_evaluators,
            &field_index_of_input_schema,
            &matched_schema,
            single_matched_pre_filtered,
            direct_update_without_predicate,
        )?;

        let table_info = iceberg_table.get_table_info().clone();
        plan = PhysicalPlan::new(MutationManipulate {
            input: plan,
            table_info: table_info.clone(),
            unmatched: unmatched.clone(),
            matched,
            field_index_of_input_schema,
            strategy: mutation.strategy.clone(),
            row_id_idx: row_id_offset,
            unmatched_schema,
            meta: PhysicalPlanMeta::new("MutationManipulate"),
            target_table_index: mutation.target_table_index,
            direct_update_without_predicate,
            preserve_iceberg_row_id,
        });

        plan = PhysicalPlan::new(MutationOrganize {
            input: plan,
            strategy: mutation.strategy.clone(),
            meta: PhysicalPlanMeta::new("MutationOrganize"),
        });

        let need_match = !matches!(mutation.strategy, MutationStrategy::NotMatchedOnly);
        plan = PhysicalPlan::new(IcebergMutation {
            input: plan,
            table_info: table_info.clone(),
            unmatched,
            strategy: mutation.strategy.clone(),
            target_table_index: mutation.target_table_index,
            need_match,
            meta: PhysicalPlanMeta::new("IcebergMutation"),
            table_meta_timestamps: mutation_build_info.table_meta_timestamps,
            preserve_iceberg_row_id,
        });

        if mutation.distributed {
            plan = PhysicalPlan::new(Exchange {
                input: plan,
                kind: FragmentKind::Merge,
                keys: vec![],
                allow_adjust_parallelism: true,
                ignore_exchange: false,
                meta: PhysicalPlanMeta::new("Exchange"),
            });
        }

        let base_snapshot_id = iceberg_table
            .iceberg_table()
            .metadata()
            .current_snapshot_id();
        let target_files = self
            .metadata
            .read()
            .get_table_source(&mutation.target_table_index)
            .map(|src| extract_row_id_file_paths(&src.parts.partitions))
            .transpose()?
            .unwrap_or_default();

        let mut plan = PhysicalPlan::new(IcebergRowDeltaCommit {
            input: plan,
            table_info,
            base_snapshot_id,
            target_files,
            meta: PhysicalPlanMeta::new("IcebergRowDeltaCommit"),
        });
        plan.adjust_plan_id(&mut 0);
        Ok(plan)
    }
}
