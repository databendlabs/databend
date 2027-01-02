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

//! Distributed & standalone physical plans for native Apache Iceberg `OPTIMIZE TABLE ... [COMPACT]`.

use std::any::Any;
use std::sync::Arc;

use databend_common_ast::ast::FormatTreeNode;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::table::CompactionLimits;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_exception::Result;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::RemoteExpr;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::sources::EmptySource;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_storages_iceberg::IcebergCompactionCommitSink;
use databend_common_storages_iceberg::IcebergCompactionPlan;
use databend_common_storages_iceberg::IcebergTable;

use crate::physical_plans::Exchange;
use crate::physical_plans::TableWriteRoute;
use crate::physical_plans::WRITE_ROUTE_KEY_NAME;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::format::SimplePhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::sessions::TableContext;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct IcebergCompactSource {
    pub meta: PhysicalPlanMeta,
    pub parts: Partitions,
    pub table_info: TableInfo,
    pub output_schema: DataSchemaRef,
    pub input_data_files: usize,
    pub input_delete_files: usize,
    pub input_rows: usize,
    pub stopped_at_limit: bool,
}

#[typetag::serde]
impl IPhysicalPlan for IcebergCompactSource {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    fn output_schema(&self) -> Result<DataSchemaRef> {
        Ok(self.output_schema.clone())
    }

    fn derive(&self, children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert!(children.is_empty());
        PhysicalPlan::new(self.clone())
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        let nodes = vec![
            FormatTreeNode::new(format!("table: {}", self.table_info.desc.replace('\'', ""))),
            FormatTreeNode::new(format!(
                "input_data_files: {}, retired_delete_files: {}, rows: {}",
                self.input_data_files, self.input_delete_files, self.input_rows
            )),
            FormatTreeNode::new(format!("stopped_at_limit: {}", self.stopped_at_limit)),
        ];
        Ok(SimplePhysicalFormat::with_nodes(&self.meta, nodes, vec![]))
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        if self.parts.is_empty() {
            return builder.main_pipeline.add_source(EmptySource::create, 1);
        }
        let table = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let iceberg_table = IcebergTable::try_from_table(table.as_ref())?;
        iceberg_table.build_compaction_scan_pipeline(
            builder.ctx.clone(),
            &self.parts,
            &mut builder.main_pipeline,
        )
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct IcebergCompactWrite {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub table_info: TableInfo,
    pub write_column_count: usize,
    pub strip_route_key: bool,
}

#[typetag::serde]
impl IPhysicalPlan for IcebergCompactWrite {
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
        PhysicalPlan::new(Self {
            meta: self.meta.clone(),
            input,
            table_info: self.table_info.clone(),
            write_column_count: self.write_column_count,
            strip_route_key: self.strip_route_key,
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;

        if self.strip_route_key {
            let num_input_columns = self.input.output_schema()?.num_fields();
            let projection: Vec<usize> = (0..self.write_column_count).collect();
            let func_ctx = builder.func_ctx.clone();
            builder.main_pipeline.add_transformer(move || {
                CompoundBlockOperator::new(
                    vec![BlockOperator::Project {
                        projection: projection.clone(),
                    }],
                    func_ctx.clone(),
                    num_input_columns,
                )
            });
        }

        let table = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let iceberg_table = IcebergTable::try_from_table(table.as_ref())?;
        iceberg_table.append_compaction_data(builder.ctx.clone(), &mut builder.main_pipeline)
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct IcebergCompactCommit {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub table_info: TableInfo,
    pub base_snapshot_id: i64,
    pub replaced_data_files: Vec<String>,
    pub retired_delete_files: Vec<(String, Option<i64>)>,
}

#[typetag::serde]
impl IPhysicalPlan for IcebergCompactCommit {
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
        PhysicalPlan::new(Self {
            meta: self.meta.clone(),
            input,
            table_info: self.table_info.clone(),
            base_snapshot_id: self.base_snapshot_id,
            replaced_data_files: self.replaced_data_files.clone(),
            retired_delete_files: self.retired_delete_files.clone(),
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;

        let table = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let iceberg_table = IcebergTable::try_from_table(table.as_ref())?;
        builder.main_pipeline.try_resize(1)?;
        let base_snapshot_id = self.base_snapshot_id;
        let replaced = self.replaced_data_files.clone();
        let retired = self.retired_delete_files.clone();
        builder.main_pipeline.add_sink(|input| {
            IcebergCompactionCommitSink::try_create(
                input,
                iceberg_table,
                base_snapshot_id,
                replaced.clone(),
                retired.clone(),
            )
        })
    }
}

pub(crate) async fn build_iceberg_compact_plan(
    ctx: &Arc<dyn TableContext>,
    tbl: &Arc<dyn Table>,
    iceberg_table: &IcebergTable,
    limit: CompactionLimits,
) -> Result<Option<(PhysicalPlan, IcebergCompactionPlan)>> {
    tbl.check_mutable_for_maintenance()?;
    let rowgroup_hint_bytes = ctx.get_settings().get_parquet_rowgroup_hint_bytes()?.max(1);
    let max_input_files = match (limit.segment_limit, limit.block_limit) {
        (Some(s), Some(b)) => Some(s.min(b)),
        (Some(s), None) => Some(s),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };
    let Some(compact_plan) = iceberg_table
        .plan_compaction(rowgroup_hint_bytes, max_input_files)
        .await?
    else {
        return Ok(None);
    };

    let table_info = tbl.get_table_info().clone();
    let write_table_schema = iceberg_table.compaction_write_schema();
    let write_data_schema = Arc::new(DataSchema::from(&write_table_schema));
    let write_column_count = write_data_schema.num_fields();

    let mut root: PhysicalPlan = PhysicalPlan::new(IcebergCompactSource {
        meta: PhysicalPlanMeta::new("IcebergCompactSource"),
        parts: compact_plan.partitions.clone(),
        table_info: table_info.clone(),
        output_schema: write_data_schema,
        input_data_files: compact_plan.input_data_files,
        input_delete_files: compact_plan.input_delete_files,
        input_rows: compact_plan.input_rows,
        stopped_at_limit: compact_plan.stopped_at_limit,
    });

    let distributed = !ctx.get_cluster().is_empty();
    let strip_route_key = distributed && iceberg_table.is_partitioned();
    if strip_route_key {
        let routed = PhysicalPlan::new(TableWriteRoute::try_create_for_compaction(
            root,
            table_info.clone(),
        )?);
        let key = RemoteExpr::ColumnRef {
            span: None,
            id: routed.output_schema()?.num_fields() - 1,
            data_type: DataType::Binary,
            display_name: WRITE_ROUTE_KEY_NAME.to_string(),
        };
        root = PhysicalPlan::new(Exchange {
            input: routed,
            kind: FragmentKind::GlobalShuffle,
            keys: vec![key],
            allow_adjust_parallelism: false,
            ignore_exchange: false,
            meta: PhysicalPlanMeta::new("Exchange"),
        });
    } else if distributed && !iceberg_table.is_partitioned() {
        // Consolidate unpartitioned small files onto the coordinator before rolling target-sized
        // sorted/unsorted Parquet files so an N-node cluster does not split 1 small table into N files.
        root = Exchange::merge(root);
    }

    root = PhysicalPlan::new(IcebergCompactWrite {
        meta: PhysicalPlanMeta::new("IcebergCompactWrite"),
        input: root,
        table_info: table_info.clone(),
        write_column_count,
        strip_route_key,
    });

    if strip_route_key {
        root = Exchange::merge(root);
    }

    root = PhysicalPlan::new(IcebergCompactCommit {
        meta: PhysicalPlanMeta::new("IcebergCompactCommit"),
        input: root,
        table_info,
        base_snapshot_id: compact_plan.base_snapshot_id,
        replaced_data_files: compact_plan.replaced_data_files.clone(),
        retired_delete_files: compact_plan.retired_delete_files.clone(),
    });

    root.adjust_plan_id(&mut 0);
    Ok(Some((root, compact_plan)))
}
