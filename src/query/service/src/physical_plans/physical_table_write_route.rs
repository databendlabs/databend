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

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_storages_factory::StorageTable;
use databend_common_storages_fuse::TransformFuseWriteRoute;
use databend_common_storages_iceberg::TransformIcebergWriteRoute;
use databend_common_storages_paimon::TransformPaimonWriteRoute;

use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::format::TableWriteRouteFormatter;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;

pub const WRITE_ROUTE_KEY_NAME: &str = "__table_write_route_key";

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct TableWriteRoute {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub table_info: TableInfo,
    pub route_column_offset: usize,
    #[serde(default)]
    pub for_compaction: bool,
}

impl TableWriteRoute {
    pub fn try_create(input: PhysicalPlan, table_info: TableInfo) -> Result<Self> {
        let route_column_offset = input.output_schema()?.num_fields();
        Ok(Self {
            meta: PhysicalPlanMeta::new("TableWriteRoute"),
            input,
            table_info,
            route_column_offset,
            for_compaction: false,
        })
    }

    pub fn try_create_for_compaction(input: PhysicalPlan, table_info: TableInfo) -> Result<Self> {
        let route_column_offset = input.output_schema()?.num_fields();
        Ok(Self {
            meta: PhysicalPlanMeta::new("TableWriteRoute"),
            input,
            table_info,
            route_column_offset,
            for_compaction: true,
        })
    }
}

#[typetag::serde]
impl IPhysicalPlan for TableWriteRoute {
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
        let input_schema = self.input.output_schema()?;
        let mut fields = input_schema.fields().clone();
        fields.push(DataField::new(WRITE_ROUTE_KEY_NAME, DataType::Binary));
        Ok(DataSchemaRefExt::create(fields))
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        Ok(TableWriteRouteFormatter::create(self))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        let input = children.remove(0);
        PhysicalPlan::new(TableWriteRoute {
            meta: self.meta.clone(),
            input,
            table_info: self.table_info.clone(),
            route_column_offset: self.route_column_offset,
            for_compaction: self.for_compaction,
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;

        let table = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;

        match StorageTable::from_table(table.as_ref()) {
            StorageTable::Fuse(fuse_table) => {
                let ctx: Arc<dyn TableContext> = builder.ctx.clone();
                let input_schema = self.input.output_schema()?;
                let router = TransformFuseWriteRoute::try_create(ctx, fuse_table, input_schema)?;
                builder
                    .main_pipeline
                    .try_add_transformer(move || Ok(router.clone()))?;
            }
            StorageTable::Iceberg(iceberg_table) => {
                let inner = iceberg_table.iceberg_table();
                let router = if self.for_compaction {
                    TransformIcebergWriteRoute::try_create_for_compaction(inner)?
                } else {
                    TransformIcebergWriteRoute::try_create(inner)?
                };
                builder
                    .main_pipeline
                    .try_add_transformer(move || Ok(router.clone()))?;
            }
            StorageTable::Paimon(paimon_table) => {
                let schema = paimon_table.paimon_schema().clone();
                builder
                    .main_pipeline
                    .try_add_transformer(move || TransformPaimonWriteRoute::try_create(&schema))?;
            }
            StorageTable::Other(_) => {
                return Err(ErrorCode::UnsupportedEngineParams(format!(
                    "TableWriteRoute is not supported for engine {}",
                    self.table_info.meta.engine
                )));
            }
        }

        Ok(())
    }
}
