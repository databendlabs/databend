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
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::collections::HashMap;

use databend_common_catalog::plan::DataSourcePlan;
use databend_common_exception::Result;
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::RemoteExpr;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::ColumnSet;
use databend_common_sql::executor::cast_expr_to_non_null_boolean;
use databend_common_sql::optimizer::ir::PExpr;

use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::explain::PlanStatsInfo;
use crate::physical_plans::format::FilterFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Filter {
    pub(crate) meta: PhysicalPlanMeta,
    pub projections: BTreeSet<usize>,
    pub input: PhysicalPlan,
    // Assumption: expression's data type must be `DataType::Boolean`.
    pub predicates: Vec<RemoteExpr>,

    // Only used for explain
    pub stat_info: Option<PlanStatsInfo>,
    /// When true, EXPLAIN masks the filter predicates to prevent
    /// leaking row access policy details.
    #[serde(default)]
    pub is_secure: bool,
}

#[typetag::serde]
impl IPhysicalPlan for Filter {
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
        let input_schema = self.input.output_schema()?;
        let mut fields = Vec::with_capacity(self.projections.len());
        for (i, field) in input_schema.fields().iter().enumerate() {
            if self.projections.contains(&i) {
                fields.push(field.clone());
            }
        }
        Ok(DataSchemaRefExt::create(fields))
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        Ok(FilterFormatter::create(self))
    }

    #[recursive::recursive]
    fn try_find_single_data_source(&self) -> Option<&DataSourcePlan> {
        self.input.try_find_single_data_source()
    }

    fn get_desc(&self) -> Result<String> {
        if self.is_secure {
            return Ok("ROW ACCESS POLICY APPLIED".to_string());
        }
        Ok(match self.predicates.is_empty() {
            true => String::new(),
            false => self.predicates[0].as_expr(&BUILTIN_FUNCTIONS).sql_display(),
        })
    }

    fn get_labels(&self) -> Result<HashMap<String, Vec<String>>> {
        if self.is_secure {
            return Ok(HashMap::from([(String::from("Filter condition"), vec![
                "ROW ACCESS POLICY APPLIED".to_string(),
            ])]));
        }
        Ok(HashMap::from([(
            String::from("Filter condition"),
            self.predicates
                .iter()
                .map(|x| x.as_expr(&BUILTIN_FUNCTIONS).sql_display())
                .collect(),
        )]))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        let input = children.pop().unwrap();
        PhysicalPlan::new(Filter {
            meta: self.meta.clone(),
            projections: self.projections.clone(),
            input,
            predicates: self.predicates.clone(),
            stat_info: self.stat_info.clone(),
            is_secure: self.is_secure,
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;

        builder.main_pipeline.add_transform(
            builder
                .filter_transform_builder::<false>(&self.predicates, self.projections.clone())?,
        )
    }
}

impl PhysicalPlanBuilder {
    pub async fn build_filter(
        &mut self,
        s_expr: &PExpr,
        filter: &databend_common_sql::plans::Filter,
        mut required: ColumnSet,
        stat_info: PlanStatsInfo,
    ) -> Result<PhysicalPlan> {
        // 1. Prune unused Columns.
        let mut used = required.clone();
        for predicate in &filter.predicates {
            predicate.collect_used_columns(&mut used);
        }

        // 2. Build physical plan.
        let input = self.build(s_expr.child(0)?, used).await?;
        required = required
            .union(self.metadata.read().get_retained_column())
            .cloned()
            .collect();
        let column_projections = required.clone().into_iter().collect::<Vec<_>>();
        let input_schema = input.output_schema()?;
        let mut projections = BTreeSet::new();
        for column in column_projections.iter() {
            if let Some((index, _)) = input_schema.column_with_name(&column.to_string()) {
                projections.insert(index);
            }
        }

        let predicates: Vec<RemoteExpr> = filter
            .predicates
            .iter()
            .map(|scalar| {
                let expr = scalar.type_check_in(input_schema.as_ref())?;
                let expr = cast_expr_to_non_null_boolean(expr)?;
                let (expr, _) =
                    ConstantFolder::fold(Cow::Owned(expr), &self.func_ctx, &BUILTIN_FUNCTIONS);
                Ok(expr.as_remote_expr())
            })
            .collect::<Result<_>>()?;
        let pred_exprs: Vec<_> = predicates
            .iter()
            .map(|p| p.as_expr(&BUILTIN_FUNCTIONS))
            .collect();
        let input = super::physical_eval_scalar::scan_null_only_virtual_columns(
            input,
            &pred_exprs,
            &projections,
        );

        Ok(PhysicalPlan::new(Filter {
            meta: PhysicalPlanMeta::new("Filter"),
            projections,
            input,
            predicates,

            stat_info: Some(stat_info),
            is_secure: false,
        }))
    }
}
