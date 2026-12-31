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

use databend_common_ast::ast::FormatTreeNode;
use databend_common_exception::Result;

use crate::physical_plans::IPhysicalPlan;
use crate::physical_plans::IcebergMutation;
use crate::physical_plans::Mutation;
use crate::physical_plans::PhysicalPlanMeta;
use crate::physical_plans::format::FormatContext;
use crate::physical_plans::format::PhysicalFormat;

pub struct MutationFormatter<'a> {
    inner: &'a Mutation,
}

impl<'a> MutationFormatter<'a> {
    pub fn create(inner: &'a Mutation) -> Box<dyn PhysicalFormat + 'a> {
        Box::new(MutationFormatter { inner })
    }
}

impl<'a> PhysicalFormat for MutationFormatter<'a> {
    fn get_meta(&self) -> &PhysicalPlanMeta {
        self.inner.get_meta()
    }

    #[recursive::recursive]
    fn format(&self, ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        let table_entry = ctx.metadata.table(self.inner.target_table_index).clone();
        let mut node_children = vec![FormatTreeNode::new(format!(
            "target table: {}",
            table_entry.qualified_name()
        ))];

        let input_formatter = self.inner.input.formatter()?;
        node_children.push(input_formatter.dispatch(ctx)?);

        Ok(FormatTreeNode::with_children(
            "DataMutation".to_string(),
            node_children,
        ))
    }

    #[recursive::recursive]
    fn format_join(&self, ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        self.inner.input.formatter()?.format_join(ctx)
    }

    #[recursive::recursive]
    fn partial_format(&self, ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        self.inner.input.formatter()?.partial_format(ctx)
    }
}

pub struct IcebergMutationFormatter<'a> {
    inner: &'a IcebergMutation,
}

impl<'a> IcebergMutationFormatter<'a> {
    pub fn create(inner: &'a IcebergMutation) -> Box<dyn PhysicalFormat + 'a> {
        Box::new(IcebergMutationFormatter { inner })
    }
}

impl<'a> PhysicalFormat for IcebergMutationFormatter<'a> {
    fn get_meta(&self) -> &PhysicalPlanMeta {
        self.inner.get_meta()
    }

    #[recursive::recursive]
    fn format(&self, ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        let table_entry = ctx.metadata.table(self.inner.target_table_index).clone();
        let mut node_children = vec![FormatTreeNode::new(format!(
            "target table: {}",
            table_entry.qualified_name()
        ))];

        let input_formatter = self.inner.input.formatter()?;
        node_children.push(input_formatter.dispatch(ctx)?);

        Ok(FormatTreeNode::with_children(
            "DataMutation".to_string(),
            node_children,
        ))
    }

    #[recursive::recursive]
    fn format_join(&self, ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        self.inner.input.formatter()?.format_join(ctx)
    }

    #[recursive::recursive]
    fn partial_format(&self, ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        self.inner.input.formatter()?.partial_format(ctx)
    }
}
