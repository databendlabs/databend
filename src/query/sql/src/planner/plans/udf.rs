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

use std::sync::Arc;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;

use crate::ColumnSet;
use crate::ScalarExpr;
use crate::optimizer::ir::Distribution;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::RelationalProperty;
use crate::optimizer::ir::RequiredProperty;
use crate::optimizer::ir::StatContext;
use crate::optimizer::ir::StatInfo;
use crate::plans::Operator;
use crate::plans::PhysicalOperator;
use crate::plans::RelOp;
use crate::plans::ScalarItem;

/// `Udf` is a plan that evaluate a series of udf functions.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Udf {
    pub items: Vec<ScalarItem>,
    pub script_udf: bool,
}

impl Udf {
    pub fn used_columns(&self) -> Result<ColumnSet> {
        let mut used_columns = ColumnSet::new();
        for item in &self.items {
            used_columns.insert(item.index);
            item.scalar.collect_used_columns(&mut used_columns);
        }
        Ok(used_columns)
    }
}

impl Operator for Udf {
    fn rel_op(&self) -> RelOp {
        RelOp::Udf
    }

    fn scalar_expr_iter(&self) -> Box<dyn Iterator<Item = &ScalarExpr> + '_> {
        Box::new(self.items.iter().map(|expr| &expr.scalar))
    }

    fn derive_relational_prop(&self, rel_expr: &RelExpr) -> Result<Arc<RelationalProperty>> {
        let input_prop = rel_expr.derive_relational_prop_child(0)?;

        // Derive output columns
        let mut output_columns = input_prop.output_columns.clone();
        for item in self.items.iter() {
            output_columns.insert(item.index);
        }

        // Derive outer columns
        let mut outer_columns = input_prop.outer_columns.clone();
        for item in &self.items {
            item.scalar.collect_used_columns(&mut outer_columns);
        }
        outer_columns.retain(|column| !output_columns.contains(column));

        // Derive used columns
        let mut used_columns = self.used_columns()?;
        used_columns.extend(input_prop.used_columns.iter().copied());

        // Derive orderings
        let orderings = input_prop.orderings.clone();
        let partition_orderings = input_prop.partition_orderings.clone();

        Ok(Arc::new(RelationalProperty {
            output_columns,
            outer_columns,
            used_columns,
            orderings,
            partition_orderings,
        }))
    }

    fn derive_stats(&self, rel_expr: &RelExpr, stat_ctx: &StatContext) -> Result<Arc<StatInfo>> {
        rel_expr.derive_cardinality_child(0, stat_ctx)
    }
}

impl Udf {
    /// The distribution required of the input for `required` of the output. A hash
    /// distribution by a column this operator computes can only be enforced above it.
    fn required_input(&self, required: &RequiredProperty) -> RequiredProperty {
        let (Distribution::NodeToNodeHash(keys) | Distribution::GlobalHash(keys)) =
            &required.distribution
        else {
            return required.clone();
        };
        let computed = self
            .items
            .iter()
            .map(|item| item.index)
            .collect::<ColumnSet>();
        if keys
            .iter()
            .any(|key| !key.used_columns().is_disjoint(&computed))
        {
            return RequiredProperty::default();
        }
        required.clone()
    }
}

impl PhysicalOperator for Udf {
    fn compute_required_prop_child(
        &self,
        _ctx: Arc<dyn TableContext>,
        _rel_expr: &RelExpr,
        _child_index: usize,
        required: &RequiredProperty,
    ) -> Result<RequiredProperty> {
        Ok(self.required_input(required))
    }

    fn compute_required_prop_children(
        &self,
        _ctx: Arc<dyn TableContext>,
        _rel_expr: &RelExpr,
        required: &RequiredProperty,
    ) -> Result<Vec<Vec<RequiredProperty>>> {
        Ok(vec![vec![self.required_input(required)]])
    }
}
