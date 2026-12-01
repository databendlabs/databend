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
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use crate::Symbol;
use crate::optimizer::ir::Distribution;
use crate::optimizer::ir::PhysicalProperty;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::RelationalProperty;
use crate::optimizer::ir::RequiredProperty;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::StatContext;
use crate::optimizer::ir::StatInfo;
use crate::plans::Operator;
use crate::plans::PhysicalOperator;
use crate::plans::RelOp;
use crate::plans::ScanRuntimeFilter;

#[derive(Clone)]
pub struct MaterializedCTERef {
    pub cte_name: String,
    pub output_columns: Vec<Symbol>,
    pub def: SExpr,
    pub column_mapping: HashMap<Symbol, Symbol>,
    pub stat_info: Option<Arc<StatInfo>>,
    /// Join runtime filters that reached this consumer, over its output
    /// columns. They are never applied here; `RuntimeFilterOptimizer` turns
    /// them into filters on the producer when every consumer has one.
    pub runtime_filters: Vec<ScanRuntimeFilter>,
}

impl fmt::Debug for MaterializedCTERef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let column_mapping = self
            .column_mapping
            .iter()
            .map(|(from, to)| (*from, *to))
            .collect::<BTreeMap<_, _>>();

        f.debug_struct("MaterializedCTERef")
            .field("cte_name", &self.cte_name)
            .field("output_columns", &self.output_columns)
            .field("def", &self.def)
            .field("column_mapping", &column_mapping)
            .field("stat_info", &self.stat_info)
            .field("runtime_filters", &self.runtime_filters)
            .finish()
    }
}

impl PartialEq for MaterializedCTERef {
    fn eq(&self, other: &Self) -> bool {
        self.cte_name == other.cte_name
            && self.output_columns == other.output_columns
            && self.def == other.def
            && self.column_mapping == other.column_mapping
            && self.runtime_filters == other.runtime_filters
    }
}

impl Eq for MaterializedCTERef {}

impl Hash for MaterializedCTERef {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.cte_name.hash(state);
    }
}

impl Operator for MaterializedCTERef {
    fn rel_op(&self) -> RelOp {
        RelOp::MaterializeCTERef
    }

    /// Get arity of this operator
    fn arity(&self) -> usize {
        0
    }

    /// Derive statistics information
    fn derive_stats(&self, _rel_expr: &RelExpr, stat_ctx: &StatContext) -> Result<Arc<StatInfo>> {
        if let Some(stat_info) = &self.stat_info {
            return Ok(stat_info.clone());
        }
        RelExpr::with_s_expr(&self.def).derive_cardinality(stat_ctx)
    }

    /// Derive relational property
    fn derive_relational_prop(&self, _rel_expr: &RelExpr) -> Result<Arc<RelationalProperty>> {
        RelExpr::with_s_expr(&self.def).derive_relational_prop()
    }
}

impl PhysicalOperator for MaterializedCTERef {
    /// Derive physical property
    fn derive_physical_prop(&self, _rel_expr: &RelExpr) -> Result<PhysicalProperty> {
        Ok(PhysicalProperty {
            distribution: Distribution::Random,
        })
    }

    /// Compute required property for child with index `child_index`
    fn compute_required_prop_child(
        &self,
        _ctx: Arc<dyn TableContext>,
        _rel_expr: &RelExpr,
        _child_index: usize,
        _required: &RequiredProperty,
    ) -> Result<RequiredProperty> {
        Err(ErrorCode::Internal(
            "Cannot compute required property for children of cte_consumer".to_string(),
        ))
    }

    /// Enumerate all possible combinations of required property for children
    fn compute_required_prop_children(
        &self,
        _ctx: Arc<dyn TableContext>,
        _rel_expr: &RelExpr,
        _required: &RequiredProperty,
    ) -> Result<Vec<Vec<RequiredProperty>>> {
        Err(ErrorCode::Internal(
            "Cannot compute required property for children of cte_consumer".to_string(),
        ))
    }
}
