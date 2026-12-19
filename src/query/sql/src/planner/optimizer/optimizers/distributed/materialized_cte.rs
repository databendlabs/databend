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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::types::NumberScalar;

use crate::optimizer::ir::Distribution;
use crate::optimizer::ir::ExprVisitor;
use crate::optimizer::ir::PExpr;
use crate::optimizer::ir::PVisitAction as VisitAction;
use crate::optimizer::ir::RelExpr;
use crate::plans::ConstantExpr;
use crate::plans::Exchange;
use crate::plans::PhysicalRelOperator;
use crate::plans::ScalarExpr;

/// Outcome of aligning materialized CTE placement with the distributed plan.
pub enum MaterializedCTEDistribution {
    Distributed(PExpr),
    RequiresLocal,
}

pub struct MaterializedCTEDistributionOptimizer;

impl MaterializedCTEDistributionOptimizer {
    pub const NAME: &'static str = "MaterializedCTEDistributionOptimizer";

    pub fn create() -> Self {
        Self
    }

    /// Resolve materialized CTE placement after distribution properties are
    /// settled, but before Exchange-sensitive operators are split into stages.
    pub fn optimize(&self, s_expr: PExpr) -> Result<MaterializedCTEDistribution> {
        let result = s_expr
            .accept(&mut SerialProducerRedistributor)?
            .unwrap_or(s_expr);

        let mut finder = SerialSequenceFinder::default();
        result.accept(&mut finder)?;
        if finder.found {
            return Ok(MaterializedCTEDistribution::RequiresLocal);
        }

        Ok(MaterializedCTEDistribution::Distributed(result))
    }
}

/// A Sequence producer must participate in the distributed fragment graph.
/// Hashing its result by a constant preserves row multiplicity for both
/// coordinator-only Merge consumers and constant UNION ALL trees.
struct SerialProducerRedistributor;

impl SerialProducerRedistributor {
    // Each system.one scan has one partition. Other workers get empty inputs,
    // so every operator in the tree must preserve emptiness (unlike COUNT(*)).
    #[recursive::recursive]
    fn is_constant_union_input(expr: &PExpr) -> bool {
        match expr.plan() {
            PhysicalRelOperator::DummyTableScan(scan) => scan.source_table_indexes.is_empty(),
            PhysicalRelOperator::Filter(_) => Self::is_constant_union_input(expr.unary_child()),
            PhysicalRelOperator::EvalScalar(eval) => {
                eval.items.iter().all(|item| {
                    matches!(
                        item.scalar,
                        ScalarExpr::ConstantExpr(_) | ScalarExpr::BoundColumnRef(_)
                    )
                }) && Self::is_constant_union_input(expr.unary_child())
            }
            PhysicalRelOperator::UnionAll(union) => {
                union.cte_scan_names.is_empty()
                    && expr.children().all(Self::is_constant_union_input)
            }
            _ => false,
        }
    }

    fn match_redistributable_producer(expr: &PExpr) -> Result<Option<&PExpr>> {
        let PhysicalRelOperator::Sequence(_) = expr.plan() else {
            return Ok(None);
        };

        let producer = expr.left_child();
        let physical_prop = RelExpr::with_p_expr(producer).derive_physical_prop()?;
        if physical_prop.distribution != Distribution::Serial {
            return Ok(None);
        }

        let PhysicalRelOperator::MaterializedCTE(_) = producer.plan() else {
            return Err(ErrorCode::Internal(
                "Sequence left child is expected to be MaterializedCTE".to_string(),
            ));
        };

        let mut expr = producer.unary_child();
        if matches!(expr.plan(), PhysicalRelOperator::UnionAll(_))
            && Self::is_constant_union_input(expr)
        {
            return Ok(Some(producer));
        }

        loop {
            let physical_prop = RelExpr::with_p_expr(expr).derive_physical_prop()?;
            if physical_prop.distribution != Distribution::Serial {
                return Ok(None);
            }

            match expr.plan() {
                PhysicalRelOperator::Exchange(Exchange::Merge) => return Ok(Some(producer)),
                PhysicalRelOperator::Exchange(_) => return Ok(None),
                _ if expr.arity() == 1 => expr = expr.unary_child(),
                _ => return Ok(None),
            }
        }
    }
}

impl ExprVisitor<crate::optimizer::ir::Physical> for SerialProducerRedistributor {
    fn visit(&mut self, _expr: &PExpr) -> Result<VisitAction> {
        Ok(VisitAction::Continue)
    }

    fn post_visit(&mut self, expr: &PExpr) -> Result<VisitAction> {
        let Some(producer) = Self::match_redistributable_producer(expr)? else {
            return Ok(VisitAction::Continue);
        };

        let hash_key = ScalarExpr::ConstantExpr(ConstantExpr {
            value: Scalar::Number(NumberScalar::UInt32(0)),
            span: None,
        });
        let exchange = producer
            .unary_child_arc()
            .ref_build_unary(Exchange::GlobalHash(vec![hash_key]));
        let producer = producer.replace_children([Arc::new(exchange)]);
        Ok(VisitAction::Replace(expr.replace_left_child(producer)))
    }
}

#[derive(Default)]
struct SerialSequenceFinder {
    found: bool,
}

impl ExprVisitor<crate::optimizer::ir::Physical> for SerialSequenceFinder {
    fn visit(&mut self, expr: &PExpr) -> Result<VisitAction> {
        if self.found {
            return Ok(VisitAction::SkipChildren);
        }

        if matches!(expr.plan(), PhysicalRelOperator::Sequence(_)) {
            let left = expr.left_child();
            let physical_prop = RelExpr::with_p_expr(left).derive_physical_prop()?;
            if physical_prop.distribution == Distribution::Serial {
                self.found = true;
                return Ok(VisitAction::SkipChildren);
            }
        }

        Ok(VisitAction::Continue)
    }
}
