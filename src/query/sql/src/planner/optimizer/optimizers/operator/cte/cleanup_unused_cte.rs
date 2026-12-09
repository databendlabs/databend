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

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_exception::Result;

use crate::optimizer::Optimizer;
use crate::optimizer::ir::PExpr;
use crate::plans::PhysicalRelOperator;

/// Optimizer that removes unused CTEs from the query plan.
/// This optimizer should be applied at the end of the optimization pipeline
/// to clean up any CTEs that are not referenced by any MaterializeCTERef.
pub struct CleanupUnusedCTEOptimizer;

impl CleanupUnusedCTEOptimizer {
    /// Collect all CTE names that are referenced by MaterializeCTERef nodes and count their references
    fn collect_referenced_ctes(s_expr: &PExpr) -> Result<HashMap<String, usize>> {
        let mut referenced_ctes = HashMap::new();
        Self::collect_referenced_ctes_recursive(s_expr, &mut referenced_ctes)?;
        Ok(referenced_ctes)
    }

    /// Recursively traverse the expression tree to find MaterializeCTERef nodes and count references
    #[recursive::recursive]
    fn collect_referenced_ctes_recursive(
        s_expr: &PExpr,
        referenced_ctes: &mut HashMap<String, usize>,
    ) -> Result<()> {
        // Check if current node is a MaterializeCTERef
        if let PhysicalRelOperator::MaterializedCTERef(consumer) = s_expr.plan() {
            *referenced_ctes
                .entry(consumer.cte_name.clone())
                .or_insert(0) += 1;
        }

        // Recursively process children
        for child in s_expr.children() {
            Self::collect_referenced_ctes_recursive(child, referenced_ctes)?;
        }

        Ok(())
    }

    /// Remove unused CTEs from the expression tree and update ref_count
    #[recursive::recursive]
    fn remove_unused_ctes(
        mut s_expr: PExpr,
        referenced_ctes: &HashMap<String, usize>,
    ) -> Result<PExpr> {
        if let PhysicalRelOperator::Sequence(_) = s_expr.plan()
            && matches!(
                s_expr.left_child().plan(),
                PhysicalRelOperator::MaterializedCTE(_)
            )
        {
            assert_eq!(s_expr.children.len(), 2);
            let right_child = Arc::unwrap_or_clone(s_expr.children.pop().unwrap());
            let mut left_child = Arc::unwrap_or_clone(s_expr.children.pop().unwrap());
            let PhysicalRelOperator::MaterializedCTE(mut cte) =
                Arc::unwrap_or_clone(left_child.plan)
            else {
                unreachable!()
            };

            let ref_count = referenced_ctes.get(&cte.cte_name).cloned().unwrap_or(0);
            if ref_count == 0 {
                // Return the right child (main query) and skip the left child (CTE definition)
                return Self::remove_unused_ctes(right_child, referenced_ctes);
            }

            cte.ref_count = ref_count;
            // Rebuild the left child with updated ref_count
            assert_eq!(left_child.children.len(), 1);
            let left_input = Self::remove_unused_ctes(
                Arc::unwrap_or_clone(left_child.children.pop().unwrap()),
                referenced_ctes,
            )?;
            let left_child_expr = PExpr::create_unary(cte, left_input);
            let right_child_expr = Self::remove_unused_ctes(right_child, referenced_ctes)?;
            return Ok(PExpr::create_binary(
                s_expr.plan,
                left_child_expr,
                right_child_expr,
            ));
        }

        // Process children recursively
        let mut optimized_children = Vec::with_capacity(s_expr.arity());
        for child in std::mem::take(&mut s_expr.children) {
            let optimized_child =
                Self::remove_unused_ctes(Arc::unwrap_or_clone(child), referenced_ctes)?;
            optimized_children.push(Arc::new(optimized_child));
        }

        // Create new expression with optimized children
        Ok(s_expr.replace_children(optimized_children))
    }
}

#[async_trait::async_trait]
impl Optimizer<PExpr> for CleanupUnusedCTEOptimizer {
    fn name(&self) -> String {
        "CleanupUnusedCTEOptimizer".to_string()
    }

    async fn optimize(&mut self, s_expr: PExpr) -> Result<PExpr> {
        // Collect all referenced CTEs and their ref_count
        let referenced_ctes = Self::collect_referenced_ctes(&s_expr)?;

        // Remove unused CTEs and update ref_count
        Self::remove_unused_ctes(s_expr, &referenced_ctes)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;
    use crate::plans::DummyTableScan;
    use crate::plans::MaterializedCTE;
    use crate::plans::MaterializedCTERef;
    use crate::plans::PhysicalRelOperator;
    use crate::plans::Sequence;
    use crate::plans::UnionAll;

    fn dummy_scan() -> PExpr {
        PExpr::create_leaf(DummyTableScan::new())
    }

    fn cte_ref(cte_name: &str) -> PExpr {
        PExpr::create_leaf(PhysicalRelOperator::MaterializedCTERef(
            MaterializedCTERef {
                cte_name: cte_name.to_string(),
                output_columns: vec![],
                def: crate::optimizer::ir::SExpr::create_leaf(DummyTableScan::new()),
                column_mapping: HashMap::new(),
                stat_info: None,
                runtime_filters: vec![],
            },
        ))
    }

    fn union_all(left: PExpr, right: PExpr) -> PExpr {
        PExpr::create_binary(
            UnionAll {
                left_outputs: vec![],
                right_outputs: vec![],
                cte_scan_names: vec![],
                logical_recursive_cte_id: None,
                output_indexes: vec![],
            },
            Arc::new(left),
            Arc::new(right),
        )
    }

    fn materialized_cte_ref_count(s_expr: &PExpr, cte_name: &str) -> Option<usize> {
        if let PhysicalRelOperator::MaterializedCTE(cte) = s_expr.plan()
            && cte.cte_name == cte_name
        {
            return Some(cte.ref_count);
        }

        s_expr
            .children()
            .find_map(|child| materialized_cte_ref_count(child, cte_name))
    }

    #[test]
    fn test_cleanup_updates_nested_materialized_cte_ref_count() {
        let inner_producer = PExpr::create_unary(
            MaterializedCTE::new("inner".to_string(), None),
            Arc::new(dummy_scan()),
        );
        let outer_definition = PExpr::create_binary(
            Sequence,
            Arc::new(inner_producer),
            Arc::new(union_all(cte_ref("inner"), cte_ref("inner"))),
        );
        let outer_producer = PExpr::create_unary(
            MaterializedCTE::new("outer".to_string(), None),
            Arc::new(outer_definition),
        );
        let root = PExpr::create_binary(
            Sequence,
            Arc::new(outer_producer),
            Arc::new(cte_ref("outer")),
        );

        let referenced_ctes = CleanupUnusedCTEOptimizer::collect_referenced_ctes(&root).unwrap();
        let optimized =
            CleanupUnusedCTEOptimizer::remove_unused_ctes(root, &referenced_ctes).unwrap();

        assert_eq!(materialized_cte_ref_count(&optimized, "outer"), Some(1));
        assert_eq!(materialized_cte_ref_count(&optimized, "inner"), Some(2));
    }
}
