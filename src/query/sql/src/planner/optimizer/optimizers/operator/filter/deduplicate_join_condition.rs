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
use databend_common_expression::conversion::common_super_type_with_conversion;

use crate::ScalarExpr;
use crate::optimizer::Optimizer;
use crate::optimizer::ir::SExpr;
use crate::plans::JoinEquiCondition;
use crate::plans::JoinType;
use crate::plans::RelOperator;

// The DeduplicateJoinConditionOptimizer uses the Union-Find algorithm to remove duplicate join conditions.
// For example: SELECT * FROM t1, t2, t3 WHERE t1.id = t2.id AND t2.id = t3.id AND t3.id = t1.id
//
// Initial join tree:
//    Join [t2.id = t3.id, t3.id = t1.id]
//    /  \
//   t3   \
//       Join [t1.id = t2.id]
//       /  \
//      t1  t2
//
// How Union-Find works:
//
// 1. Initial state:
//    Each column is its own group representative:
//    column_group = {} (empty, each column points to itself by default)
//
// 2. Process condition "t1.id = t2.id":
//    - find(t1.id) returns t1.id (its own group)
//    - find(t2.id) returns t2.id (its own group)
//    - Different groups, so union(t1.id, t2.id) merges them
//    - column_group = {t2.id → t1.id} (t2.id now belongs to t1.id's group)
//    - Keep this condition
//
// 3. Process condition "t2.id = t3.id":
//    - find(t2.id) returns t1.id (follows column_group[t2.id])
//    - find(t3.id) returns t3.id (its own group)
//    - Different groups, so union(t1.id, t3.id) merges them
//    - column_group = {t2.id → t1.id, t3.id → t1.id} (t3.id now belongs to t1.id's group)
//    - Keep this condition
//
// 4. Process condition "t3.id = t1.id":
//    - find(t3.id) returns t1.id (follows column_group[t3.id])
//    - find(t1.id) returns t1.id (its own group)
//    - Same group! This means the condition is redundant
//    - Skip this condition
//
// Final state:
//    column_group = {t2.id → t1.id, t3.id → t1.id}
//    All three columns are in the same group with t1.id as the representative
//
// Final join tree after optimization:
//    Join [t2.id = t3.id]
//    /  \
//   t3   \
//       Join [t1.id = t2.id]
//       /  \
//      t1  t2
//
// NULL-safe conditions (`IS NOT DISTINCT FROM`) accept a pair of NULLs that `=` rejects. So `=`
// implies the NULL-safe condition, but not the reverse, and they are tracked in separate groups:
// - `equal_group` merges the sides of `=` conditions only. It decides whether `=` is redundant.
// - `null_safe_group` merges the sides of all conditions that compare the values themselves. It
//   decides whether a NULL-safe condition is redundant. A lossy comparison is left out: the
//   strings '1' and '1.0' both equal the number 1, but not each other.
//
#[derive(Clone)]
pub struct DeduplicateJoinConditionOptimizer {
    /// Maps scalar expressions to unique indices
    expr_to_index: HashMap<ScalarExpr, usize>,
    /// Columns that are equal and not NULL
    equal_group: ColumnGroup,
    /// Columns that are equal or all NULL
    null_safe_group: ColumnGroup,
    /// Next available index
    next_index: usize,
}

impl Default for DeduplicateJoinConditionOptimizer {
    fn default() -> Self {
        Self::new()
    }
}

impl DeduplicateJoinConditionOptimizer {
    pub fn new() -> Self {
        Self {
            expr_to_index: HashMap::new(),
            equal_group: ColumnGroup::default(),
            null_safe_group: ColumnGroup::default(),
            next_index: 0,
        }
    }

    pub fn optimize_sync(&mut self, s_expr: SExpr) -> Result<SExpr> {
        self.deduplicate(s_expr)
    }

    #[recursive::recursive]
    pub fn deduplicate(&mut self, s_expr: SExpr) -> Result<SExpr> {
        if let RelOperator::Join(join) = s_expr.plan.as_ref()
            && join.join_type.is_filtering_join()
        {
            self.optimize_filtering_join(s_expr)
        } else {
            self.deduplicate_children(s_expr)
        }
    }

    /// Optimize filtering joins (inner/semi/anti) by removing redundant equi-conditions
    fn optimize_filtering_join(&mut self, mut s_expr: SExpr) -> Result<SExpr> {
        // Recursively optimize left and right subtrees
        assert_eq!(s_expr.children.len(), 2);
        let right = self.deduplicate(Arc::unwrap_or_clone(s_expr.children.pop().unwrap()))?;
        let left = self.deduplicate(Arc::unwrap_or_clone(s_expr.children.pop().unwrap()))?;

        let RelOperator::Join(join) = Arc::make_mut(&mut s_expr.plan) else {
            unreachable!()
        };
        debug_assert!(join.join_type.is_filtering_join());
        let condition_count = join.equi_conditions.len();
        let mut non_redundant_conditions = Vec::with_capacity(condition_count);
        // Anti / Semi joins should not contribute new equivalence to ancestor nodes.
        let snapshot = if matches!(
            join.join_type,
            JoinType::LeftAnti | JoinType::RightAnti | JoinType::LeftSemi | JoinType::RightSemi
        ) {
            Some(self.clone())
        } else {
            None
        };

        // Check each equi-join condition
        for condition in std::mem::take(&mut join.equi_conditions) {
            let left_idx = self.get_or_create_index(&condition.left);
            let right_idx = self.get_or_create_index(&condition.right);

            // If columns are already in the same group, the condition is redundant and can be
            // skipped. Otherwise, merge the two groups.
            let is_new_null_safe =
                !compares_values(&condition) || self.null_safe_group.union(left_idx, right_idx);
            let is_new = if condition.is_null_equal {
                is_new_null_safe
            } else {
                self.equal_group.union(left_idx, right_idx)
            };
            if is_new {
                non_redundant_conditions.push(condition);
            }
        }

        // Update join conditions if any were removed
        debug_assert!(non_redundant_conditions.len() <= condition_count);
        join.equi_conditions = non_redundant_conditions;

        // Restore union-find state for anti joins to avoid leaking equivalence upward.
        if let Some(snapshot) = snapshot {
            *self = snapshot;
        }

        // Create new expression
        Ok(s_expr.replace_children(vec![Arc::new(left), Arc::new(right)]))
    }

    /// Recursively process children nodes
    fn deduplicate_children(&mut self, mut s_expr: SExpr) -> Result<SExpr> {
        let mut children = Vec::with_capacity(s_expr.children.len());
        for child in std::mem::take(&mut s_expr.children) {
            let optimized_child = self.deduplicate(Arc::unwrap_or_clone(child))?;
            children.push(Arc::new(optimized_child));
        }

        Ok(s_expr.replace_children(children))
    }

    /// Get index for expression, creating a new one if it doesn't exist
    fn get_or_create_index(&mut self, expr: &ScalarExpr) -> usize {
        if let Some(&idx) = self.expr_to_index.get(expr) {
            return idx;
        }

        let idx = self.next_index;
        self.expr_to_index.insert(expr.clone(), idx);
        self.next_index += 1;
        idx
    }
}

/// Whether the casts of a comparison keep distinct values distinct on both sides.
fn compares_values(condition: &JoinEquiCondition) -> bool {
    common_super_type_with_conversion(
        condition.left.data_type().as_ref(),
        condition.right.data_type().as_ref(),
    )
    .is_some_and(|conversion| conversion.is_safe_for_equality_inference())
}

/// Union-Find over column indices
#[derive(Clone, Default)]
struct ColumnGroup {
    /// Maps each column index to its group representative index
    /// If column_group[x] = x, then x is a group representative
    /// Otherwise, column_group[x] points to another column in the same group
    column_group: HashMap<usize, usize>,
}

impl ColumnGroup {
    /// Find the group representative for a column
    ///
    /// This function follows the chain of group pointers until it finds the
    /// representative (root) of the group. It also performs path compression,
    /// which makes future lookups faster by pointing all nodes directly to the root.
    ///
    /// For example, if we have:
    ///   column_group = {t2.id → t1.id, t3.id → t2.id}
    /// Then find(t3.id) would:
    ///   1. Look up column_group[t3.id] = t2.id
    ///   2. Look up column_group[t2.id] = t1.id
    ///   3. Look up column_group[t1.id] (not found, so t1.id is its own representative)
    ///   4. Update column_group[t3.id] = t1.id (path compression)
    ///   5. Return t1.id as the group representative
    fn find(&mut self, idx: usize) -> usize {
        // Get a copy of the group index to avoid multiple mutable borrows
        let group_idx = *self.column_group.entry(idx).or_insert(idx);

        if group_idx != idx {
            // Not a root node, recursively find the group representative
            let root = self.find(group_idx);
            // Path compression: point directly to the root
            self.column_group.insert(idx, root);
            root
        } else {
            // This is a root node (its own representative)
            idx
        }
    }

    /// Merge the groups of two columns by making one representative the parent of the other.
    /// Return false if they were in the same group already.
    ///
    /// For example, if we have:
    ///   column_group = {t2.id → t1.id} (t2.id belongs to t1.id's group)
    ///   column_group = {t4.id → t3.id} (t4.id belongs to t3.id's group)
    /// Then union(t2.id, t4.id) would:
    ///   1. Set column_group[t3.id] = t1.id
    ///   2. Result in column_group = {t2.id → t1.id, t3.id → t1.id, t4.id → t3.id}
    ///   3. After path compression, it would become: {t2.id → t1.id, t3.id → t1.id, t4.id → t1.id}
    fn union(&mut self, idx1: usize, idx2: usize) -> bool {
        let (group1, group2) = (self.find(idx1), self.find(idx2));
        if group1 == group2 {
            return false;
        }
        self.column_group.insert(group2, group1);
        true
    }
}

#[async_trait::async_trait]
impl Optimizer for DeduplicateJoinConditionOptimizer {
    fn name(&self) -> String {
        "DeduplicateJoinConditionOptimizer".to_string()
    }

    async fn optimize(&mut self, s_expr: SExpr) -> Result<SExpr> {
        self.optimize_sync(s_expr)
    }
}
