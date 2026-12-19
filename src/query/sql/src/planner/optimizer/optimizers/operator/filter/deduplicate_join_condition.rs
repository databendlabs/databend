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

use databend_common_exception::Result;

use crate::ScalarExpr;
use crate::optimizer::Optimizer;
use crate::optimizer::ir::ExprVisitor;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::VisitAction;
use crate::plans::Join;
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
pub struct DeduplicateJoinConditionOptimizer {
    /// Maps scalar expressions to unique indices
    expr_to_index: HashMap<ScalarExpr, usize>,
    /// Maps each column index to its group representative index
    /// If column_group[x] = x, then x is a group representative
    /// Otherwise, column_group[x] points to another column in the same group
    column_group: HashMap<usize, usize>,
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
            column_group: HashMap::new(),
            next_index: 0,
        }
    }

    pub fn optimize_sync(&mut self, s_expr: SExpr) -> Result<SExpr> {
        Ok(s_expr.accept(self)?.unwrap_or(s_expr))
    }

    /// Optimize filtering joins (inner/semi/anti) by removing redundant equi-conditions.
    /// Runs after both inputs are visited, so their equivalences are already recorded.
    /// Returns `None` if no condition is redundant.
    fn optimize_filtering_join(&mut self, s_expr: &SExpr, join: &Join) -> Result<Option<SExpr>> {
        let condition_count = join.equi_conditions.len();
        let mut keep = Vec::with_capacity(condition_count);
        // Anti / Semi joins should not contribute new equivalence to ancestor nodes.
        let snapshot = if matches!(
            join.join_type,
            JoinType::LeftAnti | JoinType::RightAnti | JoinType::LeftSemi | JoinType::RightSemi
        ) {
            Some(self.snapshot())
        } else {
            None
        };

        // Check each equi-join condition
        for condition in join.equi_conditions.iter() {
            let left_idx = self.get_or_create_index(&condition.left);
            let right_idx = self.get_or_create_index(&condition.right);

            // Find the group representatives for both columns
            let left_group = self.find(left_idx);
            let right_group = self.find(right_idx);

            // If columns are not in the same group, this condition is not redundant
            let is_redundant = left_group == right_group;
            if !is_redundant {
                // Merge the two groups
                self.union(left_group, right_group);
            }
            // If already in the same group, the condition is redundant and can be skipped
            keep.push(!is_redundant);
        }

        // Restore union-find state for anti joins to avoid leaking equivalence upward.
        if let Some(snapshot) = snapshot {
            self.restore(snapshot);
        }

        if keep.iter().all(|keep| *keep) {
            return Ok(None);
        }
        let mut join = join.clone();
        join.equi_conditions = std::mem::take(&mut join.equi_conditions)
            .into_iter()
            .zip(keep)
            .filter_map(|(condition, keep)| keep.then_some(condition))
            .collect();
        Ok(Some(s_expr.replace_plan(join)))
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

    /// Union-Find: Find the group representative for a column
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

    /// Union-Find: Merge two groups by making one representative the parent of the other
    ///
    /// After union(a, b), columns in group b will have a as their representative.
    /// This effectively merges the equivalence groups.
    ///
    /// For example, if we have:
    ///   column_group = {t2.id → t1.id} (t2.id belongs to t1.id's group)
    ///   column_group = {t4.id → t3.id} (t4.id belongs to t3.id's group)
    /// Then union(t1.id, t3.id) would:
    ///   1. Set column_group[t3.id] = t1.id
    ///   2. Result in column_group = {t2.id → t1.id, t3.id → t1.id, t4.id → t3.id}
    ///   3. After path compression, it would become: {t2.id → t1.id, t3.id → t1.id, t4.id → t1.id}
    fn union(&mut self, idx1: usize, idx2: usize) {
        self.column_group.insert(idx2, idx1);
    }

    /// Snapshot the current union-find state so we can rollback after
    /// optimizing an anti join.
    fn snapshot(&self) -> UfSnapshot {
        UfSnapshot {
            expr_to_index: self.expr_to_index.clone(),
            column_group: self.column_group.clone(),
            next_index: self.next_index,
        }
    }

    fn restore(&mut self, snapshot: UfSnapshot) {
        self.expr_to_index = snapshot.expr_to_index;
        self.column_group = snapshot.column_group;
        self.next_index = snapshot.next_index;
    }
}

impl ExprVisitor for DeduplicateJoinConditionOptimizer {
    fn visit(&mut self, _: &SExpr) -> Result<VisitAction> {
        Ok(VisitAction::Continue)
    }

    fn post_visit(&mut self, s_expr: &SExpr) -> Result<VisitAction> {
        if let RelOperator::Join(join) = s_expr.plan()
            && join.join_type.is_filtering_join()
            && let Some(rewritten) = self.optimize_filtering_join(s_expr, join)?
        {
            return Ok(VisitAction::Replace(rewritten));
        }
        Ok(VisitAction::Continue)
    }
}

struct UfSnapshot {
    expr_to_index: HashMap<ScalarExpr, usize>,
    column_group: HashMap<usize, usize>,
    next_index: usize,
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
