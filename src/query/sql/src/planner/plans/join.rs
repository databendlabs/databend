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

use std::fmt::Display;
use std::fmt::Formatter;
use std::sync::Arc;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::Expr;
use databend_common_expression::FunctionKind;
use databend_common_expression::conversion::classify_conversion;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::ColumnSet;
use crate::Symbol;
use crate::optimizer::cost::eval_bcast;
use crate::optimizer::cost::eval_bcast_with_required;
use crate::optimizer::ir::Distribution;
use crate::optimizer::ir::JoinStatsEstimator;
use crate::optimizer::ir::PhysicalProperty;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::RelationalProperty;
use crate::optimizer::ir::RequiredProperty;
use crate::optimizer::ir::Side;
use crate::optimizer::ir::StatContext;
use crate::optimizer::ir::StatInfo;
use crate::plans::JoinRuntimeFilter;
use crate::plans::Operator;
use crate::plans::PhysicalEquiKey;
use crate::plans::PhysicalOperator;
use crate::plans::RelOp;
use crate::plans::ScalarExpr;
use crate::plans::SpatialJoinCandidate;
use crate::plans::has_exact_equality;
use crate::plans::has_spatial_join_preconditions;
use crate::plans::is_spatial_join_shape;
use crate::plans::spatial_join_gate;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize)]
pub enum JoinType {
    Cross,
    Inner,
    InnerAny,
    Left,
    LeftAny,
    Right,
    RightAny,
    Full,
    LeftSemi,
    RightSemi,
    LeftAnti,
    RightAnti,
    /// Mark Join is a special case of join that is used to process Any subquery and correlated Exists subquery.
    /// Left Mark output build fields and marker
    /// Left Mark Join use subquery as probe(left) side, it's blocked at `mark_join_blocks`
    LeftMark,
    /// Right Mark output probe fields and marker
    /// Right Mark Join use subquery as build(right) side, it's executed by streaming.
    RightMark,
    /// Single Join is a special kind of join that is used to process correlated scalar subquery.
    LeftSingle,
    RightSingle,
    /// Asof Join special for  Speed ​​up timestamp join
    Asof,
    LeftAsof,
    RightAsof,
    FullAsof,
}

impl JoinType {
    pub fn opposite(&self) -> JoinType {
        match self {
            JoinType::Left => JoinType::Right,
            JoinType::LeftAny => JoinType::RightAny,
            JoinType::Right => JoinType::Left,
            JoinType::RightAny => JoinType::LeftAny,
            JoinType::LeftSingle => JoinType::RightSingle,
            JoinType::RightSingle => JoinType::LeftSingle,
            JoinType::LeftSemi => JoinType::RightSemi,
            JoinType::RightSemi => JoinType::LeftSemi,
            JoinType::LeftAnti => JoinType::RightAnti,
            JoinType::RightAnti => JoinType::LeftAnti,
            JoinType::LeftMark => JoinType::RightMark,
            JoinType::RightMark => JoinType::LeftMark,
            JoinType::RightAsof => JoinType::LeftAsof,
            JoinType::LeftAsof => JoinType::RightAsof,
            _ => *self,
        }
    }

    pub fn is_outer_join(&self) -> bool {
        matches!(
            self,
            JoinType::Left
                | JoinType::LeftAny
                | JoinType::Right
                | JoinType::RightAny
                | JoinType::Full
                | JoinType::LeftSingle
                | JoinType::RightSingle
                | JoinType::LeftAsof
                | JoinType::RightAsof
                | JoinType::FullAsof
        )
    }

    pub fn is_mark_join(&self) -> bool {
        matches!(self, JoinType::LeftMark | JoinType::RightMark)
    }

    pub fn is_any_join(&self) -> bool {
        matches!(
            self,
            JoinType::InnerAny | JoinType::LeftAny | JoinType::RightAny
        )
    }

    pub fn is_asof_join(&self) -> bool {
        matches!(
            self,
            JoinType::Asof | JoinType::LeftAsof | JoinType::RightAsof | JoinType::FullAsof
        )
    }

    /// Joins that behave like filters (no null preserving side) so
    /// equi-join conditions can be deduplicated safely.
    pub fn is_filtering_join(&self) -> bool {
        matches!(
            self,
            JoinType::Inner
                | JoinType::InnerAny
                | JoinType::LeftSemi
                | JoinType::RightSemi
                | JoinType::LeftAnti
                | JoinType::RightAnti
        )
    }
}

impl Display for JoinType {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            JoinType::Inner => {
                write!(f, "INNER")
            }
            JoinType::InnerAny => {
                write!(f, "INNER ANY")
            }
            JoinType::Left => {
                write!(f, "LEFT OUTER")
            }
            JoinType::LeftAny => {
                write!(f, "LEFT ANY")
            }
            JoinType::Right => {
                write!(f, "RIGHT OUTER")
            }
            JoinType::RightAny => {
                write!(f, "RIGHT ANY")
            }
            JoinType::Full => {
                write!(f, "FULL OUTER")
            }
            JoinType::LeftSemi => {
                write!(f, "LEFT SEMI")
            }
            JoinType::LeftAnti => {
                write!(f, "LEFT ANTI")
            }
            JoinType::RightSemi => {
                write!(f, "RIGHT SEMI")
            }
            JoinType::RightAnti => {
                write!(f, "RIGHT ANTI")
            }
            JoinType::Cross => {
                write!(f, "CROSS")
            }
            JoinType::LeftMark => {
                write!(f, "LEFT MARK")
            }
            JoinType::RightMark => {
                write!(f, "RIGHT MARK")
            }
            JoinType::LeftSingle => {
                write!(f, "LEFT SINGLE")
            }
            JoinType::RightSingle => {
                write!(f, "RIGHT SINGLE")
            }
            JoinType::Asof => {
                write!(f, "ASOF")
            }
            JoinType::LeftAsof => {
                write!(f, "LEFT ASOF")
            }
            JoinType::RightAsof => {
                write!(f, "RIGHT ASOF")
            }
            JoinType::FullAsof => {
                write!(f, "FULL ASOF")
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct HashJoinBuildCacheInfo {
    pub cache_idx: usize,
    pub columns: Vec<Symbol>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct JoinEquiCondition {
    pub left: ScalarExpr,
    pub right: ScalarExpr,
    // Used for "is (not) distinct from" and mark join
    pub is_null_equal: bool,
}

impl Side {
    pub fn join_condition(self, cond: &JoinEquiCondition) -> &ScalarExpr {
        match self {
            Side::Left => &cond.left,
            Side::Right => &cond.right,
        }
    }
}

impl JoinEquiCondition {
    pub fn new(left: ScalarExpr, right: ScalarExpr, is_null_equal: bool) -> Self {
        Self {
            left,
            right,
            is_null_equal,
        }
    }

    pub fn new_conditions(
        left: Vec<ScalarExpr>,
        right: Vec<ScalarExpr>,
        is_null_equal: Vec<usize>,
    ) -> Vec<JoinEquiCondition> {
        left.into_iter()
            .zip(right)
            .enumerate()
            .map(|(index, (left, right))| Self {
                left,
                right,
                is_null_equal: is_null_equal.contains(&index),
            })
            .collect()
    }
}

/// Join operator. We will choose hash join by default.
/// In the case that using hash join, the right child
/// is always the build side, and the left child is always
/// the probe side.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Join {
    pub equi_conditions: Vec<JoinEquiCondition>,
    pub non_equi_conditions: Vec<ScalarExpr>,
    pub join_type: JoinType,
    // marker_index is for MarkJoin only.
    pub marker_index: Option<Symbol>,
    pub from_correlated_subquery: bool,
    pub is_lateral: bool,
    // When left/right single join converted to inner join, record the original join type
    // and do some special processing during runtime.
    pub single_to_inner: Option<JoinType>,
    // Cache info for ExpressionScan.
    pub build_side_cache_info: Option<HashJoinBuildCacheInfo>,
    // Derived annotation. The canonical join condition remains
    // `non_equi_conditions`; this is finalized after logical rewrites.
    pub spatial_join: Option<Box<SpatialJoinCandidate>>,
    // Runtime filters built from the build side and applied to scans of the probe side.
    // A join rewrite that changes the build/probe sides must clear them.
    pub runtime_filters: Vec<JoinRuntimeFilter>,
}

impl Default for Join {
    fn default() -> Self {
        Self {
            equi_conditions: Vec::new(),
            non_equi_conditions: Vec::new(),
            join_type: JoinType::Cross,
            marker_index: None,
            from_correlated_subquery: false,
            is_lateral: false,
            single_to_inner: None,
            build_side_cache_info: None,
            spatial_join: None,
            runtime_filters: Vec::new(),
        }
    }
}

impl Join {
    pub fn used_columns(&self) -> Result<ColumnSet> {
        let mut used_columns = ColumnSet::new();
        for condition in &self.equi_conditions {
            condition.left.collect_used_columns(&mut used_columns);
            condition.right.collect_used_columns(&mut used_columns);
        }
        for condition in &self.non_equi_conditions {
            condition.collect_used_columns(&mut used_columns);
        }
        Ok(used_columns)
    }

    pub fn has_null_equi_condition(&self) -> bool {
        self.equi_conditions
            .iter()
            .any(|condition| condition.is_null_equal)
    }

    /// Whether a join condition may depend on other input rows. The join evaluates its
    /// conditions on its inputs, so removing input rows can then change the matches of the
    /// remaining rows.
    pub fn depends_on_other_rows(&self) -> bool {
        self.equi_conditions
            .iter()
            .flat_map(|condition| [&condition.left, &condition.right])
            .chain(self.non_equi_conditions.iter())
            .any(ScalarExpr::depends_on_other_rows)
    }

    fn nullable_mark_join_distributions(&self) -> Option<(Distribution, Distribution)> {
        if !self.join_type.is_mark_join()
            || self.equi_conditions.len() != 1
            || !self.has_null_equi_condition()
        {
            return None;
        }

        // LeftMark emits build rows; RightMark emits probe rows. Replicate only
        // the subquery, so each output row is marked once with global NULL knowledge.
        Some(match self.join_type {
            JoinType::LeftMark => (Distribution::Broadcast, Distribution::NonBroadcast),
            JoinType::RightMark => (Distribution::NonBroadcast, Distribution::Broadcast),
            _ => unreachable!(),
        })
    }

    pub fn derive_join_stats(
        &self,
        left_stat_info: Arc<StatInfo>,
        right_stat_info: Arc<StatInfo>,
        stat_ctx: &StatContext,
    ) -> Result<Arc<StatInfo>> {
        let mut estimator =
            JoinStatsEstimator::new(self.join_type, left_stat_info, right_stat_info);
        estimator.evaluate_join(self, stat_ctx)?;
        estimator.finish()
    }

    pub fn replace_column(&mut self, old: Symbol, new: Symbol) -> Result<()> {
        self.replace_columns(|column| Ok(if column == old { new } else { column }))
    }

    pub fn replace_columns<F>(&mut self, mut replace: F) -> Result<()>
    where F: FnMut(Symbol) -> Result<Symbol> {
        for condition in &mut self.equi_conditions {
            condition.left.replace_columns(&mut replace)?;
            condition.right.replace_columns(&mut replace)?;
        }

        for condition in &mut self.non_equi_conditions {
            condition.replace_columns(&mut replace)?;
        }

        if let Some(marker_index) = &mut self.marker_index {
            *marker_index = replace(*marker_index)?;
        }

        self.build_side_cache_info = None;
        self.spatial_join = None;

        Ok(())
    }

    pub fn has_subquery(&self) -> bool {
        self.equi_conditions
            .iter()
            .any(|condition| condition.left.has_subquery() || condition.right.has_subquery())
            || self
                .non_equi_conditions
                .iter()
                .any(|expr| expr.has_subquery())
    }

    fn spatial_join_candidate(&self, rel_expr: &RelExpr) -> Result<Option<SpatialJoinCandidate>> {
        if !has_spatial_join_preconditions(self) {
            return Ok(None);
        }

        let left_prop = rel_expr.derive_relational_prop_child(0)?;
        let right_prop = rel_expr.derive_relational_prop_child(1)?;
        Ok(spatial_join_gate(
            self,
            &left_prop.output_columns,
            &right_prop.output_columns,
        ))
    }

    fn can_use_distributed_spatial_join(
        &self,
        ctx: &dyn TableContext,
        rel_expr: &RelExpr,
    ) -> Result<bool> {
        Ok(ctx.get_settings().get_enable_spatial_join()?
            && !ctx.get_cluster().is_empty()
            && self.spatial_join_candidate(rel_expr)?.is_some())
    }

    fn supports_broadcast_build(&self, s: &databend_common_settings::Settings) -> Result<bool> {
        use JoinType::*;
        // Broadcasting the build side distributes the probe side across workers, which would
        // split a `RightSingle` scalar subquery and miss multi-row cardinality violations.
        if self.single_to_inner == Some(RightSingle) {
            return Ok(false);
        }
        match self.join_type {
            Full | LeftMark | RightSingle | InnerAny | LeftAny | RightAny | Asof | LeftAsof
            | RightAsof | FullAsof => Ok(false),
            Right | RightAnti | RightSemi => Ok(s.get_enable_experimental_new_join()?
                && !s.get_force_join_data_spill()?
                && !self.equi_conditions.is_empty()
                && self.single_to_inner.is_none()),
            _ => Ok(true),
        }
    }

    fn broadcast_probe_required_distribution(&self) -> Distribution {
        // For distributed broadcast RIGHT / RIGHT ANTI / RIGHT SEMI joins, require a
        // non-broadcast probe so replicated probes cannot duplicate matched rows N×.
        // Keep `Any` for other join types to preserve existing optimizer scope & memo costs.
        if matches!(
            self.join_type,
            JoinType::Right | JoinType::RightAnti | JoinType::RightSemi
        ) {
            Distribution::NonBroadcast
        } else {
            Distribution::Any
        }
    }

    pub fn derive_children_required_columns(
        &self,
        parent_required: &ColumnSet,
    ) -> (ColumnSet, ColumnSet) {
        let mut others = parent_required.clone();
        for condition in &self.non_equi_conditions {
            condition.collect_used_columns(&mut others);
        }
        if let Some(cache_info) = &self.build_side_cache_info {
            others.extend(cache_info.columns.iter().copied());
        }
        let mut left = others.clone();
        let mut right = others;
        for condition in &self.equi_conditions {
            condition.left.collect_used_columns(&mut left);
            condition.right.collect_used_columns(&mut right);
        }
        (left, right)
    }

    pub fn build_required_columns(&self, parent_required: &ColumnSet) -> ColumnSet {
        let mut required = parent_required.clone();
        for condition in &self.non_equi_conditions {
            condition.collect_used_columns(&mut required);
        }
        if let Some(cache_info) = &self.build_side_cache_info {
            required.extend(cache_info.columns.iter().copied());
        }
        for condition in &self.equi_conditions {
            condition.right.collect_used_columns(&mut required);
        }
        required
    }

    fn broadcast_build_is_preferred(
        &self,
        ctx: &dyn TableContext,
        rel_expr: &RelExpr,
        explicit_required: Option<&ColumnSet>,
    ) -> Result<bool> {
        let settings = ctx.get_settings();
        if settings.get_enforce_shuffle_join()? {
            return Ok(false);
        }
        if settings.get_enforce_broadcast_join()? {
            return Ok(true);
        }
        let (allowed, eff_rows) = eval_bcast_with_required(ctx, rel_expr, self, explicit_required)?;
        if !allowed {
            return Ok(false);
        }

        let stat_ctx = StatContext::new(ctx.get_function_context()?, &settings);
        let left_stat = rel_expr.derive_cardinality_child(0, &stat_ctx)?;
        let left_prop = rel_expr.derive_relational_prop_child(0)?;
        let right_stat = rel_expr.derive_cardinality_child(1, &stat_ctx)?;
        let right_prop = rel_expr.derive_relational_prop_child(1)?;
        let parent_req = explicit_required.or_else(|| match rel_expr {
            RelExpr::MExpr { expr, memo } | RelExpr::OptContext { expr, memo, .. } => memo
                .group(expr.group_index)
                .ok()
                .and_then(|g| g.required_columns.as_subset()),
            RelExpr::PExpr { .. } | RelExpr::SExpr { .. } => None,
        });
        let (left_req_cols, right_req_cols) = match parent_req {
            Some(req) => {
                let (mut lreq, mut rreq) = self.derive_children_required_columns(req);
                lreq.retain(|col| left_prop.output_columns.contains(col));
                rreq.retain(|col| right_prop.output_columns.contains(col));
                (Some(lreq), Some(rreq))
            }
            None => (None, None),
        };
        let summarize_child =
            |child_idx: usize| -> Arc<crate::optimizer::cost::row_width::SubtreeSummary> {
                match rel_expr {
                    RelExpr::PExpr { expr } => Arc::new(
                        expr.child(child_idx)
                            .ok()
                            .map(crate::optimizer::cost::row_width::summarize_p_expr)
                            .unwrap_or_default(),
                    ),
                    RelExpr::SExpr { expr } => Arc::new(
                        expr.child(child_idx)
                            .ok()
                            .map(crate::optimizer::cost::row_width::summarize_s_expr)
                            .unwrap_or_default(),
                    ),
                    RelExpr::MExpr { expr, memo } | RelExpr::OptContext { expr, memo, .. } => expr
                        .children
                        .get(child_idx)
                        .map(|&g| crate::optimizer::cost::row_width::summarize_memo_group(memo, g))
                        .unwrap_or_default(),
                }
            };
        let left_sum = summarize_child(0);
        let right_sum = summarize_child(1);
        let left_cols = left_req_cols.as_ref().unwrap_or(&left_prop.output_columns);
        let right_cols = right_req_cols
            .as_ref()
            .unwrap_or(&right_prop.output_columns);
        let left_width = crate::optimizer::cost::row_width::estimate_row_width(
            left_cols,
            Some(&left_stat),
            &left_sum,
        );
        let right_width = crate::optimizer::cost::row_width::estimate_row_width(
            right_cols,
            Some(&right_stat),
            &right_sum,
        );
        let left_factor = crate::optimizer::cost::row_width::row_width_factor(left_width.row_bytes);
        let right_factor =
            crate::optimizer::cost::row_width::row_width_factor(right_width.row_bytes);
        let left_cardinality = left_stat.cardinality;
        let broadcast_join_threshold = if settings.get_prefer_broadcast_join()? {
            ctx.get_cluster().nodes.len().saturating_sub(1) as f64
        } else {
            // Use a very large value to prevent broadcast join.
            1000.0
        };

        Ok(eff_rows * right_factor * broadcast_join_threshold < left_cardinality * left_factor)
    }
}

impl Operator for Join {
    fn rel_op(&self) -> RelOp {
        RelOp::Join
    }

    fn arity(&self) -> usize {
        2
    }

    fn scalar_expr_iter(&self) -> Box<dyn Iterator<Item = &ScalarExpr> + '_> {
        let iter = self.equi_conditions.iter().map(|condition| &condition.left);
        let iter = iter.chain(
            self.equi_conditions
                .iter()
                .map(|condition| &condition.right),
        );
        let iter = iter.chain(self.non_equi_conditions.iter());
        Box::new(iter)
    }

    fn derive_relational_prop(&self, rel_expr: &RelExpr) -> Result<Arc<RelationalProperty>> {
        let left_prop = rel_expr.derive_relational_prop_child(0)?;
        let right_prop = rel_expr.derive_relational_prop_child(1)?;
        let mut input_columns = left_prop.output_columns.clone();
        input_columns.extend(right_prop.output_columns.iter().copied());
        // Semi/anti joins only produce rows from the retained side. The other side is
        // available to join conditions, but not to operators above the join. A mark join
        // likewise only carries the side its marker is computed against plus the marker
        // itself, as `PhysicalHashJoin::create_output_schema` builds it.
        let mut output_columns = match self.join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => left_prop.output_columns.clone(),
            JoinType::RightSemi | JoinType::RightAnti => right_prop.output_columns.clone(),
            JoinType::LeftMark => right_prop.output_columns.clone(),
            JoinType::RightMark => left_prop.output_columns.clone(),
            _ => input_columns.clone(),
        };
        if self.join_type.is_mark_join()
            && let Some(mark_index) = self.marker_index
        {
            output_columns.insert(mark_index);
        }

        // Derive outer columns
        let mut outer_columns = left_prop.outer_columns.clone();
        outer_columns.extend(right_prop.outer_columns.iter().copied());

        for condition in &self.equi_conditions {
            condition.left.collect_used_columns(&mut outer_columns);
            condition.right.collect_used_columns(&mut outer_columns);
        }
        for condition in &self.non_equi_conditions {
            condition.collect_used_columns(&mut outer_columns);
        }
        // The discarded side of a semi/anti or mark join is local to its conditions and
        // its marker, not outer.
        outer_columns
            .retain(|column| !input_columns.contains(column) && !output_columns.contains(column));

        // Derive used columns
        let mut used_columns = self.used_columns()?;
        used_columns.extend(left_prop.used_columns.iter().copied());
        used_columns.extend(right_prop.used_columns.iter().copied());

        Ok(Arc::new(RelationalProperty {
            output_columns,
            outer_columns,
            used_columns,
            orderings: vec![],
            partition_orderings: None,
        }))
    }

    fn derive_stats(&self, rel_expr: &RelExpr, stat_ctx: &StatContext) -> Result<Arc<StatInfo>> {
        let left_stat_info = rel_expr.derive_cardinality_child(0, stat_ctx)?;
        let right_stat_info = rel_expr.derive_cardinality_child(1, stat_ctx)?;
        let stat_info = self.derive_join_stats(left_stat_info, right_stat_info, stat_ctx)?;
        Ok(stat_info)
    }
}

/// An executable join: the shared relation description and the keys execution reads.
///
/// `keys[i]` belongs to `join.equi_conditions[i]`. The keys are derived when the join is
/// implemented, so that the exchanges below the join and the hash join read the same keys. A
/// physical pass may then read a key from a column computed below the join, see
/// `MaterializeJoinKeysOptimizer`; the conditions keep the original expressions. Keeping the
/// keys outside `Join` prevents logical rewrites from handling execution keys.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PhysicalJoin {
    join: Join,
    keys: Vec<PhysicalEquiKey>,
}

impl PhysicalJoin {
    pub fn new(join: Join) -> Self {
        let keys = join
            .equi_conditions
            .iter()
            .zip(hash_join_shuffled_conditions(&join.equi_conditions))
            .map(|(condition, shuffled)| PhysicalEquiKey::new(condition, shuffled))
            .collect();
        Self { join, keys }
    }

    pub fn join(&self) -> &Join {
        &self.join
    }

    /// The keys of each equi condition, in the order of `join().equi_conditions`.
    pub fn keys(&self) -> &[PhysicalEquiKey] {
        &self.keys
    }

    /// The join and its keys, to replace the constants in both together.
    pub(crate) fn parts_mut(&mut self) -> (&mut Join, &mut [PhysicalEquiKey]) {
        (&mut self.join, &mut self.keys)
    }

    /// Read the key of condition `index` on `side` from `column`, see
    /// `PhysicalEquiKey::materialize`.
    pub(crate) fn materialize_key(&mut self, index: usize, side: Side, column: ScalarExpr) {
        self.keys[index].materialize(side, column);
    }

    /// Set the spatial join annotation, which does not affect the keys.
    pub fn set_spatial_join(&mut self, spatial_join: Option<Box<SpatialJoinCandidate>>) {
        self.join.spatial_join = spatial_join;
    }

    /// The columns each input must output: those of the hash keys on its side, and those the
    /// other join conditions, the build side cache and the parent read.
    pub fn derive_children_required_columns(
        &self,
        parent_required: &ColumnSet,
    ) -> (ColumnSet, ColumnSet) {
        let mut others = parent_required.clone();
        for condition in &self.join.non_equi_conditions {
            condition.collect_used_columns(&mut others);
        }
        if let Some(cache_info) = &self.join.build_side_cache_info {
            others.extend(cache_info.columns.iter().copied());
        }
        let mut left = others.clone();
        let mut right = others;
        for key in &self.keys {
            key.hash().probe.collect_used_columns(&mut left);
            key.hash().build.collect_used_columns(&mut right);
        }
        (left, right)
    }

    pub(crate) fn compute_required_prop_child_with_columns(
        &self,
        ctx: Arc<dyn TableContext>,
        rel_expr: &RelExpr,
        child_index: usize,
        required: &RequiredProperty,
        explicit_required: Option<&ColumnSet>,
    ) -> Result<RequiredProperty> {
        let mut required = required.clone();
        let probe_physical_prop = rel_expr.derive_physical_prop_child(0)?;
        let build_physical_prop = rel_expr.derive_physical_prop_child(1)?;

        // Spatial join (Cascades fallback path on a concrete `SExpr`): there is
        // no cost-based enumeration here, so single-select by broadcasting the
        // smaller input. This matches the physical builder, which also prefers
        // the smaller side as the R-tree build side. If either side is already
        // Serial, fall back to a Serial spatial join.
        if self
            .join
            .can_use_distributed_spatial_join(ctx.as_ref(), rel_expr)?
        {
            if probe_physical_prop.distribution == Distribution::Serial
                || build_physical_prop.distribution == Distribution::Serial
            {
                required.distribution = Distribution::Serial;
                return Ok(required);
            }

            let stat_ctx = StatContext::new(ctx.get_function_context()?, &ctx.get_settings());
            let left_cardinality = rel_expr.derive_cardinality_child(0, &stat_ctx)?.cardinality;
            let right_cardinality = rel_expr.derive_cardinality_child(1, &stat_ctx)?.cardinality;
            let broadcast_child = if left_cardinality <= right_cardinality {
                0
            } else {
                1
            };
            required.distribution = if child_index == broadcast_child {
                Distribution::Broadcast
            } else {
                Distribution::Any
            };
            return Ok(required);
        }

        // A Serial build can still be redistributed. Broadcasting a small build
        // keeps the probe distributed instead of propagating Serial to both sides.
        let has_only_non_equi_conditions =
            self.join.equi_conditions.is_empty() && !self.join.non_equi_conditions.is_empty();
        use JoinType::*;
        let non_equi_ok = matches!(
            self.join.join_type,
            Inner | Left | Cross | LeftSemi | LeftAnti
        );
        if ctx.get_cluster().nodes.len() > 1
            && build_physical_prop.distribution == Distribution::Serial
            && probe_physical_prop.distribution != Distribution::Serial
            && (self.join.nullable_mark_join_distributions().is_some()
                || probe_physical_prop.distribution != Distribution::Broadcast)
            && (!has_only_non_equi_conditions || non_equi_ok)
            && self.join.supports_broadcast_build(&ctx.get_settings())?
            && self
                .join
                .broadcast_build_is_preferred(ctx.as_ref(), rel_expr, explicit_required)?
        {
            required.distribution = if child_index == 1 {
                Distribution::Broadcast
            } else if let Some((probe_distribution, _)) =
                self.join.nullable_mark_join_distributions()
            {
                probe_distribution
            } else {
                self.join.broadcast_probe_required_distribution()
            };
            return Ok(required);
        }

        // If either side remains Serial or this is a non-equi join, use Serial distribution.
        if probe_physical_prop.distribution == Distribution::Serial
            || build_physical_prop.distribution == Distribution::Serial
            || (self.join.equi_conditions.is_empty() && !self.join.non_equi_conditions.is_empty())
        {
            // TODO(leiysky): we can enforce redistribution here
            required.distribution = Distribution::Serial;
            return Ok(required);
        }

        // Every worker must observe the complete nullable subquery, including NULL
        // and empty input. The output side needs no particular partitioning, but
        // must not be replicated. Keep the Serial fallback above unchanged.
        if let Some((left, right)) = self.join.nullable_mark_join_distributions() {
            required.distribution = if child_index == 0 { left } else { right };
            return Ok(required);
        }

        // Try to use broadcast join (never pair a Broadcast probe with a Broadcast build).
        if probe_physical_prop.distribution != Distribution::Broadcast
            && (self.join.supports_broadcast_build(&ctx.get_settings())?
                || self.join.join_type == JoinType::RightSingle)
            && self
                .join
                .broadcast_build_is_preferred(ctx.as_ref(), rel_expr, explicit_required)?
        {
            required.distribution = if child_index == 1 {
                Distribution::Broadcast
            } else {
                self.join.broadcast_probe_required_distribution()
            };
            return Ok(required);
        }

        // Otherwise, use the same paired hash keys as Cascades exploration.
        let (left, right) = self.shuffle_distributions();
        required.distribution = if child_index == 0 { left } else { right };

        Ok(required)
    }

    /// The hash distributions a shuffle join requires of its inputs.
    fn shuffle_distributions(&self) -> (Distribution, Distribution) {
        let shuffle_keys = || {
            self.keys
                .iter()
                .filter(|key| key.is_shuffled())
                .map(PhysicalEquiKey::shuffle)
        };
        (
            Distribution::GlobalHash(shuffle_keys().map(|keys| keys.probe.clone()).collect()),
            Distribution::GlobalHash(shuffle_keys().map(|keys| keys.build.clone()).collect()),
        )
    }
}

impl Operator for PhysicalJoin {
    fn rel_op(&self) -> RelOp {
        RelOp::Join
    }

    fn arity(&self) -> usize {
        2
    }

    fn scalar_expr_iter(&self) -> Box<dyn Iterator<Item = &ScalarExpr> + '_> {
        let keys = self
            .keys
            .iter()
            .flat_map(|key| [&key.hash().probe, &key.hash().build]);
        Box::new(self.join.scalar_expr_iter().chain(keys))
    }

    fn derive_relational_prop(&self, rel_expr: &RelExpr) -> Result<Arc<RelationalProperty>> {
        self.join.derive_relational_prop(rel_expr)
    }

    fn derive_stats(&self, rel_expr: &RelExpr, stat_ctx: &StatContext) -> Result<Arc<StatInfo>> {
        self.join.derive_stats(rel_expr, stat_ctx)
    }
}

impl PhysicalOperator for PhysicalJoin {
    fn derive_physical_prop(&self, rel_expr: &RelExpr) -> Result<PhysicalProperty> {
        let probe_prop = rel_expr.derive_physical_prop_child(0)?;
        let build_prop = rel_expr.derive_physical_prop_child(1)?;

        if probe_prop.distribution == Distribution::Serial
            || build_prop.distribution == Distribution::Serial
        {
            return Ok(PhysicalProperty {
                distribution: Distribution::Serial,
            });
        }

        if !matches!(self.join.join_type, JoinType::Inner | JoinType::Asof) {
            return Ok(PhysicalProperty {
                distribution: Distribution::Random,
            });
        }

        let spatial_join_candidate = self.join.spatial_join_candidate(rel_expr)?;

        match (&probe_prop.distribution, &build_prop.distribution) {
            (Distribution::Broadcast, _) if spatial_join_candidate.is_some() => {
                Ok(PhysicalProperty {
                    distribution: build_prop.distribution.clone(),
                })
            }

            // If any side of the join is Broadcast, pass through the other side.
            (_, Distribution::Broadcast) => Ok(PhysicalProperty {
                distribution: probe_prop.distribution.clone(),
            }),

            // If both sides of the join are Hash, pass through the probe side.
            // Although the build side is also Hash, it is more efficient to
            // utilize the distribution on the probe side.
            // As soon as we support subset property, we can pass through both sides.
            (Distribution::NodeToNodeHash(_), Distribution::NodeToNodeHash(_)) => {
                Ok(PhysicalProperty {
                    distribution: probe_prop.distribution.clone(),
                })
            }

            (Distribution::GlobalHash(_), Distribution::GlobalHash(_)) => Ok(PhysicalProperty {
                distribution: probe_prop.distribution.clone(),
            }),

            // Otherwise use random distribution.
            _ => Ok(PhysicalProperty {
                distribution: Distribution::Random,
            }),
        }
    }

    fn compute_required_prop_child(
        &self,
        ctx: Arc<dyn TableContext>,
        rel_expr: &RelExpr,
        child_index: usize,
        required: &RequiredProperty,
    ) -> Result<RequiredProperty> {
        self.compute_required_prop_child_with_columns(ctx, rel_expr, child_index, required, None)
    }

    fn compute_required_prop_children(
        &self,
        ctx: Arc<dyn TableContext>,
        rel_expr: &RelExpr,
        _required: &RequiredProperty,
    ) -> Result<Vec<Vec<RequiredProperty>>> {
        let mut children_required = vec![];

        // Spatial join: enumerate the broadcast alternatives and let the cost
        // model pick the cheaper build side (broadcasting the smaller input is
        // cheaper). The physical builder reads the materialized exchange to
        // decide which side actually builds the R-tree, so we do not pick a
        // build side here, and we must not peek at child physical properties
        // (they are not available during Cascades exploration).
        //
        // Use `is_spatial_join_shape` (shape-only check) instead of the full
        // `can_use_distributed_spatial_join` because `derive_relational_prop_child`
        // on an MExpr returns the current group's properties, not the child
        // group's. Final column-side validation happens after Cascades in
        // `FinalizeSpatialJoinOptimizer` which sets `join.spatial_join`; the
        // physical builder only constructs a spatial join when that field is set.
        if ctx.get_settings().get_enable_spatial_join()?
            && !ctx.get_cluster().is_empty()
            && is_spatial_join_shape(&self.join)
        {
            return Ok(vec![
                vec![
                    RequiredProperty {
                        distribution: Distribution::Broadcast,
                    },
                    RequiredProperty {
                        distribution: Distribution::Any,
                    },
                ],
                vec![
                    RequiredProperty {
                        distribution: Distribution::Any,
                    },
                    RequiredProperty {
                        distribution: Distribution::Broadcast,
                    },
                ],
                vec![
                    RequiredProperty {
                        distribution: Distribution::Serial,
                    },
                    RequiredProperty {
                        distribution: Distribution::Serial,
                    },
                ],
            ]);
        }

        if let Some((left, right)) = self.join.nullable_mark_join_distributions() {
            return Ok(vec![vec![
                RequiredProperty { distribution: left },
                RequiredProperty {
                    distribution: right,
                },
            ]]);
        }

        let settings = ctx.get_settings();
        if !matches!(self.join.join_type, JoinType::Cross)
            && !settings.get_enforce_broadcast_join()?
        {
            // (Hash, Hash): omit only paired, covered derived keys.
            if !self.join.equi_conditions.is_empty() {
                let (left, right) = self.shuffle_distributions();
                children_required.push(vec![
                    RequiredProperty { distribution: left },
                    RequiredProperty {
                        distribution: right,
                    },
                ]);
            }
        }

        if self.join.supports_broadcast_build(&settings)?
            && !settings.get_enforce_shuffle_join()?
            && (settings.get_enforce_broadcast_join()?
                || eval_bcast(ctx.as_ref(), rel_expr, &self.join)?.0)
        {
            let left_distribution = self.join.broadcast_probe_required_distribution();
            let right_distribution = Distribution::Broadcast;
            children_required.push(vec![
                RequiredProperty {
                    distribution: left_distribution,
                },
                RequiredProperty {
                    distribution: right_distribution,
                },
            ]);
        }

        if children_required.is_empty() {
            // (Serial, Serial)
            children_required.push(vec![
                RequiredProperty {
                    distribution: Distribution::Serial,
                },
                RequiredProperty {
                    distribution: Distribution::Serial,
                },
            ]);
        }

        Ok(children_required)
    }
}

/// Whether the inputs of a shuffle join are hash-partitioned by each condition. Select condition
/// pairs, never independent left/right subsets. Join predicates are unchanged.
fn hash_join_shuffled_conditions(conditions: &[JoinEquiCondition]) -> Vec<bool> {
    let direct = conditions
        .iter()
        .filter(|condition| {
            matches!(
                (&condition.left, &condition.right),
                (ScalarExpr::BoundColumnRef(left), ScalarExpr::BoundColumnRef(right))
                    if left.column.data_type == right.column.data_type
                        && has_exact_equality(&left.column.data_type)
            )
        })
        .collect::<Vec<_>>();
    let mut retained = vec![true; conditions.len()];
    let mut remaining = conditions.len();
    for (index, condition) in conditions.iter().enumerate() {
        // Keep the existing multi-key protection against skew, even if all extra keys depend
        // on one direct key. Retain original condition order on both sides.
        if remaining <= 2 {
            break;
        }
        if derived_shuffle_key_is_covered(&condition.left, &direct, Side::Left)
            && derived_shuffle_key_is_covered(&condition.right, &direct, Side::Right)
        {
            retained[index] = false;
            remaining -= 1;
        }
    }
    retained
}

fn derived_shuffle_key_is_covered(
    scalar: &ScalarExpr,
    direct: &[&JoinEquiCondition],
    side: Side,
) -> bool {
    if direct.is_empty()
        || matches!(scalar, ScalarExpr::BoundColumnRef(_))
        || scalar.used_columns().len() != 1
        || !shuffle_key_casts_are_safe(scalar)
    {
        return false;
    }
    // Resolve overloads, including implicit casts, to inspect function-context dependencies.
    // Failure to resolve an expression is not evidence that its shuffle key is redundant.
    scalar
        .as_expr_with(&|col| col.index)
        .is_ok_and(|expr| shuffle_expr_is_covered(&expr, direct, side))
}

fn shuffle_key_casts_are_safe(expr: &ScalarExpr) -> bool {
    match expr {
        ScalarExpr::BoundColumnRef(_)
        | ScalarExpr::ConstantExpr(_)
        | ScalarExpr::TypedConstantExpr(_, _) => true,
        ScalarExpr::CastExpr(cast) => {
            shuffle_cast_is_safe(&cast.argument.data_type(), &cast.target_type, cast.is_try)
                && shuffle_key_casts_are_safe(&cast.argument)
        }
        ScalarExpr::FunctionCall(function) => {
            function.arguments.iter().all(shuffle_key_casts_are_safe)
        }
        // Do not infer dependencies through UDFs, subqueries, lambdas, aggregates or windows.
        _ => false,
    }
}

// Only identity/nullability changes and lossless integer widening are context independent here.
// Other casts (including temporal, string parsing and decimal rounding) keep their shuffle key.
fn shuffle_cast_is_safe(source: &DataType, target: &DataType, is_try: bool) -> bool {
    !is_try
        && has_exact_equality(target)
        && classify_conversion(source, target).is_lossless_injective()
        && (source.remove_nullable() == target.remove_nullable()
            || matches!(
                (source.remove_nullable(), target.remove_nullable()),
                (DataType::Number(source), DataType::Number(target))
                    if source.is_integer() && target.is_integer()
            ))
}

fn shuffle_expr_is_covered(expr: &Expr<Symbol>, direct: &[&JoinEquiCondition], side: Side) -> bool {
    match expr {
        Expr::Constant(_) => true,
        Expr::ColumnRef(column) => direct.iter().any(|condition| {
            matches!(
                side.join_condition(condition),
                ScalarExpr::BoundColumnRef(key)
                    if key.column.index == column.id && *key.column.data_type == column.data_type
            )
        }),
        Expr::Cast(cast) => {
            shuffle_cast_is_safe(cast.expr.data_type(), &cast.dest_type, cast.is_try)
                && shuffle_expr_is_covered(&cast.expr, direct, side)
        }
        Expr::FunctionCall(function) => {
            BUILTIN_FUNCTIONS
                .get_property(&function.function.signature.name)
                .is_some_and(|property| {
                    property.kind == FunctionKind::Scalar && !property.non_deterministic
                })
                && !BUILTIN_FUNCTIONS.is_context_dependent(&function.id)
                && function
                    .args
                    .iter()
                    .all(|arg| shuffle_expr_is_covered(arg, direct, side))
        }
        Expr::LambdaFunctionCall(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::Visibility;
    use crate::optimizer::ir::PExpr;
    use crate::optimizer::ir::SExpr;
    use crate::plans::BoundColumnRef;
    use crate::plans::Exchange;
    use crate::plans::FunctionCall;
    use crate::plans::Scan;

    fn column(index: usize, data_type: DataType) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                format!("c{index}"),
                Symbol::new(index),
                Box::new(data_type),
                Visibility::Visible,
            )
            .build(),
        })
    }

    fn function_call(
        func_name: &str,
        arguments: Vec<ScalarExpr>,
        return_type: DataType,
    ) -> ScalarExpr {
        let call = FunctionCall::new(None, func_name, vec![], arguments).unwrap();
        assert_eq!(*call.return_type, return_type);
        ScalarExpr::FunctionCall(call)
    }

    fn column_set(indices: &[usize]) -> ColumnSet {
        indices.iter().copied().map(Symbol::new).collect()
    }

    fn exchanged_scan(exchange: Exchange, columns: &[usize]) -> PExpr {
        PExpr::create_unary(
            exchange,
            PExpr::create_leaf(Scan {
                columns: column_set(columns),
                ..Default::default()
            }),
        )
    }

    #[test]
    fn test_spatial_join_left_broadcast_preserves_right_distribution() -> Result<()> {
        let right_distribution =
            Distribution::GlobalHash(vec![column(2, DataType::Number(NumberDataType::Int32))]);
        let join = Join {
            non_equi_conditions: vec![function_call(
                "st_intersects",
                vec![column(0, DataType::Geometry), column(1, DataType::Geometry)],
                DataType::Boolean,
            )],
            join_type: JoinType::Inner,
            ..Default::default()
        };
        let p_expr = PExpr::create_binary(
            PhysicalJoin::new(join),
            exchanged_scan(Exchange::Broadcast, &[0]),
            exchanged_scan(
                Exchange::GlobalHash(vec![column(2, DataType::Number(NumberDataType::Int32))]),
                &[1, 2],
            ),
        );
        let physical_prop = RelExpr::with_p_expr(&p_expr).derive_physical_prop()?;

        assert_eq!(physical_prop.distribution, right_distribution);
        Ok(())
    }

    #[test]
    fn test_non_equi_join_predicate_tracks_outer_columns() -> Result<()> {
        let join = Join {
            // `#2 = #0`, where #0 comes from an enclosing query block.
            non_equi_conditions: vec![function_call(
                "eq",
                vec![
                    column(2, DataType::Number(NumberDataType::Int32)),
                    column(0, DataType::Number(NumberDataType::Int32)),
                ],
                DataType::Boolean,
            )],
            join_type: JoinType::Inner,
            ..Default::default()
        };
        let s_expr = SExpr::create_binary(
            join,
            SExpr::create_leaf(Scan {
                columns: column_set(&[2]),
                ..Default::default()
            }),
            SExpr::create_leaf(Scan {
                columns: column_set(&[4]),
                ..Default::default()
            }),
        );

        let prop = RelExpr::with_s_expr(&s_expr).derive_relational_prop()?;

        assert_eq!(prop.outer_columns, column_set(&[0]));
        Ok(())
    }

    #[test]
    fn test_spatial_join_same_side_predicate_does_not_preserve_left_broadcast() -> Result<()> {
        let join = Join {
            non_equi_conditions: vec![function_call(
                "st_intersects",
                vec![column(0, DataType::Geometry), column(1, DataType::Geometry)],
                DataType::Boolean,
            )],
            join_type: JoinType::Inner,
            ..Default::default()
        };
        let p_expr = PExpr::create_binary(
            PhysicalJoin::new(join),
            exchanged_scan(Exchange::Broadcast, &[0, 1]),
            exchanged_scan(
                Exchange::GlobalHash(vec![column(2, DataType::Number(NumberDataType::Int32))]),
                &[2],
            ),
        );
        let physical_prop = RelExpr::with_p_expr(&p_expr).derive_physical_prop()?;

        assert_eq!(physical_prop.distribution, Distribution::Random);
        Ok(())
    }
}
