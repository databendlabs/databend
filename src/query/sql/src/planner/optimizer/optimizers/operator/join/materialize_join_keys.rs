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

use databend_common_exception::Result;
use databend_common_expression::types::DataType;

use crate::ColumnBindingBuilder;
use crate::Visibility;
use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::ExprVisitor;
use crate::optimizer::ir::PExpr;
use crate::optimizer::ir::Physical;
use crate::optimizer::ir::Side;
use crate::optimizer::ir::VisitAction;
use crate::plans::BoundColumnRef;
use crate::plans::EvalScalar;
use crate::plans::Exchange;
use crate::plans::JoinKeyType;
use crate::plans::PhysicalJoin;
use crate::plans::PhysicalRelOperator;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;

/// The evaluation cost from which a key evaluated by both a shuffle and its hash join is
/// computed once below the shuffle, see `evaluation_cost`.
const MATERIALIZE_COST: u32 = 3;

/// Compute a join key once when both the exchange below a shuffle join and the hash join
/// evaluate it.
///
/// A shuffle join partitions each input by its keys cast to the type they are compared as, and
/// the hash join casts the same keys again. When a key is costly to evaluate and its value is
/// narrow, an `EvalScalar` below the exchange computes it into a column that the exchange
/// partitions by and the hash join compares. The join conditions keep the original
/// expressions, which statistics and runtime filters read.
pub struct MaterializeJoinKeysOptimizer {
    ctx: Arc<OptimizerContext>,
}

impl MaterializeJoinKeysOptimizer {
    pub fn new(ctx: Arc<OptimizerContext>) -> Self {
        Self { ctx }
    }

    pub fn optimize_sync(&mut self, s_expr: PExpr) -> Result<PExpr> {
        if !self.ctx.get_enable_distributed_optimization() {
            return Ok(s_expr);
        }
        Ok(s_expr.accept(self)?.unwrap_or(s_expr))
    }

    /// `s_expr` with its keys computed below the exchanges, or `None` if no key is.
    fn materialize_join(&self, s_expr: &PExpr, join: &PhysicalJoin) -> Result<Option<PExpr>> {
        let (probe, build) = (s_expr.left_child(), s_expr.right_child());
        let (Some(probe_keys), Some(build_keys)) = (hash_keys(probe), hash_keys(build)) else {
            return Ok(None);
        };
        // Only exchanges that partition by the shuffle keys of this join, in the same order,
        // evaluate the keys the hash join compares.
        let shuffled = join
            .keys()
            .iter()
            .enumerate()
            .filter(|(_, key)| key.is_shuffled())
            .collect::<Vec<_>>();
        if shuffled.len() != probe_keys.len()
            || !shuffled.iter().zip(probe_keys.iter().zip(build_keys)).all(
                |((_, key), (probe_key, build_key))| {
                    key.shuffle().probe == *probe_key && key.shuffle().build == *build_key
                },
            )
        {
            return Ok(None);
        }

        let mut materialized = join.clone();
        let mut sides = [
            MaterializedSide::new(probe_keys),
            MaterializedSide::new(build_keys),
        ];
        for (position, (index, key)) in shuffled.into_iter().enumerate() {
            let condition = &join.join().equi_conditions[index];
            // The hash join compares the canonical keys; share only keys it computes from the
            // condition as written.
            if condition.canonical_keys() != (&condition.left, &condition.right) {
                continue;
            }
            for (side, other) in [
                (Side::Left, &condition.right),
                (Side::Right, &condition.left),
            ] {
                let shuffle_key = match side {
                    Side::Left => &key.shuffle().probe,
                    Side::Right => &key.shuffle().build,
                };
                if !worth_materializing(shuffle_key, other) {
                    continue;
                }
                let data_type = shuffle_key.data_type().into_owned();
                let column_index = self
                    .ctx
                    .get_metadata()
                    .write()
                    .add_derived_column("_join_key".to_string(), data_type.clone());
                let column = ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        "_join_key".to_string(),
                        column_index,
                        Box::new(data_type),
                        Visibility::Visible,
                    )
                    .build(),
                });
                let materialized_side = match side {
                    Side::Left => &mut sides[0],
                    Side::Right => &mut sides[1],
                };
                materialized_side.items.push(ScalarItem {
                    scalar: shuffle_key.clone(),
                    index: column_index,
                });
                materialized_side.keys[position] = column.clone();
                materialized.materialize_key(index, side, column);
            }
        }
        if sides.iter().all(|side| side.items.is_empty()) {
            return Ok(None);
        }

        let [probe_side, build_side] = sides;
        Ok(Some(s_expr.replace_plan(materialized).replace_children([
            probe_side.apply(s_expr.left_child_arc())?,
            build_side.apply(s_expr.right_child_arc())?,
        ])))
    }
}

impl ExprVisitor<Physical> for MaterializeJoinKeysOptimizer {
    fn visit(&mut self, _: &PExpr) -> Result<VisitAction<Physical>> {
        Ok(VisitAction::Continue)
    }

    fn post_visit(&mut self, s_expr: &PExpr) -> Result<VisitAction<Physical>> {
        if let PhysicalRelOperator::Join(join) = s_expr.plan()
            && let Some(materialized) = self.materialize_join(s_expr, join)?
        {
            return Ok(VisitAction::Replace(materialized));
        }
        Ok(VisitAction::Continue)
    }
}

#[async_trait::async_trait]
impl Optimizer<PExpr> for MaterializeJoinKeysOptimizer {
    fn name(&self) -> String {
        "MaterializeJoinKeysOptimizer".to_string()
    }

    async fn optimize(&mut self, s_expr: PExpr) -> Result<PExpr> {
        self.optimize_sync(s_expr)
    }
}

/// The keys computed below the exchange of one input and the keys it partitions by.
struct MaterializedSide {
    items: Vec<ScalarItem>,
    keys: Vec<ScalarExpr>,
}

impl MaterializedSide {
    fn new(keys: &[ScalarExpr]) -> Self {
        Self {
            items: vec![],
            keys: keys.to_vec(),
        }
    }

    /// `exchange` partitioning by the new keys, over an `EvalScalar` that computes them.
    fn apply(self, exchange: Arc<PExpr>) -> Result<Arc<PExpr>> {
        if self.items.is_empty() {
            return Ok(exchange);
        }
        let plan = match exchange.plan() {
            PhysicalRelOperator::Exchange(Exchange::GlobalHash(_)) => {
                Exchange::GlobalHash(self.keys)
            }
            PhysicalRelOperator::Exchange(Exchange::NodeToNodeHash(_)) => {
                Exchange::NodeToNodeHash(self.keys)
            }
            _ => unreachable!("only hash exchanges have keys"),
        };
        let input =
            PExpr::create_unary(EvalScalar { items: self.items }, exchange.unary_child_arc());
        Ok(Arc::new(
            exchange
                .replace_plan(plan)
                .replace_children([Arc::new(input)]),
        ))
    }
}

fn hash_keys(s_expr: &PExpr) -> Option<&[ScalarExpr]> {
    match s_expr.plan() {
        PhysicalRelOperator::Exchange(Exchange::GlobalHash(keys))
        | PhysicalRelOperator::Exchange(Exchange::NodeToNodeHash(keys)) => Some(keys),
        _ => None,
    }
}

/// Whether to compute `shuffle_key`, a key cast to the type it is compared with `other` as,
/// once below the exchange. The column is sent with the rows, so the key must be narrow and
/// costly enough to evaluate twice.
fn worth_materializing(shuffle_key: &ScalarExpr, other: &ScalarExpr) -> bool {
    let data_type = shuffle_key.data_type();
    // The hash join compares the column with the other key as the shuffle does.
    let compares_as_shuffled = JoinKeyType::equality(&data_type, &other.data_type())
        .is_some_and(|key_type| key_type.compare_type() == data_type.as_ref());
    compares_as_shuffled
        && is_fixed_width(&data_type)
        && evaluation_cost(shuffle_key).is_some_and(|cost| cost >= MATERIALIZE_COST)
}

fn is_fixed_width(data_type: &DataType) -> bool {
    matches!(
        data_type.remove_nullable(),
        DataType::Boolean
            | DataType::Number(_)
            | DataType::Decimal(_)
            | DataType::Date
            | DataType::Timestamp
    )
}

/// A rough cost of evaluating `expr` per row, or `None` for expressions not computed here.
/// Column references, constants and nullability changes are free, numeric casts cost 1, other
/// functions and casts 2, and parsing a string 10.
fn evaluation_cost(expr: &ScalarExpr) -> Option<u32> {
    match expr {
        ScalarExpr::BoundColumnRef(_)
        | ScalarExpr::ConstantExpr(_)
        | ScalarExpr::TypedConstantExpr(_, _) => Some(0),
        ScalarExpr::CastExpr(cast) => {
            let cost = cast_cost(&cast.argument.data_type(), &cast.target_type);
            Some(cost + evaluation_cost(&cast.argument)?)
        }
        ScalarExpr::FunctionCall(function) => function
            .arguments
            .iter()
            .try_fold(2, |cost, argument| Some(cost + evaluation_cost(argument)?)),
        _ => None,
    }
}

fn cast_cost(source: &DataType, target: &DataType) -> u32 {
    match (source.remove_nullable(), target.remove_nullable()) {
        (source, target) if source == target => 0,
        (DataType::String, _) => 10,
        (
            DataType::Number(_) | DataType::Decimal(_),
            DataType::Number(_) | DataType::Decimal(_),
        ) => 1,
        _ => 2,
    }
}
