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

//! Distributed target-block locality analysis for `MERGE INTO`, `UPDATE`, and `DELETE`.
//!
//! A distributed row-ID mutation (`MutationInPlace` or copy-on-write `Mutation`) normally inserts a
//! post-input `Exchange(Hash(block_id))` so all matched rows of each target block arrive on a
//! single node. That shuffle is redundant whenever the finalized physical input keeps every matched
//! target row on the worker node that originally scanned its disjoint target block (`target_scan_id`).

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use crate::Symbol;
use crate::binder::MutationStrategy;
use crate::binder::MutationType;
use crate::optimizer::ir::Distribution;
use crate::optimizer::ir::PExpr;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::optimizers::distributed::BroadcastToShuffleOptimizer;
use crate::plans::Exchange;
use crate::plans::JoinType;
use crate::plans::Mutation;
use crate::plans::Operator;
use crate::plans::PhysicalRelOperator;
use crate::plans::RelOp;

/// Finalizes distributed join distribution for `MERGE INTO` and clears `mutation.row_id_shuffle`
/// whenever matched target rows remain co-located with the worker that scanned their target block.
pub(super) fn finalize_distributed_mutation_input(
    mut planned_input: PExpr,
    mutation: &mut Mutation,
) -> Result<PExpr> {
    if !mutation.distributed {
        return Ok(planned_input);
    }

    if mutation.mutation_type == MutationType::Merge && planned_input.plan.rel_op() == RelOp::Join {
        let PhysicalRelOperator::Join(join) = planned_input.plan() else {
            return Err(ErrorCode::Internal(format!(
                "Cannot downcast {:?} to Join",
                planned_input.plan.rel_op()
            )));
        };
        let join_type = join.join_type;
        let broadcast_to_shuffle = BroadcastToShuffleOptimizer::create();
        let is_broadcast = broadcast_to_shuffle.matcher.matches(&planned_input)
            && broadcast_to_shuffle.is_broadcast(&planned_input)?;

        // Convert invalid broadcast MERGE shapes to shuffle hash joins:
        // - `Left` (`Left(source, Broadcast(target))`) replicates target rows across nodes.
        // - `LeftAnti` must be shuffled unless it is `NotMatchedOnly` with a non-broadcast source
        //   probe (`LeftAnti(source, Broadcast(target))`).
        let probe_child = planned_input.child(0)?;
        let probe_is_broadcast = RelExpr::with_p_expr(probe_child)
            .derive_physical_prop()?
            .distribution
            == Distribution::Broadcast;
        let target_in_probe = contains_target_scan(probe_child, mutation.target_scan_id);
        let force_shuffle = is_broadcast
            && (join_type == JoinType::Left
                || (join_type == JoinType::LeftAnti
                    && (mutation.strategy != MutationStrategy::NotMatchedOnly
                        || target_in_probe
                        || probe_is_broadcast)));
        if force_shuffle {
            planned_input = broadcast_to_shuffle.optimize(&planned_input)?;
        }
    }

    if matched_target_stays_local(&planned_input, mutation)? {
        mutation.row_id_shuffle = false;
    }

    Ok(planned_input)
}

/// Returns true iff every output row of `planned_input` carrying a non-NULL target `_row_id`
/// (`mutation.row_id_index`) stays on the node that scanned its target block (`target_scan_id`).
///
/// Matching `scan.scan_id == mutation.target_scan_id` (and verifying `scan.columns` produces
/// `mutation.row_id_index`) ensures `derive_decorrelated_scan` outer copies and CSE scan clones
/// sharing `target_table_index` can never impersonate the real target scan.
pub(crate) fn matched_target_stays_local(
    planned_input: &PExpr,
    mutation: &Mutation,
) -> Result<bool> {
    if !matches!(
        mutation.strategy,
        MutationStrategy::MatchedOnly | MutationStrategy::MixedMatched
    ) || mutation.row_id_index.is_dummy_column()
    {
        return Ok(false);
    }

    let allow_mixed_right_join = mutation.mutation_type == MutationType::Merge
        && mutation.strategy == MutationStrategy::MixedMatched;
    walk_local_target_probe(
        planned_input,
        mutation.target_scan_id,
        mutation.row_id_index,
        allow_mixed_right_join,
    )
}

pub(crate) fn contains_target_scan(p_expr: &PExpr, target_scan_id: usize) -> bool {
    if let PhysicalRelOperator::Scan(scan) = p_expr.plan() {
        scan.scan_id == target_scan_id
    } else {
        p_expr
            .children()
            .any(|child| contains_target_scan(child, target_scan_id))
    }
}

fn walk_local_target_probe(
    p_expr: &PExpr,
    target_scan_id: usize,
    row_id_index: Symbol,
    allow_mixed_right_join: bool,
) -> Result<bool> {
    if matches!(
        RelExpr::with_p_expr(p_expr)
            .derive_physical_prop()?
            .distribution,
        Distribution::Broadcast | Distribution::Serial
    ) {
        return Ok(false);
    }

    match p_expr.plan() {
        PhysicalRelOperator::Scan(scan) => {
            Ok(scan.scan_id == target_scan_id && scan.columns.contains(&row_id_index))
        }
        PhysicalRelOperator::Exchange(_) => Ok(false),
        PhysicalRelOperator::Filter(_)
        | PhysicalRelOperator::EvalScalar(_)
        | PhysicalRelOperator::Udf(_)
        | PhysicalRelOperator::AsyncFunction(_) => walk_local_target_probe(
            p_expr.child(0)?,
            target_scan_id,
            row_id_index,
            allow_mixed_right_join,
        ),
        PhysicalRelOperator::Join(join) => {
            if !matches!(
                p_expr.child(1)?.plan(),
                PhysicalRelOperator::Exchange(Exchange::Broadcast)
            ) {
                return Ok(false);
            }
            let probe_preserving = matches!(
                join.join_type,
                JoinType::Inner
                    | JoinType::Cross
                    | JoinType::Left
                    | JoinType::LeftSemi
                    | JoinType::LeftAnti
                    | JoinType::RightMark
                    | JoinType::LeftSingle
            ) || (allow_mixed_right_join
                && join.join_type == JoinType::Right);
            if !probe_preserving {
                return Ok(false);
            }
            walk_local_target_probe(p_expr.child(0)?, target_scan_id, row_id_index, false)
        }
        _ => Ok(false),
    }
}
