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

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::EvaluateOptions;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionContext;
use databend_common_expression::Value;
use databend_common_expression::filter_helper::FilterHelpers;
use databend_common_expression::types::Bitmap;
use databend_common_functions::BUILTIN_FUNCTIONS;
pub(crate) use databend_common_sql::executor::prepare_short_circuit_filter_expr as prepare_filter_expr;

/// Evaluates `filter` over `data_block` as a `Bitmap` (with NULL treated as false).
pub(crate) fn eval_predicate_bitmap(
    data_block: &DataBlock,
    filter: &Expr,
    func_ctx: &FunctionContext,
) -> Result<Bitmap> {
    Ok(FilterExecutor::new(
        filter.clone(),
        func_ctx.clone(),
        data_block.num_rows(),
        None,
        &BUILTIN_FUNCTIONS,
        false,
    )
    .select_to_bitmap(data_block, None)
    .map_err(|e| e.add_message("eval filter failed:"))?
    .into())
}

/// Rows claimed by one clause out of a `num_rows` block.
pub(crate) enum ClauseClaim {
    /// Zero rows claimed by this clause.
    None,
    /// Strict subset (`0 < mask.null_count() < num_rows`) claimed by this clause.
    Partial(Bitmap),
    /// All `num_rows` rows of the block claimed by this clause (`unclaimed` was `None`).
    All,
}

/// Evaluates an optional pre-normalized boolean `condition` over `unclaimed` rows (`None` = all
/// `num_rows` currently unclaimed), returning `(claimed, all_rows_now_claimed)` and updating
/// `unclaimed` in place for subsequent clauses.
pub(crate) fn claim_clause_rows(
    evaluator: &Evaluator<'_>,
    condition: Option<&Expr>,
    unclaimed: &mut Option<Bitmap>,
    options: &mut EvaluateOptions,
    num_rows: usize,
) -> Result<(ClauseClaim, bool)> {
    debug_assert!(num_rows > 0);
    let Some(cond) = condition else {
        let claim = match unclaimed.take() {
            None => ClauseClaim::All,
            Some(u) => ClauseClaim::Partial(u),
        };
        return Ok((claim, true));
    };

    let val = evaluator.partial_run(cond, unclaimed.clone(), options, false)?;
    match FilterHelpers::decode_predicate(val) {
        Value::Scalar(false) => Ok((ClauseClaim::None, false)),
        Value::Scalar(true) => {
            let claim = match unclaimed.take() {
                None => ClauseClaim::All,
                Some(u) => ClauseClaim::Partial(u),
            };
            Ok((claim, true))
        }
        Value::Column(pred_mask) => {
            let claim_mask = match &*unclaimed {
                None => pred_mask,
                Some(u) => u & &pred_mask,
            };
            let zeros = claim_mask.null_count();
            if zeros == num_rows {
                return Ok((ClauseClaim::None, false));
            }
            if zeros == 0 {
                debug_assert!(unclaimed.is_none());
                *unclaimed = None;
                return Ok((ClauseClaim::All, true));
            }
            let remaining = match unclaimed.take() {
                None => !&claim_mask,
                Some(u) => &u & &(!&claim_mask),
            };
            let exhausted = remaining.null_count() == num_rows;
            if !exhausted {
                *unclaimed = Some(remaining);
            }
            Ok((ClauseClaim::Partial(claim_mask), exhausted))
        }
    }
}
