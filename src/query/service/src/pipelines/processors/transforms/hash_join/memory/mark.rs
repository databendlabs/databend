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

//! Shared parts of the mark joins.
//!
//! A mark join outputs each row of its outer side with a nullable boolean marker:
//! - true when some pair of the row satisfies the condition (a pair without a condition always
//!   does);
//! - else NULL when the condition of some pair is NULL, or when NULL keys make the row unknown
//!   (see [`HashJoinDesc::mark_nulls_from_key`]);
//! - else false.
//!
//! RIGHT MARK joins mark probe rows, LEFT MARK joins mark build rows.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_functions::BUILTIN_FUNCTIONS;

pub(crate) const MARK_FALSE: u8 = 0;
pub(crate) const MARK_TRUE: u8 = 1;
pub(crate) const MARK_NULL: u8 = 2;

/// What a mark join knows about its subquery side as a whole.
///
/// Only a join that takes NULL marks from its key needs it. The facts are recorded from every row of
/// the subquery side before the join can spill, so each spilled partition sees the facts of all
/// partitions.
#[derive(Default)]
pub struct SubqueryFacts {
    has_rows: AtomicBool,
    has_null_key: AtomicBool,
}

impl SubqueryFacts {
    /// Records the rows of the subquery side, whose key is `key`.
    pub fn record(&self, key: &Expr, data: &DataBlock, func_ctx: &FunctionContext) -> Result<()> {
        if data.num_rows() == 0 {
            return Ok(());
        }

        self.has_rows.store(true, Ordering::Release);
        if !key.data_type().is_nullable_or_null() || self.has_null_key() {
            return Ok(());
        }

        let evaluator = Evaluator::new(data, func_ctx, &BUILTIN_FUNCTIONS);
        let key = evaluator
            .run(key)?
            .convert_to_full_column(key.data_type(), data.num_rows());
        if non_null_keys(&BlockEntry::from(key)).is_some() {
            self.has_null_key.store(true, Ordering::Release);
        }
        Ok(())
    }

    pub fn has_rows(&self) -> bool {
        self.has_rows.load(Ordering::Acquire)
    }

    pub fn has_null_key(&self) -> bool {
        self.has_null_key.load(Ordering::Acquire)
    }
}

/// The rows whose key is not NULL, or `None` when no key is NULL.
pub(crate) fn non_null_keys(key: &BlockEntry) -> Option<Bitmap> {
    match key {
        BlockEntry::Const(scalar, _, num_rows) => scalar
            .is_null()
            .then(|| Bitmap::new_constant(false, *num_rows)),
        BlockEntry::Column(column) => match column.validity() {
            (true, _) => Some(Bitmap::new_constant(false, column.len())),
            (false, validity) => validity.filter(|v| v.null_count() > 0).cloned(),
        },
    }
}

/// Evaluates the condition of a mark join over pairs. Returns the pairs whose condition is true
/// and, when there are any, the pairs whose condition is not NULL.
pub(crate) fn eval_condition(
    pairs: &DataBlock,
    condition: &Expr,
    func_ctx: &FunctionContext,
) -> Result<(Bitmap, Option<Bitmap>)> {
    let num_rows = pairs.num_rows();
    let evaluator = Evaluator::new(pairs, func_ctx, &BUILTIN_FUNCTIONS);
    let column = evaluator
        .run(condition)?
        .convert_to_full_column(condition.data_type(), num_rows);

    match column {
        Column::Null { len } => Ok((
            Bitmap::new_constant(false, len),
            Some(Bitmap::new_constant(false, len)),
        )),
        Column::Boolean(truth) => Ok((truth, None)),
        Column::Nullable(column) => match column.column() {
            Column::Boolean(values) => {
                let validity = column.validity();
                let truth = values
                    .iter()
                    .zip(validity.iter())
                    .map(|(value, valid)| value && valid)
                    .collect::<MutableBitmap>()
                    .into();
                Ok((truth, Some(validity.clone())))
            }
            other => Err(ErrorCode::Internal(format!(
                "mark join condition must be boolean, got {}",
                other.data_type()
            ))),
        },
        other => Err(ErrorCode::Internal(format!(
            "mark join condition must be boolean, got {}",
            other.data_type()
        ))),
    }
}

/// Records the marks of the pairs whose condition was evaluated: `rows[i]` is the outer row of
/// pair `i`. A true pair makes the row true; a NULL pair makes it NULL unless it is already true.
pub(crate) fn mark_pairs(
    markers: &mut [u8],
    rows: impl Iterator<Item = usize>,
    truth: &Bitmap,
    validity: Option<&Bitmap>,
) {
    for (pair, row) in rows.enumerate() {
        if truth.get_bit(pair) {
            markers[row] = MARK_TRUE;
        } else if validity.is_some_and(|v| !v.get_bit(pair)) && markers[row] != MARK_TRUE {
            markers[row] = MARK_NULL;
        }
    }
}

pub(crate) fn marker_entry(markers: impl ExactSizeIterator<Item = u8> + Clone) -> BlockEntry {
    let truth: MutableBitmap = markers.clone().map(|m| m == MARK_TRUE).collect();
    let validity: MutableBitmap = markers.map(|m| m != MARK_NULL).collect();
    BlockEntry::from(Column::Boolean(truth.into()).wrap_nullable(Some(validity.into())))
}
