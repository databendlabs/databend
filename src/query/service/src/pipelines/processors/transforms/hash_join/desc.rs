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

use std::collections::BTreeSet;

use databend_common_column::bitmap::Bitmap;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Constant;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::EvaluateOptions;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Value;
use databend_common_expression::arrow::and_validities;
use databend_common_expression::type_check::check_function;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::executor::cast_expr_to_non_null_boolean;
use parking_lot::RwLock;

use crate::physical_plans::HashJoin;
use crate::physical_plans::PhysicalRuntimeFilter;
use crate::physical_plans::PhysicalRuntimeFilters;
use crate::pipelines::processors::transforms::wrap_true_validity;
use crate::sql::plans::JoinType;

pub const MARKER_KIND_TRUE: u8 = 0;
pub const MARKER_KIND_FALSE: u8 = 1;
pub const MARKER_KIND_NULL: u8 = 2;

#[derive(Debug)]
pub struct MarkJoinDesc {
    // pub(crate) marker_index: Option<IndexType>,
    pub(crate) has_null: RwLock<bool>,
}

#[derive(Debug)]
pub struct HashJoinDesc {
    pub(crate) build_keys: Vec<Expr>,
    pub(crate) probe_keys: Vec<Expr>,
    /// By key, the input of a key that narrows, see `HashJoin::narrowed_build_keys`. An out of
    /// range value is not NULL, see `in_range_rows`.
    pub(crate) build_key_inputs: Vec<Option<Expr>>,
    pub(crate) probe_key_inputs: Vec<Option<Expr>>,
    pub(crate) is_null_equal: Vec<bool>,
    pub(crate) join_type: JoinType,
    pub(crate) single_to_inner: Option<JoinType>,
    /// when we have non-equal conditions for hash join,
    /// for example `a = b and c = d and e > f`, we will use `and_filters`
    /// to wrap `e > f` as a other_predicate to do next step's check.
    pub(crate) other_predicate: Option<Expr>,
    pub(crate) marker_join_desc: MarkJoinDesc,
    /// See `HashJoin::mark_nulls_from_key`.
    pub(crate) mark_nulls_from_key: bool,
    pub(crate) runtime_filter: RuntimeFiltersDesc,

    pub(crate) build_projection: BTreeSet<usize>,
    pub(crate) probe_projection: BTreeSet<usize>,
    pub(crate) probe_to_build: Vec<(usize, (bool, bool))>,
    pub(crate) build_schema: DataSchemaRef,
    pub(crate) probe_schema: DataSchemaRef,
}

#[derive(Debug, Clone)]
pub struct RuntimeFilterDesc {
    pub id: usize,
    pub build_key: Expr,
    pub probe_targets: Vec<(Expr<String>, usize)>,
    pub build_table_rows: Option<u64>,
    pub probe_table_rows: Option<u64>,
    pub enable_bloom_runtime_filter: bool,
    pub enable_inlist_runtime_filter: bool,
    pub enable_min_max_runtime_filter: bool,
}

#[derive(Debug)]
pub(crate) struct RuntimeFiltersDesc {
    pub filters: Vec<RuntimeFilterDesc>,
}

impl From<&PhysicalRuntimeFilters> for RuntimeFiltersDesc {
    fn from(runtime_filter: &PhysicalRuntimeFilters) -> Self {
        Self {
            filters: runtime_filter.filters.iter().map(|rf| rf.into()).collect(),
        }
    }
}

impl From<&PhysicalRuntimeFilter> for RuntimeFilterDesc {
    fn from(runtime_filter: &PhysicalRuntimeFilter) -> Self {
        Self {
            id: runtime_filter.id,
            build_key: runtime_filter.build_key.as_expr(&BUILTIN_FUNCTIONS),
            probe_targets: runtime_filter
                .probe_targets
                .iter()
                .map(|(probe_key, scan_id)| (probe_key.as_expr(&BUILTIN_FUNCTIONS), *scan_id))
                .collect(),
            build_table_rows: runtime_filter.build_table_rows,
            probe_table_rows: runtime_filter.probe_table_rows,
            enable_bloom_runtime_filter: runtime_filter.enable_bloom_runtime_filter,
            enable_inlist_runtime_filter: runtime_filter.enable_inlist_runtime_filter,
            enable_min_max_runtime_filter: runtime_filter.enable_min_max_runtime_filter,
        }
    }
}

/// Cross joins, and Inner joins without equi keys, have nothing to hash: the
/// probe streams every build/probe pair through the Cross cursor, filtered by
/// the non-equi conditions. A rewritten scalar subquery keeps the Inner hash
/// join for its single-row check.
pub(crate) fn probes_all_pairs(
    join_type: JoinType,
    has_keys: bool,
    single_to_inner: Option<JoinType>,
) -> bool {
    match join_type {
        JoinType::Cross => true,
        JoinType::Inner => !has_keys && single_to_inner.is_none(),
        _ => false,
    }
}

/// The keys of one side of a join, and by key the input of a key that narrows.
fn join_keys(keys: &[RemoteExpr], narrowed: &[bool]) -> (Vec<Expr>, Vec<Option<Expr>>) {
    debug_assert_eq!(keys.len(), narrowed.len());
    keys.iter()
        .zip(narrowed)
        .map(|(key, narrowed)| {
            let key = key.as_expr(&BUILTIN_FUNCTIONS);
            let input = match (&key, narrowed) {
                (Expr::Cast(cast), true) => Some(cast.expr.as_ref().clone()),
                _ => None,
            };
            (key, input)
        })
        .unzip()
}

impl HashJoinDesc {
    pub(crate) fn probes_all_pairs(&self) -> bool {
        probes_all_pairs(
            self.join_type,
            !self.build_keys.is_empty(),
            self.single_to_inner,
        )
    }

    pub fn create(join: &HashJoin) -> Result<HashJoinDesc> {
        let other_predicate = Self::join_predicate(&join.join_type, &join.non_equi_conditions)?;

        let (build_keys, build_key_inputs) = join_keys(&join.build_keys, &join.narrowed_build_keys);
        let (probe_keys, probe_key_inputs) = join_keys(&join.probe_keys, &join.narrowed_probe_keys);

        Ok(HashJoinDesc {
            join_type: join.join_type,
            build_keys,
            probe_keys,
            build_key_inputs,
            probe_key_inputs,
            is_null_equal: join.is_null_equal.clone(),
            other_predicate,
            marker_join_desc: MarkJoinDesc {
                has_null: RwLock::new(false),
                // marker_index: join.marker_index,
            },
            mark_nulls_from_key: join.mark_nulls_from_key,
            single_to_inner: join.single_to_inner,
            runtime_filter: (&join.runtime_filter).into(),
            probe_to_build: join.probe_to_build.clone(),
            build_projection: join.build_projections.clone(),
            probe_projection: join.probe_projections.clone(),
            build_schema: join.build.output_schema()?,
            probe_schema: join.probe.output_schema()?,
        })
    }

    fn join_predicate(
        join_type: &JoinType,
        non_equi_conditions: &[RemoteExpr],
    ) -> Result<Option<Expr>> {
        let expr = non_equi_conditions
            .iter()
            .map(|expr| expr.as_expr(&BUILTIN_FUNCTIONS))
            .try_reduce(|lhs, rhs| {
                check_function(None, "and_filters", &[], vec![lhs, rhs], &BUILTIN_FUNCTIONS)
            });
        // A mark join is NULL where its predicate is NULL, so it reads the predicate as nullable:
        // `is_true` would turn NULL into false.
        match expr {
            Ok(Some(expr)) => match expr {
                Expr::Constant(Constant { ref scalar, .. }) if !scalar.is_null() => {
                    Ok(Some(cast_expr_to_non_null_boolean(expr)?))
                }
                _ => {
                    if matches!(join_type, JoinType::LeftMark | JoinType::RightMark)
                        || !expr.data_type().is_nullable_or_null()
                    {
                        Ok(Some(expr))
                    } else {
                        Ok(Some(check_function(
                            None,
                            "is_true",
                            &[],
                            vec![expr],
                            &BUILTIN_FUNCTIONS,
                        )?))
                    }
                }
            },
            other => other,
        }
    }

    /// The build keys of a block, and the rows to insert by them, see `valids_by_keys`.
    pub fn build_key(
        &self,
        block: &DataBlock,
        ctx: &FunctionContext,
    ) -> Result<(Vec<BlockEntry>, Option<Bitmap>)> {
        let build_keys = &self.build_keys;
        let mut _nullable_chunk = None;
        let evaluator = match self.join_type {
            JoinType::Left => {
                let validity = Bitmap::new_constant(true, block.num_rows());
                let nullable_columns = block
                    .columns()
                    .iter()
                    .map(|c| wrap_true_validity(c, block.num_rows(), &validity))
                    .collect::<Vec<_>>();
                _nullable_chunk = Some(DataBlock::new(nullable_columns, block.num_rows()));
                Evaluator::new(_nullable_chunk.as_ref().unwrap(), ctx, &BUILTIN_FUNCTIONS)
            }
            _ => Evaluator::new(block, ctx, &BUILTIN_FUNCTIONS),
        };
        let keys = build_keys
            .iter()
            .map(|expr| {
                Ok(evaluator
                    .run(expr)?
                    .convert_to_full_column(expr.data_type(), block.num_rows())
                    .into())
            })
            .collect::<Result<Vec<_>>>()?;
        let in_range =
            Self::in_range_rows(&evaluator, &keys, &self.build_key_inputs, block.num_rows())?;
        let valids = self.valids_by_keys(&keys, block.num_rows(), in_range);
        Ok((keys, valids))
    }

    /// The probe keys of a block, and the rows to look up by them, see `valids_by_keys`.
    pub fn probe_key(
        &self,
        block: &DataBlock,
        ctx: &FunctionContext,
    ) -> Result<(Vec<BlockEntry>, Option<Bitmap>)> {
        let build_keys = &self.probe_keys;
        let evaluator = Evaluator::new(block, ctx, &BUILTIN_FUNCTIONS);
        // A single string key is serialized by `HashMethodSerializer`, which probes a dictionary
        // encoded key once per dictionary value (see `SerializerHashJoinHashTable::probe`).
        let keep_encoded = matches!(build_keys.as_slice(), [expr] if expr.data_type().remove_nullable().is_string());
        let keys = build_keys
            .iter()
            .map(|expr| {
                Ok(evaluator
                    .partial_run(expr, None, &mut EvaluateOptions::default(), keep_encoded)
                    .map_err(|err| Evaluator::map_err(err, expr))?
                    .convert_to_full_column(expr.data_type(), block.num_rows())
                    .into())
            })
            .collect::<Result<Vec<_>>>()?;
        let in_range =
            Self::in_range_rows(&evaluator, &keys, &self.probe_key_inputs, block.num_rows())?;
        let valids = self.valids_by_keys(&keys, block.num_rows(), in_range);
        Ok((keys, valids))
    }

    /// The rows to look up or insert by `keys`, `None` if all are: a row is left out if a key that
    /// is not NULL equal is NULL, or if it is not `in_range`.
    fn valids_by_keys(
        &self,
        keys: &[BlockEntry],
        num_rows: usize,
        in_range: Option<Bitmap>,
    ) -> Option<Bitmap> {
        let is_null_equal = &self.is_null_equal;
        let mut valids = None;

        for (entry, null_equals) in keys.iter().zip(is_null_equal.iter()) {
            if !null_equals {
                let (is_all_null, column_valids) = entry.as_column().unwrap().validity();

                if is_all_null {
                    valids = Some(Bitmap::new_constant(false, num_rows));
                    break;
                }

                valids = and_validities(valids, column_valids.cloned());

                if let Some(bitmap) = valids.as_ref() {
                    if bitmap.null_count() == bitmap.len() {
                        break;
                    }

                    if bitmap.null_count() == 0 {
                        valids = None;
                    }
                }
            }
        }

        match and_validities(valids, in_range) {
            Some(valids) if valids.null_count() == 0 => None,
            valids => valids,
        }
    }

    pub fn remove_keys_nullable(&self, keys: &mut DataBlock) {
        let is_null_equal = &self.is_null_equal;

        for (entry, is_null) in keys.columns_mut().iter_mut().zip(is_null_equal.iter()) {
            if !is_null && entry.data_type().is_nullable() {
                *entry = entry.clone().remove_nullable();
            }
        }
    }

    /// For the keys evaluated as TRY_CAST, the rows whose values are in range, `None` if all are.
    /// TRY_CAST makes an out of range value NULL, which must equal nothing, so these rows are left
    /// out of the join also where NULL is equal. The NULL keys of the rows in range are NULL as
    /// written, which the markers of a mark join read.
    pub(crate) fn in_range_rows(
        evaluator: &Evaluator,
        keys: &[BlockEntry],
        inputs: &[Option<Expr>],
        num_rows: usize,
    ) -> Result<Option<Bitmap>> {
        let mut in_range = None;
        for (key, input) in keys.iter().zip(inputs) {
            let Some(input) = input else {
                continue;
            };
            let key = key.to_column();
            let Some(key_valids) = key.validity().1.filter(|valids| valids.null_count() > 0) else {
                continue;
            };
            let input = evaluator
                .run(input)?
                .convert_to_full_column(input.data_type(), num_rows);
            let rows = match input.validity().1 {
                Some(input_valids) => key_valids | &!input_valids,
                None => key_valids.clone(),
            };
            in_range = and_validities(in_range, Some(rows));
        }
        Ok(in_range)
    }

    /// Records a NULL in the first key of the subquery side of a mark join, see
    /// `HashJoin::mark_nulls_from_key`. An out of range value of a key that narrows is not NULL.
    pub(crate) fn record_mark_nulls(
        &self,
        data_block: &DataBlock,
        keys: &[Expr],
        key_inputs: &[Option<Expr>],
        func_ctx: &FunctionContext,
    ) -> Result<()> {
        let key = match (key_inputs.first(), keys.first()) {
            (Some(Some(input)), _) => input,
            (_, Some(key)) => key,
            _ => return Ok(()),
        };
        if !self.mark_nulls_from_key
            || !key.data_type().is_nullable_or_null()
            || *self.marker_join_desc.has_null.read()
        {
            return Ok(());
        }
        let evaluator = Evaluator::new(data_block, func_ctx, &BUILTIN_FUNCTIONS);
        let has_null = match evaluator.run(key)? {
            Value::Scalar(scalar) => scalar.is_null(),
            Value::Column(column) => column
                .validity()
                .1
                .is_some_and(|valids| valids.null_count() > 0),
        };
        if has_null {
            *self.marker_join_desc.has_null.write() = true;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joins_without_keys_probe_all_pairs() {
        assert!(probes_all_pairs(JoinType::Cross, false, None));
        assert!(probes_all_pairs(JoinType::Inner, false, None));
        assert!(!probes_all_pairs(JoinType::Inner, true, None));
        assert!(!probes_all_pairs(
            JoinType::Inner,
            false,
            Some(JoinType::LeftSingle)
        ));
        assert!(!probes_all_pairs(JoinType::Left, false, None));
    }
}
