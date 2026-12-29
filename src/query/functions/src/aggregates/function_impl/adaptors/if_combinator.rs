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

use databend_common_column::bitmap::Bitmap;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::ColumnView;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::types::BooleanType;
use databend_common_expression::utils::column_merge_validity;

use super::*;

pub(crate) struct IfEval {
    nested: Box<dyn AggregateEval>,
    condition_index: usize,
    nested_args_count: usize,
    always_false: bool,
    strip_nullable_input: bool,
}

impl IfEval {
    pub(crate) fn new(
        nested: Box<dyn AggregateEval>,
        condition_index: usize,
        nested_args_count: usize,
        always_false: bool,
        strip_nullable_input: bool,
    ) -> Self {
        Self {
            nested,
            condition_index,
            nested_args_count,
            always_false,
            strip_nullable_input,
        }
    }

    fn nested_columns<'a>(&self, columns: ProjectedBlock<'a>) -> ProjectedBlock<'a> {
        columns.slice(..self.condition_index)
    }

    fn predicate(
        &self,
        columns: ProjectedBlock<'_>,
        validity: Option<&Bitmap>,
    ) -> Option<Option<Bitmap>> {
        let cond_entry = &columns[self.condition_index];
        if is_all_null_entry(cond_entry) {
            return None;
        }
        let mut validity = validity.cloned();
        if self.strip_nullable_input {
            for entry in columns.iter().take(self.nested_args_count) {
                if is_all_null_entry(entry) {
                    return None;
                }
                validity = column_merge_validity(entry, validity);
            }
        }
        let validity = column_merge_validity(cond_entry, validity);
        let validity = Bitmap::map_all_sets_to_none(validity);
        let cond_owned;
        let cond = if entry_is_nullable(cond_entry) {
            cond_owned = strip_entry_nullable(cond_entry);
            &cond_owned
        } else {
            cond_entry
        };
        let view = cond.downcast::<BooleanType>().unwrap();
        match view.and_bitmap(validity.as_ref()) {
            ColumnView::Const(true, _) => Some(None),
            ColumnView::Const(false, _) => None,
            ColumnView::Column(predicate) => Some(Some(predicate)),
            ColumnView::Encoded(view) => Some(Some(view.iter().collect())),
        }
    }
}

impl AggregateEval for IfEval {
    fn init_state(&self, state: AggrState<'_>) {
        self.nested.init_state(state)
    }

    fn accumulate(&self, input: AccumulateInput<'_>) -> Result<()> {
        if self.always_false {
            return Ok(());
        }

        let rows = input.columns.num_rows();
        let Some(predicate) = self.predicate(input.columns, input.validity) else {
            return Ok(());
        };
        let args = self.nested_columns(input.columns);
        if args.is_empty() {
            let rows = predicate.as_ref().map(Bitmap::true_count).unwrap_or(rows);
            return self.nested.accumulate_row_count(AccumulateRowCountInput {
                state: input.state,
                rows,
            });
        }

        let strip_count = if self.strip_nullable_input {
            self.nested_args_count
        } else {
            0
        };
        with_stripped_nullable(args, strip_count, |columns| {
            self.nested.accumulate(AccumulateInput {
                state: input.state,
                columns,
                validity: predicate.as_ref(),
            })
        })
    }

    fn accumulate_keys(&self, input: AccumulateKeysInput<'_>) -> Result<()> {
        if self.always_false {
            return Ok(());
        }

        let Some(predicate) = self.predicate(input.columns, input.validity) else {
            return Ok(());
        };
        let args = self.nested_columns(input.columns);
        if args.is_empty() {
            let Some(predicate) = predicate else {
                self.nested
                    .accumulate_row_count_keys(AccumulateRowCountKeysInput {
                        states: input.states,
                    })?;
                return Ok(());
            };
            let places = filter_state_places(&input.states, &predicate);
            let states = input.states.with_places(&places);
            return self
                .nested
                .accumulate_row_count_keys(AccumulateRowCountKeysInput { states });
        }

        let strip_count = if self.strip_nullable_input {
            self.nested_args_count
        } else {
            0
        };
        with_stripped_nullable(args, strip_count, |columns| {
            self.nested.accumulate_keys(AccumulateKeysInput {
                states: input.states,
                columns,
                validity: predicate.as_ref(),
            })
        })
    }

    fn accumulate_row(&self, input: AccumulateRowInput<'_>) -> Result<()> {
        if self.always_false {
            return Ok(());
        }

        if !entry_row_is_true(&input.columns[self.condition_index], input.row) {
            return Ok(());
        }
        let args = self.nested_columns(input.columns);
        if self.strip_nullable_input
            && !args
                .iter()
                .take(self.nested_args_count)
                .all(|entry| entry_row_is_not_null(entry, input.row))
        {
            return Ok(());
        }
        if args.is_empty() {
            return self.nested.accumulate_row_count(AccumulateRowCountInput {
                state: input.state,
                rows: 1,
            });
        }
        let strip_count = if self.strip_nullable_input {
            self.nested_args_count
        } else {
            0
        };
        with_stripped_nullable(args, strip_count, |columns| {
            self.nested.accumulate_row(AccumulateRowInput {
                state: input.state,
                columns,
                row: input.row,
            })
        })
    }

    fn accumulate_row_count(&self, input: AccumulateRowCountInput<'_>) -> Result<()> {
        self.nested.accumulate_row_count(input)
    }

    fn accumulate_row_count_keys(&self, input: AccumulateRowCountKeysInput<'_>) -> Result<()> {
        self.nested.accumulate_row_count_keys(input)
    }

    fn serialize(&self, input: SerializeInput<'_>) -> Result<()> {
        self.nested.serialize(input)
    }

    fn merge_serialized(&self, input: MergeSerializedInput<'_>) -> Result<()> {
        self.nested.merge_serialized(input)
    }

    fn merge_states(&self, input: MergeStatesInput<'_>) -> Result<()> {
        self.nested.merge_states(input)
    }

    fn merge_states_keys(&self, states: AggregateStateSet<'_>, rhs: &[StateAddr]) -> Result<()> {
        self.nested.merge_states_keys(states, rhs)
    }

    fn merge_result(&self, input: MergeResultInput<'_>) -> Result<()> {
        self.nested.merge_result(input)
    }

    fn merge_result_keys(
        &self,
        states: AggregateStateSet<'_>,
        builder: &mut ColumnBuilder,
    ) -> Result<()> {
        self.nested.merge_result_keys(states, builder)
    }

    fn merge_result_read_only(&self, input: MergeResultInput<'_>) -> Result<()> {
        self.nested.merge_result_read_only(input)
    }

    unsafe fn drop_state(&self, state: AggrState<'_>) {
        unsafe { self.nested.drop_state(state) };
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::ColumnBuilder;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::aggregate::aggregate_function::AggregateStateOwner;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;

    use super::*;
    use crate::aggregates::AGGR_REGISTRY;

    fn eval_single_group(
        agg: &AggregateCallRef,
        entries: &[BlockEntry],
        row_by_row: bool,
    ) -> Result<Scalar> {
        let owner = AggregateStateOwner::new(vec![agg.clone()])?;
        let state = owner.state(0);
        if row_by_row {
            for row in 0..entries[0].len() {
                agg.accumulate_row(state, entries.into(), row)?;
            }
        } else {
            agg.accumulate(state, entries.into())?;
        }
        let mut builder = ColumnBuilder::with_capacity(&agg.signature().return_type, 1);
        agg.merge_result(state, &mut builder)?;
        Ok(builder.build().index(0).unwrap().to_owned())
    }

    fn eval_grouped(
        agg: &AggregateCallRef,
        entries: &[BlockEntry],
        groups: &[usize],
        num_groups: usize,
    ) -> Result<Vec<Scalar>> {
        let owners = (0..num_groups)
            .map(|_| AggregateStateOwner::new(vec![agg.clone()]))
            .collect::<Result<Vec<_>>>()?;
        let places: Vec<_> = groups.iter().map(|&g| owners[g].state(0).addr).collect();
        let loc = owners[0].state(0).loc;
        agg.accumulate_keys(AggregateStateSet::new(&places, loc), entries.into())?;
        let mut out = Vec::with_capacity(num_groups);
        for owner in &owners {
            let mut builder = ColumnBuilder::with_capacity(&agg.signature().return_type, 1);
            agg.merge_result(owner.state(0), &mut builder)?;
            out.push(builder.build().index(0).unwrap().to_owned());
        }
        Ok(out)
    }

    #[test]
    fn sum_if_and_avg_if_agree_across_row_batch_and_grouped_with_nullable_and_all_null_inputs()
    -> Result<()> {
        let n = 8;
        let groups = [0usize, 1, 0, 1, 0, 1, 0, 1];
        let i64_ty = DataType::Number(NumberDataType::Int64);
        let nullable_i64_ty = i64_ty.clone().wrap_nullable();
        let bool_ty = DataType::Boolean;
        let nullable_bool_ty = bool_ty.clone().wrap_nullable();

        let val_plain: BlockEntry =
            Int64Type::from_data(vec![10, 20, 30, 40, 50, 60, 70, 80]).into();
        let val_nullable: BlockEntry = Int64Type::from_opt_data(vec![
            Some(10),
            None,
            Some(30),
            Some(40),
            None,
            Some(60),
            Some(70),
            None,
        ])
        .into();
        let val_all_null_col: BlockEntry = Int64Type::from_opt_data(vec![None; n]).into();
        let val_all_null_const = BlockEntry::Const(Scalar::Null, nullable_i64_ty.clone(), n);
        let val_const = BlockEntry::Const(
            Scalar::Number(databend_common_expression::types::NumberScalar::Int64(5)),
            nullable_i64_ty.clone(),
            n,
        );
        let untyped_null_const = BlockEntry::Const(Scalar::Null, DataType::Null, n);
        let untyped_null_col = BlockEntry::Column(Column::Null { len: n });

        let cond_plain: BlockEntry =
            BooleanType::from_data(vec![true, true, false, true, true, false, true, true]).into();
        let cond_nullable: BlockEntry = BooleanType::from_opt_data(vec![
            Some(true),
            Some(true),
            None,
            Some(false),
            Some(true),
            Some(true),
            Some(true),
            None,
        ])
        .into();
        let cond_all_null_col: BlockEntry = BooleanType::from_opt_data(vec![None; n]).into();
        let cond_all_null_const = BlockEntry::Const(Scalar::Null, nullable_bool_ty.clone(), n);
        let cond_true = BlockEntry::Const(Scalar::Boolean(true), bool_ty.clone(), n);
        let cond_false = BlockEntry::Const(Scalar::Boolean(false), bool_ty.clone(), n);
        let cond_nullable_true =
            BlockEntry::Const(Scalar::Boolean(true), nullable_bool_ty.clone(), n);

        // 1. Runtime `IfEval` (`strip_nullable_input = true`) across nullable/non-nullable
        //    values, conditions, legally constructible all-NULL nullable entries, and
        //    defensive runtime `DataType::Null` entries.
        let runtime_cases: Vec<(&str, DataType, DataType, BlockEntry, BlockEntry)> = vec![
            (
                "nullable_val_nullable_cond",
                nullable_i64_ty.clone(),
                nullable_bool_ty.clone(),
                val_nullable.clone(),
                cond_nullable.clone(),
            ),
            (
                "nullable_val_plain_cond",
                nullable_i64_ty.clone(),
                bool_ty.clone(),
                val_nullable.clone(),
                cond_plain.clone(),
            ),
            (
                "plain_val_nullable_cond",
                i64_ty.clone(),
                nullable_bool_ty.clone(),
                val_plain.clone(),
                cond_nullable.clone(),
            ),
            (
                "const_nullable_val_const_true",
                nullable_i64_ty.clone(),
                nullable_bool_ty.clone(),
                val_const.clone(),
                cond_nullable_true.clone(),
            ),
            (
                "const_nullable_val_const_false",
                nullable_i64_ty.clone(),
                bool_ty.clone(),
                val_const.clone(),
                cond_false.clone(),
            ),
            (
                "all_null_nullable_col_val",
                nullable_i64_ty.clone(),
                bool_ty.clone(),
                val_all_null_col.clone(),
                cond_true.clone(),
            ),
            (
                "all_null_nullable_const_val",
                nullable_i64_ty.clone(),
                nullable_bool_ty.clone(),
                val_all_null_const.clone(),
                cond_nullable_true.clone(),
            ),
            (
                "all_null_nullable_col_cond",
                nullable_i64_ty.clone(),
                nullable_bool_ty.clone(),
                val_nullable.clone(),
                cond_all_null_col.clone(),
            ),
            (
                "all_null_nullable_const_cond",
                i64_ty.clone(),
                nullable_bool_ty.clone(),
                val_plain.clone(),
                cond_all_null_const.clone(),
            ),
            (
                "runtime_untyped_null_const_val",
                nullable_i64_ty.clone(),
                bool_ty.clone(),
                untyped_null_const.clone(),
                cond_true.clone(),
            ),
            (
                "runtime_untyped_null_col_val",
                nullable_i64_ty.clone(),
                bool_ty.clone(),
                untyped_null_col.clone(),
                cond_true.clone(),
            ),
            (
                "runtime_untyped_null_col_cond",
                nullable_i64_ty.clone(),
                nullable_bool_ty.clone(),
                val_nullable.clone(),
                untyped_null_col.clone(),
            ),
        ];

        for name in ["sum_if", "avg_if"] {
            for (label, vty, cty, val, cond) in &runtime_cases {
                let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                    name,
                    params: &[],
                    args_type: &[vty.clone(), cty.clone()],
                    distinct: false,
                    order_by: &[],
                })?;
                let entries = [val.clone(), cond.clone()];
                let batch = eval_single_group(&agg, &entries, false)?;
                let row_by_row = eval_single_group(&agg, &entries, true)?;
                assert_eq!(
                    row_by_row, batch,
                    "{name} case={label}: accumulate_row must match batch accumulate"
                );

                // Compare `accumulate_keys` per group against single-row reference per group.
                let grouped = eval_grouped(&agg, &entries, &groups, 2)?;
                for (g, actual) in grouped.iter().enumerate() {
                    let owner = AggregateStateOwner::new(vec![agg.clone()])?;
                    for (row, &rg) in groups.iter().enumerate() {
                        if rg == g {
                            agg.accumulate_row(owner.state(0), (&entries[..]).into(), row)?;
                        }
                    }
                    let mut builder = ColumnBuilder::with_capacity(&agg.signature().return_type, 1);
                    agg.merge_result(owner.state(0), &mut builder)?;
                    let expected = builder.build().index(0).unwrap().to_owned();
                    assert_eq!(
                        *actual, expected,
                        "{name} case={label} group={g}: accumulate_keys must match accumulate_row"
                    );
                }
            }

            // 2. Resolution-time `DataType::Null` fast paths (`null_argument_result` for
            //    NULL value and `always_false` for NULL condition) also agree across all paths.
            for (label, vty, cty, val, cond) in [
                (
                    "resolved_null_val",
                    DataType::Null,
                    bool_ty.clone(),
                    untyped_null_const.clone(),
                    cond_true.clone(),
                ),
                (
                    "resolved_null_cond",
                    nullable_i64_ty.clone(),
                    DataType::Null,
                    val_nullable.clone(),
                    untyped_null_const.clone(),
                ),
            ] {
                let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                    name,
                    params: &[],
                    args_type: &[vty, cty],
                    distinct: false,
                    order_by: &[],
                })?;
                let entries = [val, cond];
                assert_eq!(
                    eval_single_group(&agg, &entries, false)?,
                    Scalar::Null,
                    "{name} {label} batch"
                );
                assert_eq!(
                    eval_single_group(&agg, &entries, true)?,
                    Scalar::Null,
                    "{name} {label} row"
                );
                assert_eq!(
                    eval_grouped(&agg, &entries, &groups, 2)?,
                    vec![Scalar::Null, Scalar::Null],
                    "{name} {label} grouped"
                );
            }
        }
        Ok(())
    }
}
