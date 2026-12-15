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

use databend_common_catalog::plan::PrewhereInfo;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::Expr;
use databend_common_expression::FunctionCall;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_pruner::RangeIndexInput;
use databend_storages_common_pruner::RangePruner;
use databend_storages_common_pruner::RangePrunerCreator;
use databend_storages_common_pruner::RangeResult;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use log::warn;

/// Finds the blocks where the prewhere filter of a scan is true for every row, see
/// `BlockMetaIndex::prewhere_all_true`: from what the statistics of a block show of the
/// pushed-down filters, and else from the prewhere filter itself.
pub struct PrewhereAllTrue {
    /// The conjuncts of the prewhere filter are among those of the pushed-down filters: it is
    /// true for every row where they are.
    implied_by_filters: bool,
    /// The range pruner of the prewhere filter, unless it has the conjuncts of the pushed-down
    /// filters: for the blocks where they are not shown true for every row.
    range_pruner: Option<Arc<dyn RangePruner + Send + Sync>>,
}

impl PrewhereAllTrue {
    /// `None` without a prewhere filter, or with one on virtual columns, which the scan reads
    /// apart from the block.
    pub fn try_create(
        func_ctx: FunctionContext,
        schema: &TableSchemaRef,
        prewhere: Option<&PrewhereInfo>,
        filters: Option<&Expr<String>>,
        default_stats: StatisticsOfColumns,
    ) -> Result<Option<PrewhereAllTrue>> {
        let Some(prewhere) = prewhere else {
            return Ok(None);
        };
        if prewhere
            .virtual_column_ids
            .as_ref()
            .is_some_and(|ids| !ids.is_empty())
        {
            return Ok(None);
        }
        let prewhere = prewhere.filter.as_expr(&BUILTIN_FUNCTIONS);
        let prewhere_conjuncts = conjuncts(&prewhere);
        let filter_conjuncts = filters.map(conjuncts).unwrap_or_default();
        let implied_by_filters = prewhere_conjuncts
            .iter()
            .all(|conjunct| filter_conjuncts.contains(conjunct));
        let same = implied_by_filters
            && filter_conjuncts
                .iter()
                .all(|conjunct| prewhere_conjuncts.contains(conjunct));
        let range_pruner = match same {
            true => None,
            false => match RangePrunerCreator::try_create_with_default_stats(
                func_ctx,
                schema,
                Some(&prewhere),
                default_stats,
            ) {
                Ok(pruner) => Some(pruner),
                // The pruner only spares evaluating the filter: the scan goes on without it.
                Err(cause) => {
                    warn!("failed to create the range pruner of the prewhere filter: {cause}");
                    None
                }
            },
        };
        if !implied_by_filters && range_pruner.is_none() {
            return Ok(None);
        }
        Ok(Some(PrewhereAllTrue {
            implied_by_filters,
            range_pruner,
        }))
    }

    /// Whether the prewhere filter is true for every row of the block, given what its
    /// statistics show of the pushed-down filters.
    pub fn evaluate(
        &self,
        filters: RangeResult,
        input: &RangeIndexInput,
        metas: Option<&HashMap<ColumnId, ColumnMeta>>,
    ) -> bool {
        match filters {
            RangeResult::Drop => false,
            RangeResult::KeepAll if self.implied_by_filters => true,
            _ => self
                .range_pruner
                .as_ref()
                .is_some_and(|pruner| pruner.evaluate(input, metas) == RangeResult::KeepAll),
        }
    }
}

/// The conjuncts of a filter, split at the non-nullable ANDs.
fn conjuncts(expr: &Expr<String>) -> Vec<Expr<String>> {
    match expr {
        Expr::FunctionCall(FunctionCall { function, args, .. })
            if matches!(function.signature.name.as_str(), "and" | "and_filters")
                && expr.data_type() == &DataType::Boolean =>
        {
            args.iter().flat_map(conjuncts).collect()
        }
        _ => vec![expr.clone()],
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_catalog::plan::PrewhereInfo;
    use databend_common_catalog::plan::Projection;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Constant;
    use databend_common_expression::Expr;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::Scalar;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::TableSchemaRef;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_functions::BUILTIN_FUNCTIONS;
    use databend_storages_common_pruner::RangeIndexInput;
    use databend_storages_common_pruner::RangeResult;
    use databend_storages_common_table_meta::meta::ColumnStatistics;
    use databend_storages_common_table_meta::meta::StatisticsOfColumns;

    use super::PrewhereAllTrue;

    fn schema() -> TableSchemaRef {
        Arc::new(TableSchema::new(vec![
            TableField::new("a", TableDataType::Number(NumberDataType::Int32)),
            TableField::new("b", TableDataType::Number(NumberDataType::Int32)),
        ]))
    }

    /// `column > value`.
    fn gt(column: &str, value: i32) -> Expr<String> {
        let column = Expr::ColumnRef(ColumnRef {
            span: None,
            id: column.to_string(),
            data_type: DataType::Number(NumberDataType::Int32),
            display_name: column.to_string(),
        });
        let value = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(value.into()),
            data_type: DataType::Number(NumberDataType::Int32),
        });
        check_function(None, "gt", &[], vec![column, value], &BUILTIN_FUNCTIONS).unwrap()
    }

    fn and(left: Expr<String>, right: Expr<String>) -> Expr<String> {
        check_function(
            None,
            "and_filters",
            &[],
            vec![left, right],
            &BUILTIN_FUNCTIONS,
        )
        .unwrap()
    }

    fn prewhere_all_true(prewhere: &Expr<String>, filters: &Expr<String>) -> PrewhereAllTrue {
        let prewhere = PrewhereInfo {
            output_columns: Projection::Columns(vec![]),
            prewhere_columns: Projection::Columns(vec![]),
            remain_columns: Projection::Columns(vec![]),
            filter: prewhere.as_remote_expr(),
            virtual_column_ids: None,
        };
        PrewhereAllTrue::try_create(
            FunctionContext::default(),
            &schema(),
            Some(&prewhere),
            Some(filters),
            Default::default(),
        )
        .unwrap()
        .unwrap()
    }

    #[test]
    fn test_prewhere_all_true() {
        // A block where `a` is in [0, 10] and `b` in [7, 9].
        let stats: StatisticsOfColumns = [(0, 0, 10), (1, 7, 9)]
            .into_iter()
            .map(|(id, min, max)| {
                let stat = ColumnStatistics::new(
                    Scalar::Number(min.into()),
                    Scalar::Number(max.into()),
                    0,
                    0,
                    None,
                );
                (id, stat)
            })
            .collect();
        let input = RangeIndexInput::from_columns(&stats);
        let all_true =
            |prewhere: &PrewhereAllTrue, filters| prewhere.evaluate(filters, &input, None);

        // The prewhere filter is the pushed-down filter: true where it is.
        let prewhere = prewhere_all_true(&gt("b", 6), &gt("b", 6));
        assert!(prewhere.range_pruner.is_none());
        assert!(all_true(&prewhere, RangeResult::KeepAll));
        assert!(!all_true(&prewhere, RangeResult::KeepSome));
        assert!(!all_true(&prewhere, RangeResult::Drop));

        // A conjunct of the pushed-down filter: also where the other conjunct may be false.
        let prewhere = prewhere_all_true(&gt("b", 6), &and(gt("a", 5), gt("b", 6)));
        assert!(all_true(&prewhere, RangeResult::KeepAll));
        assert!(all_true(&prewhere, RangeResult::KeepSome));
        let prewhere = prewhere_all_true(&gt("a", 5), &and(gt("a", 5), gt("b", 6)));
        assert!(!all_true(&prewhere, RangeResult::KeepSome));

        // Not among the conjuncts of the pushed-down filter: by its own statistics only.
        let prewhere = prewhere_all_true(&and(gt("a", 5), gt("b", 6)), &gt("b", 6));
        assert!(!all_true(&prewhere, RangeResult::KeepAll));
        let prewhere = prewhere_all_true(&gt("b", 6), &gt("a", 5));
        assert!(all_true(&prewhere, RangeResult::KeepSome));
        let prewhere = prewhere_all_true(&gt("b", 8), &gt("a", 5));
        assert!(!all_true(&prewhere, RangeResult::KeepAll));
    }

    #[test]
    fn test_prewhere_all_true_without_prewhere() {
        let prewhere = PrewhereAllTrue::try_create(
            FunctionContext::default(),
            &schema(),
            None,
            Some(&gt("b", 6)),
            Default::default(),
        )
        .unwrap();
        assert!(prewhere.is_none());
    }
}
