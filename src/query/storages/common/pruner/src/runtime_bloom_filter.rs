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

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::runtime_filter_info::ExactKeyFilter;
use databend_common_catalog::runtime_filter_info::RuntimeBloomFilter;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::EvaluateOptions;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::MutableBitmap;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::ExprBloomFilter;

#[derive(Clone)]
pub enum RuntimeFilterPredicateRef {
    Bloom {
        probe_expr: Expr<FieldIndex>,
        filter: RuntimeBloomFilter,
    },
    Exact {
        probe_exprs: Vec<Expr<FieldIndex>>,
        filter: Arc<dyn ExactKeyFilter>,
    },
}

#[derive(Clone)]
pub struct BloomRuntimeFilterRef {
    pub kind: RuntimeFilterPredicateRef,
    pub stats: Arc<RuntimeFilterStats>,
    pub sample_rows: u64,
}

/// Projects a single [`RuntimeFilterEntry`] onto `schema` as either an exact hash-set filter or a
/// Split-Block Bloom Filter predicate.
pub fn project_runtime_filter_entry(
    entry: &RuntimeFilterEntry,
    use_exact: bool,
    schema: &DataSchema,
) -> Option<BloomRuntimeFilterRef> {
    let project_expr =
        |expr: &Expr<String>| expr.clone().project_column_ref(|n| schema.index_of(n)).ok();
    let kind = if use_exact {
        let exact = entry.exact.as_ref()?;
        let probe_exprs = exact
            .probe_exprs
            .iter()
            .map(project_expr)
            .collect::<Option<Vec<_>>>()?;
        RuntimeFilterPredicateRef::Exact {
            probe_exprs,
            filter: exact.filter.clone(),
        }
    } else {
        RuntimeFilterPredicateRef::Bloom {
            probe_expr: project_expr(&entry.probe_expr)?,
            filter: entry.bloom.as_ref()?.filter.clone(),
        }
    };
    let sample_rows = RuntimeFilterStats::bloom_sample_rows(entry.build_rows);
    Some(BloomRuntimeFilterRef {
        kind,
        stats: entry.stats.clone(),
        sample_rows,
    })
}

/// Selects usable exact and bloom runtime filters whose referenced columns pass `column_usable`,
/// returning `(selected_entries_with_use_exact_flag, deduplicated_column_names)`.
pub fn select_usable_runtime_filters(
    entries: Vec<RuntimeFilterEntry>,
    mut column_usable: impl FnMut(&str) -> bool,
) -> (Vec<(RuntimeFilterEntry, bool)>, Vec<String>) {
    let exact_flags: Vec<bool> = entries
        .iter()
        .map(|entry| {
            entry.enabled
                && entry.exact.as_ref().is_some_and(|exact| {
                    !exact.probe_exprs.is_empty()
                        && exact
                            .probe_exprs
                            .iter()
                            .all(|expr| expr.column_refs().keys().all(|name| column_usable(name)))
                })
        })
        .collect();

    let mut covered_by_exact = HashSet::new();
    for (entry, &is_exact) in entries.iter().zip(&exact_flags) {
        if is_exact && let Some(exact) = &entry.exact {
            covered_by_exact.extend(exact.covered_filter_ids.iter().copied());
        }
    }

    let mut selected = Vec::new();
    let mut column_names = Vec::new();
    for (entry, is_exact) in entries.into_iter().zip(exact_flags) {
        if !entry.enabled {
            continue;
        }
        let probe_exprs = if is_exact {
            entry.exact.as_ref().unwrap().probe_exprs.as_slice()
        } else if !covered_by_exact.contains(&entry.id)
            && entry.bloom.is_some()
            && entry
                .probe_expr
                .column_refs()
                .keys()
                .all(|name| column_usable(name))
        {
            std::slice::from_ref(&entry.probe_expr)
        } else {
            continue;
        };

        for name in probe_exprs
            .iter()
            .flat_map(|expr| expr.column_refs().into_keys())
        {
            if !column_names.contains(&name) {
                column_names.push(name);
            }
        }
        selected.push((entry, is_exact));
    }

    (selected, column_names)
}

/// Evaluates all active [`BloomRuntimeFilterRef`]s on `block` (`QueryWorkerPool` CPU path),
/// updating adaptive sampling statistics and returning the combined selection bitmap.
pub fn eval_bloom_runtime_filters(
    runtime_filters: &[BloomRuntimeFilterRef],
    func_ctx: &FunctionContext,
    block: &DataBlock,
    num_rows: usize,
) -> Result<Option<MutableBitmap>> {
    let bloom_start = Instant::now();

    let mut bitmaps = Vec::with_capacity(runtime_filters.len());
    let evaluator = Evaluator::new(block, func_ctx, &BUILTIN_FUNCTIONS);
    let eval_col = |expr: &Expr<FieldIndex>, allow_encoded: bool| -> Result<_> {
        let value = evaluator
            .partial_run(expr, None, &mut EvaluateOptions::default(), allow_encoded)
            .map_err(|err| Evaluator::map_err(err, expr))?;
        Ok(value.convert_to_full_column(expr.data_type(), num_rows))
    };

    for runtime_filter in runtime_filters {
        if runtime_filter.stats.bloom_disabled() {
            continue;
        }
        let filter_start = Instant::now();
        let bitmap = match &runtime_filter.kind {
            RuntimeFilterPredicateRef::Bloom { probe_expr, filter } => {
                ExprBloomFilter::new(filter).apply(eval_col(probe_expr, true)?)?
            }
            RuntimeFilterPredicateRef::Exact {
                probe_exprs,
                filter,
            } => {
                let cols = probe_exprs
                    .iter()
                    .map(|expr| eval_col(expr, false))
                    .collect::<Result<Vec<_>>>()?;
                filter
                    .filter_columns(&cols, num_rows)?
                    .into_mut()
                    .right_or_else(Bitmap::make_mut)
            }
        };
        runtime_filter.stats.record_bloom(
            filter_start.elapsed().as_nanos() as u64,
            bitmap.null_count() as u64,
            bitmap.len() as u64,
            runtime_filter.sample_rows,
        );
        bitmaps.push(bitmap);
    }

    let result_bitmap = bitmaps.into_iter().reduce(|acc, b| {
        let rhs: Bitmap = b.into();
        acc & &rhs
    });

    let bloom_duration = bloom_start.elapsed();
    Profile::record_usize_profile(
        ProfileStatisticsName::RuntimeFilterBloomTime,
        bloom_duration.as_nanos() as usize,
    );

    Ok(result_bitmap)
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::runtime_filter_info::RuntimeFilterBloom;
    use databend_common_catalog::runtime_filter_info::RuntimeFilterExact;
    use databend_common_catalog::sbbf::Sbbf;
    use databend_common_expression::Column;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::DataField;
    use databend_common_expression::FromData;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;

    use super::*;

    struct TestExactSet(Vec<i64>);

    impl ExactKeyFilter for TestExactSet {
        fn filter_columns(&self, probe_columns: &[Column], num_rows: usize) -> Result<Bitmap> {
            let col = probe_columns[0].as_number().unwrap().as_int64().unwrap();
            let mut bm = MutableBitmap::with_capacity(num_rows);
            for &v in col.iter() {
                bm.push(self.0.contains(&v));
            }
            Ok(bm.into())
        }
    }

    #[test]
    fn test_select_and_eval_exact_and_bloom_runtime_filters() {
        let col_ref = |name: &str| {
            Expr::ColumnRef(ColumnRef {
                span: None,
                id: name.to_string(),
                data_type: DataType::Number(NumberDataType::Int64),
                display_name: name.to_string(),
            })
        };
        let mut sbbf = Sbbf::new_with_ndv_fpp(16, 0.01).unwrap();
        // Dummy non-matching bloom on id=10 that MUST be suppressed because Exact covers [10, 11].
        sbbf.insert_hash(0xdead_beef);

        let entries = vec![
            RuntimeFilterEntry {
                id: 10,
                probe_expr: col_ref("item_id"),
                bloom: Some(RuntimeFilterBloom {
                    filter: Arc::new(sbbf),
                }),
                exact: Some(RuntimeFilterExact {
                    probe_exprs: vec![col_ref("item_id")],
                    covered_filter_ids: vec![10, 11],
                    filter: Arc::new(TestExactSet(vec![20, 40])),
                }),
                inlist: None,
                inlist_value_count: 0,
                min_max: None,
                stats: Arc::new(RuntimeFilterStats::new()),
                build_rows: 2,
                build_table_rows: None,
                enabled: true,
            },
            RuntimeFilterEntry {
                id: 11,
                probe_expr: col_ref("site_id"),
                bloom: Some(RuntimeFilterBloom {
                    filter: Arc::new(Sbbf::new_with_ndv_fpp(16, 0.01).unwrap()),
                }),
                exact: None,
                inlist: None,
                inlist_value_count: 0,
                min_max: None,
                stats: Arc::new(RuntimeFilterStats::new()),
                build_rows: 2,
                build_table_rows: None,
                enabled: true,
            },
        ];

        let (selected, cols) = select_usable_runtime_filters(entries, |n| n == "item_id");
        assert_eq!(selected.len(), 1);
        assert!(selected[0].1);
        assert_eq!(cols, vec!["item_id".to_string()]);

        let schema = DataSchema::new(vec![DataField::new(
            "item_id",
            DataType::Number(NumberDataType::Int64),
        )]);
        let projected: Vec<_> = selected
            .iter()
            .filter_map(|(e, ex)| project_runtime_filter_entry(e, *ex, &schema))
            .collect();
        assert_eq!(projected.len(), 1);

        let block =
            DataBlock::new_from_columns(vec![Int64Type::from_data(vec![10i64, 20, 30, 40])]);
        let bm: Bitmap =
            eval_bloom_runtime_filters(&projected, &FunctionContext::default(), &block, 4)
                .unwrap()
                .unwrap()
                .into();
        let bits: Vec<bool> = bm.iter().collect();
        assert_eq!(bits, vec![false, true, false, true]);
    }
}
