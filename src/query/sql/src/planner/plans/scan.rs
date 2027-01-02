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

use databend_common_ast::ast::SampleConfig;
use databend_common_catalog::plan::InvertedIndexInfo;
use databend_common_catalog::plan::VectorIndexInfo;
use databend_common_catalog::statistics::BasicColumnStatistics;
use databend_common_catalog::table::TableStatistics;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::stat_distribution::StatCardinality;
use databend_common_expression::types::DataType;
use databend_common_statistics::Histogram;
use databend_common_statistics::StatCount;
use databend_storages_common_table_meta::meta::ColumnCountMinSketch;
use databend_storages_common_table_meta::meta::ColumnTopN;
use databend_storages_common_table_meta::table::ChangeType;

use crate::ColumnSet;
use crate::IndexType;
use crate::Symbol;
use crate::optimizer::ir::ColumnStatSet;
use crate::optimizer::ir::CountMinSketchSet;
use crate::optimizer::ir::Distribution;
use crate::optimizer::ir::PhysicalProperty;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::RelationalProperty;
use crate::optimizer::ir::RequiredProperty;
use crate::optimizer::ir::SelectivityEstimator;
use crate::optimizer::ir::StatContext;
use crate::optimizer::ir::StatInfo;
use crate::optimizer::ir::Statistics as OpStatistics;
use crate::optimizer::ir::TopNSet;
use crate::plans::Operator;
use crate::plans::PhysicalOperator;
use crate::plans::RelOp;
use crate::plans::ScalarExpr;
use crate::plans::ScanRuntimeFilter;
use crate::plans::SortItem;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Prewhere {
    // columns needed to be output after prewhere scan
    pub output_columns: ColumnSet,
    // columns needed to conduct prewhere filter
    pub prewhere_columns: ColumnSet,
    // prewhere filter predicates
    pub predicates: Vec<ScalarExpr>,
}

#[derive(Clone, Debug)]
pub struct ScanColumnStatistics {
    pub basic: BasicColumnStatistics,
    /// Domain unit for lazy synthesis; Datum no longer carries the logical type.
    /// Sampled histograms do not use this construction input.
    pub histogram_spacing_unit: f64,
    /// The exact sum of the non-NULL values of the column over all the rows of
    /// the table, typed as `sum` returns it without the Nullable wrapper. Only a
    /// scan that reads every row, unfiltered, may use it.
    pub sum: Option<Scalar>,
    /// Whether `basic` may count fewer NULLs than the column has, so that its null count is
    /// only a lower bound, as for a field of a nullable tuple (`collect_statistics.rs`).
    pub null_count_lower_bound: bool,
}

#[derive(Clone, Debug, Default)]
pub struct Statistics {
    // statistics will be ignored in comparison and hashing
    pub table_stats: Option<TableStatistics>,
    /// True when `table_stats.num_rows` and column `null_count`s are upper-bound estimates
    /// (e.g. an Iceberg snapshot with active position/equality delete files).
    pub num_rows_is_estimate: bool,
    // statistics will be ignored in comparison and hashing
    pub column_stats: HashMap<Symbol, Option<ScanColumnStatistics>>,
    pub histograms: HashMap<Symbol, Option<Histogram>>,
    pub top_n: HashMap<Symbol, ColumnTopN>,
    pub count_min_sketch: HashMap<Symbol, ColumnCountMinSketch>,
    /// Top-N stats that may come from an older snapshot, with the number of
    /// rows they summarize. Only a hint for heuristics, see
    /// `ColumnStatisticsProvider::approx_top_n`.
    pub approx_top_n: HashMap<Symbol, (ColumnTopN, u64)>,
    pub column_data_types: HashMap<Symbol, DataType>,
    pub virtual_columns: ColumnSet,
    pub total_table_columns: usize,
}

impl Statistics {
    /// Date uses days and Timestamp uses microseconds. Both temporal types use
    /// the same reference interval; other domains use their native numeric unit.
    /// Decimal Datum values have already been normalized by their declared scale.
    pub fn histogram_spacing_unit(data_type: &databend_common_expression::types::DataType) -> f64 {
        use databend_common_expression::types::DataType;
        use databend_common_expression::types::timestamp::MICROS_PER_SEC;

        match data_type.remove_nullable() {
            DataType::Timestamp | DataType::TimestampTz | DataType::TimestampNtz => {
                (86_400 * MICROS_PER_SEC) as f64
            }
            _ => 1.0,
        }
    }

    /// Uncompressed bytes per row of `column`, when storage recorded its size.
    pub fn column_bytes_per_row(&self, column: Symbol) -> Option<f64> {
        let num_rows = self.table_stats.as_ref()?.num_rows.filter(|&r| r > 0)?;
        let mem_size = self
            .column_stats
            .get(&column)?
            .as_ref()?
            .basic
            .in_memory_size();
        (mem_size > 0).then(|| (mem_size as f64 / num_rows as f64).max(1.0))
    }
}

#[derive(Clone, Debug, Default)]
pub struct Scan {
    pub table_index: IndexType,
    pub columns: ColumnSet,
    pub push_down_predicates: Option<Vec<ScalarExpr>>,
    /// Row Access Policy predicates. Set during binding when a table has an
    /// associated RAP. Carried through the optimizer to physical plan building,
    /// where they are constant-folded and enforced by a Filter [SECURE] pipeline
    /// operator. They may also be included in storage pushdown/prewhere for
    /// pruning and row selection, but are redacted from plan display and still
    /// enforced by the secure filter.
    pub secure_predicates: Option<Vec<ScalarExpr>>,
    pub limit: Option<usize>,
    pub order_by: Option<Vec<SortItem>>,
    pub prewhere: Option<Prewhere>,
    pub change_type: Option<ChangeType>,
    // Whether to update stream columns.
    pub update_stream_columns: bool,
    pub inverted_index: Option<InvertedIndexInfo>,
    pub vector_index: Option<VectorIndexInfo>,
    // Lazy row fetch.
    pub is_lazy_table: bool,
    pub sample: Option<SampleConfig>,
    pub scan_id: usize,
    pub statistics: Arc<Statistics>,
    /// Join runtime filters pushed down to this scan.
    pub runtime_filters: Vec<ScanRuntimeFilter>,
}

impl Scan {
    pub fn prune_columns(&self, columns: ColumnSet, prewhere: Option<Prewhere>) -> Self {
        let column_stats = self
            .statistics
            .column_stats
            .iter()
            .filter(|(col, _)| columns.contains(*col))
            .map(|(col, stat)| (*col, stat.clone()))
            .collect();

        let histograms = self
            .statistics
            .histograms
            .iter()
            .filter(|(col, _)| columns.contains(*col))
            .map(|(col, hist)| (*col, hist.clone()))
            .collect();

        let top_n = self
            .statistics
            .top_n
            .iter()
            .filter(|(col, _)| columns.contains(*col))
            .map(|(col, top_n)| (*col, top_n.clone()))
            .collect();
        let count_min_sketch = self
            .statistics
            .count_min_sketch
            .iter()
            .filter(|(col, _)| columns.contains(*col))
            .map(|(col, count_min_sketch)| (*col, count_min_sketch.clone()))
            .collect();
        let approx_top_n = self
            .statistics
            .approx_top_n
            .iter()
            .filter(|(col, _)| columns.contains(*col))
            .map(|(col, top_n)| (*col, top_n.clone()))
            .collect();
        let column_data_types = self
            .statistics
            .column_data_types
            .iter()
            .filter(|(col, _)| columns.contains(*col))
            .map(|(col, data_type)| (*col, data_type.clone()))
            .collect();
        let virtual_columns = self
            .statistics
            .virtual_columns
            .intersection(&columns)
            .copied()
            .collect();

        Scan {
            table_index: self.table_index,
            columns,
            push_down_predicates: self.push_down_predicates.clone(),
            secure_predicates: self.secure_predicates.clone(),
            limit: self.limit,
            order_by: self.order_by.clone(),
            statistics: Arc::new(Statistics {
                table_stats: self.statistics.table_stats,
                num_rows_is_estimate: self.statistics.num_rows_is_estimate,
                column_stats,
                histograms,
                top_n,
                count_min_sketch,
                approx_top_n,
                column_data_types,
                virtual_columns,
                total_table_columns: self.statistics.total_table_columns,
            }),
            prewhere,
            change_type: self.change_type.clone(),
            update_stream_columns: self.update_stream_columns,
            inverted_index: self.inverted_index.clone(),
            vector_index: self.vector_index.clone(),
            is_lazy_table: self.is_lazy_table,
            sample: self.sample.clone(),
            scan_id: self.scan_id,
            runtime_filters: self.runtime_filters.clone(),
        }
    }

    /// Create a derived scan for decorrelation with new columns and scan_id.
    /// Only query-semantic read-path metadata (sample, indexes, security quals) is preserved.
    /// Everything else is explicitly defaulted — the derived scan sits on the
    /// build side of a decorrelated SEMI/ANTI join, not the mutation target.
    pub fn derive_decorrelated_scan(&self, columns: ColumnSet, scan_id: usize) -> Self {
        Scan {
            table_index: self.table_index,
            columns,
            scan_id,
            // Read-path metadata: preserve from the original scan.
            sample: self.sample.clone(),
            inverted_index: self.inverted_index.clone(),
            vector_index: self.vector_index.clone(),
            // Security fields: must be preserved (binding-phase, not optimizer annotation).
            // Note: column references inside secure_predicates are NOT remapped here.
            // The caller (clone_outer_scan) is responsible for remap if needed.
            secure_predicates: self.secure_predicates.clone(),
            // Everything else: explicit default.
            change_type: None,
            update_stream_columns: false,
            is_lazy_table: false,
            push_down_predicates: None,
            limit: None,
            order_by: None,
            prewhere: None,
            statistics: Arc::new(Statistics::default()),
            runtime_filters: vec![],
        }
    }

    pub fn set_update_stream_columns(&mut self, update_stream_columns: bool) {
        self.update_stream_columns = update_stream_columns;
    }

    pub(crate) fn used_columns(&self) -> ColumnSet {
        let mut used_columns = ColumnSet::new();
        if let Some(preds) = &self.push_down_predicates {
            for pred in preds {
                pred.collect_used_columns(&mut used_columns);
            }
        }
        if let Some(preds) = &self.secure_predicates {
            for pred in preds {
                pred.collect_used_columns(&mut used_columns);
            }
        }
        if let Some(prewhere) = &self.prewhere {
            used_columns.extend(prewhere.prewhere_columns.iter());
        }

        used_columns.extend(self.columns.iter());
        used_columns
    }

    /// Whether a predicate evaluated by this scan may depend on other input rows. Adding
    /// predicates to the scan can then change which rows those predicates keep.
    pub fn depends_on_other_rows(&self) -> bool {
        self.push_down_predicates
            .iter()
            .chain(self.secure_predicates.iter())
            .flatten()
            .chain(
                self.prewhere
                    .iter()
                    .flat_map(|prewhere| &prewhere.predicates),
            )
            .any(ScalarExpr::depends_on_other_rows)
    }

    pub fn has_secure_predicates_not_applied_by_prewhere(&self) -> bool {
        let Some(secure_predicates) = &self.secure_predicates else {
            return false;
        };
        if secure_predicates.is_empty() {
            return false;
        }

        let Some(prewhere) = &self.prewhere else {
            return true;
        };

        secure_predicates
            .iter()
            .any(|secure_predicate| !prewhere.predicates.contains(secure_predicate))
    }
}

impl PartialEq for Scan {
    fn eq(&self, other: &Self) -> bool {
        self.table_index == other.table_index
            && self.columns == other.columns
            && self.push_down_predicates == other.push_down_predicates
            && self.secure_predicates == other.secure_predicates
            && self.runtime_filters == other.runtime_filters
    }
}

impl Eq for Scan {}

impl std::hash::Hash for Scan {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.table_index.hash(state);
        for column in self.columns.iter() {
            column.hash(state);
        }
        self.push_down_predicates.hash(state);
        self.secure_predicates.hash(state);
        self.runtime_filters.hash(state);
    }
}

impl Operator for Scan {
    fn rel_op(&self) -> RelOp {
        RelOp::Scan
    }

    fn scalar_expr_iter(&self) -> Box<dyn Iterator<Item = &ScalarExpr> + '_> {
        let push_down_iter = self.push_down_predicates.iter().flatten();

        let secure_predicates_iter = self.secure_predicates.iter().flatten();

        let prewhere_iter = self
            .prewhere
            .iter()
            .flat_map(|prewhere| prewhere.predicates.iter());

        // Chain all iterators together
        Box::new(
            push_down_iter
                .chain(secure_predicates_iter)
                .chain(prewhere_iter),
        )
    }

    fn arity(&self) -> usize {
        0
    }

    fn derive_relational_prop(&self, _rel_expr: &RelExpr) -> Result<Arc<RelationalProperty>> {
        Ok(Arc::new(RelationalProperty {
            output_columns: self.columns.clone(),
            outer_columns: Default::default(),
            used_columns: self.used_columns(),
            orderings: vec![],
            partition_orderings: None,
        }))
    }

    fn derive_stats(&self, _rel_expr: &RelExpr, stat_ctx: &StatContext) -> Result<Arc<StatInfo>> {
        let used_columns = self.used_columns();

        let num_rows = self
            .statistics
            .table_stats
            .as_ref()
            .and_then(|s| s.num_rows);
        let num_rows_is_estimate =
            self.statistics.num_rows_is_estimate && num_rows.is_some_and(|rows| rows > 0);

        let mut column_stats: ColumnStatSet = Default::default();
        for (k, v) in &self.statistics.column_stats {
            // No need to cal histogram for unused columns
            if !used_columns.contains(k) {
                continue;
            }
            if let Some(scan_col_stat) = v {
                let histogram = self.statistics.histograms.get(k).cloned().flatten();
                if let Ok(Some(mut column_stat)) = scan_col_stat.basic.to_column_stat(
                    num_rows,
                    histogram,
                    scan_col_stat.histogram_spacing_unit,
                ) {
                    // A count of NULLs in every row is exact even as a lower bound.
                    if scan_col_stat.null_count_lower_bound
                        && let StatCount::Exact(null_count) = column_stat.null_count()
                        && num_rows != Some(null_count)
                    {
                        let upper =
                            num_rows.map_or(f64::INFINITY, |rows| rows.max(null_count) as f64);
                        column_stat.set_null_count(StatCount::estimate(null_count as f64, upper));
                    }
                    // When delete files make `num_rows` an upper bound, only `null_count == 0`
                    // stays exact; positive null counts are capped at the pre-delete count.
                    if num_rows_is_estimate
                        && let StatCount::Exact(null_count) = column_stat.null_count()
                        && null_count > 0
                    {
                        column_stat.set_null_count(StatCount::estimate(
                            null_count as f64,
                            null_count as f64,
                        ));
                    }
                    column_stats.insert(*k, column_stat);
                }
            }
        }
        let mut output_top_n: TopNSet = self.statistics.top_n.clone();
        let mut output_count_min_sketch: CountMinSketchSet =
            self.statistics.count_min_sketch.clone();

        let precise_cardinality = (!num_rows_is_estimate).then_some(num_rows).flatten();
        let input_cardinality = match (precise_cardinality, num_rows) {
            (Some(exact), _) => Some(StatCardinality::exact(exact)),
            (None, Some(est)) => Some(StatCardinality::estimate(est as f64)),
            (None, None) => None,
        };

        let mut proven_empty = false;
        let cardinality = match (input_cardinality, &self.prewhere) {
            (Some(input_cardinality), Some(prewhere)) => {
                // Derive cardinality
                let mut sb = SelectivityEstimator::new(column_stats, input_cardinality)
                    .with_top_n(std::mem::take(&mut output_top_n))
                    .with_count_min_sketch(std::mem::take(&mut output_count_min_sketch))
                    .with_and_strategy(stat_ctx.filter_and_strategy);
                let cardinality = sb.apply(&prewhere.predicates, &stat_ctx.function_context)?;
                proven_empty = sb.is_proven_empty();
                column_stats = if proven_empty {
                    Default::default()
                } else {
                    sb.into_column_stats()
                };
                cardinality
            }
            (Some(input_cardinality), None) => input_cardinality.value(),
            (_, _) => 0.0,
        };

        // If prewhere is not none, we can't get precise cardinality unless the
        // prewhere is proven to return no rows.
        let precise_cardinality = if proven_empty {
            Some(0)
        } else if self.prewhere.is_none() && self.sample.is_none() {
            precise_cardinality
        } else {
            None
        };
        if self.sample.is_some() {
            output_top_n.clear();
            output_count_min_sketch.clear();
        }

        // SECURITY: When row access policy is active, apply selectivity from
        // secure predicates first (for reasonable cardinality estimation and
        // join ordering), then suppress column statistics to prevent data
        // leakage through statistical inference.
        if self.secure_predicates.is_some() {
            // Emptiness proofs do not use column statistics, so publishing one
            // does not leak them.
            let mut proven_empty = precise_cardinality == Some(0);
            let cardinality = match &self.secure_predicates {
                Some(preds) if !preds.is_empty() => {
                    let input_cardinality = precise_cardinality
                        .map(StatCardinality::exact)
                        .unwrap_or_else(|| StatCardinality::estimate(cardinality));
                    let mut sb = SelectivityEstimator::new(column_stats, input_cardinality)
                        .with_top_n(output_top_n)
                        .with_count_min_sketch(output_count_min_sketch)
                        .with_and_strategy(stat_ctx.filter_and_strategy);
                    let cardinality = sb.apply(preds, &stat_ctx.function_context)?;
                    proven_empty |= sb.is_proven_empty();
                    cardinality
                }
                _ => cardinality,
            };
            return Ok(Arc::new(StatInfo {
                cardinality,
                statistics: OpStatistics {
                    precise_cardinality: proven_empty.then_some(0),
                    column_stats: Default::default(),
                    top_n: Default::default(),
                    count_min_sketch: Default::default(),
                },
            }));
        }

        Ok(Arc::new(StatInfo {
            cardinality,
            statistics: OpStatistics {
                precise_cardinality,
                column_stats,
                top_n: output_top_n,
                count_min_sketch: output_count_min_sketch,
            },
        }))
    }
}

impl PhysicalOperator for Scan {
    fn derive_physical_prop(&self, _rel_expr: &RelExpr) -> Result<PhysicalProperty> {
        Ok(PhysicalProperty {
            distribution: Distribution::Random,
        })
    }

    // Won't be invoked at all, since `PhysicalScan` is leaf node
    fn compute_required_prop_child(
        &self,
        _ctx: Arc<dyn TableContext>,
        _rel_expr: &RelExpr,
        _child_index: usize,
        _required: &RequiredProperty,
    ) -> Result<RequiredProperty> {
        Err(ErrorCode::Internal(
            "Cannot compute required property for children of scan".to_string(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::Scalar;
    use databend_common_expression::types::*;
    use databend_common_statistics::Datum;
    use databend_common_statistics::HistogramBuilder;
    use databend_common_statistics::NdvEstimate;
    use databend_storages_common_table_meta::meta::ColumnTopNEntry;

    use super::*;
    use crate::optimizer::ir::RelExpr;
    use crate::optimizer::ir::SExpr;
    use crate::plans::RelOperator;

    fn empty_column_statistics() -> BasicColumnStatistics {
        BasicColumnStatistics::new(None, None, 0, 0, NdvEstimate::upper_bound(0.0), None).unwrap()
    }

    #[test]
    fn test_derive_scan_preserves_bind_time_metadata() {
        let original = Scan {
            table_index: 42,
            columns: [Symbol::new(1), Symbol::new(2), Symbol::new(3)]
                .into_iter()
                .collect(),
            statistics: Arc::new(Statistics {
                column_stats: [
                    (
                        Symbol::new(1),
                        Some(ScanColumnStatistics {
                            basic: empty_column_statistics(),
                            histogram_spacing_unit: Statistics::histogram_spacing_unit(
                                &DataType::Timestamp,
                            ),
                            sum: None,
                            null_count_lower_bound: false,
                        }),
                    ),
                    (
                        Symbol::new(2),
                        Some(ScanColumnStatistics {
                            basic: empty_column_statistics(),
                            histogram_spacing_unit: Statistics::histogram_spacing_unit(
                                &DataType::TimestampTz.wrap_nullable(),
                            ),
                            sum: None,
                            null_count_lower_bound: false,
                        }),
                    ),
                    (Symbol::new(3), None),
                ]
                .into_iter()
                .collect(),
                ..Default::default()
            }),
            scan_id: 10,
            sample: Some(SampleConfig {
                row_level: None,
                block_level: Some(50.0),
            }),
            change_type: Some(ChangeType::Append),
            update_stream_columns: true,
            is_lazy_table: true,
            secure_predicates: Some(vec![]),
            // Optimizer-phase fields set to non-default to verify they get reset.
            limit: Some(100),
            order_by: Some(vec![]),
            ..Default::default()
        };

        let new_columns = [Symbol::new(10), Symbol::new(20), Symbol::new(30)]
            .into_iter()
            .collect();
        let derived = original.derive_decorrelated_scan(new_columns, 99);

        // New columns and scan_id must be replaced.
        assert_eq!(
            derived.columns,
            [Symbol::new(10), Symbol::new(20), Symbol::new(30)]
                .into_iter()
                .collect()
        );
        assert_eq!(derived.scan_id, 99);
        assert_eq!(derived.table_index, 42);

        // Query-semantic read-path metadata must be preserved.
        assert_eq!(derived.sample, original.sample);

        // Security fields must be preserved.
        assert_eq!(derived.secure_predicates, Some(vec![]));

        // Everything else must be reset to default.
        assert_eq!(derived.change_type, None);
        assert!(!derived.update_stream_columns);
        assert!(!derived.is_lazy_table);

        // Optimizer-phase fields must be reset.
        assert!(derived.push_down_predicates.is_none());
        assert!(derived.limit.is_none());
        assert!(derived.order_by.is_none());
        assert!(derived.prewhere.is_none());
        assert!(derived.statistics.column_stats.is_empty());
        let pruned =
            original.prune_columns([Symbol::new(1), Symbol::new(3)].into_iter().collect(), None);
        assert_eq!(pruned.statistics.column_stats.len(), 2);
        assert_eq!(
            pruned.statistics.column_stats[&Symbol::new(1)]
                .as_ref()
                .unwrap()
                .histogram_spacing_unit,
            86_400.0 * 1_000_000.0
        );
        assert!(pruned.statistics.column_stats[&Symbol::new(3)].is_none());
        assert_eq!(Statistics::histogram_spacing_unit(&DataType::Date), 1.0);
    }

    #[test]
    fn test_sampled_scan_clears_top_n_stats() -> Result<()> {
        let column = Symbol::new(1);
        let top_n = ColumnTopN {
            capacity: 1,
            values: vec![ColumnTopNEntry {
                scalar: Scalar::Number(NumberScalar::UInt64(42)),
                count: 37,
                error: 0,
            }],
            min_index: None,
        };
        let statistics = Arc::new(Statistics {
            table_stats: Some(TableStatistics {
                num_rows: Some(100),
                ..Default::default()
            }),
            top_n: [(column, top_n)].into_iter().collect(),
            ..Default::default()
        });
        let scan = Scan {
            columns: [column].into_iter().collect(),
            statistics,
            ..Default::default()
        };
        let s_expr = SExpr::create_leaf(RelOperator::Scan(scan.clone()));
        let rel_expr = RelExpr::with_s_expr(&s_expr);
        let stats = scan.derive_stats(
            &rel_expr,
            &StatContext::without_settings(Default::default()),
        )?;
        assert!(stats.statistics.top_n.contains_key(&column));
        assert_eq!(stats.statistics.precise_cardinality, Some(100));

        let sampled_scan = Scan {
            sample: Some(SampleConfig {
                row_level: None,
                block_level: Some(50.0),
            }),
            ..scan
        };
        let sampled_s_expr = SExpr::create_leaf(RelOperator::Scan(sampled_scan.clone()));
        let sampled_rel_expr = RelExpr::with_s_expr(&sampled_s_expr);
        let sampled_stats = sampled_scan.derive_stats(
            &sampled_rel_expr,
            &StatContext::without_settings(Default::default()),
        )?;
        assert!(sampled_stats.statistics.top_n.is_empty());
        assert_eq!(sampled_stats.statistics.precise_cardinality, None);

        Ok(())
    }

    #[test]
    fn test_derive_stats_passes_scan_inputs_to_column_stat() -> Result<()> {
        // The provider row count is unknown, so only the scan's 3000 rows
        // (20 NULL) can reduce the upper to 2980. An upper-only NDV cannot
        // synthesize a histogram, so a histogram must be the supplied one.
        let column = Symbol::new(1);
        let basic = BasicColumnStatistics::new(
            Some(Datum::Int(0)),
            Some(Datum::Int(10_000)),
            20,
            24_000,
            NdvEstimate::upper_bound(5000.0),
            None,
        )
        .unwrap();
        let histogram = HistogramBuilder::from_ndv(
            12,
            2980,
            Some((Datum::Int(0), Datum::Int(10_000))),
            32,
            1.0,
        )
        .unwrap();
        let scan = Scan {
            columns: [column].into_iter().collect(),
            statistics: Arc::new(Statistics {
                table_stats: Some(TableStatistics {
                    num_rows: Some(3000),
                    ..Default::default()
                }),
                column_stats: [(
                    column,
                    Some(ScanColumnStatistics {
                        basic,
                        histogram_spacing_unit: 1.0,
                        sum: None,
                        null_count_lower_bound: false,
                    }),
                )]
                .into_iter()
                .collect(),
                histograms: [(column, Some(histogram.clone()))].into_iter().collect(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let s_expr = SExpr::create_leaf(RelOperator::Scan(scan.clone()));
        let stats = scan.derive_stats(
            &RelExpr::with_s_expr(&s_expr),
            &StatContext::without_settings(Default::default()),
        )?;
        let stat = &stats.statistics.column_stats[&column];
        assert_eq!(stat.ndv(), NdvEstimate::upper_bound(2980.0));
        let crate::optimizer::ir::ColumnStat::Int {
            histogram: Some(actual),
            ..
        } = stat
        else {
            panic!("the supplied histogram must reach the column statistics");
        };
        assert_eq!(Histogram::Int(actual.clone()), histogram);
        Ok(())
    }

    #[test]
    fn test_derive_stats_inexact_num_rows_blocks_precise_cardinality_except_proven_empty()
    -> Result<()> {
        let non_null_col = Symbol::new(1);
        let nullable_col = Symbol::new(2);
        let basic_non_null = BasicColumnStatistics::new(
            Some(Datum::Int(1)),
            Some(Datum::Int(100)),
            0,
            800,
            NdvEstimate::exact(100.0),
            Some(100),
        )
        .unwrap();
        let basic_nullable = BasicColumnStatistics::new(
            Some(Datum::Int(1)),
            Some(Datum::Int(50)),
            20,
            800,
            NdvEstimate::exact(50.0),
            Some(100),
        )
        .unwrap();

        let scan = Scan {
            columns: [non_null_col, nullable_col].into_iter().collect(),
            statistics: Arc::new(Statistics {
                table_stats: Some(TableStatistics {
                    num_rows: Some(100),
                    ..Default::default()
                }),
                num_rows_is_estimate: true,
                column_stats: [
                    (
                        non_null_col,
                        Some(ScanColumnStatistics {
                            basic: basic_non_null,
                            histogram_spacing_unit: 1.0,
                            sum: None,
                            null_count_lower_bound: false,
                        }),
                    ),
                    (
                        nullable_col,
                        Some(ScanColumnStatistics {
                            basic: basic_nullable,
                            histogram_spacing_unit: 1.0,
                            sum: None,
                            null_count_lower_bound: false,
                        }),
                    ),
                ]
                .into_iter()
                .collect(),
                ..Default::default()
            }),
            ..Default::default()
        };

        let s_expr = SExpr::create_leaf(RelOperator::Scan(scan.clone()));
        let stats = scan.derive_stats(
            &RelExpr::with_s_expr(&s_expr),
            &StatContext::without_settings(Default::default()),
        )?;
        // CBO retains estimated cardinality 100.0, while `precise_cardinality` is suppressed
        // so `RuleFoldCountAggregate` does not fold `COUNT(*)` / `COUNT(col)` over unapplied deletes.
        assert_eq!(stats.cardinality, 100.0);
        assert_eq!(stats.statistics.precise_cardinality, None);
        assert_eq!(
            stats.statistics.column_stats[&non_null_col].null_count(),
            StatCount::exact(0)
        );
        assert_eq!(
            stats.statistics.column_stats[&nullable_col]
                .null_count()
                .exact_value(),
            None
        );

        Ok(())
    }
}
