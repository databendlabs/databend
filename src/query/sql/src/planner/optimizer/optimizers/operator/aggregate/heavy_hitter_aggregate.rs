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

//! Heavy hitter aggregation for `GROUP BY k1 [, k2] ORDER BY COUNT(*) DESC [, ...] LIMIT n`.
//!
//! A local pure `COUNT(*)` aggregation (1–2 group keys) ordered first by
//! `COUNT(*) DESC` is annotated for the adaptive two-pass hash-bucket executor
//! (`AdaptiveTopKCount`): Pass 1 hashes grouping keys into 65536 L2-resident
//! `u16` buckets per worker while caching post-filter blocks up to `1 GiB`
//! (`min(1 GiB, memory_limit / 8)`); Pass 2 aggregates only the heaviest
//! buckets (replaying from the in-memory cache when it fits, or rescanning FUSE
//! otherwise) and certifies exact Top-K counts against the maximum unselected
//! bucket count (`outside`), falling back transparently to full exact
//! aggregation whenever buckets are flat or cannot settle.
//!
//! The rewrite applies only when a rescan reads the same rows: the input must
//! be deterministic operators over one scan of a FUSE table. It also applies
//! only when S3-aware cost heuristics expect it to be faster, see
//! `HeavyHitterAggregateOptimizer::worth_rewriting`. Distributed plans,
//! aggregations with additional aggregate functions, and `> 2` grouping keys
//! are not rewritten.

use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::topk_count::buckets::NUM_BUCKETS;
use databend_common_functions::topk_count::is_topk_bucket_key_type;

use crate::ColumnEntry;
use crate::Metadata;
use crate::ScalarExpr;
use crate::Symbol;
use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::ExprVisitor;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::VisitAction;
use crate::plans::AdaptiveTopKCountInfo;
use crate::plans::Aggregate;
use crate::plans::AggregateFunction;
use crate::plans::EvalScalar;
use crate::plans::Operator;
use crate::plans::RelOperator;
use crate::plans::Scan;
use crate::plans::Sort;
use crate::plans::SortItem;

/// The largest `limit + offset` the rewrite applies to.
const MAX_LIMIT: usize = 1000;
/// Maximum number of `GROUP BY` keys supported by the hash-bucket path.
/// Capped at 2 keys: 3+ key aggregations are often nearly unique and rarely
/// amortize an extra object-store scan.
const MAX_GROUP_KEYS: usize = 2;
/// Below this many groups (or rows) the aggregation is cheap and the rewrite gains little.
const MIN_GROUPS: f64 = 1_000_000.0;
/// Minimum estimated distinct groups when any grouping key is variable-width
/// (`String`/`Binary`). Variable-width scans frequently overflow the 1 GiB Pass-1
/// RAM cache and pay a 2nd object-store scan, so only massive unfiltered string
/// aggregations (e.g. ClickBench Q17/Q34/Q35) amortize the 2nd scan.
const MIN_VARIABLE_WIDTH_GROUPS: f64 = 10_000_000.0;
/// A filter keeping a smaller share of the scanned rows costs more to evaluate
/// again than the aggregation it saves.
const MIN_FILTER_SELECTIVITY: f64 = 0.1;
/// Without top-N stats, a key with a known point NDV above this fraction of
/// input rows is almost unique and expected to have no heavy hitters.
const MAX_GROUPS_PER_ROW: f64 = 0.9;
/// Maximum estimated raw fixed-width key bytes (`1 GiB`, matching the Pass-1
/// in-memory chunk cache cap) when all grouping keys are fixed-width without a
/// selective filter. Allows Q16 (`UserID`, ~763 MiB) and Q36 (`ClientIP`, ~381 MiB)
/// to replay Pass 2 from RAM at 1.0x S3 I/O while skipping wider unfiltered
/// fixed-width scans that would overflow and pay 2x S3 I/O.
const MAX_FIXED_WIDTH_KEY_BYTES: usize = 1024 * 1024 * 1024;
/// Filter selectivity at or below which a fixed-width-key scan is considered
/// selective enough to stay inside the Pass-1 post-filter cache.
const SELECTIVE_FILTER_THRESHOLD: f64 = 0.5;

pub struct HeavyHitterAggregateOptimizer {
    opt_ctx: Arc<OptimizerContext>,
    /// Applies the rewrite to every matching query, skipping the cost heuristics.
    force: bool,
}

impl HeavyHitterAggregateOptimizer {
    pub fn new(opt_ctx: Arc<OptimizerContext>, force: bool) -> Self {
        Self { opt_ctx, force }
    }

    pub fn optimize_sync(&mut self, s_expr: SExpr) -> Result<SExpr> {
        Ok(s_expr.accept(self)?.unwrap_or(s_expr))
    }

    /// Rewrites `s_expr` if it is a matching `TopN`, or a `Sort` with a limit.
    fn try_rewrite(&self, s_expr: &SExpr) -> Result<Option<SExpr>> {
        let (order_by, limit) = match s_expr.plan() {
            RelOperator::TopN(top_n) => (&top_n.items, top_n.candidate_count()),
            RelOperator::Sort(Sort {
                items,
                limit: Some(limit),
                ..
            }) => (items, *limit),
            _ => return Ok(None),
        };
        let (eval_scalar, agg_expr) = match s_expr.unary_child().plan() {
            RelOperator::Aggregate(_) => (None, s_expr.unary_child()),
            RelOperator::EvalScalar(eval_scalar) => {
                let child = s_expr.unary_child().unary_child();
                if !matches!(child.plan(), RelOperator::Aggregate(_)) {
                    return Ok(None);
                }
                (Some(eval_scalar), child)
            }
            _ => return Ok(None),
        };
        let RelOperator::Aggregate(aggregate) = agg_expr.plan() else {
            unreachable!()
        };
        if !(1..=MAX_LIMIT).contains(&limit) {
            return Ok(None);
        }
        let Some(count_column) = orders_by_count(order_by, eval_scalar, aggregate) else {
            return Ok(None);
        };
        if !(1..=MAX_GROUP_KEYS).contains(&aggregate.group_items.len())
            || aggregate.grouping_sets.is_some()
            || !aggregate
                .group_items
                .iter()
                .all(|item| is_topk_bucket_key_type(&item.scalar.data_type()))
        {
            return Ok(None);
        }

        // The adaptive executor runs on one node and only rewrites pure COUNT(*):
        // extra aggregates force Pass 1 to read additional payload columns from S3.
        if self.opt_ctx.get_enable_distributed_optimization()
            || aggregate.aggregate_functions.len() != 1
        {
            return Ok(None);
        }

        let input = agg_expr.unary_child();
        let input_columns = &input.derive_relational_prop()?.output_columns;
        let group_keys: Vec<Symbol> = aggregate
            .group_items
            .iter()
            .map(|item| item.index)
            .collect();
        if !group_keys.iter().all(|key| input_columns.contains(key)) {
            return Ok(None);
        }
        let fixed_key_bytes = fixed_width_group_key_bytes(aggregate);
        if !self.force && !self.worth_rewriting(input, &group_keys, fixed_key_bytes, limit)? {
            return Ok(None);
        }
        if !can_rescan_input(input, &self.opt_ctx.get_metadata().read()) {
            return Ok(None);
        }

        let likely_candidates = if group_keys.len() == 1 {
            has_frequency_evidence(input, group_keys[0], limit).unwrap_or(false)
        } else {
            false
        };

        // Keep the original input and exact aggregation as a lazy fallback.
        let mut adaptive = aggregate.clone();
        adaptive.adaptive_topk_count = Some(AdaptiveTopKCountInfo {
            limit,
            count_column,
            has_secondary_sort: order_by.len() > 1,
            likely_candidates,
        });
        let agg_expr = agg_expr.replace_plan(Arc::new(adaptive.into()));
        let rewritten = match eval_scalar {
            None => s_expr.replace_children([Arc::new(agg_expr)]),
            Some(_) => s_expr.replace_children([Arc::new(
                s_expr.unary_child().replace_children([Arc::new(agg_expr)]),
            )]),
        };
        Ok(Some(rewritten))
    }

    /// Whether the rewrite is expected to be faster than aggregating every row.
    ///
    /// A two-pass bucket scan either replays post-filter chunks from the 1 GiB
    /// Pass-1 RAM cache (1.0x S3 I/O) or pays a second S3 scan to avoid a huge
    /// variable-width hash table, so:
    /// - the input and estimated group count must be large (`>= MIN_GROUPS`);
    /// - a filter must be cheap to evaluate and keep enough rows (`> 10%`);
    /// - when all grouping keys are fixed-width (no `String`/`Binary` key), only
    ///   enable if either a selective filter (`<= 50%`) is present or estimated
    ///   raw key bytes fit inside the `1 GiB` Pass-1 RAM cache;
    /// - when any grouping key is variable-width (`String`/`Binary`), require no
    ///   filter below the aggregation and high estimated cardinality (`>= 10M`)
    ///   so filtered or medium-cardinality string queries stay on single-pass agg;
    /// - if any key has a known base-table point NDV indicating almost-unique
    ///   rows (without top-N stats proving hot keys), skip the rewrite.
    ///
    /// These are estimates; the result is exact whatever they decide.
    fn worth_rewriting(
        &self,
        input: &SExpr,
        group_keys: &[Symbol],
        fixed_key_bytes: Option<usize>,
        limit: usize,
    ) -> Result<bool> {
        let Some(scan) = find_scan(input) else {
            return Ok(false);
        };
        let stat_info = input.derive_cardinality(self.opt_ctx.get_stat_context())?;
        let rows = stat_info.cardinality;
        if rows < MIN_GROUPS {
            return Ok(false);
        }

        let scanned = scan
            .statistics
            .table_stats
            .and_then(|stats| stats.num_rows)
            .map_or(rows, |num_rows| num_rows as f64);

        let mut est_groups = 1.0_f64;
        let mut any_known_unique = false;
        for &key in group_keys {
            if let Some(stat) = stat_info.statistics.column_stats.get(&key) {
                let ndv = stat.ndv();
                let key_groups = ndv.expected.unwrap_or(ndv.upper).min(rows);
                est_groups = (est_groups * key_groups.max(1.0)).min(rows);
            } else {
                est_groups = rows;
            }
            // Check uniqueness against base-table statistics when available so a
            // filter on another column does not make a skewed key (with base NDV
            // larger than filtered rows) look like a unique primary key.
            let is_unique = if let Some(Some(base_stat)) = scan.statistics.column_stats.get(&key) {
                scanned > 0.0
                    && base_stat.basic.ndv().expected.is_some_and(|expected| {
                        expected.min(scanned) / scanned > MAX_GROUPS_PER_ROW
                    })
            } else if let Some(stat) = stat_info.statistics.column_stats.get(&key) {
                stat.ndv()
                    .expected
                    .is_some_and(|expected| expected.min(rows) / rows > MAX_GROUPS_PER_ROW)
            } else {
                false
            };
            any_known_unique |= is_unique;
        }
        if est_groups < MIN_GROUPS {
            return Ok(false);
        }

        let mut predicates = vec![];
        collect_predicates(input, &mut predicates);
        if !predicates.is_empty() {
            if !predicates
                .iter()
                .all(|predicate| is_cheap_predicate(predicate))
            {
                return Ok(false);
            }
            if scanned > 0.0 && rows / scanned <= MIN_FILTER_SELECTIVITY {
                return Ok(false);
            }
        }

        if let Some(key_bytes) = fixed_key_bytes {
            // Fixed-width keys aggregate cheaply in a single pass; avoid 2x S3 I/O
            // unless a selective filter is present or raw keys fit in the 1 GiB cache.
            let has_selective_filter = !predicates.is_empty()
                && scanned > 0.0
                && rows / scanned <= SELECTIVE_FILTER_THRESHOLD;
            let est_key_bytes = rows * key_bytes as f64;
            if !has_selective_filter && est_key_bytes > MAX_FIXED_WIDTH_KEY_BYTES as f64 {
                return Ok(false);
            }
        } else {
            // Variable-width keys (String/Binary) often overflow the 1 GiB Pass-1 RAM
            // cache and pay a 2nd object-store scan. Require no filter below the
            // aggregation and >= 10M estimated groups so unfiltered high-cardinality
            // string queries (Q17/Q34/Q35) win while filtered medium-cardinality
            // string queries (Q13/Q15) stay on single-pass agg.
            if !predicates.is_empty() || est_groups < MIN_VARIABLE_WIDTH_GROUPS {
                return Ok(false);
            }
        }

        if group_keys.len() == 1
            && let Some(likely) = has_frequency_evidence(input, group_keys[0], limit)
        {
            return Ok(likely);
        }
        Ok(!any_known_unique)
    }
}

impl ExprVisitor for HeavyHitterAggregateOptimizer {
    fn visit(&mut self, s_expr: &SExpr) -> Result<VisitAction> {
        Ok(match self.try_rewrite(s_expr)? {
            Some(rewritten) => VisitAction::Replace(rewritten),
            None => VisitAction::Continue,
        })
    }
}

#[async_trait::async_trait]
impl Optimizer for HeavyHitterAggregateOptimizer {
    fn name(&self) -> String {
        "HeavyHitterAggregateOptimizer".to_string()
    }

    async fn optimize(&mut self, s_expr: SExpr) -> Result<SExpr> {
        self.optimize_sync(s_expr)
    }
}

/// Sum of raw fixed-width key byte widths if *every* group key is fixed-width,
/// or `None` if any group key is variable-width (`String`/`Binary`).
fn fixed_width_group_key_bytes(aggregate: &Aggregate) -> Option<usize> {
    let mut total = 0usize;
    for item in &aggregate.group_items {
        total = total.saturating_add(fixed_key_byte_width(&item.scalar.data_type())?);
    }
    Some(total)
}

fn fixed_key_byte_width(data_type: &DataType) -> Option<usize> {
    match data_type.remove_nullable() {
        DataType::Boolean | DataType::Number(NumberDataType::Int8 | NumberDataType::UInt8) => {
            Some(1)
        }
        DataType::Number(NumberDataType::Int16 | NumberDataType::UInt16) => Some(2),
        DataType::Number(NumberDataType::Int32 | NumberDataType::UInt32) | DataType::Date => {
            Some(4)
        }
        DataType::Number(NumberDataType::Int64 | NumberDataType::UInt64)
        | DataType::Timestamp
        | DataType::TimestampNtz => Some(8),
        DataType::Decimal(size) => Some(match size.precision() {
            0..=18 => 8,
            19..=38 => 16,
            _ => 32,
        }),
        _ => None,
    }
}

/// Cost evidence only, including stale ANALYZE. Assuming filters retain the
/// same fraction of each key, scaling frequencies and rows cancels out. None
/// means the column has no usable frequency hint, not that it has no hot keys.
fn has_frequency_evidence(input: &SExpr, key: Symbol, limit: usize) -> Option<bool> {
    let (top_n, rows) = find_scan(input)?.statistics.approx_top_n.get(&key)?;
    if *rows == 0 {
        return None;
    }
    let threshold = 2.0 * *rows as f64 / (NUM_BUCKETS as f64);
    Some(
        top_n
            .values
            .iter()
            .filter(|entry| entry.count.saturating_sub(entry.error) as f64 > threshold)
            .count()
            >= limit,
    )
}

/// Returns the output symbol of the `COUNT(*)` aggregate if `order_by[0]` is
/// `COUNT(*) DESC` of `aggregate`.
///
/// Later sort keys break ties: when present, the executor requires the k-th
/// exact count to strictly exceed the heaviest unselected bucket count so no
/// unselected group can tie for a Top-K slot.
fn orders_by_count(
    order_by: &[SortItem],
    eval_scalar: Option<&EvalScalar>,
    aggregate: &Aggregate,
) -> Option<Symbol> {
    let first = order_by.first()?;
    if first.asc {
        return None;
    }
    let mut index = first.index;
    if let Some(eval_scalar) = eval_scalar
        && let Some(item) = eval_scalar.items.iter().find(|item| item.index == index)
    {
        let ScalarExpr::BoundColumnRef(column) = &item.scalar else {
            return None;
        };
        index = column.column.index;
    }
    aggregate.aggregate_functions.iter().find_map(|item| {
        (item.index == index
            && matches!(
                &item.scalar,
                ScalarExpr::AggregateFunction(AggregateFunction {
                    func_name,
                    distinct: false,
                    params,
                    args,
                    sort_descs,
                    ..
                }) if func_name == "count" && params.is_empty() && args.is_empty() && sort_descs.is_empty()
            ))
        .then_some(item.index)
    })
}

/// The scan of an input accepted by [`can_rescan_input`].
fn find_scan(s_expr: &SExpr) -> Option<&Scan> {
    match s_expr.plan() {
        RelOperator::Scan(scan) => Some(scan),
        _ => s_expr.children().find_map(find_scan),
    }
}

/// The filter predicates of an input accepted by [`can_rescan_input`].
fn collect_predicates<'a>(s_expr: &'a SExpr, predicates: &mut Vec<&'a ScalarExpr>) {
    match s_expr.plan() {
        RelOperator::Filter(filter) => predicates.extend(&filter.predicates),
        RelOperator::Scan(scan) => {
            predicates.extend(scan.push_down_predicates.iter().flatten());
            predicates.extend(scan.prewhere.iter().flat_map(|p| &p.predicates));
        }
        _ => {}
    }
    for child in s_expr.children() {
        collect_predicates(child, predicates);
    }
}

/// Whether evaluating `predicate` again is cheap: comparisons of a column with
/// constants, NULL tests, and their combinations. Such predicates are also
/// the ones block statistics can prune by.
fn is_cheap_predicate(predicate: &ScalarExpr) -> bool {
    let is_operand = |scalar: &ScalarExpr| {
        matches!(
            scalar,
            ScalarExpr::BoundColumnRef(_)
                | ScalarExpr::ConstantExpr(_)
                | ScalarExpr::TypedConstantExpr(_, _)
        )
    };
    match predicate {
        ScalarExpr::ConstantExpr(_) | ScalarExpr::TypedConstantExpr(_, _) => true,
        ScalarExpr::FunctionCall(call) => match call.func_name.as_str() {
            "and" | "or" | "and_filters" | "or_filters" | "not" | "is_true" => {
                call.arguments.iter().all(is_cheap_predicate)
            }
            "eq" | "noteq" | "gt" | "gte" | "lt" | "lte" | "is_null" | "is_not_null" => {
                call.arguments.iter().all(is_operand)
            }
            _ => false,
        },
        _ => false,
    }
}

/// Whether scanning `input` again in the same query reads the same rows.
fn can_rescan_input(input: &SExpr, metadata: &Metadata) -> bool {
    let mut scans = 0;
    can_rescan_inner(input, metadata, &mut scans) && scans == 1
}

fn can_rescan_inner(s_expr: &SExpr, metadata: &Metadata, scans: &mut usize) -> bool {
    let deterministic = s_expr
        .plan()
        .scalar_expr_iter()
        .all(ScalarExpr::is_deterministic);
    let supported = match s_expr.plan() {
        RelOperator::Filter(_) | RelOperator::EvalScalar(_) => true,
        RelOperator::Scan(scan) => {
            *scans += 1;
            can_rescan(scan, metadata)
        }
        _ => false,
    };
    deterministic
        && supported
        && s_expr
            .children()
            .all(|child| can_rescan_inner(child, metadata, scans))
}

fn can_rescan(scan: &Scan, metadata: &Metadata) -> bool {
    let table = metadata.table(scan.table_index).table();
    table.engine() == "FUSE"
        && scan.limit.is_none()
        && scan.sample.is_none()
        && scan.change_type.is_none()
        && scan.secure_predicates.is_none()
        && scan.inverted_index.is_none()
        && scan.vector_index.is_none()
        && scan
            .push_down_predicates
            .iter()
            .flatten()
            .chain(
                scan.prewhere
                    .iter()
                    .flat_map(|prewhere| &prewhere.predicates),
            )
            .all(ScalarExpr::is_deterministic)
        && scan.prewhere.as_ref().is_none_or(|prewhere| {
            prewhere.output_columns.is_subset(&scan.columns)
                && prewhere.prewhere_columns.is_subset(&scan.columns)
        })
        && scan.columns.iter().all(|column| {
            matches!(
                metadata.column(*column),
                ColumnEntry::BaseTableColumn(column)
                    if column.path_indices.is_none() && column.virtual_expr.is_none()
            )
        })
}
