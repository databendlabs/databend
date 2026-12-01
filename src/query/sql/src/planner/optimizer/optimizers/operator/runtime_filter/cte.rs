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

//! Runtime filters on the producer of a materialized CTE.
//!
//! A join runtime filter predicate that the push-down rules move to a
//! `MaterializedCTERef` is recorded on that consumer: the consumer rows it
//! rejects cannot reach the join that built it with a matchable key. When
//! every consumer of a CTE holds a filter on the same producer expression, the
//! producer can keep only the rows whose key is in the union of those filters.
//! The union becomes a [`CteRuntimeFilter`] whose predicate is pushed into the
//! producer with the same rules.
//!
//! The producer scans wait for every source of the union, so the build side
//! of a source must not wait for the producer, directly or through other
//! runtime filters and CTEs.

use std::collections::HashMap;
use std::collections::HashSet;

use databend_common_exception::Result;

use crate::MetadataRef;
use crate::Symbol;
use crate::Visibility;
use crate::binder::ColumnBindingBuilder;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::StatContext;
use crate::plans::BoundColumnRef;
use crate::plans::CteRuntimeFilter;
use crate::plans::MaterializedCTERef;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::VisitorMut;

/// Plans the runtime filters on the producer of `cte_name`.
///
/// `main` is the second child of the CTE's `Sequence`, after its runtime
/// filters were planned. `ctes` holds the planned `MaterializedCTE` expression
/// of every CTE planned so far, and the unplanned ones of the others.
pub(super) fn plan_cte_runtime_filters(
    metadata: &MetadataRef,
    stat_ctx: &StatContext,
    cte_name: &str,
    main: &SExpr,
    ctes: &HashMap<String, SExpr>,
) -> Result<Vec<CteRuntimeFilter>> {
    let mut consumers = Vec::new();
    if !collect_consumers(main, cte_name, false, &mut consumers) || consumers.is_empty() {
        return Ok(vec![]);
    }

    let index = PlanIndex::build(main, ctes);
    let planner = SourcePlanner {
        cte_name,
        index: &index,
        stat_ctx,
    };
    let mut coverage = Vec::with_capacity(consumers.len());
    for consumer in &consumers {
        coverage.push(planner.consumer_sources(metadata, consumer)?);
    }

    let mut filters = Vec::new();
    for (probe_key, _) in &coverage[0] {
        let mut sources = Vec::new();
        for candidates in &coverage {
            let Some((_, source)) = candidates.iter().find(|(key, _)| key == probe_key) else {
                sources.clear();
                break;
            };
            if !sources.contains(&source.id) {
                sources.push(source.id);
            }
        }
        if sources.is_empty() {
            continue;
        }
        filters.push(CteRuntimeFilter {
            id: metadata.write().next_join_runtime_filter_key(),
            probe_key: probe_key.clone(),
            sources,
        });
    }
    Ok(filters)
}

/// Collects the consumers of `cte_name`. Returns false if a consumer is in a
/// recursive CTE: its steps build their pipelines only when they run, so its
/// joins cannot publish keys before the producer runs.
fn collect_consumers<'a>(
    s_expr: &'a SExpr,
    cte_name: &str,
    in_recursive_cte: bool,
    consumers: &mut Vec<&'a MaterializedCTERef>,
) -> bool {
    let in_recursive_cte = in_recursive_cte
        || matches!(s_expr.plan(), RelOperator::UnionAll(union) if !union.cte_scan_names.is_empty());
    if let RelOperator::MaterializedCTERef(cte_ref) = s_expr.plan() {
        if cte_ref.cte_name == cte_name {
            if in_recursive_cte {
                return false;
            }
            consumers.push(cte_ref);
        }
        return true;
    }
    s_expr
        .children()
        .all(|child| collect_consumers(child, cte_name, in_recursive_cte, consumers))
}

/// The joins that build each runtime filter, and the sources of each CTE
/// runtime filter, in the expressions a producer may wait for.
struct PlanIndex<'a> {
    joins: HashMap<usize, &'a SExpr>,
    cte_filters: HashMap<usize, &'a [usize]>,
    ctes: &'a HashMap<String, SExpr>,
}

impl<'a> PlanIndex<'a> {
    fn build(main: &'a SExpr, ctes: &'a HashMap<String, SExpr>) -> Self {
        let mut index = PlanIndex {
            joins: HashMap::new(),
            cte_filters: HashMap::new(),
            ctes,
        };
        index.add(main);
        for cte in ctes.values() {
            index.add(cte);
        }
        index
    }

    fn add(&mut self, s_expr: &'a SExpr) {
        match s_expr.plan() {
            RelOperator::Join(join) => {
                for filter in &join.runtime_filters {
                    self.joins.insert(filter.id, s_expr);
                }
            }
            RelOperator::MaterializedCTE(cte) => {
                for filter in &cte.runtime_filters {
                    self.cte_filters.insert(filter.id, &filter.sources);
                }
            }
            _ => {}
        }
        for child in s_expr.children() {
            self.add(child);
        }
    }
}

struct Source {
    id: usize,
    build_rows: f64,
}

struct SourcePlanner<'a> {
    cte_name: &'a str,
    index: &'a PlanIndex<'a>,
    stat_ctx: &'a StatContext,
}

impl SourcePlanner<'_> {
    /// For each producer expression that the consumer holds a filter on, the
    /// source with the smallest estimated build side, in the consumer's order.
    fn consumer_sources(
        &self,
        metadata: &MetadataRef,
        consumer: &MaterializedCTERef,
    ) -> Result<Vec<(ScalarExpr, Source)>> {
        let mut sources: Vec<(ScalarExpr, Source)> = Vec::new();
        for filter in &consumer.runtime_filters {
            let Some(probe_key) = producer_probe_key(metadata, consumer, &filter.probe_key)? else {
                continue;
            };
            let Some(source) = self.resolve_source(filter.id)? else {
                continue;
            };
            match sources.iter_mut().find(|(key, _)| *key == probe_key) {
                Some((_, best)) if source.build_rows < best.build_rows => *best = source,
                Some(_) => {}
                None => sources.push((probe_key, source)),
            }
        }
        Ok(sources)
    }

    /// `id` if its build side does not wait for the producer. Otherwise a
    /// filter whose keys contain the keys of `id` and whose build side does not.
    fn resolve_source(&self, id: usize) -> Result<Option<Source>> {
        let Some(join) = self.index.joins.get(&id) else {
            return Ok(None);
        };
        let candidate = if self.waits_for_producer(join.child(1)?) {
            self.superset_source(join, id)?
        } else {
            Some((id, *join))
        };
        let Some((id, join)) = candidate else {
            return Ok(None);
        };
        let build_rows = join
            .child(1)?
            .derive_cardinality(self.stat_ctx)?
            .cardinality;
        Ok(Some(Source { id, build_rows }))
    }

    /// A filter below the build side of `join` whose build key is the same
    /// column as the build key of filter `id`. Every operator between them
    /// only removes rows, repeats rows or adds NULL keys, so its keys contain
    /// the keys of `id`.
    fn superset_source<'a>(
        &self,
        join: &'a SExpr,
        id: usize,
    ) -> Result<Option<(usize, &'a SExpr)>> {
        let RelOperator::Join(plan) = join.plan() else {
            return Ok(None);
        };
        let Some(column) = plan
            .runtime_filters
            .iter()
            .find(|filter| filter.id == id)
            .and_then(|filter| connector_column(&filter.build_key))
        else {
            return Ok(None);
        };

        let mut node = join.child(1)?;
        loop {
            let next = match node.plan() {
                RelOperator::Join(plan) => {
                    for filter in &plan.runtime_filters {
                        if connector_column(&filter.build_key) == Some(column)
                            && !self.waits_for_producer(node.child(1)?)
                        {
                            return Ok(Some((filter.id, node)));
                        }
                    }
                    let mut next = None;
                    for child in node.children() {
                        if child
                            .derive_relational_prop()?
                            .output_columns
                            .contains(&column)
                        {
                            next = Some(child);
                            break;
                        }
                    }
                    next
                }
                RelOperator::EvalScalar(eval) => (!eval
                    .items
                    .iter()
                    .any(|item| item.index == column && !is_column(&item.scalar, column)))
                .then(|| node.child(0))
                .transpose()?,
                RelOperator::Aggregate(aggregate) => aggregate
                    .group_items
                    .iter()
                    .any(|item| item.index == column && is_column(&item.scalar, column))
                    .then(|| node.child(0))
                    .transpose()?,
                RelOperator::Filter(_)
                | RelOperator::Sort(_)
                | RelOperator::Limit(_)
                | RelOperator::Window(_) => Some(node.child(0)?),
                _ => None,
            };
            let Some(next) = next else {
                return Ok(None);
            };
            node = next;
        }
    }

    /// Whether running `s_expr` requires output of the producer.
    fn waits_for_producer(&self, s_expr: &SExpr) -> bool {
        DependencyCheck {
            cte_name: self.cte_name,
            index: self.index,
            visited_filters: HashSet::new(),
            visited_ctes: HashSet::new(),
        }
        .waits(s_expr)
    }
}

/// Follows the runtime filters and CTEs that an expression waits for, and
/// reports whether one of them reads the producer of `cte_name`.
struct DependencyCheck<'a> {
    cte_name: &'a str,
    index: &'a PlanIndex<'a>,
    visited_filters: HashSet<usize>,
    visited_ctes: HashSet<String>,
}

impl DependencyCheck<'_> {
    fn waits(&mut self, s_expr: &SExpr) -> bool {
        match s_expr.plan() {
            RelOperator::MaterializedCTERef(cte_ref) => {
                if cte_ref.cte_name == self.cte_name {
                    return true;
                }
                if !self.visited_ctes.insert(cte_ref.cte_name.clone()) {
                    return false;
                }
                match self.index.ctes.get(&cte_ref.cte_name) {
                    Some(cte) => self.waits(cte),
                    None => true,
                }
            }
            RelOperator::Scan(scan) => scan
                .runtime_filters
                .iter()
                .any(|filter| self.filter_waits(filter.id)),
            // Its input is produced by the enclosing recursive CTE.
            RelOperator::RecursiveCteScan(_) => true,
            _ => s_expr.children().any(|child| self.waits(child)),
        }
    }

    /// A scan with filter `id` waits until the filter's build sides finish.
    fn filter_waits(&mut self, id: usize) -> bool {
        if !self.visited_filters.insert(id) {
            return false;
        }
        if let Some(sources) = self.index.cte_filters.get(&id) {
            return sources.iter().any(|source| self.filter_waits(*source));
        }
        match self.index.joins.get(&id).map(|join| join.child(1)) {
            Some(Ok(build)) => self.waits(build),
            // The filter is built outside the indexed expressions.
            _ => true,
        }
    }
}

/// Rewrites a consumer probe key over the producer's columns, with the
/// producer's column bindings, so that equal keys of different consumers
/// compare equal.
fn producer_probe_key(
    metadata: &MetadataRef,
    consumer: &MaterializedCTERef,
    probe_key: &ScalarExpr,
) -> Result<Option<ScalarExpr>> {
    struct Rewriter<'a> {
        metadata: &'a MetadataRef,
        mapping: &'a HashMap<Symbol, Symbol>,
        mapped: bool,
    }

    impl VisitorMut<'_> for Rewriter<'_> {
        fn visit_bound_column_ref(&mut self, col: &mut BoundColumnRef) -> Result<()> {
            let Some(&column) = self.mapping.get(&col.column.index) else {
                self.mapped = false;
                return Ok(());
            };
            let metadata = self.metadata.read();
            let entry = metadata.column(column);
            let data_type = entry.data_type();
            if data_type != *col.column.data_type {
                self.mapped = false;
                return Ok(());
            }
            col.column = ColumnBindingBuilder::new(
                entry.name(),
                column,
                Box::new(data_type),
                Visibility::Visible,
            )
            .build();
            Ok(())
        }
    }

    let mut probe_key = probe_key.clone();
    let mut rewriter = Rewriter {
        metadata,
        mapping: &consumer.column_mapping,
        mapped: true,
    };
    rewriter.visit(&mut probe_key)?;
    Ok(rewriter.mapped.then_some(probe_key))
}

/// The column behind a key whose value equals the column's value.
fn connector_column(scalar: &ScalarExpr) -> Option<Symbol> {
    match scalar {
        ScalarExpr::BoundColumnRef(column) => Some(column.column.index),
        ScalarExpr::CastExpr(cast) if !cast.is_try => {
            let ScalarExpr::BoundColumnRef(column) = cast.argument.as_ref() else {
                return None;
            };
            (cast.target_type.remove_nullable() == column.column.data_type.remove_nullable())
                .then_some(column.column.index)
        }
        _ => None,
    }
}

fn is_column(scalar: &ScalarExpr, column: Symbol) -> bool {
    matches!(scalar, ScalarExpr::BoundColumnRef(c) if c.column.index == column)
}
