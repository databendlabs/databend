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

use std::collections::BTreeMap;
use std::sync::Arc;

use databend_common_exception::Result;
use parking_lot::RwLock;

use super::mutation_locality::contains_target_scan;
use super::mutation_locality::matched_target_stays_local;
use crate::BindContext;
use crate::ColumnSet;
use crate::Metadata;
use crate::Symbol;
use crate::binder::MutationStrategy;
use crate::binder::MutationType;
use crate::optimizer::ir::PExpr;
use crate::plans::Exchange;
use crate::plans::Filter;
use crate::plans::Join;
use crate::plans::JoinType;
use crate::plans::Mutation;
use crate::plans::PhysicalRelOperator;
use crate::plans::Scan;

fn dummy_mutation(
    mutation_type: MutationType,
    strategy: MutationStrategy,
    target_table_index: usize,
    target_scan_id: usize,
    row_id_index: Symbol,
) -> Mutation {
    Mutation {
        catalog_name: "default".to_string(),
        database_name: "default".to_string(),
        table_name: "t".to_string(),
        bind_context: Box::new(BindContext::new()),
        required_columns: Box::new(ColumnSet::new()),
        metadata: Arc::new(RwLock::new(Metadata::default())),
        mutation_type,
        matched_evaluators: vec![],
        unmatched_evaluators: vec![],
        target_table_index,
        target_scan_id,
        target_field_symbols: BTreeMap::new(),
        strategy,
        distributed: true,
        row_id_shuffle: true,
        row_id_index,
        source_lazy_tables: vec![],
        lock_guard: None,
        no_effect: false,
        predicate_column_index: None,
        direct_filter: vec![],
        truncate_table: false,
        expected_ttl: None,
        in_place: None,
    }
}

fn scan_pexpr(table_index: usize, scan_id: usize, cols: &[Symbol]) -> PExpr {
    PExpr::create_leaf(Arc::new(PhysicalRelOperator::Scan(Scan {
        table_index,
        scan_id,
        columns: cols.iter().copied().collect(),
        ..Default::default()
    })))
}

fn broadcast_pexpr(child: PExpr) -> PExpr {
    PExpr::create_unary(
        Arc::new(PhysicalRelOperator::Exchange(Exchange::Broadcast)),
        Arc::new(child),
    )
}

fn join_pexpr(join_type: JoinType, probe: PExpr, build: PExpr) -> PExpr {
    PExpr::create_binary(
        Arc::new(PhysicalRelOperator::Join(Join {
            join_type,
            ..Default::default()
        })),
        Arc::new(probe),
        Arc::new(build),
    )
}

#[test]
fn test_decorrelated_scan_copy_with_same_table_index_and_row_id_is_rejected() -> Result<()> {
    let row_id = Symbol::new(3);
    let mutation = dummy_mutation(
        MutationType::Update,
        MutationStrategy::MatchedOnly,
        0,
        10,
        row_id,
    );

    // Real target scan (`scan_id = 10`, producing `row_id`) on probe side stays local.
    let real_probe = join_pexpr(
        JoinType::Inner,
        scan_pexpr(0, 10, &[Symbol::new(1), row_id]),
        broadcast_pexpr(scan_pexpr(1, 20, &[Symbol::new(2)])),
    );
    assert!(matched_target_stays_local(&real_probe, &mutation)?);
    assert!(contains_target_scan(&real_probe, 10));

    // A `derive_decorrelated_scan` copy shares `table_index = 0` and may even still carry
    // `row_id` (re-added by `add_column_indexes_to_scans`), but has a distinct `scan_id = 99`.
    // If it ever lands on the probe side while the real target (`scan_id = 10`) is on the
    // broadcast build side, `matched_target_stays_local` MUST return false.
    let decorrelated_copy_on_probe = join_pexpr(
        JoinType::Inner,
        scan_pexpr(0, 99, &[Symbol::new(1), row_id]),
        broadcast_pexpr(scan_pexpr(0, 10, &[Symbol::new(1), row_id])),
    );
    assert!(!matched_target_stays_local(
        &decorrelated_copy_on_probe,
        &mutation
    )?);
    assert!(!contains_target_scan(
        decorrelated_copy_on_probe.child(0)?,
        10
    ));
    Ok(())
}

#[test]
fn test_filter_above_mark_and_outer_right_join_rules() -> Result<()> {
    let row_id = Symbol::new(3);
    let cow_update = dummy_mutation(
        MutationType::Update,
        MutationStrategy::MatchedOnly,
        0,
        10,
        row_id,
    );

    // `Filter(marker) -> Join(RightMark, target, Broadcast(source))` on CoW keeps target local.
    let mark_plan = PExpr::create_unary(
        Arc::new(PhysicalRelOperator::Filter(Filter { predicates: vec![] })),
        Arc::new(join_pexpr(
            JoinType::RightMark,
            scan_pexpr(0, 10, &[row_id]),
            broadcast_pexpr(scan_pexpr(1, 20, &[Symbol::new(2)])),
        )),
    );
    assert!(matched_target_stays_local(&mark_plan, &cow_update)?);

    // `Right` join is valid only at the outer join of a `MixedMatched` `MERGE`, never on
    // `MatchedOnly` or nested inside the probe side.
    let right_plan = join_pexpr(
        JoinType::Right,
        scan_pexpr(0, 10, &[row_id]),
        broadcast_pexpr(scan_pexpr(1, 20, &[Symbol::new(2)])),
    );
    assert!(!matched_target_stays_local(&right_plan, &cow_update)?);

    let mixed_merge = dummy_mutation(
        MutationType::Merge,
        MutationStrategy::MixedMatched,
        0,
        10,
        row_id,
    );
    assert!(matched_target_stays_local(&right_plan, &mixed_merge)?);

    let nested_right_in_probe = join_pexpr(
        JoinType::Right,
        right_plan,
        broadcast_pexpr(scan_pexpr(2, 30, &[Symbol::new(4)])),
    );
    assert!(!matched_target_stays_local(
        &nested_right_in_probe,
        &mixed_merge
    )?);
    Ok(())
}
