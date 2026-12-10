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

use std::sync::Arc;

use databend_common_catalog::TableStatistics;
use databend_common_exception::Result;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;

use super::*;
use crate::Metadata;
use crate::Symbol;
use crate::plans::DummyTableScan;
use crate::plans::Scan;
use crate::plans::Statistics;

fn int64_col(name: &str, idx: usize, nullable: bool) -> BoundColumnRef {
    let ty = if nullable {
        DataType::Number(NumberDataType::Int64).wrap_nullable()
    } else {
        DataType::Number(NumberDataType::Int64)
    };
    BoundColumnRef {
        span: None,
        column: ColumnBindingBuilder::new(
            name.to_string(),
            Symbol::new(idx),
            Box::new(ty),
            Visibility::Visible,
        )
        .build(),
    }
}

fn agg_item(
    out_idx: usize,
    name: &str,
    distinct: bool,
    args: Vec<ScalarExpr>,
    ret: DataType,
) -> ScalarItem {
    ScalarItem {
        scalar: ScalarExpr::AggregateFunction(AggregateFunction {
            span: None,
            func_name: name.to_string(),
            distinct,
            params: vec![],
            args,
            return_type: Box::new(ret),
            display_name: name.to_string(),
            sort_descs: vec![],
        }),
        index: Symbol::new(out_idx),
    }
}

fn uint64() -> DataType {
    DataType::Number(NumberDataType::UInt64)
}

fn nullable_int64() -> DataType {
    DataType::Number(NumberDataType::Int64).wrap_nullable()
}

fn scan_child(num_rows: Option<u64>) -> (StatContext, SExpr) {
    let scan = Scan {
        table_index: 0,
        columns: [0, 1, 2].into_iter().map(Symbol::new).collect(),
        statistics: Arc::new(Statistics {
            table_stats: Some(TableStatistics {
                num_rows,
                number_of_blocks: Some(1),
                number_of_segments: Some(1),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    (
        StatContext::without_settings(Default::default()),
        SExpr::create_leaf(scan),
    )
}

#[test]
fn test_splits_global_count_distinct_with_decomposable_companions() -> Result<()> {
    let (stat_ctx, scan) = scan_child(Some(10_000));
    let metadata = Metadata::default_ref();
    for i in 0..8 {
        metadata
            .write()
            .add_derived_column(format!("c{i}"), uint64());
    }
    let x = ScalarExpr::BoundColumnRef(int64_col("x", 1, true));
    let y = ScalarExpr::BoundColumnRef(int64_col("y", 2, true));
    let agg = Aggregate {
        group_items: vec![],
        aggregate_functions: vec![
            agg_item(3, "count", false, vec![], uint64()),
            agg_item(4, "count_distinct", false, vec![x], uint64()),
            agg_item(
                5,
                "sum0",
                false,
                vec![y.clone()],
                DataType::Number(NumberDataType::Int64),
            ),
            agg_item(6, "min", false, vec![y.clone()], nullable_int64()),
            agg_item(7, "max", false, vec![y], nullable_int64()),
        ],
        ..Default::default()
    };

    let rule = RuleSplitGroupedCountDistinct::new(stat_ctx, metadata.clone());
    let mut state = TransformResult::new();
    rule.apply(
        &SExpr::create_unary(Arc::new(agg.into()), Arc::new(scan)),
        &mut state,
    )?;
    let rewritten = state.results().first().expect("expected split");

    let outer: Aggregate = rewritten.plan().clone().try_into()?;
    let inner: Aggregate = rewritten.child(0)?.plan().clone().try_into()?;
    assert!(outer.group_items.is_empty());
    assert_eq!(inner.group_items.len(), 1);
    assert_eq!(inner.aggregate_functions.len(), 4);

    let outer_names: Vec<_> = outer
        .aggregate_functions
        .iter()
        .map(|it| match &it.scalar {
            ScalarExpr::AggregateFunction(f) => f.func_name.as_str(),
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(outer_names, vec!["sum0", "count", "sum0", "min", "max"]);
    assert_eq!(metadata.read().columns().len(), 12);
    Ok(())
}

#[test]
fn test_splits_global_when_table_stats_missing() -> Result<()> {
    let (stat_ctx, scan) = scan_child(None);
    let metadata = Metadata::default_ref();
    let x = ScalarExpr::BoundColumnRef(int64_col("x", 1, true));
    let agg = Aggregate {
        group_items: vec![],
        aggregate_functions: vec![agg_item(3, "count", true, vec![x], uint64())],
        ..Default::default()
    };

    let rule = RuleSplitGroupedCountDistinct::new(stat_ctx, metadata);
    let mut state = TransformResult::new();
    rule.apply(
        &SExpr::create_unary(Arc::new(agg.into()), Arc::new(scan)),
        &mut state,
    )?;
    assert_eq!(state.results().len(), 1);
    Ok(())
}

#[test]
fn test_skips_global_when_input_cardinality_known_below_threshold() -> Result<()> {
    let (stat_ctx, small_scan) = scan_child(Some(50));
    let metadata = Metadata::default_ref();
    let x = ScalarExpr::BoundColumnRef(int64_col("x", 1, true));
    let agg = Aggregate {
        group_items: vec![],
        aggregate_functions: vec![agg_item(3, "count_distinct", false, vec![x], uint64())],
        ..Default::default()
    };

    let rule = RuleSplitGroupedCountDistinct::new(stat_ctx, metadata);
    let mut state = TransformResult::new();
    rule.apply(
        &SExpr::create_unary(Arc::new(agg.clone().into()), Arc::new(small_scan)),
        &mut state,
    )?;
    assert!(state.results().is_empty());

    // DummyTableScan has precise_cardinality == Some(1) < 100 -> also skipped.
    rule.apply(
        &SExpr::create_unary(
            Arc::new(agg.into()),
            Arc::new(SExpr::create_leaf(DummyTableScan::new())),
        ),
        &mut state,
    )?;
    assert!(state.results().is_empty());
    Ok(())
}

#[test]
fn test_deduplicates_multiple_count_distinct_on_same_column() -> Result<()> {
    let (stat_ctx, scan) = scan_child(Some(10_000));
    let metadata = Metadata::default_ref();
    let x = ScalarExpr::BoundColumnRef(int64_col("x", 1, true));
    let agg = Aggregate {
        group_items: vec![],
        aggregate_functions: vec![
            agg_item(3, "count", true, vec![x.clone()], uint64()),
            agg_item(4, "count_distinct", false, vec![x], uint64()),
        ],
        ..Default::default()
    };

    let rule = RuleSplitGroupedCountDistinct::new(stat_ctx, metadata);
    let mut state = TransformResult::new();
    rule.apply(
        &SExpr::create_unary(Arc::new(agg.into()), Arc::new(scan)),
        &mut state,
    )?;
    let rewritten = state.results().first().expect("expected split");
    let inner: Aggregate = rewritten.child(0)?.plan().clone().try_into()?;
    let outer: Aggregate = rewritten.plan().clone().try_into()?;
    assert!(inner.aggregate_functions.is_empty());
    assert_eq!(outer.aggregate_functions.len(), 2);
    Ok(())
}

#[test]
fn test_skips_two_distinct_columns_or_non_decomposable_companion() -> Result<()> {
    let (stat_ctx, scan) = scan_child(Some(10_000));
    let metadata = Metadata::default_ref();
    let x = ScalarExpr::BoundColumnRef(int64_col("x", 1, true));
    let y = ScalarExpr::BoundColumnRef(int64_col("y", 2, true));
    let rule = RuleSplitGroupedCountDistinct::new(stat_ctx, metadata.clone());

    let two_distinct = Aggregate {
        group_items: vec![],
        aggregate_functions: vec![
            agg_item(3, "count_distinct", false, vec![x.clone()], uint64()),
            agg_item(4, "count_distinct", false, vec![y.clone()], uint64()),
        ],
        ..Default::default()
    };
    let mut state = TransformResult::new();
    rule.apply(
        &SExpr::create_unary(Arc::new(two_distinct.into()), Arc::new(scan.clone())),
        &mut state,
    )?;
    assert!(state.results().is_empty());

    let with_avg = Aggregate {
        group_items: vec![],
        aggregate_functions: vec![
            agg_item(3, "count_distinct", false, vec![x], uint64()),
            agg_item(
                4,
                "avg",
                false,
                vec![y],
                DataType::Number(NumberDataType::Float64),
            ),
        ],
        ..Default::default()
    };
    rule.apply(
        &SExpr::create_unary(Arc::new(with_avg.into()), Arc::new(scan)),
        &mut state,
    )?;
    assert!(state.results().is_empty());
    assert!(metadata.read().columns().is_empty());
    Ok(())
}

#[test]
fn test_skips_bitmap_null_and_group_key_overlap() -> Result<()> {
    let (stat_ctx, scan) = scan_child(Some(10_000));
    let rule = RuleSplitGroupedCountDistinct::new(stat_ctx, Metadata::default_ref());

    for bad_type in [DataType::Bitmap, DataType::Null] {
        let bad_col = ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                "b".to_string(),
                Symbol::new(1),
                Box::new(bad_type),
                Visibility::Visible,
            )
            .build(),
        });
        let agg = Aggregate {
            group_items: vec![],
            aggregate_functions: vec![agg_item(
                3,
                "count_distinct",
                false,
                vec![bad_col],
                uint64(),
            )],
            ..Default::default()
        };
        let mut state = TransformResult::new();
        rule.apply(
            &SExpr::create_unary(Arc::new(agg.into()), Arc::new(scan.clone())),
            &mut state,
        )?;
        assert!(state.results().is_empty());
    }

    let x = ScalarExpr::BoundColumnRef(int64_col("x", 1, true));
    let overlap = Aggregate {
        group_items: vec![ScalarItem {
            scalar: x.clone(),
            index: Symbol::new(1),
        }],
        aggregate_functions: vec![agg_item(3, "count_distinct", false, vec![x], uint64())],
        ..Default::default()
    };
    let mut state = TransformResult::new();
    rule.apply(
        &SExpr::create_unary(Arc::new(overlap.into()), Arc::new(scan)),
        &mut state,
    )?;
    assert!(state.results().is_empty());
    Ok(())
}
