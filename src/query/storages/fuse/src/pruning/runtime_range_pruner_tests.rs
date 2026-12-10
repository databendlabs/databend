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

use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
use databend_common_exception::Result;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::decimal::DecimalSize;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_table_meta::meta::ColumnStatistics;

use super::RuntimeFilterExpr;
use super::RuntimeFilterExprKind;
use super::RuntimeStatsPruner;

fn single_col_stats(col_id: u32, min: Scalar, max: Scalar) -> HashMap<u32, ColumnStatistics> {
    HashMap::from([(col_id, ColumnStatistics::new(min, max, 0, 0, None))])
}

fn range_expr(col: &str, ty: DataType, op: &str, bound: Scalar) -> Result<Expr<String>> {
    let col_expr = Expr::ColumnRef(ColumnRef {
        span: None,
        id: col.to_string(),
        data_type: ty.clone(),
        display_name: col.to_string(),
    });
    let bound_expr = Expr::Constant(Constant {
        span: None,
        scalar: bound,
        data_type: ty,
    });
    Ok(check_function(
        None,
        op,
        &[],
        vec![col_expr, bound_expr],
        &BUILTIN_FUNCTIONS,
    )?)
}

#[test]
fn test_runtime_stats_pruner_is_always_false() {
    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "ts",
        TableDataType::Timestamp,
    )]));
    let false_pruner = RuntimeStatsPruner::new(FunctionContext::default(), schema.clone(), vec![
        RuntimeFilterExpr {
            filter_id: 0,
            kind: RuntimeFilterExprKind::MinMax,
            inlist_value_count: 0,
            expr: Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Boolean(false),
                data_type: DataType::Boolean,
            }),
            stats: Arc::new(RuntimeFilterStats::default()),
        },
    ]);
    assert!(false_pruner.is_always_false());
    assert!(false_pruner.should_prune(None, 0));

    let true_pruner = RuntimeStatsPruner::new(FunctionContext::default(), schema, vec![
        RuntimeFilterExpr {
            filter_id: 0,
            kind: RuntimeFilterExprKind::MinMax,
            inlist_value_count: 0,
            expr: Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Boolean(true),
                data_type: DataType::Boolean,
            }),
            stats: Arc::new(RuntimeFilterStats::default()),
        },
    ]);
    assert!(!true_pruner.is_always_false());
}

#[test]
fn test_runtime_stats_pruner_prunes_timestamp_one_sided_ranges() -> Result<()> {
    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "ts",
        TableDataType::Timestamp,
    )]));
    let col_id = schema.column_id_of("ts")?;
    let pruner = RuntimeStatsPruner::new(FunctionContext::default(), schema, vec![
        RuntimeFilterExpr {
            filter_id: 0,
            kind: RuntimeFilterExprKind::MinMax,
            inlist_value_count: 0,
            expr: range_expr("ts", DataType::Timestamp, "gte", Scalar::Timestamp(1_000))?,
            stats: Arc::new(RuntimeFilterStats::default()),
        },
        RuntimeFilterExpr {
            filter_id: 1,
            kind: RuntimeFilterExprKind::MinMax,
            inlist_value_count: 0,
            expr: range_expr("ts", DataType::Timestamp, "lt", Scalar::Timestamp(2_000))?,
            stats: Arc::new(RuntimeFilterStats::default()),
        },
    ]);

    let before = single_col_stats(col_id, Scalar::Timestamp(100), Scalar::Timestamp(999));
    let at_end = single_col_stats(col_id, Scalar::Timestamp(2_000), Scalar::Timestamp(2_500));
    let overlapping = single_col_stats(col_id, Scalar::Timestamp(950), Scalar::Timestamp(1_050));

    assert!(pruner.should_prune(Some(&before), 100));
    assert!(pruner.should_prune(Some(&at_end), 100));
    assert!(!pruner.should_prune(Some(&overlapping), 100));
    Ok(())
}

#[test]
fn test_runtime_stats_pruner_prunes_decimal_one_sided_ranges() -> Result<()> {
    let size = DecimalSize::new_unchecked(38, 2);
    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "amt",
        TableDataType::Decimal(size.into()),
    )]));
    let col_id = schema.column_id_of("amt")?;
    let pruner = RuntimeStatsPruner::new(FunctionContext::default(), schema, vec![
        RuntimeFilterExpr {
            filter_id: 0,
            kind: RuntimeFilterExprKind::MinMax,
            inlist_value_count: 0,
            expr: range_expr(
                "amt",
                DataType::Decimal(size),
                "gt",
                Scalar::Decimal(DecimalScalar::Decimal128(500, size)),
            )?,
            stats: Arc::new(RuntimeFilterStats::default()),
        },
    ]);

    let disjoint = single_col_stats(
        col_id,
        Scalar::Decimal(DecimalScalar::Decimal128(100, size)),
        Scalar::Decimal(DecimalScalar::Decimal128(500, size)),
    );
    let overlapping = single_col_stats(
        col_id,
        Scalar::Decimal(DecimalScalar::Decimal128(500, size)),
        Scalar::Decimal(DecimalScalar::Decimal128(501, size)),
    );

    assert!(pruner.should_prune(Some(&disjoint), 50));
    assert!(!pruner.should_prune(Some(&overlapping), 50));
    Ok(())
}
