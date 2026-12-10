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

use databend_common_exception::Result;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_sql_test_support::LiteTableContext;

use super::*;
use crate::ColumnBindingBuilder;
use crate::Visibility;
use crate::optimizer::ir::GroupState;
use crate::optimizer::ir::Memo;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::StatContext;
use crate::plans::BoundColumnRef;
use crate::plans::DummyTableScan;

const ISOLATED_ENV: &str = "DATABEND_ISOLATED_WINDOW_SORT_CASCADES_TEST";

/// `LiteTableContext` initializes process-wide singletons; follow the Cascades
/// scheduler tests (`task_manager.rs`, `optimize_group.rs`) and run each test
/// in an isolated child process when invoked inside a shared test binary.
fn should_run_in_child(test_fn_name: &str) -> Result<bool> {
    if std::env::var_os(ISOLATED_ENV).is_some() {
        return Ok(false);
    }
    let full_name = format!("{}::{test_fn_name}", module_path!());
    let filter = full_name
        .split_once("::")
        .map_or(full_name.as_str(), |(_, tail)| tail);
    let output = std::process::Command::new(std::env::current_exe()?)
        .env(ISOLATED_ENV, "1")
        .args(["--exact", filter, "--nocapture"])
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "isolated cascades test `{filter}` failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(true)
}

fn partition_item(name: &str, sym: usize) -> ScalarItem {
    let ty = DataType::Number(NumberDataType::Int64);
    ScalarItem {
        scalar: ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                name.to_string(),
                Symbol::new(sym),
                Box::new(ty),
                Visibility::Visible,
            )
            .build(),
        }),
        index: Symbol::new(sym),
    }
}

fn make_window(out_sym: usize, partition_by: Vec<ScalarItem>) -> Window {
    Window {
        span: None,
        index: Symbol::new(out_sym),
        function: WindowFuncType::RowNumber,
        arguments: vec![],
        partition_by,
        order_by: vec![],
        frame: WindowFuncFrame::default(),
        limit: None,
        top: None,
    }
}

async fn mexpr_required_props(
    ctx: Arc<LiteTableContext>,
    root_op: crate::plans::RelOperator,
) -> Result<Vec<Vec<RequiredProperty>>> {
    let mut memo = Memo::new(StatContext::without_settings(Default::default()));
    memo.init(SExpr::create_unary(
        Arc::new(root_op),
        Arc::new(SExpr::create_leaf(DummyTableScan::new())),
    ))?;
    let root = memo.root.unwrap();
    memo.set_group_state(root, GroupState::Explored)?;
    memo.implement_group(root)?;
    let group = memo.group(root)?;
    let physical = group
        .m_exprs
        .iter()
        .find(|m| m.plan.is_physical())
        .expect("expected physical MExpr");
    let rel_expr = RelExpr::with_m_expr(physical, &memo);
    rel_expr.compute_required_prop_children(ctx, &RequiredProperty::default())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_partitioned_sort_mexpr_enumerates_global_hash_and_serial() -> Result<()> {
    if should_run_in_child("test_partitioned_sort_mexpr_enumerates_global_hash_and_serial")? {
        return Ok(());
    }
    let ctx = LiteTableContext::create().await?;
    let key = partition_item("k", 1);
    let wp = WindowPartition {
        partition_by: vec![key],
        top: None,
        func: WindowFuncType::RowNumber,
    };
    let expected_keys = wp.distribution_keys()?;
    let sort = Sort {
        items: vec![],
        limit: None,
        after_exchange: None,
        pre_projection: None,
        window_partition: Some(wp),
    };

    let props = mexpr_required_props(ctx, sort.into()).await?;
    assert_eq!(props, vec![
        vec![RequiredProperty {
            distribution: Distribution::GlobalHash(expected_keys),
        }],
        vec![RequiredProperty {
            distribution: Distribution::Serial,
        }],
    ]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_unpartitioned_sort_mexpr_requires_serial() -> Result<()> {
    if should_run_in_child("test_unpartitioned_sort_mexpr_requires_serial")? {
        return Ok(());
    }
    let ctx = LiteTableContext::create().await?;
    let sort = Sort {
        items: vec![],
        limit: Some(10),
        after_exchange: None,
        pre_projection: None,
        window_partition: None,
    };

    let props = mexpr_required_props(ctx, sort.into()).await?;
    assert_eq!(props, vec![vec![RequiredProperty {
        distribution: Distribution::Serial,
    }]]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_partitioned_window_group_mexpr_enumerates_global_hash_and_serial() -> Result<()> {
    if should_run_in_child("test_partitioned_window_group_mexpr_enumerates_global_hash_and_serial")?
    {
        return Ok(());
    }
    let ctx = LiteTableContext::create().await?;
    let key = partition_item("k", 1);
    let group = WindowGroup {
        windows: vec![
            make_window(2, vec![key.clone()]),
            make_window(3, vec![key.clone()]),
        ],
        scalar_items: vec![],
    };

    let props = mexpr_required_props(ctx, group.into()).await?;
    assert_eq!(props, vec![
        vec![RequiredProperty {
            distribution: Distribution::GlobalHash(vec![key.scalar]),
        }],
        vec![RequiredProperty {
            distribution: Distribution::Serial,
        }],
    ]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_mismatched_or_empty_partition_window_group_mexpr_requires_serial() -> Result<()> {
    if should_run_in_child("test_mismatched_or_empty_partition_window_group_mexpr_requires_serial")?
    {
        return Ok(());
    }
    let ctx = LiteTableContext::create().await?;
    let k1 = partition_item("k1", 1);
    let k2 = partition_item("k2", 2);
    let mismatched = WindowGroup {
        windows: vec![make_window(3, vec![k1]), make_window(4, vec![k2])],
        scalar_items: vec![],
    };
    assert_eq!(
        mexpr_required_props(ctx.clone(), mismatched.into()).await?,
        vec![vec![RequiredProperty {
            distribution: Distribution::Serial,
        }]]
    );

    let unpartitioned = WindowGroup {
        windows: vec![make_window(3, vec![])],
        scalar_items: vec![],
    };
    assert_eq!(
        mexpr_required_props(ctx, unpartitioned.into()).await?,
        vec![vec![RequiredProperty {
            distribution: Distribution::Serial,
        }]]
    );
    Ok(())
}
