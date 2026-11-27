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

use std::io::Write;

use databend_common_catalog::table_context::TableContextSettings;
use databend_common_exception::Result;
use databend_common_sql::optimizer::ir::ExprVisitor;
use databend_common_sql::optimizer::ir::PExpr;
use databend_common_sql::optimizer::ir::PVisitAction as VisitAction;
use databend_common_sql::optimizer::ir::Physical;
use databend_common_sql::plans::Exchange;
use databend_common_sql::plans::PhysicalRelOperator;
use databend_common_sql::plans::Plan;
use databend_common_sql::plans::ScalarExpr;

use crate::framework::LiteTableContext;
use crate::framework::golden::SqlTestCase;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::write_case_header;

/// The keys each hash join reads from a materialized column, as (probe, build) counts, and the
/// number of `EvalScalar`s directly below a hash exchange.
fn materialized(expr: &PExpr) -> Result<((usize, usize), usize)> {
    struct Count {
        keys: (usize, usize),
        evals: usize,
    }
    impl ExprVisitor<Physical> for Count {
        fn visit(&mut self, expr: &PExpr) -> Result<VisitAction> {
            match expr.plan() {
                PhysicalRelOperator::Join(join) => {
                    for key in join.keys() {
                        let is_column = |key: &ScalarExpr| {
                            matches!(key, ScalarExpr::BoundColumnRef(column)
                                if column.column.column_name == "_join_key")
                        };
                        self.keys.0 += usize::from(is_column(&key.hash().probe));
                        self.keys.1 += usize::from(is_column(&key.hash().build));
                    }
                }
                PhysicalRelOperator::Exchange(
                    Exchange::GlobalHash(_) | Exchange::NodeToNodeHash(_),
                ) => {
                    self.evals += usize::from(expr.child(0)?.plan().as_eval_scalar().is_some());
                }
                _ => {}
            }
            Ok(VisitAction::Continue)
        }
    }
    let mut count = Count {
        keys: (0, 0),
        evals: 0,
    };
    expr.accept(&mut count)?;
    Ok((count.keys, count.evals))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_materialize_shuffle_join_keys() -> Result<()> {
    let mut file = open_golden_file("optimizer", "materialize_join_keys.txt")?;
    let setup_sqls: &[&str] = &[
        "CREATE TABLE l (i INT, s STRING)",
        "CREATE TABLE r (i INT, b BIGINT, s STRING)",
    ];
    let description = "A shuffle join key that is costly to evaluate and fixed width is computed once below the exchange.";
    for (name, sql, expected) in [
        (
            "string_parsed_once",
            "SELECT * FROM l JOIN r ON l.s = r.i",
            ((1, 0), 1),
        ),
        (
            "computed_integer_key",
            "SELECT * FROM l JOIN r ON l.i * 2 + 1 = r.b",
            ((1, 0), 1),
        ),
        (
            "integer_widening_is_cheap",
            "SELECT * FROM l JOIN r ON l.i = r.b",
            ((0, 0), 0),
        ),
        (
            "string_keys_are_not_fixed_width",
            "SELECT * FROM l JOIN r ON lower(l.s) = lower(r.s)",
            ((0, 0), 0),
        ),
        (
            "canonical_keys_are_not_shared",
            "SELECT * FROM l JOIN r ON CAST(l.i * 2 + 1 AS STRING) = r.b",
            ((0, 0), 0),
        ),
    ] {
        let case = SqlTestCase {
            name,
            description,
            setup_sqls,
            sql,
        };
        let ctx = LiteTableContext::create().await?;
        ctx.set_table_warehouse_distribution(true);
        ctx.set_cluster_node_num(2);
        for setting in ["enforce_shuffle_join", "disable_join_reorder"] {
            ctx.get_settings()
                .set_setting(setting.to_string(), "1".to_string())?;
        }
        for setup_sql in setup_sqls {
            ctx.register_setup_sql(setup_sql).await?;
        }
        let raw = ctx.bind_sql(sql).await?;
        let planned = ctx.optimize_plan(raw.clone()).await?;
        let Plan::Query {
            s_expr, metadata, ..
        } = &planned
        else {
            unreachable!()
        };
        let expr = s_expr.planned()?.expr();
        expr.validate_types(metadata)?;
        expr.validate_column_scope(metadata)?;
        assert_eq!(materialized(expr)?, expected, "{name}");
        assert_eq!(raw.schema(), planned.schema(), "{name}");

        write_case_header(&mut file, &case)?;
        writeln!(
            file,
            "optimized_plan:\n{}",
            planned.format_indent(Default::default(), &ctx.stat_context()?)?
        )?;
    }
    Ok(())
}
