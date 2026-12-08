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

//! Whether a retried submission may run again when its original is not
//! retained on this node. The original may still have run elsewhere, so only
//! statements without side effects qualify. When in doubt, the answer is no.

use databend_common_exception::Result;

use crate::sessions::QueryContext;
use crate::sessions::TableContextSession;
use crate::sessions::TableContextTableAccess;
use crate::sql::MetadataRef;
use crate::sql::optimizer::ir::Expr;
use crate::sql::optimizer::ir::ExprKind;
use crate::sql::optimizer::ir::QueryPlan;
use crate::sql::plans::AsyncFunctionCall;
use crate::sql::plans::Operator;
use crate::sql::plans::Plan;
use crate::sql::plans::RelOp;
use crate::sql::plans::ScalarExpr;
use crate::sql::plans::SubqueryExpr;
use crate::sql::plans::UDAFCall;
use crate::sql::plans::UDFCall;
use crate::sql::plans::UDFLambdaCall;
use crate::sql::plans::Visitor;

/// Table functions that only generate rows. Every other table function may
/// have side effects (`fuse_vacuum2`, `send_notification`, ...).
const ROW_GENERATORS: &[&str] = &[
    "numbers",
    "numbers_mt",
    "numbers_local",
    "generate_series",
    "range",
];

/// A query outside a transaction, reading tables or row generators, with no
/// UDF and no async function such as `nextval`.
pub(crate) fn is_replay_safe(ctx: &QueryContext, plan: &Plan) -> Result<bool> {
    let Plan::Query {
        s_expr, metadata, ..
    } = plan
    else {
        return Ok(false);
    };
    if ctx.txn_mgr().lock().is_active() || !tables_are_replay_safe(ctx, metadata)? {
        return Ok(false);
    }
    Ok(match s_expr.as_ref() {
        QueryPlan::Logical(expr) => expr_is_replay_safe(expr),
        QueryPlan::Planned(planned) => expr_is_replay_safe(planned.expr()),
    })
}

fn tables_are_replay_safe(ctx: &QueryContext, metadata: &MetadataRef) -> Result<bool> {
    let catalog = ctx.get_default_catalog()?;
    let metadata = metadata.read();
    Ok(metadata.tables().iter().all(|entry| {
        let table = entry.table();
        let name = table.name();
        // The binder registers table functions under the `system` database.
        let is_table_function = table.table_args().is_some()
            || (entry.database() == "system" && catalog.exists_table_function(name));
        !is_table_function || ROW_GENERATORS.iter().any(|f| name.eq_ignore_ascii_case(f))
    }))
}

#[recursive::recursive]
fn expr_is_replay_safe<K: ExprKind>(expr: &Expr<K>) -> bool {
    let op = expr.plan();
    // Exhaustive, so that a new operator needs a decision here.
    let op_is_safe = match op.rel_op() {
        RelOp::Scan
        | RelOp::Join
        | RelOp::EvalScalar
        | RelOp::Filter
        | RelOp::Aggregate
        | RelOp::Sort
        | RelOp::Limit
        | RelOp::TopN
        | RelOp::Exchange
        | RelOp::UnionAll
        | RelOp::DummyTableScan
        | RelOp::Window
        | RelOp::WindowGroup
        | RelOp::ProjectSet
        | RelOp::ConstantTableScan
        | RelOp::ExpressionScan
        | RelOp::CacheScan
        | RelOp::RecursiveCteScan
        | RelOp::MaterializedCTE
        | RelOp::MaterializeCTERef
        | RelOp::Sequence => true,
        RelOp::Udf
        | RelOp::Udaf
        | RelOp::AsyncFunction
        | RelOp::MergeInto
        | RelOp::CompactBlock
        | RelOp::MutationSource => false,
    };
    op_is_safe
        && op.scalar_expr_iter().all(scalar_is_replay_safe)
        && expr.children().all(expr_is_replay_safe)
}

fn scalar_is_replay_safe(scalar: &ScalarExpr) -> bool {
    let mut visitor = ReplaySafeScalar { safe: true };
    visitor.visit(scalar).is_ok() && visitor.safe
}

struct ReplaySafeScalar {
    safe: bool,
}

impl<'a> Visitor<'a> for ReplaySafeScalar {
    fn visit_subquery(&mut self, subquery: &'a SubqueryExpr) -> Result<()> {
        self.safe &= expr_is_replay_safe(&subquery.subquery);
        if let Some(child_expr) = subquery.child_expr.as_ref() {
            self.visit(child_expr)?;
        }
        Ok(())
    }

    fn visit_udf_call(&mut self, _: &'a UDFCall) -> Result<()> {
        self.safe = false;
        Ok(())
    }

    fn visit_udf_lambda_call(&mut self, _: &'a UDFLambdaCall) -> Result<()> {
        self.safe = false;
        Ok(())
    }

    fn visit_udaf_call(&mut self, _: &'a UDAFCall) -> Result<()> {
        self.safe = false;
        Ok(())
    }

    fn visit_async_function_call(&mut self, _: &'a AsyncFunctionCall) -> Result<()> {
        self.safe = false;
        Ok(())
    }
}
