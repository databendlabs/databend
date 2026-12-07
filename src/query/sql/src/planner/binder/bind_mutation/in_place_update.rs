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

use std::collections::BTreeSet;
use std::sync::Arc;

use databend_common_ast::parser::parse_cluster_key_exprs;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_table_meta::table::OPT_KEY_PARTITION_BY;

use crate::BindContext;
use crate::ColumnEntry;
use crate::ColumnSet;
use crate::IndexType;
use crate::ScalarExpr;
use crate::Symbol;
use crate::bind_normalized_key_exprs;
use crate::binder::Binder;
use crate::binder::MutationStrategy;
use crate::binder::MutationType;
use crate::optimizer::ir::SExpr;
use crate::parse_cluster_keys;
use crate::parse_computed_field_index_expr;
use crate::plans::AsyncFunctionCall;
use crate::plans::DedupMode;
use crate::plans::InPlaceUpdate;
use crate::plans::MatchedEvaluator;
use crate::plans::RelOperator;
use crate::plans::UDFCall;
use crate::plans::UDFLambdaCall;
use crate::plans::Visitor;

const FUSE_ENGINE: &str = "FUSE";
const FUSE_OPT_KEY_ENABLE_VIRTUAL_COLUMN: &str = "enable_virtual_column";

/// The stored computed fields of `table` that depend on a field in `update_set`, with their
/// expressions over the fields of `table.schema()`, cast to the field type.
pub fn affected_stored_computed_fields(
    ctx: Arc<dyn TableContext>,
    table: &dyn Table,
    update_set: &BTreeSet<FieldIndex>,
) -> Result<Vec<(FieldIndex, Expr<FieldIndex>)>> {
    let schema = table.schema();
    let data_schema: DataSchemaRef = Arc::new(schema.as_ref().into());
    let mut affected = Vec::new();
    for (index, field) in schema.fields().iter().enumerate() {
        let Some(ComputedExpr::Stored(stored_expr)) = field.computed_expr() else {
            continue;
        };
        let expr = parse_computed_field_index_expr(ctx.clone(), data_schema.clone(), stored_expr)?;
        let expr = databend_common_expression::type_check::check_cast(
            None,
            false,
            expr,
            &DataType::from(field.data_type()),
            &BUILTIN_FUNCTIONS,
        )?;
        if expr.column_refs().keys().any(|i| update_set.contains(i)) {
            affected.push((index, expr));
        }
    }
    Ok(affected)
}

/// Whether a UDF or an async function in `expr` reads a column of `is_target`. Those functions
/// are evaluated below the mutation, where the in-place path does not read target columns.
fn function_reads_target(expr: &ScalarExpr, is_target: &dyn Fn(Symbol) -> bool) -> Result<bool> {
    struct FunctionArgs<'a> {
        is_target: &'a dyn Fn(Symbol) -> bool,
        found: bool,
    }

    impl FunctionArgs<'_> {
        fn check(&mut self, args: &[ScalarExpr]) {
            self.found |= args
                .iter()
                .any(|arg| arg.used_columns().into_iter().any(self.is_target));
        }
    }

    impl<'a> Visitor<'a> for FunctionArgs<'_> {
        fn visit_udf_call(&mut self, udf: &'a UDFCall) -> Result<()> {
            self.check(&udf.arguments);
            Ok(())
        }

        fn visit_udf_lambda_call(&mut self, udf: &'a UDFLambdaCall) -> Result<()> {
            self.check(std::slice::from_ref(udf.scalar.as_ref()));
            Ok(())
        }

        fn visit_async_function_call(&mut self, func: &'a AsyncFunctionCall) -> Result<()> {
            self.check(&func.arguments);
            Ok(())
        }
    }

    let mut visitor = FunctionArgs {
        is_target,
        found: false,
    };
    visitor.visit(expr)?;
    Ok(visitor.found)
}

impl Binder {
    /// Decides whether the matched rows of a mutation are updated in place, see
    /// [`InPlaceUpdate`]. `None` keeps the RowFetch-based path.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn decide_in_place_update(
        &self,
        table: &Arc<dyn Table>,
        bind_context: &BindContext,
        mutation_type: &MutationType,
        strategy: &MutationStrategy,
        update_from: bool,
        target_table_index: IndexType,
        row_id_index: Symbol,
        matched_evaluators: &[MatchedEvaluator],
    ) -> Result<Option<InPlaceUpdate>> {
        if !self
            .ctx
            .get_settings()
            .get_enable_mutation_in_place_update()?
        {
            return Ok(None);
        }
        let supported = match mutation_type {
            MutationType::Merge => matches!(
                strategy,
                MutationStrategy::MatchedOnly | MutationStrategy::MixedMatched
            ),
            MutationType::Update => update_from && *strategy == MutationStrategy::MatchedOnly,
            MutationType::Delete => false,
        };
        let virtual_column = table
            .options()
            .get(FUSE_OPT_KEY_ENABLE_VIRTUAL_COLUMN)
            .is_some_and(|value| value.parse::<bool>().unwrap_or(false));
        if !supported
            || table.engine() != FUSE_ENGINE
            || table.is_column_oriented()
            || virtual_column
        {
            return Ok(None);
        }

        // The in-place path reads `_row_id` of the target and no other internal column.
        if bind_context
            .bound_internal_columns
            .iter()
            .any(|((table_index, _), column)| {
                *table_index == target_table_index && *column != row_id_index
            })
        {
            return Ok(None);
        }

        let metadata = self.metadata.read();
        let is_target =
            |column: Symbol| metadata.column(column).table_index() == Some(target_table_index);
        let mut used_columns = ColumnSet::new();
        let mut update_set = BTreeSet::new();
        for evaluator in matched_evaluators {
            let update_list = evaluator.update.iter().flatten();
            for expr in evaluator
                .condition
                .iter()
                .chain(update_list.clone().map(|(_, expr)| expr))
            {
                if function_reads_target(expr, &is_target)? {
                    return Ok(None);
                }
                expr.collect_used_columns(&mut used_columns);
            }
            update_set.extend(update_list.map(|(field, _)| *field));
        }
        // `UPDATE *` numbers its fields without the computed ones; on a table with computed
        // columns its fields may name a computed column.
        let schema_with_stream = table.schema_with_stream();
        if update_set
            .iter()
            .any(|field| schema_with_stream.field(*field).computed_expr().is_some())
        {
            return Ok(None);
        }
        // The clauses read target columns from the stored block: only its stored, top-level
        // columns. A stream column read in a scan holds a value the scan fills in, not the
        // stored one.
        for column in used_columns.into_iter().filter(|column| is_target(*column)) {
            match metadata.column(column) {
                ColumnEntry::BaseTableColumn(column)
                    if column.path_indices.is_none() && column.virtual_expr.is_none() => {}
                ColumnEntry::InternalColumn(_) if column == row_id_index => continue,
                _ => return Ok(None),
            }
            if metadata.column(column).is_stream_column() {
                return Ok(None);
            }
        }
        drop(metadata);

        // A rewritten block keeps its cluster statistics and its partition.
        let mut write_set = update_set.clone();
        write_set.extend(
            affected_stored_computed_fields(self.ctx.clone(), table.as_ref(), &update_set)?
                .into_iter()
                .map(|(field, _)| field),
        );
        let mut keys = Vec::new();
        if let Some(cluster_keys) = table.resolve_cluster_keys() {
            keys.extend(
                parse_cluster_keys(self.ctx.clone(), table.clone(), cluster_keys)?.into_keys(),
            );
        }
        if let Some(partition_keys) = table.options().get(OPT_KEY_PARTITION_BY) {
            let partition_keys = parse_cluster_key_exprs(partition_keys)?;
            keys.extend(bind_normalized_key_exprs(
                self.ctx.clone(),
                table.clone(),
                partition_keys,
            )?);
        }
        if keys.iter().any(|key| {
            key.column_refs()
                .keys()
                .any(|field| write_set.contains(field))
        }) {
            return Ok(None);
        }

        Ok(Some(InPlaceUpdate {
            update_set,
            dedup: DedupMode::Error,
        }))
    }
}

/// Makes the target scan of an in-place mutation read its columns directly: no lazy
/// materialization and no stream columns.
pub(super) fn reset_target_scan(s_expr: &SExpr, target_table_index: IndexType) -> SExpr {
    match s_expr.plan() {
        RelOperator::Scan(scan) if scan.table_index == target_table_index => {
            let mut scan = scan.clone();
            scan.is_lazy_table = false;
            scan.set_update_stream_columns(false);
            SExpr::create_leaf(Arc::new(scan.into()))
        }
        _ => {
            let children = s_expr
                .children()
                .map(|child| Arc::new(reset_target_scan(child, target_table_index)))
                .collect::<Vec<_>>();
            if children.is_empty() {
                s_expr.clone()
            } else {
                s_expr.replace_children(children)
            }
        }
    }
}
