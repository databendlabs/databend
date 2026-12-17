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
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_table_meta::table::OPT_KEY_PARTITION_BY;

use crate::BindContext;
use crate::ClusterKeys;
use crate::ColumnEntry;
use crate::ColumnSet;
use crate::IndexType;
use crate::ScalarExpr;
use crate::Symbol;
use crate::bind_normalized_key_exprs;
use crate::binder::Binder;
use crate::binder::MutationStrategy;
use crate::binder::MutationType;
use crate::binder::conjunctions;
use crate::optimizer::ir::SExpr;
use crate::parse_cluster_keys;
use crate::parse_computed_field_index_expr;
use crate::plans::AsyncFunctionCall;
use crate::plans::DedupMode;
use crate::plans::InPlaceUpdate;
use crate::plans::JoinType;
use crate::plans::MatchedEvaluator;
use crate::plans::Operator;
use crate::plans::RelOperator;
use crate::plans::UDFCall;
use crate::plans::UDFLambdaCall;
use crate::plans::Visitor;

const FUSE_ENGINE: &str = "FUSE";
const FUSE_OPT_KEY_ENABLE_VIRTUAL_COLUMN: &str = "enable_virtual_column";

/// The stored computed fields of `table`, with their expressions over the fields of
/// `table.schema()`, cast to the field type. Every updated row recomputes all of them, matching
/// `TransformAddComputedColumns` on the RowFetch-based path (including context-dependent
/// expressions such as `to_date(ts)` under a changed session timezone).
pub fn stored_computed_fields(
    ctx: Arc<dyn TableContext>,
    table: &dyn Table,
) -> Result<Vec<(FieldIndex, Expr<FieldIndex>)>> {
    let schema = table.schema();
    let data_schema: DataSchemaRef = Arc::new(schema.as_ref().into());
    let mut stored = Vec::new();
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
        stored.push((index, expr));
    }
    Ok(stored)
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

/// One side of an equality that holds for every matched row.
#[derive(Clone, PartialEq)]
enum Term {
    Column(Symbol),
    /// An integer constant equal to an integer column, by value.
    Integer(i128),
    /// A constant of the type of the column it equals.
    Constant(Scalar),
}

impl Term {
    fn constant(value: &Scalar) -> Self {
        match value {
            Scalar::Number(number) if number.is_integer() => {
                Term::Integer(number.integer_to_i128().unwrap())
            }
            value => Term::Constant(value.clone()),
        }
    }
}

/// The equalities `column = term` that hold for every row a matched clause takes, taken from
/// the top-level conjuncts of the mutation input and of the clause condition. Only `=` counts:
/// it holds for non-NULL equal values only, so a column that equals a term holds the same
/// value as the term.
#[derive(Clone, Default)]
struct MatchedEqualities {
    equalities: Vec<(Symbol, Term)>,
}

impl MatchedEqualities {
    /// The equalities of the conjuncts that hold for every output row of `s_expr` with a
    /// target row: the filters, and the conditions of the joins that do not pad the target
    /// side with NULLs for a row they keep. Stops at any other operator.
    fn of_input(s_expr: &SExpr, target_table_index: IndexType) -> Self {
        let mut equalities = Self::default();
        equalities.collect_input(s_expr, target_table_index);
        equalities
    }

    fn collect_input(&mut self, s_expr: &SExpr, target_table_index: IndexType) {
        match s_expr.plan() {
            RelOperator::Filter(filter) => {
                filter.predicates.iter().for_each(|scalar| self.add(scalar));
            }
            RelOperator::Join(join) => {
                let joins_target = match join.join_type {
                    JoinType::Inner | JoinType::Cross => true,
                    // A row with a target row joins it to a source row.
                    JoinType::Right => s_expr
                        .children()
                        .next()
                        .is_some_and(|left| contains_scan(left, target_table_index)),
                    JoinType::Left => s_expr
                        .children()
                        .nth(1)
                        .is_some_and(|right| contains_scan(right, target_table_index)),
                    _ => false,
                };
                if !joins_target {
                    return;
                }
                for condition in &join.equi_conditions {
                    if !condition.is_null_equal {
                        self.add_pair(&condition.left, &condition.right);
                    }
                }
                join.non_equi_conditions
                    .iter()
                    .for_each(|scalar| self.add(scalar));
            }
            _ => return,
        }
        for child in s_expr.children() {
            self.collect_input(child, target_table_index);
        }
    }

    fn add(&mut self, predicate: &ScalarExpr) {
        for conjunct in conjunctions(predicate) {
            if let ScalarExpr::FunctionCall(call) = conjunct
                && call.func_name == "eq"
                && let [left, right] = call.arguments.as_slice()
            {
                self.add_pair(left, right);
            }
        }
    }

    fn add_pair(&mut self, left: &ScalarExpr, right: &ScalarExpr) {
        let (left, right) = (strip_nullable_cast(left), strip_nullable_cast(right));
        match (left, right) {
            (ScalarExpr::BoundColumnRef(left), ScalarExpr::BoundColumnRef(right)) => {
                let data_type = left.column.data_type.remove_nullable();
                if has_exact_equality(&data_type)
                    && data_type == right.column.data_type.remove_nullable()
                {
                    self.equalities
                        .push((left.column.index, Term::Column(right.column.index)));
                    self.equalities
                        .push((right.column.index, Term::Column(left.column.index)));
                }
            }
            (ScalarExpr::BoundColumnRef(column), ScalarExpr::ConstantExpr(constant))
            | (ScalarExpr::ConstantExpr(constant), ScalarExpr::BoundColumnRef(column)) => {
                let data_type = column.column.data_type.remove_nullable();
                let constant_type = constant.value.as_ref().infer_data_type();
                let term = match (&constant_type, &data_type) {
                    // `=` compares the integers.
                    (DataType::Number(from), DataType::Number(to)) if widens_to(*from, *to) => {
                        Term::constant(&constant.value)
                    }
                    _ if constant_type == data_type && has_exact_equality(&data_type) => {
                        Term::Constant(constant.value.clone())
                    }
                    _ => return,
                };
                self.equalities.push((column.column.index, term));
            }
            _ => {}
        }
    }

    /// Whether `SET target = value` keeps the value of `target` in every row it applies to.
    /// An integer constant is cast to the type of the integer column it equals: the cast
    /// keeps its value.
    fn keeps(&self, target: Symbol, value: &ScalarExpr) -> bool {
        let term = match strip_nullable_cast(value) {
            ScalarExpr::BoundColumnRef(column) if column.column.index == target => return true,
            ScalarExpr::BoundColumnRef(column) => Term::Column(column.column.index),
            ScalarExpr::ConstantExpr(constant) => Term::constant(&constant.value),
            _ => return false,
        };
        self.equalities
            .iter()
            .any(|(column, equal)| *column == target && *equal == term)
    }
}

/// `scalar` without the casts that only change its nullability.
fn strip_nullable_cast(scalar: &ScalarExpr) -> &ScalarExpr {
    match scalar {
        ScalarExpr::CastExpr(cast)
            if !cast.is_try
                && cast.argument.data_type().remove_nullable()
                    == cast.target_type.remove_nullable() =>
        {
            strip_nullable_cast(&cast.argument)
        }
        _ => scalar,
    }
}

/// Whether two values of `data_type` that are `=` are the same value. Not floats, where
/// `-0.0 = 0.0`.
fn has_exact_equality(data_type: &DataType) -> bool {
    match data_type {
        DataType::Boolean
        | DataType::String
        | DataType::Date
        | DataType::Timestamp
        | DataType::Decimal(_) => true,
        DataType::Number(number) => number.is_integer(),
        _ => false,
    }
}

/// Whether every value of integer type `from` is a value of integer type `to`, so that `=`
/// between them compares integers.
fn widens_to(from: NumberDataType, to: NumberDataType) -> bool {
    from.is_integer()
        && to.is_integer()
        && match (from.is_signed(), to.is_signed()) {
            (false, true) => from.bit_width() < to.bit_width(),
            (true, false) => false,
            _ => from.bit_width() <= to.bit_width(),
        }
}

fn contains_scan(s_expr: &SExpr, table_index: IndexType) -> bool {
    match s_expr.plan() {
        RelOperator::Scan(scan) => scan.table_index == table_index,
        _ => s_expr
            .children()
            .any(|child| contains_scan(child, table_index)),
    }
}

/// Whether an operator of `s_expr` evaluates an expression over, or sorts by, a column
/// `is_read` accepts. The columns a scan outputs do not count.
fn reads_column(s_expr: &SExpr, is_read: &dyn Fn(Symbol) -> bool) -> bool {
    let sort_items = match s_expr.plan() {
        RelOperator::Sort(sort) => sort.items.as_slice(),
        RelOperator::TopN(top_n) => top_n.items.as_slice(),
        _ => &[],
    };
    sort_items.iter().any(|item| is_read(item.index))
        || s_expr
            .plan()
            .scalar_expr_iter()
            .any(|scalar| scalar.used_columns().into_iter().any(is_read))
        || s_expr.children().any(|child| reads_column(child, is_read))
}

impl Binder {
    /// Decides whether the matched rows of a mutation are updated in place, see
    /// [`InPlaceUpdate`]. `None` keeps the RowFetch-based path.
    ///
    /// An UPDATE clause that sets a column to a value the column already holds in every row
    /// the clause takes (`SET t.k = s.k` under `t.k = s.k`) does not change it. On the
    /// in-place path such assignments are dropped from `matched_evaluators`, so the column
    /// can be a cluster or partition key and is not rewritten.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn decide_in_place_update(
        &self,
        table: &Arc<dyn Table>,
        bind_context: &BindContext,
        input: &SExpr,
        mutation_type: &MutationType,
        strategy: &MutationStrategy,
        update_from: bool,
        target_table_index: IndexType,
        row_id_index: Symbol,
        matched_evaluators: &mut [MatchedEvaluator],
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
        // The not matched rows of a MixedMatched MERGE are sorted for the cluster or partition
        // layout by `build_compact_and_cluster_sort_in_merge_into`, over `schema_with_stream()`,
        // but serialized over the stored fields: with a virtual computed field, the two
        // numberings differ and the cluster statistics would be wrong. Such a MERGE keeps the
        // RowFetch-based path until that sort uses the stored fields.
        let has_virtual_field = table
            .schema()
            .fields()
            .iter()
            .any(|field| matches!(field.computed_expr(), Some(ComputedExpr::Virtual(_))));
        if *strategy == MutationStrategy::MixedMatched
            && has_virtual_field
            && (table.resolve_cluster_keys().is_some()
                || table.options().contains_key(OPT_KEY_PARTITION_BY))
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
        // The physical planner maps the target columns to the stored fields by name: a column
        // alias list such as `t AS d(b, a)` must not rename them.
        if bind_context
            .columns
            .iter()
            .any(|binding| match metadata.column(binding.index) {
                ColumnEntry::BaseTableColumn(column) => {
                    column.table_index == target_table_index
                        && column.column_name != binding.column_name
                }
                _ => false,
            })
        {
            return Ok(None);
        }
        let is_target =
            |column: Symbol| metadata.column(column).table_index() == Some(target_table_index);
        // The target scan of the in-place path does not fill in the stream columns, see
        // `reset_target_scan`: a join or a filter of the input must not read them.
        let is_target_stream_column =
            |column: Symbol| is_target(column) && metadata.column(column).is_stream_column();
        if reads_column(input, &is_target_stream_column) {
            return Ok(None);
        }
        let mut used_columns = ColumnSet::new();
        let mut assigned = BTreeSet::new();
        for evaluator in matched_evaluators.iter() {
            // The clauses are evaluated per target block, over its rows in `_row_id` order.
            if evaluator
                .condition
                .as_ref()
                .is_some_and(|condition| condition.depends_on_other_rows())
                || evaluator.update_depends_on_other_rows()
            {
                return Ok(None);
            }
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
            assigned.extend(update_list.map(|(field, _)| *field));
        }
        // `UPDATE *` numbers its fields without the computed ones; on a table with computed
        // columns its fields may name a computed column.
        let schema_with_stream = table.schema_with_stream();
        if assigned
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

        let input_equalities = MatchedEqualities::of_input(input, target_table_index);
        let mut unchanged = Vec::with_capacity(matched_evaluators.len());
        let mut update_set = BTreeSet::new();
        for evaluator in matched_evaluators.iter() {
            let mut fields = BTreeSet::new();
            if let Some(update_list) = &evaluator.update {
                let mut equalities = input_equalities.clone();
                if let Some(condition) = &evaluator.condition {
                    equalities.add(condition);
                }
                for (field, expr) in update_list {
                    let name = schema_with_stream.field(*field).name();
                    let target = Self::find_column_index(&metadata, target_table_index, name)?;
                    if equalities.keeps(target, expr) {
                        fields.insert(*field);
                    } else {
                        update_set.insert(*field);
                    }
                }
            }
            unchanged.push(fields);
        }
        drop(metadata);

        // A rewritten block keeps its partition, so a partition key must not change. A block
        // whose cluster key values change is sorted again and gets new cluster statistics,
        // except for a vector cluster key, whose blocks are grouped by a kmeans over the rows of
        // a write. A key over a virtual computed field cannot be evaluated over a stored block.
        let has_update = matched_evaluators.iter().any(|e| e.update.is_some());
        let mut write_set = update_set.clone();
        if has_update {
            write_set.extend(
                stored_computed_fields(self.ctx.clone(), table.as_ref())?
                    .into_iter()
                    .map(|(field, _)| field),
            );
        }
        let table_schema = table.schema();
        let is_virtual = |field: &FieldIndex| {
            matches!(
                table_schema.field(*field).computed_expr(),
                Some(ComputedExpr::Virtual(_))
            )
        };
        let mut cluster_key_writes = BTreeSet::new();
        if let Some(cluster_keys) = table.resolve_cluster_keys() {
            let cluster_keys = parse_cluster_keys(self.ctx.clone(), table.clone(), cluster_keys)?;
            let vector = matches!(cluster_keys, ClusterKeys::Vector { .. });
            for key in cluster_keys.into_keys() {
                for field in key.column_refs().keys() {
                    if is_virtual(field) {
                        return Ok(None);
                    }
                    if write_set.contains(field) {
                        cluster_key_writes.insert(*field);
                    }
                }
            }
            if vector && !cluster_key_writes.is_empty() {
                return Ok(None);
            }
        }
        if let Some(partition_keys) = table.options().get(OPT_KEY_PARTITION_BY) {
            let partition_keys = parse_cluster_key_exprs(partition_keys)?;
            let partition_keys =
                bind_normalized_key_exprs(self.ctx.clone(), table.clone(), partition_keys)?;
            if partition_keys.iter().any(|key| {
                key.column_refs()
                    .keys()
                    .any(|field| write_set.contains(field) || is_virtual(field))
            }) {
                return Ok(None);
            }
        }

        for (evaluator, fields) in matched_evaluators.iter_mut().zip(unchanged) {
            if let Some(update_list) = &mut evaluator.update {
                update_list.retain(|field, _| !fields.contains(field));
            }
        }
        Ok(Some(InPlaceUpdate {
            update_set,
            cluster_key_writes,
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
