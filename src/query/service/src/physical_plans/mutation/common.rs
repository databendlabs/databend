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

//! Shared physical-plan building blocks for row-ID-based mutations (`MutationInPlace` and
//! copy-on-write `Mutation`) and final `CommitSink` wrapping.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::NUM_ROW_ID_PREFIX_BITS;
use databend_common_catalog::plan::Partitions;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FieldIndex;
use databend_common_expression::ROW_ID_COL_NAME;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchema;
use databend_common_expression::expr::*;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_common_meta_app::schema::TableInfo;
use databend_common_sql::BindContext;
use databend_common_sql::ColumnEntry;
use databend_common_sql::ColumnSet;
use databend_common_sql::MetadataRef;
use databend_common_sql::ScalarExpr;
use databend_common_sql::Symbol;
use databend_common_sql::binder::MutationStrategy;
use databend_common_sql::binder::MutationType;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::executor::physical_plans::MatchExpr;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::BoundColumnRef;
use databend_common_sql::plans::MatchedEvaluator;
use databend_common_sql::plans::Mutation;
use databend_common_sql::plans::SourceLazyTable;
use databend_common_sql::plans::UnmatchedEvaluator;
use databend_common_storages_fuse::operations::UnMatchedExprs;
use databend_storages_common_table_meta::meta::NUM_BLOCK_ID_BITS;

use super::guard::build_matched_pre_filter;
use crate::physical_plans::CommitSink;
use crate::physical_plans::CommitType;
use crate::physical_plans::Exchange;
use crate::physical_plans::Filter;
use crate::physical_plans::MutationBuildInfo;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::RowFetch;
use crate::physical_plans::RowFetchBranch;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;

/// Shared pre-split / pre-`RowFetch` physical prefix for row-ID-based mutations
/// (`MutationInPlace` and CoW `Mutation`).
pub(super) struct RowIdMutationPrefix {
    pub plan: PhysicalPlan,
    pub input_schema: DataSchemaRef,
    pub row_id_offset: usize,
    /// Matched guard remaining to run on the `MixedMatched` matched branch after splitting
    /// (`None` for `MatchedOnly`, where the pre-shuffle `Filter` already applied it).
    pub post_split_matched_guard: Option<RemoteExpr>,
    /// True when a single matched clause takes every matched row that reaches it (either
    /// unconditional, or its condition was already evaluated by the pre-filter guard).
    pub single_matched_pre_filtered: bool,
    pub matched_needed_cols: ColumnSet,
    pub unmatched_needed_cols: ColumnSet,
    /// Ordered payload symbols (`_row_id` followed by non-target columns in `matched_needed_cols`),
    /// populated when `is_in_place_target_col` is provided.
    pub payload_columns: Vec<Symbol>,
}

pub(super) fn mutation_commit_kind(mutation_type: &MutationType) -> MutationKind {
    match mutation_type {
        MutationType::Update | MutationType::Merge => MutationKind::Update,
        MutationType::Delete => MutationKind::Delete,
    }
}

/// Wraps a mutation operator plan in `[Exchange(Merge)] -> CommitSink` and assigns sequential
/// physical plan IDs.
pub(super) fn wrap_mutation_commit(
    mut plan: PhysicalPlan,
    distributed: bool,
    table_info: TableInfo,
    mutation_build_info: MutationBuildInfo,
    commit_type: CommitType,
    include_stream_meta: bool,
    expected_ttl: Option<String>,
) -> PhysicalPlan {
    if distributed {
        plan = PhysicalPlan::new(Exchange {
            input: plan,
            kind: FragmentKind::Merge,
            keys: vec![],
            allow_adjust_parallelism: true,
            ignore_exchange: false,
            meta: PhysicalPlanMeta::new("Exchange"),
        });
    }
    let update_stream_meta = if include_stream_meta {
        mutation_build_info.update_stream_meta
    } else {
        vec![]
    };
    let mut plan = PhysicalPlan::new(CommitSink {
        input: plan,
        snapshot: mutation_build_info.table_snapshot,
        table_info,
        commit_type,
        update_stream_meta,
        recluster_info: None,
        meta: PhysicalPlanMeta::new("CommitSink"),
        table_meta_timestamps: mutation_build_info.table_meta_timestamps,
        expected_ttl,
    });
    plan.adjust_plan_id(&mut 0);
    plan
}

impl PhysicalPlanBuilder {
    /// Builds the shared pre-`RowFetch` pipeline prefix for row-ID mutations:
    /// 1. Compiles the combined matched pre-filter guard when `all_matched_guarded`;
    /// 2. Collects post-guard `matched_needed_cols` and `unmatched_needed_cols` (plus ordered
    ///    `payload_columns` when `is_in_place_target_col` is provided);
    /// 3. For `MatchedOnly`, pushes the guard `Filter` below the distributed shuffle (projecting
    ///    to `payload_columns` + deferred source `_row_id`s for `MutationInPlace`);
    /// 4. Appends the distributed `block_id` shuffle `Exchange` when `distributed && row_id_shuffle`.
    pub(super) fn prepare_row_id_mutation_prefix(
        &self,
        mut plan: PhysicalPlan,
        mutation: &Mutation,
        all_matched_guarded: bool,
        active_source_lazy_tables: &[SourceLazyTable],
        is_in_place_target_col: Option<&dyn Fn(Symbol) -> bool>,
    ) -> Result<RowIdMutationPrefix> {
        let pre_input_schema = plan.output_schema()?;
        let pre_guard = if all_matched_guarded {
            build_matched_pre_filter(
                &self.ctx.get_function_context()?,
                &mutation.matched_evaluators,
                pre_input_schema.as_ref(),
            )?
        } else {
            None
        };
        let single_matched_pre_filtered = mutation.matched_evaluators.len() == 1
            && (mutation.matched_evaluators[0].condition.is_none() || pre_guard.is_some());

        let mut matched_needed_cols = ColumnSet::new();
        for ev in &mutation.matched_evaluators {
            if !single_matched_pre_filtered && let Some(cond) = &ev.condition {
                cond.collect_used_columns(&mut matched_needed_cols);
            }
            for rhs in ev.update.iter().flat_map(|u| u.values()) {
                rhs.collect_used_columns(&mut matched_needed_cols);
            }
        }
        let mut unmatched_needed_cols = ColumnSet::new();
        for ev in &mutation.unmatched_evaluators {
            if let Some(cond) = &ev.condition {
                cond.collect_used_columns(&mut unmatched_needed_cols);
            }
            for val in &ev.values {
                val.collect_used_columns(&mut unmatched_needed_cols);
            }
        }

        let payload_columns = if let Some(is_target) = is_in_place_target_col {
            let mut cols = vec![mutation.row_id_index];
            cols.extend(
                matched_needed_cols
                    .iter()
                    .copied()
                    .filter(|&col| col != mutation.row_id_index && !is_target(col)),
            );
            cols
        } else {
            vec![]
        };

        let post_split_matched_guard = match mutation.strategy {
            MutationStrategy::MatchedOnly => {
                if let Some(guard) = pre_guard {
                    let projections = if is_in_place_target_col.is_some() {
                        let mut pre_fetch_columns: Vec<Symbol> = payload_columns
                            .iter()
                            .copied()
                            .filter(|col| pre_input_schema.has_field(&col.to_string()))
                            .collect();
                        for src in active_source_lazy_tables {
                            if src.lazy_columns.iter().any(|c| {
                                matched_needed_cols.contains(c)
                                    && !pre_input_schema.has_field(&c.to_string())
                            }) && !pre_fetch_columns.contains(&src.row_id_index)
                            {
                                pre_fetch_columns.push(src.row_id_index);
                            }
                        }
                        pre_fetch_columns
                            .iter()
                            .map(|col| pre_input_schema.index_of(&col.to_string()))
                            .collect::<Result<BTreeSet<_>>>()?
                    } else {
                        (0..pre_input_schema.num_fields()).collect()
                    };
                    plan = PhysicalPlan::new(Filter {
                        meta: PhysicalPlanMeta::new("Filter"),
                        projections,
                        input: plan,
                        predicates: vec![guard],
                        stat_info: None,
                        is_secure: false,
                    });
                }
                None
            }
            _ => pre_guard,
        };

        let input_schema = plan.output_schema()?;
        let is_not_matched_only = matches!(mutation.strategy, MutationStrategy::NotMatchedOnly);
        let row_id_offset = if is_not_matched_only {
            Symbol::DUMMY_COLUMN.as_usize()
        } else {
            input_schema.index_of(&mutation.row_id_index.to_string())?
        };
        if mutation.distributed && mutation.row_id_shuffle && !is_not_matched_only {
            plan = build_block_id_shuffle_exchange(
                plan,
                &mutation.bind_context,
                input_schema.clone(),
                mutation.row_id_index,
                row_id_offset,
            )?;
        }

        Ok(RowIdMutationPrefix {
            plan,
            input_schema,
            row_id_offset,
            post_split_matched_guard,
            single_matched_pre_filtered,
            matched_needed_cols,
            unmatched_needed_cols,
            payload_columns,
        })
    }

    /// Compiles `WHEN MATCHED` clauses directly against `eval_schema` without any synthetic
    /// `_predicate` column or `if(_predicate, rhs, target_col)` wrapper.
    ///
    /// When `direct_unconditional` is true (single unconditional/pre-filtered update), each RHS
    /// casts directly to the target field's table-schema type; otherwise it casts to the target
    /// slot's type in `eval_schema` so multi-clause partial updates merge homogeneously before
    /// final stored-type casting.
    pub(super) fn compile_matched_exprs(
        &self,
        schema_with_stream: &TableSchema,
        matched_evaluators: &[MatchedEvaluator],
        field_index_of_eval_schema: &HashMap<FieldIndex, usize>,
        eval_schema: &DataSchemaRef,
        single_matched_pre_filtered: bool,
        direct_unconditional: bool,
    ) -> Result<MatchExpr> {
        let func_ctx = self.ctx.get_function_context()?;
        let mut matched = Vec::with_capacity(matched_evaluators.len());
        for evaluator in matched_evaluators {
            let condition = if single_matched_pre_filtered {
                None
            } else {
                evaluator
                    .condition
                    .as_ref()
                    .map(|cond| self.scalar_expr_to_remote_expr(cond, eval_schema.clone()))
                    .transpose()?
            };
            let Some(update_list) = &evaluator.update else {
                matched.push((condition, None));
                continue;
            };
            let mut compiled_updates = Vec::with_capacity(update_list.len());
            for (&field_index, scalar) in update_list {
                let dest_type = if direct_unconditional {
                    DataType::from(schema_with_stream.field(field_index).data_type())
                } else {
                    let &slot_offset =
                        field_index_of_eval_schema
                            .get(&field_index)
                            .ok_or_else(|| {
                                ErrorCode::Internal(format!(
                                    "missing target field {field_index} in matched eval schema"
                                ))
                            })?;
                    eval_schema.field(slot_offset).data_type().clone()
                };
                let mut expr = scalar.type_check_in(eval_schema.as_ref())?;
                if expr.data_type() != &dest_type {
                    expr = check_cast(None, false, expr, &dest_type, &BUILTIN_FUNCTIONS)?;
                }
                let (expr, _) =
                    ConstantFolder::fold(Cow::Owned(expr), &func_ctx, &BUILTIN_FUNCTIONS);
                compiled_updates.push((field_index, expr.as_remote_expr()));
            }
            matched.push((condition, Some(compiled_updates)));
        }
        Ok(matched)
    }

    /// Compiles `WHEN NOT MATCHED` insert clauses against `unmatched_schema`.
    pub(super) fn compile_unmatched_exprs(
        &self,
        unmatched_evaluators: &[UnmatchedEvaluator],
        unmatched_schema: &DataSchemaRef,
    ) -> Result<UnMatchedExprs> {
        let to_remote =
            |expr: &ScalarExpr| self.scalar_expr_to_remote_expr(expr, unmatched_schema.clone());
        unmatched_evaluators
            .iter()
            .map(|evaluator| {
                let condition = evaluator.condition.as_ref().map(to_remote).transpose()?;
                let values = evaluator
                    .values
                    .iter()
                    .map(to_remote)
                    .collect::<Result<Vec<_>>>()?;
                Ok((evaluator.source_schema.clone(), condition, values))
            })
            .collect()
    }

    pub(crate) fn scalar_expr_to_remote_expr(
        &self,
        scalar_expr: &ScalarExpr,
        schema: DataSchemaRef,
    ) -> Result<RemoteExpr> {
        let scalar_expr = scalar_expr.type_check_in(schema.as_ref())?;
        let (folded, _) = ConstantFolder::fold(
            Cow::Owned(scalar_expr),
            &self.ctx.get_function_context()?,
            &BUILTIN_FUNCTIONS,
        );
        Ok(folded.as_remote_expr())
    }
}

pub fn build_block_id_shuffle_exchange(
    plan: PhysicalPlan,
    bind_context: &BindContext,
    mutation_input_schema: Arc<DataSchema>,
    row_id_index: Symbol,
    row_id_offset: usize,
) -> Result<PhysicalPlan> {
    let row_id_expr = if let Some(column_binding) = bind_context
        .columns
        .iter()
        .find(|c| c.index == row_id_index)
    {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: column_binding.clone(),
        })
        .type_check_in(mutation_input_schema.as_ref())?
    } else {
        let field = mutation_input_schema.field(row_id_offset);
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: row_id_offset,
            data_type: field.data_type().clone(),
            display_name: format!("{ROW_ID_COL_NAME} (#{row_id_index})"),
        })
    };

    let block_id_shuffle_key = local_fn!("bit_and").call(vec![
        local_fn!("bit_shift_right").call(vec![
            row_id_expr,
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Number(((64 - NUM_ROW_ID_PREFIX_BITS) as u64).into()),
                data_type: DataType::Number(NumberDataType::UInt64),
            }),
        ])?,
        Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number((((1 << NUM_BLOCK_ID_BITS) - 1) as u64).into()),
            data_type: DataType::Number(NumberDataType::UInt64),
        }),
    ])?;

    Ok(PhysicalPlan::new(Exchange {
        input: plan,
        kind: FragmentKind::Normal,
        meta: PhysicalPlanMeta::new("Exchange"),
        keys: vec![block_id_shuffle_key.as_remote_expr()],
        allow_adjust_parallelism: true,
        ignore_exchange: false,
    }))
}

/// Appends source-table `RowFetch` operators over uniform (non-split) lanes for
/// `MatchedOnly` / `NotMatchedOnly` mutations (shared by CoW `Mutation` and `MutationInPlace`).
pub(super) fn build_source_row_fetch_all(
    mut plan: PhysicalPlan,
    metadata: &MetadataRef,
    mut schema: Arc<DataSchema>,
    active_source_lazy_tables: &[SourceLazyTable],
    needed_cols: &ColumnSet,
) -> Result<(PhysicalPlan, Arc<DataSchema>)> {
    for src in active_source_lazy_tables {
        let cols: ColumnSet = src
            .lazy_columns
            .iter()
            .copied()
            .filter(|c| needed_cols.contains(c) && !schema.has_field(&c.to_string()))
            .collect();
        if cols.is_empty() {
            continue;
        }
        let src_row_id_offset = schema.index_of(&src.row_id_index.to_string())?;
        (plan, schema) = build_mutation_row_fetch(
            plan,
            metadata.clone(),
            schema,
            cols,
            src.table_index,
            src_row_id_offset,
            false,
            RowFetchBranch::All,
            true,
            None,
        )?;
    }
    Ok((plan, schema))
}

/// Appends branched source-table `RowFetch` operators over post-`MutationSplit` interleaved
/// matched/unmatched lanes (shared by CoW `Mutation` and `MutationInPlace`).
#[allow(clippy::too_many_arguments)]
pub(super) fn build_source_row_fetch_split(
    mut plan: PhysicalPlan,
    metadata: &MetadataRef,
    mut matched_schema: Arc<DataSchema>,
    mut unmatched_schema: Arc<DataSchema>,
    target_row_id_offset: usize,
    active_source_lazy_tables: &[SourceLazyTable],
    matched_needed_cols: &ColumnSet,
    unmatched_needed_cols: &ColumnSet,
) -> Result<(PhysicalPlan, Arc<DataSchema>, Arc<DataSchema>, bool)> {
    let mut had_source_row_fetch = false;
    for src in active_source_lazy_tables {
        let m_cols: ColumnSet = src
            .lazy_columns
            .iter()
            .copied()
            .filter(|c| {
                matched_needed_cols.contains(c) && !matched_schema.has_field(&c.to_string())
            })
            .collect();
        let u_cols: ColumnSet = src
            .lazy_columns
            .iter()
            .copied()
            .filter(|c| {
                unmatched_needed_cols.contains(c) && !unmatched_schema.has_field(&c.to_string())
            })
            .collect();
        if m_cols.is_empty() && u_cols.is_empty() {
            continue;
        }
        if !m_cols.is_empty() && m_cols == u_cols && matched_schema == unmatched_schema {
            let src_row_id_offset = matched_schema.index_of(&src.row_id_index.to_string())?;
            let (new_plan, new_schema) = build_mutation_row_fetch(
                plan,
                metadata.clone(),
                matched_schema,
                m_cols,
                src.table_index,
                src_row_id_offset,
                false,
                RowFetchBranch::MatchedAndUnmatched,
                true,
                Some(target_row_id_offset),
            )?;
            plan = new_plan;
            matched_schema = new_schema.clone();
            unmatched_schema = new_schema;
            had_source_row_fetch = true;
        } else {
            if !m_cols.is_empty() {
                let src_row_id_offset = matched_schema.index_of(&src.row_id_index.to_string())?;
                (plan, matched_schema) = build_mutation_row_fetch(
                    plan,
                    metadata.clone(),
                    matched_schema,
                    m_cols,
                    src.table_index,
                    src_row_id_offset,
                    false,
                    RowFetchBranch::MatchedOnly,
                    true,
                    Some(target_row_id_offset),
                )?;
                had_source_row_fetch = true;
            }
            if !u_cols.is_empty() {
                let src_row_id_offset = unmatched_schema.index_of(&src.row_id_index.to_string())?;
                (plan, unmatched_schema) = build_mutation_row_fetch(
                    plan,
                    metadata.clone(),
                    unmatched_schema,
                    u_cols,
                    src.table_index,
                    src_row_id_offset,
                    false,
                    RowFetchBranch::UnmatchedOnly,
                    true,
                    Some(target_row_id_offset),
                )?;
                had_source_row_fetch = true;
            }
        }
    }
    Ok((plan, matched_schema, unmatched_schema, had_source_row_fetch))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_mutation_row_fetch(
    plan: PhysicalPlan,
    metadata: MetadataRef,
    branch_input_schema: Arc<DataSchema>,
    lazy_columns: ColumnSet,
    table_index: usize,
    row_id_offset: usize,
    need_wrap_nullable: bool,
    branch: RowFetchBranch,
    enable_block_id_repartition: bool,
    split_row_id_col_offset: Option<usize>,
) -> Result<(PhysicalPlan, Arc<DataSchema>)> {
    let metadata = metadata.read();

    let lazy_columns = lazy_columns
        .iter()
        .filter(|index| !branch_input_schema.has_field(&index.to_string()))
        .cloned()
        .collect::<Vec<_>>();
    let mut has_inner_column = false;
    let fetched_fields: Vec<DataField> = lazy_columns
        .iter()
        .map(|index| {
            let col = metadata.column(*index);
            if let ColumnEntry::BaseTableColumn(c) = col
                && c.path_indices.is_some()
            {
                has_inner_column = true;
            }
            let mut data_type = col.data_type();
            if need_wrap_nullable {
                data_type = data_type.wrap_nullable();
            }
            DataField::new(&index.to_string(), data_type)
        })
        .collect();

    let mut source = metadata
        .get_table_source(&table_index)
        .ok_or_else(|| {
            ErrorCode::Internal(format!(
                "Table source not found for lazy RowFetch table index {}",
                table_index
            ))
        })?
        .clone();
    // RowFetch reads blocks via TableInfo's pinned snapshot and never uses scan partitions.
    source.parts = Partitions::default();
    let table_schema = source.source_info.schema();
    let cols_to_fetch = PhysicalPlanBuilder::build_projection(
        &metadata,
        &table_schema,
        lazy_columns.iter(),
        has_inner_column,
        true,
        true,
    );
    RowFetch::check_fetched_fields(
        &table_schema,
        &cols_to_fetch,
        &fetched_fields,
        need_wrap_nullable,
    )?;

    let mut next_fields = branch_input_schema.fields().clone();
    next_fields.extend_from_slice(&fetched_fields);
    let next_schema = Arc::new(DataSchema::new(next_fields));

    let row_fetch = PhysicalPlan::new(RowFetch {
        input: plan,
        source: Box::new(source),
        row_id_col_offset: row_id_offset,
        cols_to_fetch,
        fetched_fields,
        need_wrap_nullable,
        // Populate caches so repeated flushes and CoW block rewrites avoid cold S3 re-reads.
        cache_policy: CachePolicy::DEFAULT,
        enable_block_id_repartition,
        split_row_id_col_offset,
        branch,
        base_input_schema: Some(branch_input_schema),
        stat_info: None,
        meta: PhysicalPlanMeta::new("RowFetch"),
    });
    Ok((row_fetch, next_schema))
}
