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

//! Shared row-ID physical-plan pipeline construction (pre-filter guard placement, block-ID
//! shuffle `Exchange`, source/target `RowFetch`, and `CommitSink` wrapping) for `MutationInPlace`
//! and copy-on-write `Mutation`.

use std::collections::BTreeSet;
use std::sync::Arc;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::NUM_ROW_ID_PREFIX_BITS;
use databend_common_catalog::plan::Partitions;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::ROW_ID_COL_NAME;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::expr::*;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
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
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::BoundColumnRef;
use databend_common_sql::plans::Mutation;
use databend_common_sql::plans::SourceLazyTable;
use databend_storages_common_table_meta::meta::NUM_BLOCK_ID_BITS;

use super::guard;
use super::guard::build_matched_pre_filter;
use crate::physical_plans::CommitSink;
use crate::physical_plans::CommitType;
use crate::physical_plans::Exchange;
use crate::physical_plans::Filter;
use crate::physical_plans::MutationBuildInfo;
use crate::physical_plans::MutationSplit;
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

    /// Prunes target lazy columns against `matched_evaluators` and appends `MutationSplit` plus
    /// source and target `RowFetch` stages (shared across FUSE CoW `Mutation` and `IcebergMutation`).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn build_split_and_mutation_row_fetches(
        &self,
        mut plan: PhysicalPlan,
        mutation: &Mutation,
        target_schema_with_stream: &databend_common_expression::TableSchema,
        input_schema: DataSchemaRef,
        row_id_offset: usize,
        post_split_matched_guard: Option<RemoteExpr>,
        single_matched_pre_filtered: bool,
        direct_update_without_predicate: bool,
        matched_needed_cols: &ColumnSet,
        unmatched_needed_cols: &ColumnSet,
        active_source_lazy_tables: &[SourceLazyTable],
    ) -> Result<(PhysicalPlan, DataSchemaRef, DataSchemaRef)> {
        let raw_lazy_columns = self
            .metadata
            .read()
            .get_table_lazy_columns(&mutation.target_table_index)
            .filter(|cols| !cols.is_empty());
        let computed_fields = guard::computed_field_indices(target_schema_with_stream);
        let lazy_columns = guard::prune_lazy_columns(
            raw_lazy_columns,
            &mutation.matched_evaluators,
            &mutation.target_field_symbols,
            &computed_fields,
            input_schema.as_ref(),
            post_split_matched_guard.is_some()
                || (matches!(mutation.strategy, MutationStrategy::MatchedOnly)
                    && single_matched_pre_filtered
                    && mutation.matched_evaluators[0].condition.is_some()),
            direct_update_without_predicate,
        );

        if matches!(mutation.strategy, MutationStrategy::MixedMatched) {
            plan = PhysicalPlan::new(MutationSplit {
                input: plan,
                split_index: row_id_offset,
                // Skip pre-split target block_id exchange when source RowFetch runs first
                // (source and target RowFetch will each perform their own branched exchange).
                has_row_fetch: lazy_columns.is_some() && active_source_lazy_tables.is_empty(),
                matched_guard: post_split_matched_guard,
                meta: PhysicalPlanMeta::new("MutationSplit"),
            });
        }

        let mut matched_schema = input_schema.clone();
        let mut unmatched_schema = input_schema;
        match mutation.strategy {
            MutationStrategy::NotMatchedOnly => {
                (plan, unmatched_schema) = build_source_row_fetch_all(
                    plan,
                    &mutation.metadata,
                    unmatched_schema,
                    active_source_lazy_tables,
                    unmatched_needed_cols,
                )?;
            }
            MutationStrategy::MatchedOnly => {
                if let Some(target_lazy) = lazy_columns {
                    (plan, matched_schema) = build_mutation_row_fetch(
                        plan,
                        mutation.metadata.clone(),
                        matched_schema,
                        target_lazy,
                        mutation.target_table_index,
                        row_id_offset,
                        false,
                        RowFetchBranch::All,
                        true,
                        None,
                    )?;
                }
                (plan, matched_schema) = build_source_row_fetch_all(
                    plan,
                    &mutation.metadata,
                    matched_schema,
                    active_source_lazy_tables,
                    matched_needed_cols,
                )?;
            }
            MutationStrategy::MixedMatched => {
                let had_source_row_fetch;
                (plan, matched_schema, unmatched_schema, had_source_row_fetch) =
                    build_source_row_fetch_split(
                        plan,
                        &mutation.metadata,
                        matched_schema,
                        unmatched_schema,
                        row_id_offset,
                        active_source_lazy_tables,
                        matched_needed_cols,
                        unmatched_needed_cols,
                    )?;
                if let Some(target_lazy) = lazy_columns {
                    (plan, matched_schema) = build_mutation_row_fetch(
                        plan,
                        mutation.metadata.clone(),
                        matched_schema,
                        target_lazy,
                        mutation.target_table_index,
                        row_id_offset,
                        true,
                        RowFetchBranch::MatchedOnly,
                        had_source_row_fetch,
                        had_source_row_fetch.then_some(row_id_offset),
                    )?;
                }
            }
            MutationStrategy::Direct => {}
        }

        Ok((plan, matched_schema, unmatched_schema))
    }
}

pub(super) fn build_block_id_shuffle_exchange(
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
