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
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::OnceLock;

use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::Evaluator;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::Value;
use databend_common_expression::format_runtime_keypaths;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_table_meta::table::OPT_KEY_LEGACY_SNAPSHOT_LOC;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use jsonb::keypath::OwnedKeyPath;
use jsonb::keypath::OwnedKeyPaths;

use super::key::ExprKey;
use super::key::ResolvedColumn;
use super::key::StoredColId;
use super::metrics::inc_stored_column_rewrite_exact;
use super::metrics::inc_stored_column_rewrite_prefix;
use crate::BindContext;
use crate::ColumnBinding;
use crate::ColumnEntry;
use crate::IndexType;
use crate::Metadata;
use crate::MetadataRef;
use crate::Symbol;
use crate::binder::GroupingScopeState;
use crate::binder::wrap_cast;
use crate::planner::expression::bind_table;
use crate::planner::semantic::NameResolutionContext;
use crate::planner::semantic::PersistedTypeCheckAdapter;
use crate::planner::semantic::TypeChecker;
use crate::plans::AggregateFunction;
use crate::plans::BoundColumnRef;
use crate::plans::ConstantExpr;
use crate::plans::FunctionCall;
use crate::plans::LambdaFunc;
use crate::plans::ScalarExpr;
use crate::plans::Visitor as ScalarExprVisitor;
use crate::plans::VisitorMut;
use crate::plans::walk_expr_mut;

/// Parsed, schema-level metadata for one eligible `STORED` computed column.
#[derive(Debug)]
struct StoredColumnEntry {
    stored_column_id: ColumnId,
    probe_scalar: ScalarExpr,
    /// Physical `STORED` column `ColumnId`s directly referenced by `probe_scalar`.
    referenced_stored_cols: Vec<ColumnId>,
    /// Lazily evaluated iff a query on a NULL-padded table actually matches or expands
    /// this `STORED` column, avoiding synthetic `NULL` evaluation during table registration.
    strict_null_preserving: OnceLock<bool>,
    /// If the stored column materializes a pure `VARIANT` path (`v['a']['b']`), records
    /// `(source_column_id, path_prefix)` for prefix routing of deeper paths (`v['a']['b']['c']`).
    variant_prefix: Option<(ColumnId, Vec<OwnedKeyPath>)>,
}

/// Schema-level index of eligible `STORED` columns for a physical table.
/// Cached once per physical `TableSchema` inside `Metadata` so `UNION ALL` / self-join /
/// subquery scans never re-parse or re-type-check the same `STORED` column definitions.
#[derive(Debug, Default)]
pub(crate) struct StoredTableTemplate {
    exact: HashMap<ExprKey, Arc<StoredColumnEntry>>,
    /// Keyed by source `VARIANT` `ColumnId`, sorted by descending prefix length so
    /// the longest matching prefix wins deterministically.
    variant_prefixes: HashMap<ColumnId, Vec<Arc<StoredColumnEntry>>>,
    entries_by_col_id: HashMap<ColumnId, Arc<StoredColumnEntry>>,
    /// Map from `STORED` column `ColumnId` to its normalized [`ExprKey`] so aliases or
    /// composed expressions referencing an already-rewritten `STORED` column still match.
    stored_keys: HashMap<ColumnId, ExprKey>,
    temp_metadata: Option<MetadataRef>,
}

impl StoredTableTemplate {
    fn is_strict_null_preserving(&self, col_id: ColumnId, func_ctx: &FunctionContext) -> bool {
        let (Some(entry), Some(temp_md)) =
            (self.entries_by_col_id.get(&col_id), &self.temp_metadata)
        else {
            return false;
        };
        *entry.strict_null_preserving.get_or_init(|| {
            entry
                .referenced_stored_cols
                .iter()
                .all(|dep_id| self.is_strict_null_preserving(*dep_id, func_ctx))
                && probe_strict_null_preserving(&entry.probe_scalar, &temp_md.read(), func_ctx)
        })
    }
}

/// Bound, fully materialized target `STORED` column for a concrete `Scan(table_index)`.
#[derive(Clone, Debug)]
pub(crate) struct BoundStoredTarget {
    pub(crate) stored_column_id: ColumnId,
    pub(crate) base_symbol: Symbol,
    pub(crate) data_type: DataType,
}

/// Per-`Scan(table_index)` lookup index attached to `Metadata`.
#[derive(Debug)]
pub(crate) struct StoredTableIndex {
    template: Arc<StoredTableTemplate>,
    targets_by_col_id: HashMap<ColumnId, BoundStoredTarget>,
}

impl StoredTableIndex {
    pub(crate) fn table_has_stored_columns(table: &dyn Table) -> bool {
        table
            .schema()
            .fields()
            .iter()
            .any(|f| matches!(f.computed_expr(), Some(ComputedExpr::Stored(_))))
    }

    /// Build and attach a [`StoredTableIndex`] for `table_index` when the table defines at least
    /// one eligible, fully materialized `STORED` column.
    pub(crate) fn register_for_table(
        ctx: &Arc<dyn TableContext>,
        metadata_ref: &MetadataRef,
        table_index: IndexType,
        table: &Arc<dyn Table>,
    ) -> Result<()> {
        if !ctx.get_settings().get_enable_stored_column_rewrite()?
            || !Self::table_has_stored_columns(table.as_ref())
        {
            return Ok(());
        }

        let func_ctx = ctx.get_function_context()?;
        let schema = table.schema();
        let schema_key = Arc::as_ptr(&schema) as usize;

        let template = if let Some(cached) = metadata_ref.read().cached_stored_template(schema_key)
        {
            cached
        } else {
            let built = Arc::new(build_table_template(ctx, table.clone(), &func_ctx));
            metadata_ref
                .write()
                .cache_stored_template(schema_key, built.clone());
            built
        };
        if template.exact.is_empty() && template.variant_prefixes.is_empty() {
            return Ok(());
        }

        let table_key = Arc::as_ptr(table) as *const () as usize;
        let materialized_ids = if let Some(cached) = metadata_ref
            .read()
            .cached_materialized_stored_cols(table_key)
        {
            cached
        } else {
            let computed = materialized_stored_column_ids(ctx, table);
            metadata_ref
                .write()
                .cache_materialized_stored_cols(table_key, computed.clone());
            computed
        };
        if materialized_ids.is_empty() {
            return Ok(());
        }

        let targets_by_col_id = {
            let metadata = metadata_ref.read();
            let mut col_id_to_base = HashMap::new();
            for col_entry in metadata.columns_by_table_index(table_index) {
                if let ColumnEntry::BaseTableColumn(base) = col_entry
                    && base.path_indices.is_none()
                {
                    col_id_to_base.insert(base.column_id, base);
                }
            }

            let mut targets = HashMap::new();
            for entry in template
                .exact
                .values()
                .chain(template.variant_prefixes.values().flatten())
            {
                if !materialized_ids.contains(&entry.stored_column_id)
                    || targets.contains_key(&entry.stored_column_id)
                {
                    continue;
                }
                if let Some(base) = col_id_to_base.get(&entry.stored_column_id) {
                    targets.insert(entry.stored_column_id, BoundStoredTarget {
                        stored_column_id: entry.stored_column_id,
                        base_symbol: base.column_index,
                        data_type: DataType::from(&base.data_type),
                    });
                }
            }
            targets
        };

        if !targets_by_col_id.is_empty() {
            metadata_ref.write().set_stored_table_index(
                table_index,
                Arc::new(Self {
                    template,
                    targets_by_col_id,
                }),
            );
        }
        Ok(())
    }

    fn lookup_exact(&self, key: &ExprKey) -> Option<&BoundStoredTarget> {
        let entry = self.template.exact.get(key)?;
        self.targets_by_col_id.get(&entry.stored_column_id)
    }

    fn lookup_variant_prefix<'a>(
        &'a self,
        source_col_id: ColumnId,
        full_path: &'a [OwnedKeyPath],
    ) -> Option<(&'a BoundStoredTarget, &'a [OwnedKeyPath])> {
        let candidates = self.template.variant_prefixes.get(&source_col_id)?;
        for entry in candidates {
            let Some((_, prefix)) = &entry.variant_prefix else {
                continue;
            };
            if prefix.len() < full_path.len()
                && full_path.starts_with(prefix)
                && let Some(target) = self.targets_by_col_id.get(&entry.stored_column_id)
            {
                return Some((target, &full_path[prefix.len()..]));
            }
        }
        None
    }

    fn stored_keys(&self) -> &HashMap<ColumnId, ExprKey> {
        &self.template.stored_keys
    }

    fn is_strict_null_preserving(&self, col_id: ColumnId, func_ctx: &FunctionContext) -> bool {
        self.template.is_strict_null_preserving(col_id, func_ctx)
    }
}

/// Top-down `ScalarExpr` rewrite invoked at the exit of `TypeChecker` resolution.
pub(crate) fn rewrite_scalar_with_stored_columns(
    scalar: &mut ScalarExpr,
    bind_context: &BindContext,
    metadata_ref: &MetadataRef,
    func_ctx: &FunctionContext,
    skip_aggregates: bool,
) -> Result<()> {
    let mut visitor = StoredScalarRewriter {
        bind_context,
        metadata_ref,
        func_ctx,
        skip_aggregates,
        rewritten_by_table: HashMap::new(),
        exact_rewrites: 0,
        prefix_rewrites: 0,
    };
    visitor.visit(scalar)?;
    visitor.flush_effects();
    Ok(())
}

struct StoredScalarRewriter<'a> {
    bind_context: &'a BindContext,
    metadata_ref: &'a MetadataRef,
    func_ctx: &'a FunctionContext,
    skip_aggregates: bool,
    rewritten_by_table: HashMap<IndexType, crate::ColumnSet>,
    exact_rewrites: u64,
    prefix_rewrites: u64,
}

impl StoredScalarRewriter<'_> {
    fn flush_effects(self) {
        if !self.rewritten_by_table.is_empty() {
            let mut md = self.metadata_ref.write();
            for (table_index, cols) in &self.rewritten_by_table {
                md.add_rewritten_stored_columns(*table_index, cols);
            }
        }
        inc_stored_column_rewrite_exact(self.exact_rewrites);
        inc_stored_column_rewrite_prefix(self.prefix_rewrites);
    }

    fn try_match_scalar(&mut self, scalar: &ScalarExpr) -> Result<Option<ScalarExpr>> {
        let is_bare_non_vc_col = match scalar {
            ScalarExpr::ConstantExpr(_) | ScalarExpr::TypedConstantExpr(..) => return Ok(None),
            ScalarExpr::BoundColumnRef(col_ref) => {
                let md = self.metadata_ref.read();
                !matches!(
                    md.columns().get(col_ref.column.index.as_usize()),
                    Some(ColumnEntry::VirtualColumn(_))
                )
            }
            ScalarExpr::FunctionCall(_)
            | ScalarExpr::CastExpr(_)
            | ScalarExpr::LambdaFunction(_) => false,
            _ => return Ok(None),
        };
        // Never rewrite a bare user-written base/derived column reference (e.g. `SELECT a` or
        // `SELECT item_store_id`), preserving explicit column semantics and `stored columns:` labels.
        if is_bare_non_vc_col {
            return Ok(None);
        }

        let used = scalar.used_columns();
        if used.is_empty() {
            return Ok(None);
        }

        let Ok(typed_expr) = scalar.try_as_expr_with(&|binding| Ok(binding.index)) else {
            return Ok(None);
        };
        if !typed_expr.is_stored_eval_safe(self.func_ctx, &BUILTIN_FUNCTIONS) {
            return Ok(None);
        }

        let (table_index, owner_depth, is_vc_backed, required_qualifier, table_index_entry) = {
            let md = self.metadata_ref.read();
            let required_qualifier = match check_non_vc_qualifier(scalar, &md) {
                QualifierCheck::NoBaseRefs => None,
                QualifierCheck::Consistent(q) => Some(q),
                QualifierCheck::Conflict => return Ok(None),
            };
            let mut target_table: Option<IndexType> = None;
            let mut target_owner_depth: Option<usize> = None;
            let mut is_vc_backed = false;

            for &sym in &used {
                let table_idx = if let Some(base) = md.base_column_of_symbol(sym) {
                    base.table_index
                } else if let Some(ColumnEntry::VirtualColumn(vc)) =
                    md.columns().get(sym.as_usize())
                {
                    is_vc_backed = true;
                    vc.table_index
                } else {
                    return Ok(None);
                };

                let Some((depth, owner)) = self.bind_context.symbol_owner(sym) else {
                    return Ok(None);
                };
                // Never rewrite post-aggregate input references to an ungrouped sibling STORED column.
                if matches!(
                    owner.grouping_scope_state(),
                    Some(GroupingScopeState::Active)
                ) && owner
                    .grouping_key_scope
                    .as_ref()
                    .is_some_and(|s| s.input_columns.contains(&sym))
                {
                    return Ok(None);
                }

                match target_table {
                    None => target_table = Some(table_idx),
                    Some(prev) if prev != table_idx => return Ok(None),
                    Some(_) => {}
                }
                match target_owner_depth {
                    None => target_owner_depth = Some(depth),
                    Some(prev) if prev != depth => return Ok(None),
                    Some(_) => {}
                }
            }

            let Some(table_index) = target_table else {
                return Ok(None);
            };
            let Some(owner_depth) = target_owner_depth else {
                return Ok(None);
            };
            let Some(index_entry) = md.stored_table_index(table_index).cloned() else {
                return Ok(None);
            };
            (
                table_index,
                owner_depth,
                is_vc_backed,
                required_qualifier,
                index_entry,
            )
        };

        let Some(owner) = std::iter::successors(Some(self.bind_context), |c| c.parent.as_deref())
            .nth(owner_depth)
        else {
            return Ok(None);
        };

        let is_null_padded = self.bind_context.is_table_null_padded(table_index);
        let key = {
            let md = self.metadata_ref.read();
            let mut padded_strict_keys: HashMap<ColumnId, ExprKey> = HashMap::new();
            let expandable_keys = if is_null_padded {
                let all_stored = table_index_entry.stored_keys();
                for &sym in &used {
                    let col_id = match resolve_query_symbol(&md, sym, table_index) {
                        Some(ResolvedColumn::Base(id)) => Some(id),
                        Some(ResolvedColumn::Virtual {
                            source_column_id, ..
                        }) => Some(source_column_id),
                        _ => None,
                    };
                    if let Some(id) = col_id
                        && let Some(k) = all_stored.get(&id)
                        && table_index_entry.is_strict_null_preserving(id, self.func_ctx)
                    {
                        padded_strict_keys.insert(id, k.clone());
                    }
                }
                Some(&padded_strict_keys)
            } else {
                Some(table_index_entry.stored_keys())
            };
            ExprKey::from_expr(
                &typed_expr,
                self.func_ctx,
                &BUILTIN_FUNCTIONS,
                expandable_keys,
                &|sym| resolve_query_symbol(&md, *sym, table_index),
            )
        };
        let Some(key) = key else {
            return Ok(None);
        };

        let orig_type = scalar.data_type().into_owned();
        let span = scalar.span();

        // 1. Exact match.
        if let Some(target) = table_index_entry.lookup_exact(&key)
            && target.data_type.remove_nullable() == orig_type.remove_nullable()
            && let Some(binding) = find_target_binding_in_owner(
                owner,
                &self.metadata_ref.read(),
                target.base_symbol,
                required_qualifier.as_ref(),
            )
            && (!is_null_padded
                || (table_index_entry
                    .is_strict_null_preserving(target.stored_column_id, self.func_ctx)
                    && probe_strict_null_preserving(
                        scalar,
                        &self.metadata_ref.read(),
                        self.func_ctx,
                    )))
        {
            self.record_rewrite(table_index, target.base_symbol, true);
            let col_type = (*binding.data_type).clone();
            let col_ref: ScalarExpr = BoundColumnRef {
                span,
                column: binding,
            }
            .into();
            return Ok(Some(if col_type == orig_type {
                col_ref
            } else {
                wrap_cast(&col_ref, &orig_type)
            }));
        }

        // 2. Longest VARIANT prefix match (only on pure VariantPath / VariantToString nodes, and
        // never when already backed by a flat leaf VirtualColumn).
        if !is_vc_backed {
            let prefix_req = match &key {
                ExprKey::VariantPath { .. } => key
                    .as_column_variant_path()
                    .map(|(col_id, path)| (col_id, path, false)),
                ExprKey::VariantToString(inner) => inner
                    .as_column_variant_path()
                    .map(|(col_id, path)| (col_id, path, true)),
                _ => None,
            };
            if let Some((src_col_id, full_path, as_string)) = prefix_req
                && let Some((target, suffix)) =
                    table_index_entry.lookup_variant_prefix(src_col_id, full_path)
                && let Some(binding) = find_target_binding_in_owner(
                    owner,
                    &self.metadata_ref.read(),
                    target.base_symbol,
                    required_qualifier.as_ref(),
                )
                && (!is_null_padded
                    || (table_index_entry
                        .is_strict_null_preserving(target.stored_column_id, self.func_ctx)
                        && probe_strict_null_preserving(
                            scalar,
                            &self.metadata_ref.read(),
                            self.func_ctx,
                        )))
            {
                let suffix_keypaths = OwnedKeyPaths {
                    paths: suffix.to_vec(),
                };
                let path_scalar: ScalarExpr = ConstantExpr {
                    span: None,
                    value: Scalar::String(format_runtime_keypaths(&suffix_keypaths)),
                }
                .into();
                let stored_ref: ScalarExpr = BoundColumnRef {
                    span,
                    column: binding,
                }
                .into();
                let func_name = if as_string {
                    "get_by_keypath_string"
                } else {
                    "get_by_keypath"
                };
                let rebuilt: ScalarExpr =
                    FunctionCall::new(span, func_name, vec![], vec![stored_ref, path_scalar])?
                        .into();
                let rebuilt_type = rebuilt.data_type().into_owned();
                if rebuilt_type == orig_type {
                    self.record_rewrite(table_index, target.base_symbol, false);
                    return Ok(Some(rebuilt));
                } else if rebuilt_type.remove_nullable() == orig_type.remove_nullable() {
                    self.record_rewrite(table_index, target.base_symbol, false);
                    return Ok(Some(wrap_cast(&rebuilt, &orig_type)));
                }
            }
        }

        Ok(None)
    }

    fn record_rewrite(&mut self, table_index: IndexType, base_sym: Symbol, is_exact: bool) {
        self.rewritten_by_table
            .entry(table_index)
            .or_default()
            .insert(base_sym);
        if is_exact {
            self.exact_rewrites += 1;
        } else {
            self.prefix_rewrites += 1;
        }
    }
}

impl<'e> VisitorMut<'e> for StoredScalarRewriter<'_> {
    fn visit(&mut self, expr: &'e mut ScalarExpr) -> Result<()> {
        if let Some(replacement) = self.try_match_scalar(expr)? {
            *expr = replacement;
            return Ok(());
        }
        walk_expr_mut(self, expr)
    }

    fn visit_aggregate_function(&mut self, agg: &'e mut AggregateFunction) -> Result<()> {
        if self.skip_aggregates {
            // Aggregate arguments were already rewritten inside `resolve_aggregate_arguments`
            // while the grouping key scope was suspended.
            return Ok(());
        }
        for arg in &mut agg.args {
            self.visit(arg)?;
        }
        for sort_desc in &mut agg.sort_descs {
            self.visit(&mut sort_desc.expr)?;
        }
        Ok(())
    }
}

fn resolve_query_symbol(
    md: &Metadata,
    sym: Symbol,
    expected_table: IndexType,
) -> Option<ResolvedColumn> {
    if let Some(base) = md.base_column_of_symbol(sym)
        && base.table_index == expected_table
    {
        return Some(ResolvedColumn::Base(base.column_id));
    }
    match md.columns().get(sym.as_usize())? {
        ColumnEntry::VirtualColumn(vc) if vc.table_index == expected_table => {
            Some(ResolvedColumn::Virtual {
                source_column_id: vc.source_column_id,
                key_paths: vc.key_paths.clone(),
                data_type: DataType::from(&vc.data_type),
                is_try: vc.is_try,
            })
        }
        _ => None,
    }
}

type BindingQualifier = (Option<String>, Option<String>);

enum QualifierCheck {
    NoBaseRefs,
    Consistent(BindingQualifier),
    Conflict,
}

fn check_non_vc_qualifier(scalar: &ScalarExpr, md: &Metadata) -> QualifierCheck {
    struct Collector<'a> {
        md: &'a Metadata,
        state: QualifierCheck,
    }

    impl<'a> ScalarExprVisitor<'a> for Collector<'_> {
        fn visit_bound_column_ref(&mut self, col_ref: &'a BoundColumnRef) -> Result<()> {
            if matches!(
                self.md.columns().get(col_ref.column.index.as_usize()),
                Some(ColumnEntry::VirtualColumn(_))
            ) {
                return Ok(());
            }
            let q = (
                col_ref.column.database_name.clone(),
                col_ref.column.table_name.clone(),
            );
            match &self.state {
                QualifierCheck::NoBaseRefs => {
                    self.state = QualifierCheck::Consistent(q);
                }
                QualifierCheck::Consistent(prev) if *prev != q => {
                    self.state = QualifierCheck::Conflict;
                }
                QualifierCheck::Consistent(_) | QualifierCheck::Conflict => {}
            }
            Ok(())
        }
    }

    let mut collector = Collector {
        md,
        state: QualifierCheck::NoBaseRefs,
    };
    let _ = collector.visit(scalar);
    collector.state
}

fn find_target_binding_in_owner(
    owner: &BindContext,
    md: &Metadata,
    target_base_sym: Symbol,
    required_qualifier: Option<&BindingQualifier>,
) -> Option<ColumnBinding> {
    owner
        .columns
        .iter()
        .find(|col| {
            let sym_matches = col.index == target_base_sym
                || md
                    .base_column_of_symbol(col.index)
                    .is_some_and(|base| base.column_index == target_base_sym);
            sym_matches
                && required_qualifier.is_none_or(|(db, tbl)| {
                    col.database_name.as_deref() == db.as_deref()
                        && col.table_name.as_deref() == tbl.as_deref()
                })
        })
        .cloned()
}

fn has_unmaterialized_v5_snapshot(table: &dyn Table) -> bool {
    let options = table.get_table_info().options();
    options
        .get(OPT_KEY_SNAPSHOT_LOCATION)
        .or_else(|| options.get(OPT_KEY_LEGACY_SNAPSHOT_LOC))
        .is_some_and(|loc| loc.ends_with("_v5.mpk"))
}

/// Return the physical `ColumnId`s of `STORED` columns on `table` that are materialized
/// across every block of the table's current snapshot.
///
/// Only Fuse snapshots at `UNMATERIALIZED_STORED_VERSION` (`_v5.mpk`, created by
/// metadata-only `ALTER TABLE ADD COLUMN ... STORED` on non-empty tables) can hold blocks
/// lacking a `STORED` column; all other snapshots (`_v4.mpk` or empty tables) and non-Fuse
/// engines have every `STORED` column materialized across all blocks (including `BOOLEAN`
/// and `VARIANT` columns that do not emit `RangeIndex` `col_stats`).
fn materialized_stored_column_ids(
    ctx: &Arc<dyn TableContext>,
    table: &Arc<dyn Table>,
) -> HashSet<ColumnId> {
    let schema = table.schema();
    if !table.engine().eq_ignore_ascii_case("FUSE")
        || !has_unmaterialized_v5_snapshot(table.as_ref())
    {
        return schema
            .fields()
            .iter()
            .filter(|f| matches!(f.computed_expr(), Some(ComputedExpr::Stored(_))))
            .map(|f| f.column_id())
            .collect();
    }

    let Ok(provider) =
        databend_common_base::runtime::block_on(table.column_statistics_provider(ctx.clone()))
    else {
        return HashSet::new();
    };
    let table_empty = provider.num_rows() == Some(0);
    schema
        .fields()
        .iter()
        .filter(|f| matches!(f.computed_expr(), Some(ComputedExpr::Stored(_))))
        .filter(|f| {
            if table_empty {
                return true;
            }
            let leaves = f.leaf_column_ids();
            !leaves.is_empty()
                && leaves
                    .iter()
                    .all(|id| provider.column_statistics(*id).is_some())
        })
        .map(|f| f.column_id())
        .collect()
}

/// Parse, validate, and normalize all eligible `STORED` columns of `table` once.
fn build_table_template(
    ctx: &Arc<dyn TableContext>,
    table: Arc<dyn Table>,
    func_ctx: &FunctionContext,
) -> StoredTableTemplate {
    let mut exact: HashMap<ExprKey, Arc<StoredColumnEntry>> = HashMap::new();
    let mut variant_prefixes: HashMap<ColumnId, Vec<Arc<StoredColumnEntry>>> = HashMap::new();
    let mut entries_by_col_id: HashMap<ColumnId, Arc<StoredColumnEntry>> = HashMap::new();
    let mut stored_keys: HashMap<ColumnId, ExprKey> = HashMap::new();

    let schema = table.schema().clone();
    let masked_col_ids = &table.get_table_info().meta.column_mask_policy_columns_ids;

    let settings = ctx.get_settings();
    let Ok(base_adapter) = PersistedTypeCheckAdapter::new(&settings, func_ctx.clone()) else {
        return StoredTableTemplate::default();
    };
    let Ok((mut bind_context, temp_metadata)) = bind_table(table.clone()) else {
        return StoredTableTemplate::default();
    };
    let mut hive_bind_context = bind_context.clone();
    let names = NameResolutionContext::preserve_identifier_case();
    let Ok(mut type_checker) = TypeChecker::try_create_with_adapter(
        &mut bind_context,
        base_adapter.clone().with_dialect(Dialect::default()),
        &names,
        temp_metadata.clone(),
        &[],
    ) else {
        return StoredTableTemplate::default();
    };
    let Ok(mut hive_type_checker) = TypeChecker::try_create_with_adapter(
        &mut hive_bind_context,
        base_adapter.with_dialect(Dialect::Hive),
        &names,
        temp_metadata.clone(),
        &[],
    ) else {
        return StoredTableTemplate::default();
    };

    type_checker.set_apply_masking_policy(false);
    hive_type_checker.set_apply_masking_policy(false);
    type_checker.set_pre_fold_expr_validator(Some(|expr, func_ctx| {
        expr.is_stored_eval_safe(func_ctx, &BUILTIN_FUNCTIONS)
    }));
    hive_type_checker.set_pre_fold_expr_validator(Some(|expr, func_ctx| {
        expr.is_stored_eval_safe(func_ctx, &BUILTIN_FUNCTIONS)
    }));

    let temp_sym_to_col_id: HashMap<Symbol, ColumnId> = {
        let md = temp_metadata.read();
        md.columns()
            .iter()
            .filter_map(|entry| match entry {
                ColumnEntry::BaseTableColumn(base) if base.path_indices.is_none() => {
                    Some((base.column_index, base.column_id))
                }
                _ => None,
            })
            .collect()
    };

    for field in schema.fields() {
        let Some(ComputedExpr::Stored(expr_sql)) = field.computed_expr() else {
            continue;
        };
        let stored_col_id = field.column_id();
        if masked_col_ids.contains_key(&stored_col_id) {
            continue;
        }

        let Ok(tokens) = tokenize_sql(expr_sql) else {
            continue;
        };
        let Ok(ast_expr) = parse_expr(&tokens, Dialect::default()) else {
            continue;
        };
        let Ok(resolved) = type_checker.resolve(&ast_expr) else {
            continue;
        };
        let (scalar_expr, _) = *resolved;

        let Ok(typed_expr) = scalar_expr.try_as_expr_with(&|binding| {
            temp_sym_to_col_id
                .get(&binding.index)
                .copied()
                .map(StoredColId)
                .ok_or_else(|| {
                    ErrorCode::Internal("missing column id for stored column expression")
                })
        }) else {
            continue;
        };

        let referenced_cols = typed_expr.column_refs();
        if referenced_cols.is_empty()
            || referenced_cols.contains_key(&StoredColId(stored_col_id))
            || referenced_cols
                .keys()
                .any(|col_id| masked_col_ids.contains_key(&col_id.0))
        {
            continue;
        }

        if !typed_expr.is_stored_eval_safe(func_ctx, &BUILTIN_FUNCTIONS) {
            continue;
        }

        let field_type = DataType::from(field.data_type());
        if typed_expr.data_type().remove_nullable() != field_type.remove_nullable() {
            continue;
        }

        let Some(key) = ExprKey::from_expr(
            &typed_expr,
            func_ctx,
            &BUILTIN_FUNCTIONS,
            Some(&stored_keys),
            &|col_id| Some(ResolvedColumn::Base(col_id.0)),
        ) else {
            continue;
        };

        // Exclude dialect-ambiguous definitions (such as `substr(s, 0, n)`, which Hive rewrites
        // to 1-based index `1` while PostgreSQL/MySQL evaluate with index `0`).
        if expr_sql.to_ascii_lowercase().contains("substr") {
            let Ok(hive_resolved) = hive_type_checker.resolve(&ast_expr) else {
                continue;
            };
            let (hive_scalar, _) = *hive_resolved;
            let Ok(hive_typed) = hive_scalar.try_as_expr_with(&|binding| {
                temp_sym_to_col_id
                    .get(&binding.index)
                    .copied()
                    .map(StoredColId)
                    .ok_or_else(|| {
                        ErrorCode::Internal("missing column id for stored column expression")
                    })
            }) else {
                continue;
            };
            let hive_key = ExprKey::from_expr(
                &hive_typed,
                func_ctx,
                &BUILTIN_FUNCTIONS,
                Some(&stored_keys),
                &|col_id| Some(ResolvedColumn::Base(col_id.0)),
            );
            if hive_key.as_ref() != Some(&key) {
                continue;
            }
        }

        let referenced_stored_cols: Vec<ColumnId> = referenced_cols
            .keys()
            .map(|col_id| col_id.0)
            .filter(|id| stored_keys.contains_key(id))
            .collect();
        let variant_prefix = if field_type.remove_nullable() == DataType::Variant {
            key.as_column_variant_path()
                .map(|(src_col_id, path)| (src_col_id, path.to_vec()))
        } else {
            None
        };

        let entry = Arc::new(StoredColumnEntry {
            stored_column_id: stored_col_id,
            probe_scalar: scalar_expr,
            referenced_stored_cols,
            strict_null_preserving: OnceLock::new(),
            variant_prefix: variant_prefix.clone(),
        });

        stored_keys.insert(stored_col_id, key.clone());
        entries_by_col_id.insert(stored_col_id, entry.clone());
        exact
            .entry(key)
            .and_modify(|existing: &mut Arc<StoredColumnEntry>| {
                if entry.stored_column_id < existing.stored_column_id {
                    *existing = entry.clone();
                }
            })
            .or_insert_with(|| entry.clone());

        if let Some((src_col_id, _)) = variant_prefix {
            variant_prefixes.entry(src_col_id).or_default().push(entry);
        }
    }

    for candidates in variant_prefixes.values_mut() {
        candidates.sort_by(|a, b| {
            let len_a = a.variant_prefix.as_ref().map_or(0, |(_, p)| p.len());
            let len_b = b.variant_prefix.as_ref().map_or(0, |(_, p)| p.len());
            len_b
                .cmp(&len_a)
                .then_with(|| a.stored_column_id.cmp(&b.stored_column_id))
        });
    }

    StoredTableTemplate {
        exact,
        variant_prefixes,
        entries_by_col_id,
        stored_keys,
        temp_metadata: Some(temp_metadata),
    }
}

/// Evaluate `scalar_expr` on a 1-row block where every referenced input column is SQL `NULL`.
/// Returns `true` iff evaluation succeeds and produces SQL `NULL`.
fn probe_strict_null_preserving(
    scalar_expr: &ScalarExpr,
    temp_md: &Metadata,
    func_ctx: &FunctionContext,
) -> bool {
    // `ScalarExpr::type_check_in` reuses a compiled `lambda_expr` body verbatim, so wrapping
    // captured NOT NULL columns as Nullable would mismatch the body's types during evaluation.
    if contains_lambda(scalar_expr) {
        return false;
    }

    let used = scalar_expr.used_columns();
    let mut fields = Vec::with_capacity(used.len());
    let mut entries = Vec::with_capacity(used.len());
    for sym in used {
        let nullable_ty = temp_md.column(sym).data_type().wrap_nullable();
        fields.push(DataField::new(&sym.to_string(), nullable_ty.clone()));
        entries.push(BlockEntry::new_const_column(nullable_ty, Scalar::Null, 1));
    }

    let schema = DataSchema::new(fields);
    let Ok(nullable_expr) = scalar_expr.type_check_in(&schema) else {
        return false;
    };

    let block = DataBlock::new(entries, 1);
    let untracked_ctx = func_ctx.untracked();
    let evaluator = Evaluator::new(&block, &untracked_ctx, &BUILTIN_FUNCTIONS);
    match evaluator.run(&nullable_expr) {
        Ok(Value::Scalar(Scalar::Null)) => true,
        Ok(Value::Column(col)) if col.len() == 1 => {
            col.index(0).is_some_and(|v| matches!(v, ScalarRef::Null))
        }
        _ => false,
    }
}

fn contains_lambda(scalar_expr: &ScalarExpr) -> bool {
    struct LambdaFinder {
        found: bool,
    }

    impl<'a> ScalarExprVisitor<'a> for LambdaFinder {
        fn visit_lambda_function(&mut self, _lambda: &'a LambdaFunc) -> Result<()> {
            self.found = true;
            Ok(())
        }
    }

    let mut finder = LambdaFinder { found: false };
    let _ = finder.visit(scalar_expr);
    finder.found
}
