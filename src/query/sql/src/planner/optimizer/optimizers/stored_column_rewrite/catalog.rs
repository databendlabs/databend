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

use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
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
use databend_common_expression::Value;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_table_meta::table::OPT_KEY_LEGACY_SNAPSHOT_LOC;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use jsonb::keypath::OwnedKeyPath;

use super::canonical::CanonicalExpr;
use super::canonical::ResolvedColumn;
use super::canonical::StoredColId;
use super::safety::is_expr_safe;
use crate::BaseTableColumn;
use crate::ColumnBinding;
use crate::ColumnBindingBuilder;
use crate::ColumnEntry;
use crate::IndexType;
use crate::Metadata;
use crate::MetadataRef;
use crate::Symbol;
use crate::Visibility;
use crate::optimizer::ir::SExpr;
use crate::planner::expression::bind_table;
use crate::planner::semantic::NameResolutionContext;
use crate::planner::semantic::PersistedTypeCheckAdapter;
use crate::planner::semantic::TypeChecker;
use crate::plans::LambdaFunc;
use crate::plans::Operator;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::SubqueryExpr;
use crate::plans::Visitor as ScalarExprVisitor;

/// Parsed, schema-level metadata for one eligible `STORED` computed column.
#[derive(Clone, Debug)]
struct StoredColumnTemplate {
    stored_column_id: ColumnId,
    /// `true` iff evaluating the expression with every referenced column set to SQL `NULL`
    /// returns SQL `NULL`. Non-strict expressions (e.g. `COALESCE(v['flag']::BOOLEAN, FALSE)`)
    /// must not be rewritten above an outer join that NULL-pads this table.
    strict_null_preserving: bool,
    /// If the stored column materializes a pure `VARIANT` path (`v['a']['b']`), records
    /// `(source_column_id, path_prefix)` for prefix routing of deeper paths (`v['a']['b']['c']`).
    variant_prefix: Option<(ColumnId, Vec<OwnedKeyPath>)>,
}

/// Schema-level index of eligible `STORED` columns for a physical table.
/// Cached once per physical `TableSchema` inside a query so `UNION ALL` / self-join
/// scans never re-parse or re-type-check the same `STORED` column definitions.
#[derive(Debug)]
struct StoredTableTemplate {
    exact: HashMap<CanonicalExpr, StoredColumnTemplate>,
    /// Keyed by source `VARIANT` `ColumnId`, sorted by descending prefix length so
    /// the longest matching prefix wins deterministically.
    variant_prefixes: HashMap<ColumnId, Vec<StoredColumnTemplate>>,
}

/// Bound, fully materialized target `STORED` column for a concrete `Scan(table_index)`.
#[derive(Clone, Debug)]
pub(super) struct BoundStoredTarget {
    pub(super) binding: ColumnBinding,
    pub(super) strict_null_preserving: bool,
}

impl BoundStoredTarget {
    pub(super) fn table_index(&self) -> IndexType {
        self.binding
            .table_index
            .expect("bound stored target always carries table_index")
    }

    pub(super) fn symbol(&self) -> Symbol {
        self.binding.index
    }

    pub(super) fn data_type(&self) -> &DataType {
        &self.binding.data_type
    }

    pub(super) fn column_binding(&self, nullable_override: bool) -> ColumnBinding {
        let mut binding = self.binding.clone();
        if nullable_override {
            binding.data_type = Box::new(binding.data_type.wrap_nullable());
        }
        binding
    }
}

/// Per-`Scan(table_index)` lookup directory.
pub(super) struct StoredTableCatalog {
    template: Arc<StoredTableTemplate>,
    targets_by_col_id: HashMap<ColumnId, BoundStoredTarget>,
}

impl StoredTableCatalog {
    pub(super) fn lookup_exact(&self, canonical: &CanonicalExpr) -> Option<&BoundStoredTarget> {
        let entry = self.template.exact.get(canonical)?;
        self.targets_by_col_id.get(&entry.stored_column_id)
    }

    /// Find the longest matching strict prefix `STORED` column (`v['a']['b']`) for a
    /// deeper `VARIANT` path (`v['a']['b']['c']`). Returns `(target, remaining_suffix)`.
    pub(super) fn lookup_variant_prefix<'a>(
        &'a self,
        source_col_id: ColumnId,
        full_path: &'a [OwnedKeyPath],
    ) -> Option<(&'a BoundStoredTarget, &'a [OwnedKeyPath])> {
        let candidates = self.template.variant_prefixes.get(&source_col_id)?;
        for entry in candidates {
            let Some((_, prefix)) = &entry.variant_prefix else {
                continue;
            };
            if prefix.len() < full_path.len() && full_path.starts_with(prefix) {
                if let Some(target) = self.targets_by_col_id.get(&entry.stored_column_id) {
                    return Some((target, &full_path[prefix.len()..]));
                }
            }
        }
        None
    }
}

/// Query-scoped catalog of eligible, fully materialized `STORED` columns across scanned tables.
#[derive(Default)]
pub(super) struct StoredColumnCatalog {
    tables: HashMap<IndexType, StoredTableCatalog>,
}

impl StoredColumnCatalog {
    /// Fast check before doing any parsing work: returns `false` when no table in
    /// `metadata` defines any `STORED` computed column.
    pub(super) fn has_any_stored_columns(metadata: &Metadata) -> bool {
        metadata.tables().iter().any(|entry| {
            entry
                .table()
                .schema()
                .fields()
                .iter()
                .any(|f| matches!(f.computed_expr(), Some(ComputedExpr::Stored(_))))
        })
    }

    pub(super) async fn build(
        ctx: &Arc<dyn TableContext>,
        metadata_ref: &MetadataRef,
        root: &SExpr,
        func_ctx: &FunctionContext,
    ) -> Result<Self> {
        struct CandidateTable {
            table_index: IndexType,
            database: String,
            name: String,
            table: Arc<dyn Table>,
        }

        let mut change_tables = HashSet::new();
        collect_change_scan_tables(root, &mut change_tables);

        let candidates: Vec<CandidateTable> = {
            let metadata = metadata_ref.read();
            metadata
                .tables()
                .iter()
                .filter(|entry| {
                    !change_tables.contains(&entry.index())
                        && entry
                            .table()
                            .schema()
                            .fields()
                            .iter()
                            .any(|f| matches!(f.computed_expr(), Some(ComputedExpr::Stored(_))))
                })
                .map(|entry| CandidateTable {
                    table_index: entry.index(),
                    database: entry.database().to_string(),
                    name: entry.name().to_string(),
                    table: entry.table(),
                })
                .collect()
        };
        if candidates.is_empty() {
            return Ok(Self::default());
        }

        let mut schema_templates: HashMap<usize, Arc<StoredTableTemplate>> = HashMap::new();
        let mut materialized_cache: HashMap<usize, HashSet<ColumnId>> = HashMap::new();
        let mut prepared = Vec::with_capacity(candidates.len());

        for cand in candidates {
            let schema = cand.table.schema();
            let schema_key = Arc::as_ptr(&schema) as usize;
            let template = if let Some(cached) = schema_templates.get(&schema_key) {
                cached.clone()
            } else {
                let built = Arc::new(build_table_template(ctx, cand.table.clone(), func_ctx));
                schema_templates.insert(schema_key, built.clone());
                built
            };
            if template.exact.is_empty() && template.variant_prefixes.is_empty() {
                continue;
            }

            let table_key = Arc::as_ptr(&cand.table) as *const () as usize;
            let materialized_ids = if let Some(cached) = materialized_cache.get(&table_key) {
                cached.clone()
            } else {
                let computed = materialized_stored_column_ids(ctx, &cand.table).await;
                materialized_cache.insert(table_key, computed.clone());
                computed
            };
            if !materialized_ids.is_empty() {
                prepared.push((cand, template, materialized_ids));
            }
        }

        if prepared.is_empty() {
            return Ok(Self::default());
        }

        let metadata = metadata_ref.read();
        let mut tables = HashMap::with_capacity(prepared.len());
        for (cand, template, materialized_ids) in prepared {
            let mut col_id_to_base: HashMap<ColumnId, &BaseTableColumn> = HashMap::new();
            for col_entry in metadata.columns_by_table_index(cand.table_index) {
                if let ColumnEntry::BaseTableColumn(base) = col_entry
                    && base.path_indices.is_none()
                {
                    col_id_to_base.insert(base.column_id, base);
                }
            }

            let mut targets_by_col_id = HashMap::new();
            let all_entries = template
                .exact
                .values()
                .chain(template.variant_prefixes.values().flatten());
            for entry in all_entries {
                if !materialized_ids.contains(&entry.stored_column_id)
                    || targets_by_col_id.contains_key(&entry.stored_column_id)
                {
                    continue;
                }
                let Some(base) = col_id_to_base.get(&entry.stored_column_id) else {
                    continue;
                };
                let binding = ColumnBindingBuilder::new(
                    base.column_name.clone(),
                    base.column_index,
                    Box::new(DataType::from(&base.data_type)),
                    Visibility::Visible,
                )
                .database_name(Some(cand.database.clone()))
                .table_name(Some(cand.name.clone()))
                .table_index(Some(cand.table_index))
                .column_position(base.column_position)
                .build();
                targets_by_col_id.insert(entry.stored_column_id, BoundStoredTarget {
                    binding,
                    strict_null_preserving: entry.strict_null_preserving,
                });
            }

            if !targets_by_col_id.is_empty() {
                tables.insert(cand.table_index, StoredTableCatalog {
                    template,
                    targets_by_col_id,
                });
            }
        }

        Ok(Self { tables })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    pub(super) fn table(&self, table_index: IndexType) -> Option<&StoredTableCatalog> {
        self.tables.get(&table_index)
    }

    pub(super) fn contains_table(&self, table_index: IndexType) -> bool {
        self.tables.contains_key(&table_index)
    }
}

/// Skip `CHANGES (...)` stream scans (`scan.change_type.is_some()`), which may read historical
/// pre-refresh snapshots.
#[recursive::recursive]
fn collect_change_scan_tables(expr: &SExpr, change_tables: &mut HashSet<IndexType>) {
    struct SubqueryWalker<'a> {
        change_tables: &'a mut HashSet<IndexType>,
    }

    impl<'a> ScalarExprVisitor<'a> for SubqueryWalker<'_> {
        fn visit_subquery(&mut self, subquery: &'a SubqueryExpr) -> Result<()> {
            if let Some(child_expr) = &subquery.child_expr {
                self.visit(child_expr)?;
            }
            collect_change_scan_tables(&subquery.subquery, self.change_tables);
            Ok(())
        }
    }

    if let RelOperator::Scan(scan) = expr.plan()
        && scan.change_type.is_some()
    {
        change_tables.insert(scan.table_index);
    }
    let mut walker = SubqueryWalker { change_tables };
    for scalar in expr.plan().scalar_expr_iter() {
        let _ = walker.visit(scalar);
    }
    for child in expr.children() {
        collect_change_scan_tables(child, change_tables);
    }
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
/// engines have every `STORED` column materialized across all blocks (including types like
/// `BOOLEAN` and `VARIANT` that do not emit `RangeIndex` `col_stats`).
///
/// Requiring full column materialization before transparent rewrite ensures unmaterialized
/// legacy blocks never evaluate conditional or post-filtered expressions eagerly at scan
/// time via `StoredColumnFallback`, and never regress `VirtualColumn` sidecar reads.
async fn materialized_stored_column_ids(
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

    let Ok(provider) = table.column_statistics_provider(ctx.clone()).await else {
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

/// Parse, validate, and canonicalize all eligible `STORED` columns of `table` once.
/// Any column whose persisted expression fails to parse or fails safety checks is
/// silently skipped so historical schemas never break queries.
fn build_table_template(
    ctx: &Arc<dyn TableContext>,
    table: Arc<dyn Table>,
    func_ctx: &FunctionContext,
) -> StoredTableTemplate {
    let mut exact = HashMap::new();
    let mut variant_prefixes: HashMap<ColumnId, Vec<StoredColumnTemplate>> = HashMap::new();

    let schema = table.schema().clone();
    let masked_col_ids = &table.get_table_info().meta.column_mask_policy_columns_ids;

    let settings = ctx.get_settings();
    let Ok(base_adapter) = PersistedTypeCheckAdapter::new(&settings, func_ctx.clone()) else {
        return StoredTableTemplate {
            exact,
            variant_prefixes,
        };
    };
    let Ok((mut bind_context, temp_metadata)) = bind_table(table.clone()) else {
        return StoredTableTemplate {
            exact,
            variant_prefixes,
        };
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
        return StoredTableTemplate {
            exact,
            variant_prefixes,
        };
    };
    let Ok(mut hive_type_checker) = TypeChecker::try_create_with_adapter(
        &mut hive_bind_context,
        base_adapter.with_dialect(Dialect::Hive),
        &names,
        temp_metadata.clone(),
        &[],
    ) else {
        return StoredTableTemplate {
            exact,
            variant_prefixes,
        };
    };
    // Stored expressions are evaluated on physical base values; masking policy checks are
    // enforced explicitly below by excluding masked stored or source columns.
    type_checker.set_apply_masking_policy(false);
    hive_type_checker.set_apply_masking_policy(false);
    // Validate context dependence before bind-time constant folding can erase subtrees like
    // `to_unix_timestamp(to_timestamp('2024-01-01 00:00:00'))` or `timezone()`.
    type_checker.set_pre_fold_expr_validator(Some(|expr, func_ctx| {
        is_expr_safe(expr, func_ctx, &BUILTIN_FUNCTIONS)
    }));
    hive_type_checker.set_pre_fold_expr_validator(Some(|expr, func_ctx| {
        is_expr_safe(expr, func_ctx, &BUILTIN_FUNCTIONS)
    }));

    // Map temporary binder Symbols to stable physical ColumnIds.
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

        // Guard 1: never bypass a masking policy attached to the stored column itself.
        if masked_col_ids.contains_key(&stored_col_id) {
            continue;
        }

        let Ok(tokens) = tokenize_sql(expr_sql) else {
            continue;
        };
        // Persisted computed-column SQL is serialized in canonical dialect regardless of the
        // reader session's `sql_dialect` (matching `parse_computed_table_field_index_expr`).
        let Ok(ast_expr) = parse_expr(&tokens, Dialect::default()) else {
            continue;
        };
        let Ok(resolved) = type_checker.resolve(&ast_expr) else {
            continue;
        };
        let (scalar_expr, _) = *resolved;

        // Lower to typed `Expr<StoredColId>` carrying physical `ColumnId`.
        let Ok(typed_expr) = scalar_expr.try_as_expr_with(&|binding| {
            temp_sym_to_col_id
                .get(&binding.index)
                .copied()
                .map(StoredColId)
                .ok_or_else(|| {
                    databend_common_exception::ErrorCode::Internal(
                        "missing column id for stored column expression",
                    )
                })
        }) else {
            continue;
        };

        // Guard 2: must reference at least one physical column, must not be self-referential,
        // and must not read any masked source column.
        let referenced_cols = typed_expr.column_refs();
        if referenced_cols.is_empty()
            || referenced_cols.contains_key(&StoredColId(stored_col_id))
            || referenced_cols
                .keys()
                .any(|col_id| masked_col_ids.contains_key(&col_id.0))
        {
            continue;
        }

        // Guard 3: deterministic, context-safe expression check.
        if !is_expr_safe(&typed_expr, func_ctx, &BUILTIN_FUNCTIONS) {
            continue;
        }

        let field_type = DataType::from(field.data_type());
        if typed_expr.data_type().remove_nullable() != field_type.remove_nullable() {
            continue;
        }

        let Some(canonical) =
            CanonicalExpr::from_expr(&typed_expr, func_ctx, &BUILTIN_FUNCTIONS, &|col_id| {
                Some(ResolvedColumn::Base(col_id.0))
            })
        else {
            continue;
        };

        // Guard 4: exclude dialect-ambiguous definitions (such as `substr(s, 0, n)`, which
        // Hive rewrites to 1-based index `1` while PostgreSQL/MySQL evaluate with index `0`),
        // since the table metadata does not record which `sql_dialect` materialized the column.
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
                        databend_common_exception::ErrorCode::Internal(
                            "missing column id for stored column expression",
                        )
                    })
            }) else {
                continue;
            };
            let hive_canonical =
                CanonicalExpr::from_expr(&hive_typed, func_ctx, &BUILTIN_FUNCTIONS, &|col_id| {
                    Some(ResolvedColumn::Base(col_id.0))
                });
            if hive_canonical.as_ref() != Some(&canonical) {
                continue;
            }
        }

        let strict_null_preserving =
            probe_strict_null_preserving(&scalar_expr, &temp_metadata.read(), func_ctx);
        let variant_prefix = if field_type.remove_nullable() == DataType::Variant {
            canonical
                .as_column_variant_path()
                .map(|(src_col_id, path)| (src_col_id, path.to_vec()))
        } else {
            None
        };

        let entry = StoredColumnTemplate {
            stored_column_id: stored_col_id,
            strict_null_preserving,
            variant_prefix: variant_prefix.clone(),
        };

        // Deterministic tie-breaking: lower ColumnId wins when two stored columns share
        // the exact same canonical expression.
        exact
            .entry(canonical)
            .and_modify(|existing: &mut StoredColumnTemplate| {
                if entry.stored_column_id < existing.stored_column_id {
                    *existing = entry.clone();
                }
            })
            .or_insert_with(|| entry.clone());

        if let Some((src_col_id, _)) = variant_prefix {
            variant_prefixes.entry(src_col_id).or_default().push(entry);
        }
    }

    // Sort prefix candidates longest-prefix-first, breaking ties by lower ColumnId.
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
    // Conservatively treat lambda expressions as non-strict above outer joins.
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
        Ok(Value::Column(col)) if col.len() == 1 => col
            .index(0)
            .is_some_and(|v| matches!(v, databend_common_expression::ScalarRef::Null)),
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
