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

use super::canonical::CanonicalExpr;
use super::canonical::PathSegment;
use super::canonical::ResolvedColumn;
use super::canonical::StoredColId;
use super::safety::is_expr_safe;
use crate::BaseTableColumn;
use crate::ColumnBinding;
use crate::ColumnBindingBuilder;
use crate::ColumnEntry;
use crate::IndexType;
use crate::Metadata;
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
use crate::plans::Scan;
use crate::plans::SubqueryExpr;
use crate::plans::Visitor as ScalarExprVisitor;

/// Parsed, schema-level metadata for one eligible `STORED` computed column.
#[derive(Clone, Debug)]
pub(super) struct StoredColumnTemplate {
    pub(super) stored_column_id: ColumnId,
    /// `true` iff evaluating the expression with every referenced column set to SQL `NULL`
    /// returns SQL `NULL`. Non-strict expressions (e.g. `COALESCE(v['flag']::BOOLEAN, FALSE)`)
    /// must not be rewritten above an outer join that NULL-pads this table.
    pub(super) strict_null_preserving: bool,
    /// If the stored column materializes a pure `VARIANT` path (`v['a']['b']`), records
    /// `(source_column_id, path_prefix)` for prefix routing of deeper paths (`v['a']['b']['c']`).
    pub(super) variant_prefix: Option<(ColumnId, Vec<PathSegment>)>,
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

/// Bound target `STORED` column for a concrete `Scan(table_index)`.
#[derive(Clone, Debug)]
pub(super) struct BoundStoredTarget {
    pub(super) table_index: IndexType,
    pub(super) symbol: Symbol,
    pub(super) column_name: String,
    pub(super) column_position: Option<usize>,
    pub(super) database_name: Option<String>,
    pub(super) table_name: String,
    pub(super) data_type: DataType,
    pub(super) strict_null_preserving: bool,
    /// Whether `Scan.statistics.column_stats` confirms this `STORED` column is materialized
    /// (or the table is empty). Used by `MaterializationPolicy` when upgrading VC-backed paths.
    pub(super) materialized_in_stats: bool,
}

impl BoundStoredTarget {
    pub(super) fn column_binding(&self, nullable_override: bool) -> ColumnBinding {
        let data_type = if nullable_override {
            self.data_type.wrap_nullable()
        } else {
            self.data_type.clone()
        };
        ColumnBindingBuilder::new(
            self.column_name.clone(),
            self.symbol,
            Box::new(data_type),
            Visibility::Visible,
        )
        .database_name(self.database_name.clone())
        .table_name(Some(self.table_name.clone()))
        .table_index(Some(self.table_index))
        .column_position(self.column_position)
        .build()
    }

    /// `MaterializationPolicy`:
    /// - Non-VC paths (tables with VC disabled, JSON arrays, lambdas, complex expressions)
    ///   route unconditionally: on fully materialized tables they read the `STORED` column
    ///   directly, and with lazy backfill hot blocks accelerate while old blocks fall back.
    /// - Paths already pushed down to a `VirtualColumn` only upgrade to `STORED` when
    ///   `Scan.statistics.column_stats` confirms the `STORED` column is materialized,
    ///   preventing regression from `_vb_v2` to full `VARIANT` fallback during partial backfill.
    pub(super) fn should_route(&self, is_vc_backed: bool) -> bool {
        !is_vc_backed || self.materialized_in_stats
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
        full_path: &'a [PathSegment],
    ) -> Option<(&'a BoundStoredTarget, &'a [PathSegment])> {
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

/// Query-scoped catalog of eligible `STORED` columns across all scanned tables.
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

    pub(super) fn build(
        ctx: &Arc<dyn TableContext>,
        metadata: &Metadata,
        root: &SExpr,
        func_ctx: &FunctionContext,
    ) -> Result<Self> {
        let mut scan_materialized: HashMap<IndexType, HashSet<Symbol>> = HashMap::new();
        let mut scan_is_empty: HashMap<IndexType, bool> = HashMap::new();
        collect_scan_stats(root, &mut scan_materialized, &mut scan_is_empty);

        let mut schema_templates: HashMap<usize, Arc<StoredTableTemplate>> = HashMap::new();
        let mut tables = HashMap::new();

        for table_entry in metadata.tables() {
            let table_index = table_entry.index();
            let table = table_entry.table();
            let schema = table.schema();

            if !schema
                .fields()
                .iter()
                .any(|f| matches!(f.computed_expr(), Some(ComputedExpr::Stored(_))))
            {
                continue;
            }

            // Key schema template by Arc pointer of TableSchema (dedups UNION ALL / self-joins).
            let schema_key = Arc::as_ptr(&schema) as usize;
            let template = if let Some(cached) = schema_templates.get(&schema_key) {
                cached.clone()
            } else {
                let built = Arc::new(build_table_template(ctx, table.clone(), func_ctx));
                schema_templates.insert(schema_key, built.clone());
                built
            };

            if template.exact.is_empty() && template.variant_prefixes.is_empty() {
                continue;
            }

            let materialized_syms = scan_materialized.get(&table_index);
            let table_empty = scan_is_empty.get(&table_index).copied().unwrap_or(false);

            let mut col_id_to_base: HashMap<ColumnId, &BaseTableColumn> = HashMap::new();
            for col_entry in metadata.columns_by_table_index(table_index) {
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
                if targets_by_col_id.contains_key(&entry.stored_column_id) {
                    continue;
                }
                let Some(base) = col_id_to_base.get(&entry.stored_column_id) else {
                    continue;
                };
                let materialized_in_stats = table_empty
                    || materialized_syms.is_some_and(|syms| syms.contains(&base.column_index));
                targets_by_col_id.insert(entry.stored_column_id, BoundStoredTarget {
                    table_index,
                    symbol: base.column_index,
                    column_name: base.column_name.clone(),
                    column_position: base.column_position,
                    database_name: Some(table_entry.database().to_string()),
                    table_name: table_entry.name().to_string(),
                    data_type: DataType::from(&base.data_type),
                    strict_null_preserving: entry.strict_null_preserving,
                    materialized_in_stats,
                });
            }

            if !targets_by_col_id.is_empty() {
                tables.insert(table_index, StoredTableCatalog {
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

#[recursive::recursive]
fn collect_scan_stats(
    expr: &SExpr,
    materialized: &mut HashMap<IndexType, HashSet<Symbol>>,
    is_empty: &mut HashMap<IndexType, bool>,
) {
    struct SubqueryStatsCollector<'a> {
        materialized: &'a mut HashMap<IndexType, HashSet<Symbol>>,
        is_empty: &'a mut HashMap<IndexType, bool>,
    }

    impl<'a> ScalarExprVisitor<'a> for SubqueryStatsCollector<'_> {
        fn visit_subquery(&mut self, subquery: &'a SubqueryExpr) -> Result<()> {
            if let Some(child_expr) = &subquery.child_expr {
                self.visit(child_expr)?;
            }
            collect_scan_stats(&subquery.subquery, self.materialized, self.is_empty);
            Ok(())
        }
    }

    if let RelOperator::Scan(scan) = expr.plan() {
        record_scan_stats(scan, materialized, is_empty);
    }
    let mut collector = SubqueryStatsCollector {
        materialized,
        is_empty,
    };
    for scalar in expr.plan().scalar_expr_iter() {
        let _ = collector.visit(scalar);
    }
    for child in expr.children() {
        collect_scan_stats(child, materialized, is_empty);
    }
}

fn record_scan_stats(
    scan: &Scan,
    materialized: &mut HashMap<IndexType, HashSet<Symbol>>,
    is_empty: &mut HashMap<IndexType, bool>,
) {
    let table_empty = scan
        .statistics
        .table_stats
        .as_ref()
        .and_then(|ts| ts.num_rows)
        == Some(0);
    is_empty.insert(scan.table_index, table_empty);

    let syms = materialized.entry(scan.table_index).or_default();
    for (sym, stat) in &scan.statistics.column_stats {
        if stat.is_some() {
            syms.insert(*sym);
        }
    }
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
    let Ok(dialect) = settings.get_sql_dialect() else {
        return StoredTableTemplate {
            exact,
            variant_prefixes,
        };
    };
    let Ok(adapter) = PersistedTypeCheckAdapter::new(&settings, func_ctx.clone()) else {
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
    let names = NameResolutionContext::preserve_identifier_case();
    let Ok(mut type_checker) = TypeChecker::try_create_with_adapter(
        &mut bind_context,
        adapter,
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
    // Validate context dependence before bind-time constant folding can erase subtrees like
    // `to_unix_timestamp(to_timestamp('2024-01-01 00:00:00'))` or `timezone()`.
    type_checker.set_pre_fold_expr_validator(Some(|expr, func_ctx| {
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
        let Ok(ast_expr) = parse_expr(&tokens, dialect) else {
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

        // Verify the expression's base data type matches the stored column's physical type.
        // If DDL wrapped an implicit cast on write (e.g. `INT` stored into `BIGINT`), skip
        // unless the evaluated expression's underlying type already matches the field type.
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

    // Re-type-check with nullable column inputs so strict non-null casts or non-strict
    // functions like COALESCE behave identically to execution above an outer join.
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
