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
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;

use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Literal;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::InternalColumn;
use databend_common_catalog::table::Table;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
pub use databend_common_expression::Symbol;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::display::display_tuple_field_name;
use databend_common_expression::is_stream_column_id;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::is_materialized_view_engine;
use jsonb::keypath::OwnedKeyPaths;
use parking_lot::RwLock;

use crate::BoundQueryLineage;
use crate::QueryLineageRelationKind;
use crate::optimizer::ir::SExpr;
use crate::planner::semantic::StoredTableIndex;
use crate::planner::semantic::StoredTableTemplate;

/// Planner use [`usize`] as its index type.
///
/// This type will be used across the whole planner.
pub type IndexType = usize;

/// Use IndexType::MAX to represent dummy table.
pub const DUMMY_TABLE_INDEX: IndexType = IndexType::MAX;

/// ColumnSet represents a set of columns identified by `Symbol`.
pub type ColumnSet = BTreeSet<Symbol>;

/// A Send & Send version of [`Metadata`].
///
/// Callers can clone this ref safely and cheaply.
pub type MetadataRef = Arc<RwLock<Metadata>>;

/// Metadata stores information about columns and tables used in a query.
/// Tables and columns are identified with its unique index.
/// Notice that index value of a column can be same with that of a table.
#[derive(Clone, Debug, Default)]
pub struct Metadata {
    tables: Vec<TableEntry>,
    columns: Vec<ColumnEntry>,
    removed_mark_indexes: ColumnSet,
    /// Table column indexes that are lazy materialized.
    table_lazy_columns: HashMap<IndexType, ColumnSet>,
    table_source: HashMap<IndexType, DataSourcePlan>,
    retained_columns: ColumnSet,
    /// Columns that are lazy materialized.
    lazy_columns: ColumnSet,
    /// Columns that are used for compute lazy materialized.
    /// If outer query match the lazy materialized rule but inner query doesn't,
    /// we need add cols that inner query required to non_lazy_columns
    /// to prevent these cols to be pruned.
    non_lazy_columns: ColumnSet,
    /// Mappings from table index to _row_id column index.
    table_row_id_index: HashMap<IndexType, Symbol>,
    /// Valid materialized-view rewrite candidates grouped by source table ID.
    materialized_view_candidates: HashMap<u64, Vec<MaterializedViewCandidate>>,
    max_column_position: usize, // for CSV
    has_column_name_ref: bool,  // for schema inference from stage files

    /// Scan id of each scan operator.
    next_scan_id: usize,
    /// Mappings from base column index to scan id.
    base_column_scan_id: HashMap<Symbol, usize>,
    /// View output symbols that should remain at the view boundary after the
    /// view query is expanded into the surrounding plan.
    view_lineage_source_columns: HashMap<Symbol, Vec<ViewLineageSourceColumn>>,
    /// Explicit materialized CTEs are executed through temporary tables. Keep
    /// one producer definition and its temporary-table output mappings so
    /// lineage extraction can look through that execution detail.
    materialized_cte_lineage_sources: HashMap<IndexType, MaterializedCteLineageSource>,
    /// Query lineage captured from the bound plan before optimization. Lineage is a
    /// logical property of what the user wrote, while the optimizer may fold scans into
    /// constants, decorrelate subqueries into marker joins, or route a scan through a
    /// materialized view. Capturing here keeps those execution rewrites out of lineage.
    bound_query_lineage: Option<BoundQueryLineage>,
    next_runtime_filter_id: usize,
    next_join_runtime_filter_key: usize,
    next_logical_recursive_cte_id: u32,
    next_materialized_cte_id: usize,
    /// Source table indexes folded away when eliminating a constant `DummyTableScan` join,
    /// preserved so query result cache invalidation still tracks mutations on those tables.
    folded_source_table_indexes: std::collections::BTreeSet<IndexType>,
    /// Schema-level parsed `STORED` column templates cached by `TableSchema` pointer.
    stored_table_templates: HashMap<usize, Arc<StoredTableTemplate>>,
    /// Per-physical-table materialized `STORED` column IDs cached by `Table` pointer.
    stored_materialized_cache: HashMap<usize, HashSet<ColumnId>>,
    /// Per-`Scan(table_index)` `STORED` column lookup indexes populated during table binding.
    stored_table_indexes: HashMap<IndexType, Arc<StoredTableIndex>>,
    /// Derived nullable wrapper symbols created by outer joins mapped back to their root
    /// `BaseTableColumn` symbol.
    derived_base_columns: HashMap<Symbol, Symbol>,
    /// Base-table `STORED` column symbols transparently routed during semantic type-checking,
    /// keyed by `table_index`.
    rewritten_stored_columns: HashMap<IndexType, ColumnSet>,
}

impl Metadata {
    pub fn default_ref() -> MetadataRef {
        Arc::new(RwLock::new(Self::default()))
    }

    /// The symbol the next registered column gets. Every symbol of the query
    /// is below it.
    pub(crate) fn next_column_index(&self) -> Symbol {
        Symbol::new(self.columns.len())
    }

    pub fn table(&self, index: IndexType) -> &TableEntry {
        self.tables.get(index).expect("metadata must contain table")
    }

    pub fn tables(&self) -> &[TableEntry] {
        self.tables.as_slice()
    }

    pub fn add_folded_source_tables(&mut self, indexes: &[IndexType]) {
        self.folded_source_table_indexes
            .extend(indexes.iter().copied());
    }

    pub fn folded_source_table_indexes(&self) -> &std::collections::BTreeSet<IndexType> {
        &self.folded_source_table_indexes
    }

    pub fn add_rewritten_stored_columns(&mut self, table_index: IndexType, columns: &ColumnSet) {
        if !columns.is_empty() {
            self.rewritten_stored_columns
                .entry(table_index)
                .or_default()
                .extend(columns.iter().copied());
        }
    }

    pub fn rewritten_stored_columns(&self, table_index: IndexType) -> Option<&ColumnSet> {
        self.rewritten_stored_columns.get(&table_index)
    }

    pub fn has_stored_table_indexes(&self) -> bool {
        !self.stored_table_indexes.is_empty()
    }

    pub(crate) fn stored_table_index(
        &self,
        table_index: IndexType,
    ) -> Option<&Arc<StoredTableIndex>> {
        self.stored_table_indexes.get(&table_index)
    }

    pub(crate) fn set_stored_table_index(
        &mut self,
        table_index: IndexType,
        index: Arc<StoredTableIndex>,
    ) {
        self.stored_table_indexes.insert(table_index, index);
    }

    pub(crate) fn cached_stored_template(
        &self,
        schema_key: usize,
    ) -> Option<Arc<StoredTableTemplate>> {
        self.stored_table_templates.get(&schema_key).cloned()
    }

    pub(crate) fn cache_stored_template(
        &mut self,
        schema_key: usize,
        template: Arc<StoredTableTemplate>,
    ) {
        self.stored_table_templates.insert(schema_key, template);
    }

    pub(crate) fn cached_materialized_stored_cols(
        &self,
        table_key: usize,
    ) -> Option<HashSet<ColumnId>> {
        self.stored_materialized_cache.get(&table_key).cloned()
    }

    pub(crate) fn cache_materialized_stored_cols(
        &mut self,
        table_key: usize,
        cols: HashSet<ColumnId>,
    ) {
        self.stored_materialized_cache.insert(table_key, cols);
    }

    pub(crate) fn record_derived_base_column(&mut self, derived_sym: Symbol, source_sym: Symbol) {
        let root = self
            .derived_base_columns
            .get(&source_sym)
            .copied()
            .unwrap_or(source_sym);
        if matches!(
            self.columns.get(root.as_usize()),
            Some(ColumnEntry::BaseTableColumn(_))
        ) {
            self.derived_base_columns.insert(derived_sym, root);
        }
    }

    pub(crate) fn base_column_of_symbol(&self, sym: Symbol) -> Option<&BaseTableColumn> {
        let resolved = self.derived_base_columns.get(&sym).copied().unwrap_or(sym);
        match self.columns.get(resolved.as_usize())? {
            ColumnEntry::BaseTableColumn(base) if base.path_indices.is_none() => Some(base),
            _ => None,
        }
    }

    /// Return the logical source table IDs referenced by the query.
    ///
    /// Materialized-view rewrite adds candidate read plans to the same metadata. Those
    /// candidates may register their physical MV tables, but the MV tables are optimizer
    /// implementation details rather than logical dependencies of the query.
    pub fn source_table_ids(&self) -> BTreeSet<u64> {
        self.tables
            .iter()
            .filter(|entry| !is_materialized_view_engine(entry.table().engine()))
            .map(|entry| entry.table().get_id())
            .collect()
    }

    pub fn table_index_by_column_indexes(&self, column_indexes: &ColumnSet) -> Option<IndexType> {
        self.columns.iter().find_map(|v| match v {
            ColumnEntry::BaseTableColumn(BaseTableColumn {
                column_index,
                table_index,
                ..
            }) if column_indexes.contains(column_index) => Some(*table_index),
            _ => None,
        })
    }

    pub fn get_table_index(
        &self,
        database_name: Option<&str>,
        table_name: &str,
    ) -> Option<IndexType> {
        // Use `rev` is because a table may be queried multiple times in join clause,
        // and the virtual columns should add to the table newly added.
        self.tables
            .iter()
            .rev()
            .find(|table| match database_name {
                Some(database_name) => {
                    table.database == database_name && table.name == table_name
                        || table.alias_name == Some(table_name.to_string())
                }
                None => {
                    table.name == table_name || table.alias_name == Some(table_name.to_string())
                }
            })
            .map(|table| table.index)
    }

    pub fn column(&self, index: Symbol) -> &ColumnEntry {
        self.columns
            .get(index.as_usize())
            .expect("metadata must contain column")
    }

    pub fn columns(&self) -> &[ColumnEntry] {
        self.columns.as_slice()
    }

    pub fn add_removed_mark_index(&mut self, index: Symbol) {
        self.removed_mark_indexes.insert(index);
    }

    pub fn is_removed_mark_index(&self, index: Symbol) -> bool {
        self.removed_mark_indexes.contains(&index)
    }

    pub fn add_retained_column(&mut self, index: Symbol) {
        self.retained_columns.insert(index);
    }

    pub fn get_retained_column(&self) -> &ColumnSet {
        &self.retained_columns
    }

    pub fn set_table_lazy_columns(&mut self, table_index: IndexType, lazy_columns: ColumnSet) {
        self.table_lazy_columns.insert(table_index, lazy_columns);
    }

    pub fn get_table_lazy_columns(&self, table_index: &IndexType) -> Option<ColumnSet> {
        self.table_lazy_columns.get(table_index).cloned()
    }

    pub fn set_table_source(&mut self, table_index: IndexType, source: DataSourcePlan) {
        self.table_source.insert(table_index, source);
    }

    pub fn get_table_source(&self, table_index: &IndexType) -> Option<&DataSourcePlan> {
        self.table_source.get(table_index)
    }

    pub fn is_lazy_column(&self, index: Symbol) -> bool {
        self.lazy_columns.contains(&index)
    }

    pub fn add_lazy_columns(&mut self, indices: ColumnSet) {
        if !self.lazy_columns.is_empty() {
            // `lazy_columns` is only allowed to be set once.
            return;
        }
        debug_assert!(indices.iter().all(|i| i.as_usize() < self.columns.len()));
        self.lazy_columns.extend(indices);
    }

    pub fn clear_lazy_columns(&mut self) {
        self.lazy_columns.clear();
    }

    pub fn add_non_lazy_columns(&mut self, indices: ColumnSet) {
        debug_assert!(indices.iter().all(|i| i.as_usize() < self.columns.len()));
        self.non_lazy_columns.extend(indices);
    }

    pub fn lazy_columns(&self) -> &ColumnSet {
        &self.lazy_columns
    }

    pub fn non_lazy_columns(&self) -> &ColumnSet {
        &self.non_lazy_columns
    }

    pub fn set_table_row_id_index(&mut self, table_index: IndexType, row_id_index: Symbol) {
        self.table_row_id_index.insert(table_index, row_id_index);
    }

    pub fn row_id_index_by_table_index(&self, table_index: IndexType) -> Option<Symbol> {
        self.table_row_id_index.get(&table_index).copied()
    }

    pub fn row_id_indexes(&self) -> Vec<Symbol> {
        self.table_row_id_index.values().copied().collect()
    }

    pub fn allocate_logical_recursive_cte_id(&mut self) -> u32 {
        let logical_recursive_cte_id = self.next_logical_recursive_cte_id;
        self.next_logical_recursive_cte_id += 1;
        logical_recursive_cte_id
    }

    pub fn allocate_materialized_cte_id(&mut self) -> usize {
        let materialized_cte_id = self.next_materialized_cte_id;
        self.next_materialized_cte_id += 1;
        materialized_cte_id
    }

    pub fn columns_by_table_index(&self, index: IndexType) -> impl Iterator<Item = &ColumnEntry> {
        self.columns
            .iter()
            .filter(move |column| column.table_index() == Some(index))
    }

    /// Returns the index of an internal column already bound for the table, if any.
    pub fn internal_column_index(
        &self,
        table_index: IndexType,
        column_id: ColumnId,
    ) -> Option<Symbol> {
        self.columns_by_table_index(table_index)
            .find_map(|column| match column {
                ColumnEntry::InternalColumn(column)
                    if column.internal_column.column_id() == column_id =>
                {
                    Some(column.column_index)
                }
                _ => None,
            })
    }

    pub fn virtual_columns_by_table_index(
        &self,
        index: IndexType,
    ) -> impl Iterator<Item = &ColumnEntry> {
        self.columns.iter().filter(move |column| match column {
            ColumnEntry::VirtualColumn(VirtualColumn { table_index, .. }) => index == *table_index,
            _ => false,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn add_base_table_column(
        &mut self,
        name: String,
        data_type: TableDataType,
        table_index: IndexType,
        path_indices: Option<Vec<IndexType>>,
        column_id: ColumnId,
        column_position: Option<usize>,
        virtual_expr: Option<String>,
    ) -> Symbol {
        let column_index = self.next_column_index();
        let column_entry = ColumnEntry::BaseTableColumn(BaseTableColumn {
            column_name: name,
            column_position,
            data_type,
            column_index,
            table_index,
            path_indices,
            column_id,
            virtual_expr,
        });
        self.columns.push(column_entry);
        column_index
    }

    pub fn add_derived_column(&mut self, alias: String, data_type: DataType) -> Symbol {
        let column_index = self.next_column_index();
        let column_entry = ColumnEntry::DerivedColumn(DerivedColumn {
            column_index,
            alias,
            data_type,
        });
        self.columns.push(column_entry);
        column_index
    }

    pub fn add_internal_column(
        &mut self,
        table_index: IndexType,
        internal_column: InternalColumn,
    ) -> Symbol {
        let column_index = self.next_column_index();
        self.columns
            .push(ColumnEntry::InternalColumn(TableInternalColumn {
                table_index,
                column_index,
                internal_column,
            }));
        column_index
    }

    pub fn add_virtual_column(
        &mut self,
        table_index: IndexType,
        source_column_name: String,
        source_column_id: u32,
        query_column_id: u32,
        column_name: String,
        key_paths: OwnedKeyPaths,
        data_type: TableDataType,
        is_try: bool,
    ) -> Symbol {
        let column_index = self.next_column_index();
        let column = ColumnEntry::VirtualColumn(VirtualColumn {
            table_index,
            source_column_name,
            source_column_id,
            query_column_id,
            column_index,
            column_name,
            key_paths,
            data_type,
            is_try,
        });
        self.columns.push(column);
        column_index
    }

    pub fn add_materialized_view_candidates(
        &mut self,
        source_table_id: u64,
        candidates: Vec<MaterializedViewCandidate>,
    ) {
        match self.materialized_view_candidates.entry(source_table_id) {
            Entry::Occupied(occupied) => occupied.into_mut().extend(candidates),
            Entry::Vacant(vacant) => {
                vacant.insert(candidates);
            }
        }
    }

    pub fn materialized_view_candidates(&self) -> &HashMap<u64, Vec<MaterializedViewCandidate>> {
        &self.materialized_view_candidates
    }

    pub fn get_materialized_view_candidates(
        &self,
        source_table_id: u64,
    ) -> Option<&[MaterializedViewCandidate]> {
        self.materialized_view_candidates
            .get(&source_table_id)
            .map(Vec::as_slice)
    }

    /// Replace candidate `read_plan`s after statistics have been collected.
    /// `read_plans` must stay in the same order as the stored candidates.
    pub fn replace_materialized_view_candidate_read_plans(
        &mut self,
        source_table_id: u64,
        read_plans: Vec<SExpr>,
    ) {
        let Some(candidates) = self.materialized_view_candidates.get_mut(&source_table_id) else {
            return;
        };
        for (candidate, read_plan) in candidates.iter_mut().zip(read_plans) {
            candidate.read_plan = read_plan;
        }
    }

    pub fn has_materialized_view_candidates(&self) -> bool {
        !self.materialized_view_candidates.is_empty()
    }

    fn remove_cte_suffix(mut table_name: String, cte_suffix_name: Option<String>) -> String {
        if let Some(suffix) = cte_suffix_name {
            if table_name.ends_with(&suffix) {
                table_name.truncate(table_name.len() - suffix.len() - 1);
            }
        }
        table_name
    }

    #[allow(clippy::too_many_arguments)]
    pub fn add_table(
        &mut self,
        catalog: String,
        database: String,
        table_meta: Arc<dyn Table>,
        table_alias_name: Option<String>,
        source_of_view: bool,
        source_of_stage: bool,
        cte_suffix_name: Option<String>,
    ) -> IndexType {
        let table_name = table_meta.name().to_string();
        let table_name = Self::remove_cte_suffix(table_name, cte_suffix_name);

        let table_index = self.tables.len();
        // If exists table alias name, use it instead of origin name
        let table_entry = TableEntry {
            index: table_index,
            name: table_name,
            database,
            catalog,
            table: table_meta.clone(),
            alias_name: table_alias_name,
            source_of_view,
            source_of_stage,
            stream_lineage_source: None,
        };
        self.tables.push(table_entry);
        let table_schema = table_meta.schema_with_stream();
        let mut index = 0;
        let mut fields = VecDeque::with_capacity(table_schema.fields().len());
        for field in table_schema.fields().iter() {
            if let Some(ComputedExpr::Virtual(_)) = field.computed_expr() {
                fields.push_back((vec![], field.clone()));
            } else {
                fields.push_back((vec![index], field.clone()));
                index += 1;
            }
        }

        while let Some((indices, field)) = fields.pop_front() {
            if indices.is_empty() {
                self.add_base_table_column(
                    field.name().clone(),
                    field.data_type().clone(),
                    table_index,
                    None,
                    field.column_id,
                    None,
                    Some(field.computed_expr().unwrap().expr().clone()),
                );
                continue;
            }
            let path_indices = if indices.len() > 1 {
                Some(indices.clone())
            } else {
                None
            };

            if let TableDataType::Tuple {
                fields_name,
                fields_type,
            } = field.data_type().remove_nullable()
            {
                self.add_base_table_column(
                    field.name().clone(),
                    field.data_type().clone(),
                    table_index,
                    path_indices,
                    field.column_id,
                    None,
                    None,
                );

                // A field of a NULL tuple is NULL, as `TableSchema::inner_project` reads it.
                let nullable = field.data_type().is_nullable();
                let mut inner_column_id = field.column_id;
                for (index, (inner_field_name, inner_field_type)) in
                    fields_name.iter().zip(fields_type.iter()).enumerate()
                {
                    let mut inner_indices = indices.clone();
                    inner_indices.push(index);
                    // create tuple inner field
                    let inner_name = format!(
                        "{}:{}",
                        field.name(),
                        display_tuple_field_name(inner_field_name)
                    );
                    let inner_type = if nullable {
                        inner_field_type.wrap_nullable()
                    } else {
                        inner_field_type.clone()
                    };
                    let inner_field =
                        TableField::new_from_column_id(&inner_name, inner_type, inner_column_id);
                    inner_column_id += inner_field_type.num_leaf_columns() as u32;
                    fields.push_front((inner_indices, inner_field));
                }
            } else {
                self.add_base_table_column(
                    field.name().clone(),
                    field.data_type().clone(),
                    table_index,
                    path_indices,
                    field.column_id,
                    Some(indices[0] + 1),
                    None,
                );
            }
        }

        table_index
    }

    pub fn change_derived_column_alias(&mut self, index: Symbol, alias: String) {
        let derived_column = self
            .columns
            .get_mut(index.as_usize())
            .expect("metadata must contain column");
        if let ColumnEntry::DerivedColumn(column) = derived_column {
            column.alias = alias;
        }
    }

    pub fn set_stage_column_references(&mut self, max_pos: usize, has_name_ref: bool) {
        self.max_column_position = max_pos;
        self.has_column_name_ref = has_name_ref;
    }

    pub fn get_max_column_position(&self) -> usize {
        self.max_column_position
    }

    pub fn has_column_name_ref(&self) -> bool {
        self.has_column_name_ref
    }

    pub fn next_scan_id(&mut self) -> usize {
        let next_scan_id = self.next_scan_id;
        self.next_scan_id += 1;
        next_scan_id
    }

    pub fn next_runtime_filter_id(&mut self) -> usize {
        let next_runtime_filter_id = self.next_runtime_filter_id;
        self.next_runtime_filter_id += 1;
        next_runtime_filter_id
    }

    /// Allocate the planner key that links a join runtime filter to the scans it reaches.
    /// The execution id is allocated separately when the hash join is built.
    pub fn next_join_runtime_filter_key(&mut self) -> usize {
        let key = self.next_join_runtime_filter_key;
        self.next_join_runtime_filter_key += 1;
        key
    }

    pub fn add_base_column_scan_id(&mut self, base_column_scan_id: HashMap<Symbol, usize>) {
        self.base_column_scan_id.extend(base_column_scan_id);
    }

    pub fn base_column_scan_id(&self, column_index: Symbol) -> Option<usize> {
        self.base_column_scan_id.get(&column_index).cloned()
    }

    pub(crate) fn set_bound_query_lineage(&mut self, lineage: BoundQueryLineage) {
        self.bound_query_lineage = Some(lineage);
    }

    pub fn bound_query_lineage(&self) -> Option<&BoundQueryLineage> {
        self.bound_query_lineage.as_ref()
    }

    pub(crate) fn add_view_lineage_source_column(
        &mut self,
        column_index: Symbol,
        source_column: ViewLineageSourceColumn,
    ) {
        self.view_lineage_source_columns
            .entry(column_index)
            .or_default()
            .push(source_column);
    }

    pub(crate) fn view_lineage_source_column(
        &self,
        column_index: Symbol,
    ) -> Option<&ViewLineageSourceColumn> {
        self.view_lineage_source_columns
            .get(&column_index)
            .and_then(|columns| {
                if columns.len() == 1 {
                    columns.first()
                } else {
                    None
                }
            })
    }

    pub(crate) fn view_lineage_source_column_by_name(
        &self,
        column_index: Symbol,
        column_name: &str,
    ) -> Option<&ViewLineageSourceColumn> {
        self.view_lineage_source_columns
            .get(&column_index)
            .and_then(|columns| {
                columns
                    .iter()
                    .find(|column| column.name == column_name)
                    .or_else(|| {
                        if columns.len() == 1 {
                            columns.first()
                        } else {
                            None
                        }
                    })
            })
    }

    pub(crate) fn add_materialized_cte_lineage_source(
        &mut self,
        table_index: IndexType,
        source: MaterializedCteLineageSource,
    ) {
        self.materialized_cte_lineage_sources
            .insert(table_index, source);
    }

    pub(crate) fn materialized_cte_lineage_source(
        &self,
        table_index: IndexType,
    ) -> Option<&MaterializedCteLineageSource> {
        self.materialized_cte_lineage_sources.get(&table_index)
    }

    pub(crate) fn materialized_cte_lineage_output(&self, column_index: Symbol) -> Option<Symbol> {
        let table_index = self.columns.get(column_index.as_usize())?.table_index()?;
        self.materialized_cte_lineage_sources
            .get(&table_index)?
            .column_mapping
            .get(&column_index)
            .copied()
    }

    pub(crate) fn set_stream_lineage_source(
        &mut self,
        table_index: IndexType,
        relation: LineageSourceRelation,
    ) {
        self.tables[table_index].stream_lineage_source = Some(relation);
    }

    pub fn replace_all_tables(&mut self, table: Arc<dyn Table>) {
        for entry in self.tables.iter_mut() {
            entry.table = table.clone();
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct MaterializedCteLineageSource {
    pub(crate) definition: SExpr,
    pub(crate) column_mapping: HashMap<Symbol, Symbol>,
}

#[derive(Clone)]
pub struct TableEntry {
    catalog: String,
    database: String,
    name: String,
    alias_name: Option<String>,
    index: IndexType,
    source_of_view: bool,

    source_of_stage: bool,
    /// Source relation for a transparent stream scan. Stream data columns are
    /// attributed to this relation; stream metadata columns are excluded.
    stream_lineage_source: Option<LineageSourceRelation>,
    table: Arc<dyn Table>,
}

/// Relation identity shared by the explicit Stream relation and View column
/// lineage annotations. This is a value object, not a generic extension point.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LineageSourceRelation {
    pub(crate) catalog: String,
    pub(crate) database: String,
    pub(crate) name: String,
    pub(crate) id: u64,
}

/// A logical output column of a view-like relation that lineage must not look through.
/// `kind` is `View` or `MaterializedView`; both expand to a query at bind time, but the
/// user referenced the object, not the tables behind it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ViewLineageSourceColumn {
    pub(crate) relation: LineageSourceRelation,
    pub(crate) kind: QueryLineageRelationKind,
    pub(crate) name: String,
    pub(crate) id: ColumnId,
}

impl Debug for TableEntry {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        f.debug_struct("TableEntry")
            .field("catalog", &self.catalog)
            .field("database", &self.database)
            .field("name", &self.name)
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}

impl TableEntry {
    /// Get the catalog name of this table entry.
    pub fn catalog(&self) -> &str {
        &self.catalog
    }

    /// Get the database name of this table entry.
    pub fn database(&self) -> &str {
        &self.database
    }

    /// Get the name of this table entry.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Get the alias name of this table entry.
    pub fn alias_name(&self) -> &Option<String> {
        &self.alias_name
    }

    /// Get the index this table entry.
    pub fn index(&self) -> IndexType {
        self.index
    }

    /// Get the table of this table entry.
    pub fn table(&self) -> Arc<dyn Table> {
        self.table.clone()
    }

    /// Return true if it is source from view.
    pub fn is_source_of_view(&self) -> bool {
        self.source_of_view
    }

    /// Return true if it is source from stage.
    pub fn is_source_of_stage(&self) -> bool {
        self.source_of_stage
    }

    pub(crate) fn stream_lineage_source(&self) -> Option<&LineageSourceRelation> {
        self.stream_lineage_source.as_ref()
    }

    pub fn update_table_index(&mut self, table_index: IndexType) {
        self.index = table_index;
    }

    pub fn qualified_name(&self) -> String {
        format!("{}.{}.{}", self.catalog, self.database, self.name)
    }
}

#[derive(Clone, Debug)]
pub struct BaseTableColumn {
    pub table_index: IndexType,
    pub column_index: Symbol,
    pub column_name: String,
    // column_position inside table schema
    pub column_position: Option<usize>,
    pub data_type: TableDataType,

    /// Path indices for inner column of struct data type.
    pub path_indices: Option<Vec<usize>>,
    /// The column id in table schema.
    pub column_id: ColumnId,
    /// Virtual computed expression, generated in query.
    pub virtual_expr: Option<String>,
}

#[derive(Clone, Debug)]
pub struct DerivedColumn {
    pub column_index: Symbol,
    pub alias: String,
    pub data_type: DataType,
}

#[derive(Clone, Debug)]
pub struct TableInternalColumn {
    pub table_index: IndexType,
    pub column_index: Symbol,
    pub internal_column: InternalColumn,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MaterializedViewCandidateReadMode {
    Fresh,
    Hybrid,
}

/// A materialized view that has passed source-binding validation and can be
/// considered by optimizer rewrite rules.
///
/// Both plans use this query's [`MetadataRef`] symbol namespace. `definition`
/// describes the source-based logical query used for semantic matching, while
/// `read_plan` reads the materialized view using the endpoint captured here.
#[derive(Clone, Debug)]
pub struct MaterializedViewCandidate {
    pub source_table_id: u64,
    /// Exact source occurrence in the outer query. Candidate-internal source
    /// scans must not recursively reuse this candidate.
    pub source_table_index: IndexType,
    pub mv_table_id: u64,
    pub definition: SExpr,
    pub read_plan: SExpr,
    pub read_mode: MaterializedViewCandidateReadMode,
    pub logical_sql: String,
    pub mv_table_seq: u64,
    pub mv_snapshot_location: Option<String>,
    pub source_table_seq: u64,
    pub source_snapshot_location: Option<String>,
    /// Logical output columns produced by `definition`, in SELECT-list order.
    pub definition_output_columns: Vec<Symbol>,
    /// Logical output columns produced by `read_plan`, in MV definition order.
    pub read_output_columns: Vec<Symbol>,
}

#[derive(Clone, Debug)]
pub struct VirtualColumn {
    pub table_index: IndexType,
    pub source_column_name: String,
    pub source_column_id: u32,
    /// Query-time temporary column id.
    pub query_column_id: u32,
    pub column_index: Symbol,
    /// Full query/pipeline name using bracket path notation.
    pub column_name: String,
    pub key_paths: OwnedKeyPaths,
    pub data_type: TableDataType,
    /// try cast to target type or not
    pub is_try: bool,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
pub enum ColumnEntry {
    /// Column from base table, for example `SELECT t.a, t.b FROM t`.
    BaseTableColumn(BaseTableColumn),

    /// Column synthesized from other columns, for example `SELECT t.a + t.b AS a FROM t`.
    DerivedColumn(DerivedColumn),

    /// Internal columns, such as `_row_id`, `_segment_name`, etc.
    InternalColumn(TableInternalColumn),

    /// Virtual column generated from source column by paths, such as `a.b.c`, `a[1][2]`, etc.
    VirtualColumn(VirtualColumn),
}

impl ColumnEntry {
    pub fn index(&self) -> Symbol {
        match self {
            ColumnEntry::BaseTableColumn(base) => base.column_index,
            ColumnEntry::DerivedColumn(derived) => derived.column_index,
            ColumnEntry::InternalColumn(internal) => internal.column_index,
            ColumnEntry::VirtualColumn(virtual_column) => virtual_column.column_index,
        }
    }

    pub fn data_type(&self) -> DataType {
        match self {
            ColumnEntry::BaseTableColumn(BaseTableColumn { data_type, .. }) => {
                DataType::from(data_type)
            }
            ColumnEntry::DerivedColumn(DerivedColumn { data_type, .. }) => data_type.clone(),
            ColumnEntry::InternalColumn(TableInternalColumn {
                internal_column, ..
            }) => internal_column.data_type(),
            ColumnEntry::VirtualColumn(VirtualColumn { data_type, .. }) => {
                DataType::from(data_type)
            }
        }
    }

    pub fn name(&self) -> String {
        match self {
            ColumnEntry::BaseTableColumn(BaseTableColumn { column_name, .. }) => {
                column_name.to_string()
            }
            ColumnEntry::DerivedColumn(DerivedColumn { alias, .. }) => alias.to_string(),
            ColumnEntry::InternalColumn(TableInternalColumn {
                internal_column, ..
            }) => internal_column.column_name.clone(),
            ColumnEntry::VirtualColumn(VirtualColumn { column_name, .. }) => {
                column_name.to_string()
            }
        }
    }

    pub fn table_index(&self) -> Option<IndexType> {
        match self {
            ColumnEntry::BaseTableColumn(BaseTableColumn { table_index, .. }) => Some(*table_index),
            ColumnEntry::DerivedColumn(_) => None,
            ColumnEntry::InternalColumn(TableInternalColumn { table_index, .. }) => {
                Some(*table_index)
            }
            ColumnEntry::VirtualColumn(VirtualColumn { table_index, .. }) => Some(*table_index),
        }
    }

    pub fn is_stream_column(&self) -> bool {
        if let ColumnEntry::BaseTableColumn(BaseTableColumn { column_id, .. }) = self {
            if is_stream_column_id(*column_id) {
                return true;
            }
        }
        false
    }
}

pub fn optimize_remove_count_args(name: &str, distinct: bool, args: &[&Expr]) -> bool {
    name.eq_ignore_ascii_case("count")
        && !distinct
        && args
            .iter()
            .all(|expr| matches!(expr, Expr::Literal { value,.. } if *value != Literal::Null))
}
