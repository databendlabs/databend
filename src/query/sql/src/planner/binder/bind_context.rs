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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::btree_map;
use std::sync::Arc;

use dashmap::DashMap;
use databend_common_ast::Span;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::TableAlias;
use databend_common_ast::ast::WindowSpec;
use databend_common_catalog::plan::InternalColumn;
use databend_common_catalog::plan::InvertedIndexInfo;
use databend_common_catalog::plan::VectorIndexInfo;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::VIRTUAL_COLUMN_ID_START;
use databend_common_expression::infer_schema_type;
use databend_common_meta_app::principal::UserDefinedFunction;
use enum_as_inner::EnumAsInner;
use indexmap::IndexMap;
use jsonb::keypath::OwnedKeyPaths;
use parking_lot::RwLock;
use smallvec::SmallVec;

use super::AggregateInfo;
use super::INTERNAL_COLUMN_FACTORY;
use crate::ColumnEntry;
use crate::ColumnSet;
use crate::DefinitionScope;
use crate::IndexType;
use crate::MetadataRef;
use crate::NameResolutionContext;
use crate::Symbol;
use crate::VirtualColumn;
use crate::binder::ColumnBindingBuilder;
use crate::binder::column_binding::ColumnBinding;
use crate::binder::project_set::SetReturningInfo;
use crate::binder::select_clauses::SelectItemExpr;
use crate::binder::select_clauses::SelectItemId;
use crate::binder::window::WindowInfo;
use crate::normalize_identifier;
use crate::optimizer::ir::SExpr;
use crate::plans::ScalarExpr;

/// SELECT items that a name may resolve to by alias.
#[derive(Clone, Copy)]
pub struct AliasLookup<'a> {
    table: AliasTable<'a>,
    /// The items whose aliases are seen, or all of `table` if `None`.
    items: Option<ItemPrefix<'a>>,
}

/// The first `end` of `positions`, a list of SELECT items by position that
/// the lookups seeing a prefix of it share, so that a name records the
/// aliases it sees without copying them, see `AliasLookup::visible`.
#[derive(Clone, Copy)]
pub(crate) struct ItemPrefix<'a> {
    positions: &'a Arc<[usize]>,
    end: usize,
}

impl<'a> ItemPrefix<'a> {
    pub(crate) fn all(positions: &'a Arc<[usize]>) -> Self {
        Self {
            positions,
            end: positions.len(),
        }
    }

    /// The items of `positions`, which is sorted, before the item at
    /// `position`.
    pub(crate) fn before(positions: &'a Arc<[usize]>, position: usize) -> Self {
        Self {
            positions,
            end: positions.partition_point(|p| *p < position),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum AliasTable<'a> {
    /// Items bound up front.
    Bound(&'a [(String, ScalarExpr)]),
    /// The items of a grouped query, whose pre-aggregate forms are bound
    /// when a name first resolves to them, see `grouped_select.rs`.
    PreAggregate(&'a [SelectItemExpr<'a>]),
}

impl<'a> AliasTable<'a> {
    pub(crate) fn name(self, index: usize) -> &'a str {
        match self {
            AliasTable::Bound(aliases) => &aliases[index].0,
            AliasTable::PreAggregate(entries) => &entries[index].alias,
        }
    }

    fn len(self) -> usize {
        match self {
            AliasTable::Bound(aliases) => aliases.len(),
            AliasTable::PreAggregate(entries) => entries.len(),
        }
    }
}

impl<'a> AliasLookup<'a> {
    pub fn all(aliases: &'a [(String, ScalarExpr)]) -> Self {
        Self::new(AliasTable::Bound(aliases), None)
    }

    /// The values of the SELECT items, by position, that this lookup gives the
    /// names it has, see `ItemValues`.
    pub(crate) fn values(self) -> ItemValues<'a> {
        match self.table {
            AliasTable::Bound(aliases) => ItemValues::Bound(aliases),
            AliasTable::PreAggregate(_) => ItemValues::PreAggregate,
        }
    }

    pub(crate) fn new(table: AliasTable<'a>, items: Option<ItemPrefix<'a>>) -> Self {
        Self { table, items }
    }

    /// The SELECT items whose aliases this lookup has.
    pub(crate) fn visible(self) -> VisibleAliases {
        match self.items {
            Some(ItemPrefix { positions, end }) => VisibleAliases::Items {
                positions: positions.clone(),
                end,
            },
            None if self.table.len() == 0 => VisibleAliases::None,
            None => VisibleAliases::All,
        }
    }

    /// The lookup of the aliases of `visible` in the table of this one.
    pub(crate) fn restrict<'b>(self, visible: &'b VisibleAliases) -> AliasLookup<'b>
    where 'a: 'b {
        match visible {
            VisibleAliases::None => AliasLookup::all(&[]),
            VisibleAliases::All => AliasLookup::new(self.table, None),
            VisibleAliases::Items { positions, end } => AliasLookup::new(
                self.table,
                Some(ItemPrefix {
                    positions,
                    end: *end,
                }),
            ),
        }
    }

    fn indices(self) -> impl Iterator<Item = usize> + 'a {
        let len = self.items.map_or(self.table.len(), |items| items.end);
        (0..len).map(move |index| self.items.map_or(index, |items| items.positions[index]))
    }

    fn push_candidates(self, name: &str, result: &mut NameResolutionCandidates) {
        for index in self.indices() {
            if self.table.name(index) != name {
                continue;
            }
            result.select_items.push(SelectItemId::new(index));
        }
    }
}

/// The SELECT items, by position, whose aliases a name sees, see
/// `AliasLookup::visible`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum VisibleAliases {
    None,
    All,
    /// The first `end` items of `positions`, shared with the lookup it is
    /// of, see `ItemPrefix`.
    Items {
        positions: Arc<[usize]>,
        end: usize,
    },
}

/// The bound expression for a resolved SELECT alias, by item position.
/// Binding an alias this way does not guarantee that its expression is
/// evaluated once and shared across references.
#[derive(Clone, Copy)]
pub(crate) enum ItemValues<'a> {
    /// The items as bound, by position.
    Bound(&'a [(String, ScalarExpr)]),
    /// The pre-aggregate forms of the items, which the type checker binds
    /// from its SELECT items, see `grouped_select.rs`.
    PreAggregate,
}

impl ItemValues<'_> {
    /// No item, where no name refers to one.
    pub(crate) fn empty() -> Self {
        ItemValues::Bound(&[])
    }
}

/// Where an unqualified name can be found: the input columns of its query
/// block, its SELECT aliases, or the input columns of the enclosing query
/// blocks, nearest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NameSource {
    Columns,
    Aliases,
    OuterColumns,
}

/// Context of current expression, this is used to check if
/// the expression is valid in current context. How names resolve in it is
/// `NameOrder`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, EnumAsInner)]
pub enum ExprContext {
    SelectClause,
    WhereClause,
    GroupClaue,
    HavingClause,
    QualifyClause,
    OrderByClause,
    LimitClause,

    /// The arguments of a set-returning function.
    InSetReturningFunction,
    /// The arguments of an async function.
    InAsyncFunction,
    /// The arguments of an aggregate function, or of a UDAF script, in a
    /// clause that prefers aliases. They are evaluated before the aggregate,
    /// so the checks of the clause, such as that HAVING has no set-returning
    /// function, do not apply to them, see `TypeChecker::in_aggregate_arguments`.
    InAggregateFunction,

    #[default]
    Unknown,
}

impl ExprContext {
    /// How names resolve in the clause. In SELECT, WHERE and GROUP BY, which
    /// includes the arguments of `grouping()`, a name is an input column
    /// first; in the other clauses, e.g. ORDER BY and QUALIFY, an alias.
    /// Whether HAVING should resolve input columns first is not settled; it
    /// prefers aliases for now. Function arguments resolve names as their
    /// clause does, see `NameOrder`.
    pub(crate) fn name_order(&self) -> NameOrder {
        match self {
            ExprContext::SelectClause | ExprContext::WhereClause | ExprContext::GroupClaue => {
                NameOrder::ColumnsFirst
            }
            ExprContext::InAggregateFunction => NameOrder::ColumnsOnly,
            _ => NameOrder::AliasesFirst,
        }
    }
}

/// Whether an unqualified name is an input column or a SELECT alias first,
/// where it is written, see `ExprContext::name_order`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum NameOrder {
    ColumnsFirst,
    AliasesFirst,
    /// No alias: the arguments of an aggregate function where the clause
    /// prefers aliases. In the SELECT list an argument is a column first,
    /// then an alias, so that `sum(c1)` can bind an alias when no `c1` is a
    /// column.
    ColumnsOnly,
}

impl NameOrder {
    /// Whether an alias comes before a column, or none comes.
    pub(crate) fn prefers_aliases(self) -> bool {
        !matches!(self, NameOrder::ColumnsFirst)
    }

    /// The order in the arguments of an aggregate function.
    pub(crate) fn in_aggregate_arguments(self) -> Self {
        if self.prefers_aliases() {
            NameOrder::ColumnsOnly
        } else {
            self
        }
    }

    /// The order in the arguments of a set-returning or async function,
    /// which see aliases as their clause does, also in the arguments of an
    /// aggregate function.
    pub(crate) fn in_function_arguments(self) -> Self {
        if self.prefers_aliases() {
            NameOrder::AliasesFirst
        } else {
            NameOrder::ColumnsFirst
        }
    }

    /// The sources of an unqualified name, in the order they are searched;
    /// the first that has the name wins. The columns of enclosing query
    /// blocks always come last: an alias is a name of its own query block,
    /// so where names are columns first, a name is a column of the block,
    /// then an alias of it, and only then an outer column, as in PostgreSQL
    /// for GROUP BY. A qualified name is only searched in columns.
    fn sources(self) -> &'static [NameSource] {
        use NameSource::*;
        match self {
            NameOrder::ColumnsOnly => &[Columns, OuterColumns],
            NameOrder::AliasesFirst => &[Aliases, Columns, OuterColumns],
            NameOrder::ColumnsFirst => &[Columns, Aliases, OuterColumns],
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, serde::Deserialize, serde::Serialize)]
pub enum Visibility {
    // Default for a column
    Visible,
    // Inner column of struct
    InVisible,
    // Consider the sql: `select * from t join t1 using(a)`.
    // The result should only contain one `a` column.
    // So we need make `t.a` or `t1.a` invisible in unqualified
    UnqualifiedWildcardInVisible,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InternalColumnBinding {
    /// Database name of this `InternalColumnBinding` in current context
    pub database_name: Option<String>,
    /// Table name of this `InternalColumnBinding` in current context
    pub table_name: Option<String>,

    pub internal_column: InternalColumn,
}

/// What a name refers to. A name of a SELECT alias refers to the items, not
/// to their values, which the binder takes by item where it binds the name.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum ResolvedRef {
    Column(ColumnBinding),
    /// An internal column of a table of the query, identified by the table
    /// and the column whatever symbol binding gives it: binding adds it to
    /// the query where it is first bound.
    InternalColumn {
        table_index: IndexType,
        column: InternalColumn,
    },
    /// The SELECT items whose alias the name is. Several items are one if
    /// their values are equal where the name is bound, and ambiguous
    /// otherwise.
    Items(SmallVec<[SelectItemId; 2]>),
    /// The parameter of a lambda around the name, by position.
    LambdaParam(LambdaParamId),
    /// The parameter of the definition whose body the name is in, such as a
    /// masking policy. What it stands for is given where the definition is
    /// applied.
    Parameter(ParamId),
}

/// A parameter of a definition, by its position in the parameter list.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ParamId(usize);

impl ParamId {
    pub(crate) fn new(position: usize) -> Self {
        Self(position)
    }

    pub(crate) fn position(self) -> usize {
        self.0
    }
}

/// A parameter of a lambda around a name: the lambda `depth` levels out
/// from the name, 0 for the innermost, and the position `index` in its
/// parameter list. It refers to the same parameter wherever the expression
/// is bound, in lambdas of its own or not, and an inner parameter of the same
/// name shadows an outer one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct LambdaParamId {
    pub(crate) depth: usize,
    pub(crate) index: usize,
}

#[derive(Default)]
struct NameResolutionCandidates {
    first: Option<ResolvedRef>,
    ambiguous: bool,
    select_items: SmallVec<[SelectItemId; 2]>,
    /// The internal column of the name, if no column has it, or the error
    /// finding its table.
    internal: Option<Result<ResolvedRef>>,
    /// Skip an internal column that no table has instead of failing.
    skip_internal_without_table: bool,
}

impl NameResolutionCandidates {
    fn push(&mut self, candidate: ResolvedRef) {
        match &self.first {
            Some(first) if first != &candidate => self.ambiguous = true,
            Some(_) => {}
            None => self.first = Some(candidate),
        }
    }

    fn is_empty(&self) -> bool {
        self.first.is_none() && self.select_items.is_empty() && self.internal.is_none()
    }
}

#[derive(Clone, Debug)]
pub struct VirtualColumnName {
    pub table_index: IndexType,
    pub source_column_id: ColumnId,
    pub key_name: String,
    /// The combination of `cast type` and `is try` originates from the `CAST(x AS T)`
    /// and `TRY_CAST(x AS T)` functions, different types with the same `key_name`
    /// will generate different virtual column binding.
    pub target_cast: Option<(TableDataType, bool)>,
    /// Cached sort key used by `Ord`/`Eq`, derived from `target_cast` once at construction.
    sort_key: Option<Arc<str>>,
}

impl VirtualColumnName {
    pub fn new(
        table_index: IndexType,
        source_column_id: ColumnId,
        key_name: String,
        target_cast: Option<(TableDataType, bool)>,
    ) -> Self {
        // Normalize: always store non-nullable target type so equivalent casts unify.
        let target_cast = target_cast.map(|(ty, is_try)| (ty.remove_nullable(), is_try));
        let sort_key = target_cast
            .as_ref()
            .map(|(ty, is_try)| Arc::<str>::from(format!("{}#{}", ty.wrapped_display(), *is_try)));
        Self {
            table_index,
            source_column_id,
            key_name,
            target_cast,
            sort_key,
        }
    }

    fn cmp_key(&self) -> (IndexType, ColumnId, &str, Option<&str>) {
        (
            self.table_index,
            self.source_column_id,
            self.key_name.as_str(),
            self.sort_key.as_deref(),
        )
    }
}

impl PartialEq for VirtualColumnName {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_key() == other.cmp_key()
    }
}

impl Eq for VirtualColumnName {}

impl Ord for VirtualColumnName {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.cmp_key().cmp(&other.cmp_key())
    }
}

impl PartialOrd for VirtualColumnName {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// The part of a recursive CTE definition being bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecursiveCteTerm {
    Anchor,
    Member,
}

/// How a reference to a recursive CTE binds at the current position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecursiveCteReference {
    /// The CTE is not being defined here, so bind its whole definition.
    Expand,
    /// The reference is in the innermost recursive member of this CTE,
    /// so it scans the current generation.
    Scan,
    /// The reference is in the anchor of this CTE. Expanding it again never ends.
    InAnchor,
    /// The reference is in the member of this CTE, but inside a nested recursive CTE.
    /// The nested recursive CTE runs as a whole and cannot follow the outer generation.
    InNestedRecursiveCte,
}

/// The recursive CTE terms enclosing the current binding position.
#[derive(Clone, Debug, Default)]
pub struct RecursiveCteScope {
    /// Recursive CTE terms being bound, innermost last.
    terms: Vec<(u32, RecursiveCteTerm)>,
}

impl RecursiveCteScope {
    pub fn enter_anchor(&mut self, recursive_cte_id: u32) {
        self.terms
            .push((recursive_cte_id, RecursiveCteTerm::Anchor));
    }

    pub fn enter_member(&mut self, recursive_cte_id: u32) {
        self.terms
            .push((recursive_cte_id, RecursiveCteTerm::Member));
    }

    /// The recursive CTE whose member is the innermost term being bound.
    pub fn active_member(&self) -> Option<u32> {
        match self.terms.last() {
            Some((id, RecursiveCteTerm::Member)) => Some(*id),
            _ => None,
        }
    }

    pub fn resolve(&self, recursive_cte_id: u32) -> RecursiveCteReference {
        let innermost = self.terms.len().saturating_sub(1);
        // The innermost term defining this CTE decides. A member nested in the anchor's
        // set operation (`a UNION ALL b UNION ALL c`) still scans the current generation.
        match self
            .terms
            .iter()
            .enumerate()
            .rev()
            .find(|(_, (id, _))| *id == recursive_cte_id)
        {
            None => RecursiveCteReference::Expand,
            Some((_, (_, RecursiveCteTerm::Anchor))) => RecursiveCteReference::InAnchor,
            Some((pos, (_, RecursiveCteTerm::Member))) if pos == innermost => {
                RecursiveCteReference::Scan
            }
            Some((_, (_, RecursiveCteTerm::Member))) => RecursiveCteReference::InNestedRecursiveCte,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ViewIdent {
    pub catalog: String,
    pub database: String,
    pub name: String,
}

/// `BindContext` stores all the free variables in a query and tracks the context of binding procedure.
#[derive(Clone, Debug)]
pub struct BindContext {
    pub parent: Option<Box<BindContext>>,

    /// Depth of the binding path, independent of the name-resolution parent.
    /// View definitions hide the caller's names but still count toward the limit.
    pub binding_depth: usize,

    pub columns: Vec<ColumnBinding>,

    // map internal column: (table_index, column_id) -> column_index
    pub bound_internal_columns: BTreeMap<(IndexType, ColumnId), Symbol>,

    // map virtual column: virtual_column_name -> (column_id, column_index)
    pub bound_virtual_columns: BTreeMap<VirtualColumnName, (ColumnId, Symbol)>,

    pub aggregate_info: AggregateInfo,

    pub windows: WindowInfo,

    /// Set-returning functions info in current context.
    pub srf_info: SetReturningInfo,

    pub cte_context: CteContext,

    /// The recursive CTE terms being bound.
    /// Keep this in the context so scalar subqueries inherit it when creating a new binder.
    pub recursive_cte_scope: RecursiveCteScope,

    /// A copy of the binder's definition scope, for binders that the type checker
    /// creates from this context (scalar subqueries) without access to the binder.
    /// Every `BindContext` built during binding must copy it; the binder checks this
    /// with `Binder::debug_assert_definition_scope`. Restored on return from a view.
    pub definition_scope: DefinitionScope,

    /// Post-aggregate binding state of a grouped SELECT. Only the context of
    /// that SELECT owns it; nested contexts see it via `parent`.
    pub grouping_key_scope: Option<GroupingKeyScope>,

    /// Views that are on the current binding path.
    pub binding_views: HashSet<ViewIdent>,

    /// True if there is async function in current context, need rewrite.
    pub have_async_func: bool,
    /// True if there is udf script in current context, need rewrite.
    pub have_udf_script: bool,
    /// True if there is udf server in current context, need rewrite.
    pub have_udf_server: bool,

    /// Query-local UDF/UDAF definition cache.
    /// We assume the same normalized function name resolves to the same definition
    /// during a single query binding.
    pub udf_cache: Arc<RwLock<HashMap<String, Option<UserDefinedFunction>>>>,

    pub inverted_index_map: Box<IndexMap<IndexType, InvertedIndexInfo>>,

    pub vector_index_map: Box<IndexMap<IndexType, VectorIndexInfo>>,

    /// Whether allow rewrite as virtual column and pushdown.
    pub allow_virtual_column: bool,

    /// Base-table `table_index`es that may be NULL-padded by an enclosing outer join.
    pub null_padded_tables: HashSet<IndexType>,

    pub expr_context: ExprContext,

    /// If true, the query is binding materialized-view rewrite candidates.
    /// It's used to avoid recursively discovering candidates for candidate plans.
    pub planning_materialized_view_rewrite: bool,

    pub window_definitions: DashMap<String, WindowSpec>,
}

/// Which expressions of a grouped SELECT are being bound, and whether they
/// are evaluated after its aggregate.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum GroupingScopeState {
    /// Before the aggregate, while GROUP BY is bound: the expressions bound
    /// are the keys.
    GroupBy,
    /// Before the aggregate, after GROUP BY and before the SELECT list, while
    /// WHERE is bound.
    BeforeAggregate,
    /// After the aggregate: nodes are matched to the keys.
    #[default]
    Active,
    /// Before the aggregate, in the arguments of its aggregate functions:
    /// the keys are not matched.
    Suspended,
}

impl GroupingScopeState {
    /// Whether the expressions after the aggregate are being bound, also in
    /// the arguments of the aggregate functions in them.
    pub fn after_aggregate(self) -> bool {
        matches!(self, Self::Active | Self::Suspended)
    }
}

/// The binding state of a grouped SELECT, including zero-key global
/// aggregates, from GROUP BY on. While active, whole-key matches bind to key
/// outputs before their children are checked. See `TypeChecker` for the
/// rules.
#[derive(Clone, Debug, Default)]
pub struct GroupingKeyScope {
    pub state: GroupingScopeState,
    /// Input symbols owned by this SELECT, excluding later lambda parameters.
    /// Known from the SELECT list on.
    pub input_columns: crate::ColumnSet,
    /// The keys by what they are written as, which the nodes after the
    /// aggregate are matched against, see
    /// `type_check/grouping_key/identity.rs`. `None` until the keys are bound.
    pub key_identities: Option<Arc<crate::GroupingKeyIdentities>>,
}

#[derive(Clone, Debug, Default)]
pub struct CteContext {
    /// If the `BindContext` is created from a CTE, record the cte name
    pub cte_name: Option<String>,
    pub cte_map: Box<IndexMap<String, CteInfo>>,
    /// Pending output columns generated by materialized CTE virtual-column rewrite.
    /// `init_cte` consumes this map and stores the per-CTE result in `CteInfo`.
    pub virtual_column_outputs: HashMap<String, BTreeSet<String>>,
}

impl CteContext {
    // Merge two `CteContext` into one.
    pub fn merge(&mut self, other: CteContext) {
        let mut merged_cte_map = IndexMap::new();
        for (left_key, left_value) in self.cte_map.iter() {
            if let Some(right_value) = other.cte_map.get(left_key) {
                let mut merged_value = left_value.clone();
                if left_value.columns.is_empty() {
                    merged_value.columns = right_value.columns.clone()
                }
                merged_cte_map.insert(left_key.clone(), merged_value);
            }
        }
        self.cte_map = Box::new(merged_cte_map);
    }

    // Set cte context to current `BindContext`.
    pub fn set_cte_context(&mut self, cte_context: CteContext) {
        self.cte_map = cte_context.cte_map;
        self.virtual_column_outputs = cte_context.virtual_column_outputs;
    }

    // Set cte context to current `BindContext`.
    pub fn set_cte_context_and_name(&mut self, cte_context: CteContext) {
        self.cte_map = cte_context.cte_map;
        self.cte_name = cte_context.cte_name;
        self.virtual_column_outputs = cte_context.virtual_column_outputs;
    }
}

/// `CteInfo` is cloned whenever a `CteContext` is cloned, which happens for every
/// nested `BindContext` and every table reference. Keep the heavy payloads
/// (`query`, `materialized_cte_info`) behind `Arc` so that cloning the map is
/// cheap and does not deep-copy previously bound CTE definitions.
#[derive(Clone, Debug)]
pub struct CteInfo {
    pub columns_alias: Vec<String>,
    pub virtual_column_outputs: BTreeSet<String>,
    pub query: Arc<Query>,
    pub recursive: bool,
    pub logical_recursive_cte_id: Option<u32>,
    pub columns: Vec<ColumnBinding>,
    pub materialized_cte_info: Option<Arc<MaterializedCTEInfo>>,
    pub user_specified_materialized: bool,
    /// The scope that encloses the query owning the `WITH` clause, captured where the
    /// CTE is defined. The body is bound with this as its parent, so a CTE inside a
    /// correlated subquery can reference the outer query, but never columns that only
    /// the referencing site provides.
    pub definition_parent: Option<Arc<BindContext>>,
}

#[derive(Clone, Debug)]
pub struct MaterializedCTEInfo {
    pub cte_name: String,
    pub bound_s_expr: SExpr,
    /// Output column bindings of the producer side of this CTE.
    ///
    /// Only the columns are kept here. Storing the whole producer `BindContext`
    /// would embed its `cte_map` (and therefore every previously bound CTE)
    /// into this entry, making the size of `CteInfo` grow exponentially with
    /// the number of materialized CTEs.
    pub bound_columns: Vec<ColumnBinding>,
}

impl BindContext {
    /// The state of the grouping scope of this SELECT, if it is grouped and
    /// its expressions from GROUP BY on are being bound.
    pub fn grouping_scope_state(&self) -> Option<GroupingScopeState> {
        self.grouping_key_scope.as_ref().map(|scope| scope.state)
    }

    pub fn new() -> Self {
        Self {
            parent: None,
            binding_depth: 1,
            columns: Vec::new(),
            bound_internal_columns: BTreeMap::new(),
            bound_virtual_columns: BTreeMap::new(),
            aggregate_info: AggregateInfo::default(),
            windows: WindowInfo::default(),
            srf_info: SetReturningInfo::default(),
            cte_context: CteContext::default(),
            recursive_cte_scope: RecursiveCteScope::default(),
            definition_scope: DefinitionScope::session(),
            grouping_key_scope: None,
            binding_views: HashSet::new(),
            have_async_func: false,
            have_udf_script: false,
            have_udf_server: false,
            udf_cache: Arc::new(RwLock::new(HashMap::new())),
            inverted_index_map: Box::default(),
            vector_index_map: Box::default(),
            allow_virtual_column: false,
            null_padded_tables: HashSet::new(),
            expr_context: ExprContext::default(),
            planning_materialized_view_rewrite: false,
            window_definitions: DashMap::new(),
        }
    }

    const MAX_DEPTH: usize = 4096;

    pub fn depth(&self) -> usize {
        self.binding_depth
    }

    pub fn next_depth(&self) -> Result<usize> {
        if self.depth() >= Self::MAX_DEPTH {
            return Err(ErrorCode::Internal(
                "Query binder exceeds the maximum iterations",
            ));
        }
        Ok(self.depth() + 1)
    }

    pub fn with_opt_parent(parent: Option<&BindContext>) -> Result<Self> {
        if let Some(p) = parent {
            Self::with_parent(p.clone())
        } else {
            Self::with_parent(Self::new())
        }
    }

    pub fn with_parent(parent: BindContext) -> Result<Self> {
        let binding_depth = parent.next_depth()?;
        Ok(BindContext {
            parent: Some(Box::new(parent.clone())),
            binding_depth,
            columns: vec![],
            bound_internal_columns: BTreeMap::new(),
            bound_virtual_columns: BTreeMap::new(),
            aggregate_info: Default::default(),
            windows: Default::default(),
            srf_info: Default::default(),
            cte_context: parent.cte_context.clone(),
            recursive_cte_scope: parent.recursive_cte_scope.clone(),
            definition_scope: parent.definition_scope.clone(),
            grouping_key_scope: None,
            binding_views: parent.binding_views.clone(),
            have_async_func: false,
            have_udf_script: false,
            have_udf_server: false,
            udf_cache: parent.udf_cache.clone(),
            inverted_index_map: Box::default(),
            vector_index_map: Box::default(),
            allow_virtual_column: parent.allow_virtual_column,
            null_padded_tables: parent.null_padded_tables.clone(),
            expr_context: ExprContext::default(),
            planning_materialized_view_rewrite: parent.planning_materialized_view_rewrite,
            window_definitions: DashMap::new(),
        })
    }

    /// Create a new BindContext with self's parent as its parent
    pub fn replace(&self) -> Self {
        let mut bind_context = BindContext::new();
        bind_context.parent = self.parent.clone();
        bind_context.binding_depth = self.depth();
        bind_context.cte_context = self.cte_context.clone();
        bind_context.recursive_cte_scope = self.recursive_cte_scope.clone();
        bind_context.definition_scope = self.definition_scope.clone();
        bind_context.udf_cache = self.udf_cache.clone();
        bind_context.binding_views = self.binding_views.clone();
        bind_context.null_padded_tables = self.null_padded_tables.clone();
        bind_context
    }

    /// Create the root context for binding the definition of `view`.
    ///
    /// A view definition is an independent name scope: it must not resolve the
    /// caller's CTEs or columns, so the new context has no parent and an empty
    /// CTE context. Carry over the binding depth to limit acyclic expansion,
    /// and the view expansion path to detect cycles.
    pub fn new_view_scope(&self, view: ViewIdent) -> Result<Self> {
        let mut bind_context = BindContext::new();
        bind_context.binding_depth = self.next_depth()?;
        bind_context.binding_views = self.binding_views.clone();
        bind_context.binding_views.insert(view);
        bind_context.udf_cache = self.udf_cache.clone();
        bind_context.planning_materialized_view_rewrite = self.planning_materialized_view_rewrite;
        Ok(bind_context)
    }

    pub fn check_view_loop(&self, ident: &ViewIdent) -> Result<()> {
        if self.binding_views.contains(ident) {
            Err(ErrorCode::ViewDependencyError(format!(
                "View dependency loop detected (view: {}.{})",
                ident.database, ident.name
            )))
        } else {
            Ok(())
        }
    }

    /// Returns all column bindings in current scope.
    pub fn all_column_bindings(&self) -> &[ColumnBinding] {
        &self.columns
    }

    // The column index may not be consecutive, and the length of columns
    // cannot be used to calculate the column index of the lambda argument.
    // We need to start from the current largest column index.
    /// Whether the expressions bound in this context read `index` from its
    /// input: as one of its columns, or as the output of one of its grouping
    /// keys.
    pub fn owns_symbol(&self, index: Symbol) -> bool {
        self.columns.iter().any(|column| column.index == index)
            || self.aggregate_info.is_grouping_key_output(index)
    }

    /// The context that owns `index`, this one or an enclosing one, with the
    /// number of contexts between them.
    pub fn symbol_owner(&self, index: Symbol) -> Option<(usize, &BindContext)> {
        std::iter::successors(Some(self), |context| context.parent.as_deref())
            .enumerate()
            .find(|(_, context)| context.owns_symbol(index))
    }

    pub fn is_table_null_padded(&self, table_index: IndexType) -> bool {
        std::iter::successors(Some(self), |context| context.parent.as_deref())
            .any(|context| context.null_padded_tables.contains(&table_index))
    }

    pub fn next_column_index(&self) -> Symbol {
        self.columns
            .iter()
            .map(|column| column.index)
            .max()
            .map_or_else(|| Symbol::new(0), |index| Symbol::new(index.as_usize() + 1))
    }

    pub fn add_column_binding(&mut self, column_binding: ColumnBinding) {
        self.columns.push(column_binding);
    }

    /// Assigns 1-based column positions for the current result columns.
    /// This is mainly used for derived tables/subqueries so that `$n` style
    /// ordinal references can resolve against their outputs.
    pub fn reset_result_column_positions(&mut self) {
        for (idx, column) in self.columns.iter_mut().enumerate() {
            column.column_position = Some(idx + 1);
        }
    }

    /// Apply table alias like `SELECT * FROM t AS t1(a, b, c)`.
    /// This method will rename column bindings according to table alias.
    pub fn apply_table_alias(
        &mut self,
        alias: &TableAlias,
        name_resolution_ctx: &NameResolutionContext,
    ) -> Result<()> {
        apply_alias_for_columns(&mut self.columns, alias, name_resolution_ctx)
    }

    /// What the name `column`, normalized, of `table` of `database` if given,
    /// refers to where names are resolved in `order` with the SELECT aliases
    /// `available_aliases`. This method returns an error if the name is
    /// ambiguous or refers to nothing.
    pub(crate) fn resolve_name_in(
        &self,
        order: NameOrder,
        database: Option<&str>,
        table: Option<&str>,
        column: &Identifier,
        available_aliases: AliasLookup<'_>,
        name_resolution_ctx: &NameResolutionContext,
    ) -> Result<ResolvedRef> {
        let result = self.resolve_name_candidates(
            order,
            database,
            table,
            column,
            available_aliases,
            name_resolution_ctx,
            false,
        )?;
        Self::finish_resolve_name(column, result)
    }

    /// Like `resolve_name_in`, but `None` if the name refers to nothing.
    pub(crate) fn try_resolve_name_in(
        &self,
        order: NameOrder,
        database: Option<&str>,
        table: Option<&str>,
        column: &Identifier,
        available_aliases: AliasLookup<'_>,
        name_resolution_ctx: &NameResolutionContext,
    ) -> Result<Option<ResolvedRef>> {
        if name_resolution_ctx.deny_column_reference {
            return Ok(None);
        }
        // An internal column that no table has is no match; several is ambiguous.
        let result = self.resolve_name_candidates(
            order,
            database,
            table,
            column,
            available_aliases,
            name_resolution_ctx,
            true,
        )?;
        if result.is_empty() {
            return Ok(None);
        }
        Self::finish_resolve_name(column, result).map(Some)
    }

    fn resolve_name_candidates(
        &self,
        order: NameOrder,
        database: Option<&str>,
        table: Option<&str>,
        column: &Identifier,
        available_aliases: AliasLookup<'_>,
        name_resolution_ctx: &NameResolutionContext,
        skip_internal_without_table: bool,
    ) -> Result<NameResolutionCandidates> {
        let name = &column.name;
        let column_case_sensitive = name_resolution_ctx.is_case_sensitive(column);
        if name_resolution_ctx.deny_column_reference {
            let err = if column.is_quoted() {
                ErrorCode::SemanticError(format!(
                    "invalid identifier {name}, do you mean '{name}'?"
                ))
            } else {
                ErrorCode::SemanticError(format!("invalid identifier {name}"))
            };
            return Err(err.set_span(column.span));
        }

        let mut result = NameResolutionCandidates {
            skip_internal_without_table,
            ..Default::default()
        };
        for source in order.sources() {
            match source {
                NameSource::Columns => Self::search_bound_columns_in_context(
                    self,
                    database,
                    table,
                    column,
                    column_case_sensitive,
                    &mut result,
                ),
                NameSource::Aliases => {
                    if database.is_none() && table.is_none() {
                        available_aliases.push_candidates(name, &mut result);
                    }
                }
                NameSource::OuterColumns => {
                    if let Some(parent) = &self.parent {
                        parent.search_bound_columns_recursively(
                            database,
                            table,
                            column,
                            column_case_sensitive,
                            &mut result,
                        );
                    }
                }
            }
            if !result.is_empty() {
                break;
            }
        }

        Ok(result)
    }

    /// The column `column`, normalized, of this context or the nearest
    /// enclosing one that has it, never an alias: a column that binding
    /// derives from another, such as an inner column of a tuple, which no
    /// SELECT alias may stand for.
    pub(crate) fn find_column(
        &self,
        database: Option<&str>,
        table: Option<&str>,
        column: &Identifier,
        name_resolution_ctx: &NameResolutionContext,
    ) -> Result<ResolvedRef> {
        let mut result = NameResolutionCandidates::default();
        self.search_bound_columns_recursively(
            database,
            table,
            column,
            name_resolution_ctx.is_case_sensitive(column),
            &mut result,
        );
        Self::finish_resolve_name(column, result)
    }

    fn finish_resolve_name(
        column: &Identifier,
        result: NameResolutionCandidates,
    ) -> Result<ResolvedRef> {
        let name = &column.name;
        if result.ambiguous {
            return Err(ErrorCode::SemanticError(format!(
                "column {name} reference or alias is ambiguous, please use another alias name",
            ))
            .set_span(column.span));
        }

        if let Some(result) = result.first {
            Ok(result)
        } else if !result.select_items.is_empty() {
            Ok(ResolvedRef::Items(result.select_items))
        } else if let Some(internal) = result.internal {
            internal
        } else {
            let err = if column.is_quoted() {
                ErrorCode::SemanticError(format!(
                    "column {name} doesn't exist, do you mean '{name}'?"
                ))
            } else {
                ErrorCode::SemanticError(format!("column {name} doesn't exist"))
            };
            Err(err.set_span(column.span))
        }
    }

    pub(crate) fn search_column_position(
        &self,
        span: Span,
        database: Option<&str>,
        table: Option<&str>,
        column: usize,
    ) -> Result<ResolvedRef> {
        let mut result = vec![];

        for column_binding in self.columns.iter() {
            if let Some(position) = column_binding.column_position {
                if column == position
                    && Self::match_column_binding_by_position(database, table, column_binding)
                {
                    result.push(ResolvedRef::Column(column_binding.clone()));
                }
            }
        }

        if result.is_empty() {
            Err(
                ErrorCode::SemanticError(format!("column position {column} doesn't exist"))
                    .set_span(span),
            )
        } else {
            Ok(result.remove(0))
        }
    }

    // Search bound column recursively from the parent context.
    // If current context found results, it'll stop searching.
    fn search_bound_columns_recursively(
        &self,
        database: Option<&str>,
        table: Option<&str>,
        column: &Identifier,
        column_case_sensitive: bool,
        result: &mut NameResolutionCandidates,
    ) {
        let mut bind_context: &BindContext = self;
        loop {
            Self::search_bound_columns_in_context(
                bind_context,
                database,
                table,
                column,
                column_case_sensitive,
                result,
            );

            if !result.is_empty() {
                return;
            }

            if let Some(ref parent) = bind_context.parent {
                bind_context = parent;
            } else {
                break;
            }
        }
    }

    fn search_bound_columns_in_context(
        bind_context: &BindContext,
        database: Option<&str>,
        table: Option<&str>,
        column: &Identifier,
        column_case_sensitive: bool,
        result: &mut NameResolutionCandidates,
    ) {
        for column_binding in bind_context.columns.iter() {
            if let Some(lower) = &column_binding.column_name_lower {
                if !column_case_sensitive
                    && &column.name == lower
                    && Self::match_column_binding_case_insensitive(database, table, column_binding)
                {
                    let mut binding = column_binding.clone();
                    binding.column_name = lower.clone();
                    result.push(ResolvedRef::Column(binding));
                    continue;
                }
            }
            if Self::match_column_binding(database, table, &column.name, column_binding) {
                result.push(ResolvedRef::Column(column_binding.clone()));
            }
        }

        if !result.is_empty() {
            return;
        }

        // look up internal column
        if let Some(internal_column) = INTERNAL_COLUMN_FACTORY.get_internal_column(&column.name) {
            let column_binding = InternalColumnBinding {
                database_name: database.map(|n| n.to_owned()),
                table_name: table.map(|n| n.to_owned()),
                internal_column,
            };
            result.internal = match bind_context.find_internal_column_table_index(&column_binding) {
                Ok(Some(table_index)) => Some(Ok(ResolvedRef::InternalColumn {
                    table_index,
                    column: column_binding.internal_column,
                })),
                Ok(None) if result.skip_internal_without_table => None,
                Ok(None) => Some(Err(internal_column_table_not_found(&column_binding))),
                Err(err) => Some(Err(err)),
            };
        }
    }

    pub fn match_column_binding(
        database: Option<&str>,
        table: Option<&str>,
        column: &str,
        column_binding: &ColumnBinding,
    ) -> bool {
        match (
            (database, column_binding.database_name.as_ref()),
            (table, column_binding.table_name.as_ref()),
        ) {
            // No qualified table name specified
            ((None, _), (None, None)) | ((None, _), (None, Some(_)))
                if column == column_binding.column_name =>
            {
                column_binding.visibility != Visibility::UnqualifiedWildcardInVisible
            }

            // Qualified column reference without database name
            ((None, _), (Some(table), Some(table_name)))
                if table == table_name && column == column_binding.column_name =>
            {
                true
            }

            // Qualified column reference with database name
            ((Some(db), Some(db_name)), (Some(table), Some(table_name)))
                if db == db_name && table == table_name && column == column_binding.column_name =>
            {
                true
            }
            _ => false,
        }
    }

    pub fn match_column_binding_case_insensitive(
        database: Option<&str>,
        table: Option<&str>,
        column_binding: &ColumnBinding,
    ) -> bool {
        match (
            (database, column_binding.database_name.as_ref()),
            (table, column_binding.table_name.as_ref()),
        ) {
            // No qualified table name specified
            ((None, _), (None, None)) | ((None, _), (None, Some(_))) => {
                column_binding.visibility != Visibility::UnqualifiedWildcardInVisible
            }

            // Qualified column reference without database name
            ((None, _), (Some(table), Some(table_name))) if table == table_name => true,

            // Qualified column reference with database name
            ((Some(db), Some(db_name)), (Some(table), Some(table_name)))
                if db == db_name && table == table_name =>
            {
                true
            }
            _ => false,
        }
    }

    pub fn match_column_binding_by_position(
        database: Option<&str>,
        table: Option<&str>,
        column_binding: &ColumnBinding,
    ) -> bool {
        match (
            (database, column_binding.database_name.as_ref()),
            (table, column_binding.table_name.as_ref()),
        ) {
            // No qualified table name specified
            ((None, _), (None, None)) | ((None, _), (None, Some(_))) => {
                column_binding.visibility != Visibility::UnqualifiedWildcardInVisible
            }
            // Qualified column reference without database name
            ((None, _), (Some(table), Some(table_name))) => table == table_name,
            // Qualified column reference with database name
            ((Some(db), Some(db_name)), (Some(table), Some(table_name))) => {
                db == db_name && table == table_name
            }
            _ => false,
        }
    }

    /// Get result columns of current context in order.
    /// For example, a query `SELECT b, a AS b FROM t` has `[(index_of(b), "b"), index_of(a), "b"]` as
    /// its result columns.
    ///
    /// This method is used to retrieve the physical representation of result set of
    /// a query.
    pub fn result_columns(&self) -> Vec<(Symbol, String)> {
        self.columns
            .iter()
            .map(|col| (col.index, col.column_name.clone()))
            .collect()
    }

    pub fn has_srf_recursive(&self) -> bool {
        self.columns.iter().any(|x| x.is_srf)
            || !self.srf_info.srfs.is_empty()
            || self
                .parent
                .as_ref()
                .map(|p| p.has_srf_recursive())
                .unwrap_or(false)
    }

    /// Return data scheme.
    pub fn output_schema(&self) -> DataSchemaRef {
        let fields = self
            .columns
            .iter()
            .map(|column_binding| {
                DataField::new(
                    &column_binding.column_name,
                    *column_binding.data_type.clone(),
                )
            })
            .collect();
        DataSchemaRefExt::create(fields)
    }

    pub fn output_table_schema(&self, metadata: MetadataRef) -> Result<TableSchemaRef> {
        let metadata = metadata.read();
        let mut fields = Vec::with_capacity(self.columns.len());
        for column_binding in &self.columns {
            let table_data_type = if column_binding.index.as_usize() < metadata.columns().len() {
                match metadata.column(column_binding.index) {
                    ColumnEntry::BaseTableColumn(base) => base.data_type.clone(),
                    ColumnEntry::VirtualColumn(virtual_column) => virtual_column.data_type.clone(),
                    ColumnEntry::DerivedColumn(derived) => infer_schema_type(&derived.data_type)?,
                    ColumnEntry::InternalColumn(internal) => {
                        infer_schema_type(&internal.internal_column.data_type())?
                    }
                }
            } else {
                infer_schema_type(column_binding.data_type.as_ref())?
            };
            fields.push(TableField::new(
                &column_binding.column_name,
                table_data_type,
            ));
        }
        Ok(TableSchemaRefExt::create(fields))
    }

    fn get_internal_column_table_index(
        &self,
        column_binding: &InternalColumnBinding,
    ) -> Result<IndexType> {
        self.find_internal_column_table_index(column_binding)?
            .ok_or_else(|| internal_column_table_not_found(column_binding))
    }

    fn find_internal_column_table_index(
        &self,
        column_binding: &InternalColumnBinding,
    ) -> Result<Option<IndexType>> {
        if column_binding.table_name.is_some() {
            for column in &self.columns {
                if column_binding.database_name.is_some()
                    && column.database_name != column_binding.database_name
                {
                    continue;
                }
                if column.table_name != column_binding.table_name {
                    continue;
                }
                if let Some(table_index) = column.table_index {
                    return Ok(Some(table_index));
                }
            }
            Ok(None)
        } else {
            let mut table_indices = BTreeSet::new();
            for column in &self.columns {
                if column.table_name.is_none() {
                    continue;
                }
                if let Some(table_index) = column.table_index {
                    table_indices.insert(table_index);
                }
            }
            if table_indices.len() > 1 {
                return Err(ErrorCode::SemanticError(format!(
                    "The table of the internal column `{}` is ambiguous",
                    column_binding.internal_column.column_name()
                )));
            }
            Ok(table_indices.first().copied())
        }
    }

    // Add internal column binding into `BindContext` and convert `InternalColumnBinding` to `ColumnBinding`.
    pub fn add_internal_column_binding(
        &mut self,
        column_binding: &InternalColumnBinding,
        metadata: MetadataRef,
        table_index: Option<IndexType>,
        visible: bool,
    ) -> Result<ColumnBinding> {
        let column_id = column_binding.internal_column.column_id();
        let table_index = if let Some(table_index) = table_index {
            table_index
        } else {
            self.get_internal_column_table_index(column_binding)?
        };

        let (column_index, is_new) = match self
            .bound_internal_columns
            .entry((table_index, column_id))
        {
            btree_map::Entry::Vacant(e) => {
                let mut metadata = metadata.write();
                // The column may already be in the metadata without a binding in this
                // context: lazy materialization of a subquery adds `_row_id` to the metadata
                // directly. The scan keeps one column per internal column name, so reuse it
                // instead of adding a second one that would never be read.
                let column_index = match metadata.internal_column_index(table_index, column_id) {
                    Some(index) => index,
                    None => metadata
                        .add_internal_column(table_index, column_binding.internal_column.clone()),
                };
                e.insert(column_index);
                (column_index, true)
            }
            btree_map::Entry::Occupied(e) => {
                let column_index = e.get();
                (*column_index, false)
            }
        };

        let metadata = metadata.read();
        let table = metadata.table(table_index);
        if !table.table().supported_internal_column(column_id) {
            return Err(ErrorCode::SemanticError(format!(
                "Unsupported internal column '{}' in table '{}'.",
                column_binding.internal_column.column_name(),
                table.table().name()
            )));
        }

        let column = metadata.column(column_index);
        let column_binding = ColumnBindingBuilder::new(
            column.name(),
            column_index,
            Box::new(column.data_type()),
            if visible {
                Visibility::Visible
            } else {
                Visibility::InVisible
            },
        )
        .database_name(Some(table.database().to_string()))
        .table_name(Some(table.name().to_string()))
        .table_index(Some(table_index))
        .build();

        if is_new {
            debug_assert!(!self.columns.iter().any(|c| c == &column_binding));
            self.columns.push(column_binding.clone());
        }

        Ok(column_binding)
    }

    pub fn add_virtual_column_binding(
        &mut self,
        metadata: MetadataRef,
        source_column_name: &str,
        virtual_column_name: VirtualColumnName,
        key_paths: OwnedKeyPaths,
    ) -> Option<ColumnBinding> {
        if !self.allow_virtual_column {
            return None;
        }

        let table_index = virtual_column_name.table_index;
        let (column_index, is_new) = match self
            .bound_virtual_columns
            .entry(virtual_column_name.clone())
        {
            btree_map::Entry::Vacant(e) => {
                let mut metadata = metadata.write();
                let source_column_id = virtual_column_name.source_column_id;

                // If a target type is provided, the virtual column is cast to that type at the storage layer.
                // `target_cast.ty` is non-nullable, wrap it in Nullable here because variant cast to
                // other types are always Nullable.
                let (table_data_type, is_try) = match virtual_column_name.target_cast.clone() {
                    Some((ty, cast_is_try)) => (TableDataType::Nullable(Box::new(ty)), cast_is_try),
                    None => (
                        TableDataType::Nullable(Box::new(TableDataType::Variant)),
                        true,
                    ),
                };
                // Column display name must be unique per `(path, cast)` so that
                // `TableScan.name_mapping` (keyed by column name) does not collapse
                // `data['user']::String` and `data['user']` into a single field.
                let column_name = format_virtual_column_name(
                    &virtual_column_name.key_name,
                    virtual_column_name.target_cast.as_ref(),
                );

                // Another bind context may have bound the same virtual column of the
                // same scan, e.g. a CTE or subquery and the query reading its output.
                // Reuse it: two entries with one name collapse into one field in
                // `TableScan.name_mapping`, and the scan loses the other one.
                let existing = metadata
                    .virtual_columns_by_table_index(table_index)
                    .find_map(|column| match column {
                        ColumnEntry::VirtualColumn(column)
                            if column.source_column_id == source_column_id
                                && column.column_name == column_name
                                && column.data_type == table_data_type
                                && column.is_try == is_try =>
                        {
                            Some((column.query_column_id, column.column_index))
                        }
                        _ => None,
                    });
                let (column_id, column_index) = match existing {
                    Some(existing) => existing,
                    None => {
                        // Allocate a query-time temporary virtual column id. This is not
                        // a persisted segment-local column id: every segment resolves the
                        // canonical path to its own physical column id during pruning/read.
                        let column_id = metadata
                            .virtual_columns_by_table_index(table_index)
                            .filter_map(|column| match column {
                                ColumnEntry::VirtualColumn(VirtualColumn {
                                    query_column_id,
                                    ..
                                }) => Some(*query_column_id),
                                _ => None,
                            })
                            .max()
                            .map_or(VIRTUAL_COLUMN_ID_START, |column_id| {
                                column_id.saturating_add(1)
                            });
                        let column_index = metadata.add_virtual_column(
                            table_index,
                            source_column_name.to_string(),
                            source_column_id,
                            column_id,
                            column_name,
                            key_paths,
                            table_data_type,
                            is_try,
                        );
                        (column_id, column_index)
                    }
                };

                e.insert((column_id, column_index));
                (column_index, true)
            }
            btree_map::Entry::Occupied(e) => {
                let (_column_id, column_index) = e.get();
                (*column_index, false)
            }
        };

        let metadata = metadata.read();
        let table = metadata.table(table_index);

        let column = metadata.column(column_index);
        let column_binding = ColumnBindingBuilder::new(
            column.name(),
            column_index,
            Box::new(column.data_type()),
            Visibility::InVisible,
        )
        .database_name(Some(table.database().to_string()))
        .table_name(Some(table.name().to_string()))
        .table_index(Some(table_index))
        .build();

        // A virtual column reused from another bind context is new to this one,
        // but may already be visible here through that context's output columns.
        if is_new && !self.columns.iter().any(|c| c.index == column_index) {
            self.columns.push(column_binding.clone());
        }

        Some(column_binding)
    }

    pub fn column_set(&self) -> ColumnSet {
        self.columns.iter().map(|c| c.index).collect()
    }

    pub fn replace_expr_context(&mut self, new: ExprContext) -> ExprContext {
        let old = self.expr_context;
        self.expr_context = new;
        old
    }

    pub fn with_expr_context<R>(
        &mut self,
        new: ExprContext,
        f: impl FnOnce(&mut BindContext) -> R,
    ) -> R {
        let old = self.replace_expr_context(new);
        let result = f(self);
        self.expr_context = old;
        result
    }
}

fn internal_column_table_not_found(column_binding: &InternalColumnBinding) -> ErrorCode {
    match &column_binding.table_name {
        Some(table_name) => ErrorCode::SemanticError(format!(
            "Table `{table_name}` is not found in the bind context"
        )),
        None => ErrorCode::SemanticError(format!(
            "The table of the internal column `{}` is not found",
            column_binding.internal_column.column_name()
        )),
    }
}

impl Default for BindContext {
    fn default() -> Self {
        BindContext::new()
    }
}

pub fn apply_alias_for_columns(
    columns: &mut [ColumnBinding],
    alias: &TableAlias,
    name_resolution_ctx: &NameResolutionContext,
) -> Result<()> {
    for column in columns.iter_mut() {
        if !alias.keep_database_name {
            column.database_name = None;
        }
        column.table_name = Some(normalize_identifier(&alias.name, name_resolution_ctx).name);
    }

    if alias.columns.len() > columns.len() {
        return Err(ErrorCode::SemanticError(format!(
            "table has {} columns available but {} columns specified",
            columns.len(),
            alias.columns.len()
        ))
        .set_span(alias.name.span));
    }
    for (index, column_name) in alias
        .columns
        .iter()
        .map(|ident| normalize_identifier(ident, name_resolution_ctx).name)
        .enumerate()
    {
        columns[index].column_name = column_name;
    }
    Ok(())
}

/// Build a unique display name for a virtual column, encoding the optional pushdown cast so
/// that different cast targets on the same path never share a schema field name.
///
/// Examples:
/// - no cast: `data['user']`
/// - strict cast: `data['user']::String`
/// - try cast: `try_cast(data['user'] AS Int32)`
fn format_virtual_column_name(
    key_name: &str,
    target_cast: Option<&(TableDataType, bool)>,
) -> String {
    match target_cast {
        None => key_name.to_string(),
        Some((ty, is_try)) => {
            let target_type = ty.remove_nullable();
            if matches!(target_type, TableDataType::Variant) {
                key_name.to_string()
            } else if *is_try {
                format!("try_cast({} AS {})", key_name, target_type)
            } else {
                format!("{}::{}", key_name, target_type)
            }
        }
    }
}
