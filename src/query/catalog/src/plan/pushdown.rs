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
use std::collections::HashSet;
use std::fmt::Debug;

use databend_common_ast::ast::SampleConfig;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataSchema;
use databend_common_expression::Expr;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::RemoteExpr;
use databend_common_expression::SEARCH_MATCHED_COL_NAME;
use databend_common_expression::SEARCH_SCORE_COL_NAME;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::VECTOR_SCORE_COL_NAME;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::DataType;
use databend_common_expression::types::F32;
use databend_common_expression::types::NumberDataType;
use databend_storages_common_table_meta::meta::supported_stat_type;
use databend_storages_common_table_meta::table::ChangeType;
use jsonb::keypath::OwnedKeyPaths;

use crate::plan::InternalColumn;
use crate::plan::InternalColumnType;
use crate::plan::Projection;

/// Information of Virtual Columns.
///
/// Generated from the source column by the paths.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct VirtualColumnInfo {
    /// The source column ids of virtual columns.
    /// If the virtual columns are not generated,
    /// we can read data from source column to generate them.
    pub source_column_ids: HashSet<u32>,
    /// Source column ids that may be skipped when all virtual columns derived
    /// from them are served by the virtual column file. Source columns that the
    /// scan outputs or uses in prewhere are excluded, since their own values
    /// are required.
    #[serde(default)]
    pub ignorable_source_column_ids: HashSet<u32>,
    /// The virtual column fields info.
    pub virtual_column_fields: Vec<VirtualColumnField>,
}

/// The virtual column field info.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct VirtualColumnField {
    /// The source column id.
    pub source_column_id: u32,
    /// The source column name.
    pub source_name: String,
    /// Query-time temporary column id. This is not a persisted segment-local
    /// virtual column id; each segment may assign a different real column id
    /// for the same path, so readers must map this id through the segment schema.
    pub query_column_id: u32,
    /// Full query field name using bracket path notation.
    pub name: String,
    /// Paths to generate virtual column from source column.
    pub key_paths: OwnedKeyPaths,
    /// Virtual column data type (the type requested by the user).
    /// Stored virtual columns may use a different concrete type, the reader casts to this type.
    pub data_type: Box<TableDataType>,
    /// Whether the cast follows `try_cast` semantics (NULL on failure).
    pub is_try: bool,
    /// When `true`, every consumer reads only this field's SQL NULL validity (`is_not_null` /
    /// `is_null`), so the sidecar reader can omit JSONB `Variant` re-encoding.
    #[serde(default)]
    pub null_only: bool,
}

/// Query-time identity of a virtual column referenced by a pushed-down filter
/// or ordering expression. It bridges the query column id to the persisted
/// source-column/canonical-path identity used to locate segment-local stats.
#[derive(Clone, Debug)]
pub struct VirtualPredicateRef {
    /// Unique internal query/pipeline field name used by expression column references.
    pub name: String,
    /// Id of the authoritative source Variant column.
    pub source_column_id: u32,
    /// Query-time temporary column id used by runtime filters and readers.
    pub query_column_id: u32,
    /// Compact canonical JSON path relative to the source column.
    pub encoded_path: String,
}

/// Information about prewhere optimization.
///
/// Prewhere steps:
///
/// 1. Read columns by `prewhere_columns`.
/// 2. Filter data by `filter`.
/// 3. Read columns by `remain_columns`.
/// 4. If virtual columns are required, generate them from the source columns.
/// 5. Combine columns from step 1 and step 4, and prune columns to be `output_columns`.
///
/// **NOTE: the [`Projection`] is to be applied for the [`TableSchema`] of the data source.**
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PrewhereInfo {
    /// columns to be output by prewhere scan
    /// After building [`crate::plan::DataSourcePlan`],
    /// we can get the output schema after projection by `output_columns` from the plan directly.
    pub output_columns: Projection,
    /// columns of prewhere reading stage.
    pub prewhere_columns: Projection,
    /// columns of remain reading stage.
    pub remain_columns: Projection,
    /// filter for prewhere
    /// Assumption: expression's data type must be `DataType::Boolean`.
    pub filter: RemoteExpr<String>,
    /// Optional prewhere virtual column ids
    pub virtual_column_ids: Option<Vec<u32>>,
}

/// Inverted index option for additional search functions configuration.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct InvertedIndexOption {
    /// Fuzzy query match terms within Levenshtein distance
    /// https://en.wikipedia.org/wiki/Levenshtein_distance
    /// For example: if fuzziness is 1, and query text if `fox`,
    /// the term `box` will be matched.
    pub fuzziness: Option<u8>,
    /// Operator: true is AND, false is OR, default is OR.
    /// For example: query text `happy tax payer` is equals to `happy OR tax OR payer`,
    /// but if operator is true, it will equals to `happy AND tax AND payer`.
    pub operator: bool,
    /// Parse a query leniently, ignore invalid query, default is false.
    pub lenient: bool,
}

/// Information about inverted index.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct InvertedIndexInfo {
    /// The index name.
    pub index_name: String,
    /// The index version.
    pub index_version: String,
    /// The index options: tokenizer, filters, etc.
    pub index_options: BTreeMap<String, String>,
    /// The index schema.
    pub index_schema: DataSchema,
    /// The query field names and optional boost value,
    /// if boost is set, the score for the field is multiplied by the boost value.
    /// For example, if set `title^5.0, description^2.0`,
    /// it means that the score for `title` field is multiplied by 5.0,
    /// and the score for `description` field is multiplied by 2.0.
    pub query_fields: Vec<(String, Option<F32>)>,
    /// The search query text with query syntax.
    pub query_text: String,
    /// Whether search with score function.
    pub has_score: bool,
    /// Optional search configuration option, like fuzziness, lenient, ..
    pub inverted_index_option: Option<InvertedIndexOption>,
}

/// Information about vector index.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct VectorIndexInfo {
    /// The index name.
    pub index_name: String,
    /// The index version.
    pub index_version: String,
    /// The index options: m, ef_construct, ..
    pub index_options: BTreeMap<String, String>,
    /// The column id of vector column.
    pub column_id: ColumnId,
    /// The distance function name: l1_distance, l2_distance, cosine_distance, ..
    pub func_name: String,
    /// The query vector value.
    pub query_values: Vec<F32>,
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReadPartitionsPruningMode {
    #[default]
    Normal,
    Lightweight,
}

/// Extras is a wrapper for push down items.
#[derive(serde::Serialize, serde::Deserialize, Clone, Default, Debug, PartialEq, Eq)]
pub struct PushDownInfo {
    /// Optional column indices to use as a projection.
    /// It represents the columns to be read from the source.
    pub projection: Option<Projection>,
    /// Optional column indices as output by the scan, only used when having virtual columns.
    /// The difference with `projection` is the removal of the source columns
    /// which were only used to generate virtual columns.
    pub output_columns: Option<Projection>,
    /// Optional filter and reverse filter expression plan
    /// Assumption: expression's data type must be `DataType::Boolean`.
    pub filters: Option<Filters>,
    pub is_deterministic: bool,
    /// Optional prewhere information used for prewhere optimization.
    pub prewhere: Option<PrewhereInfo>,
    /// Optional limit to skip read.
    pub limit: Option<usize>,
    /// Optional order_by expression plan, asc, null_first.
    pub order_by: Vec<(RemoteExpr<String>, bool, bool)>,
    /// Optional virtual columns
    pub virtual_column: Option<VirtualColumnInfo>,
    /// If lazy materialization is enabled in this query.
    pub lazy_materialization: bool,
    /// Identifies the type of data change we are looking for
    pub change_type: Option<ChangeType>,
    /// Optional inverted index
    pub inverted_index: Option<InvertedIndexInfo>,
    /// Optional vector index
    pub vector_index: Option<VectorIndexInfo>,
    /// Used by table sample
    pub sample: Option<SampleConfig>,
    /// Controls how much pruning work a storage should do while collecting partitions.
    #[serde(default)]
    pub read_partitions_pruning_mode: ReadPartitionsPruningMode,
    /// Optional secure filters from Row Access Policy, kept separate for display redaction.
    #[serde(default)]
    pub secure_filters: Option<Filters>,
    /// The `String` columns of which the scan reads only the byte lengths of the values: what
    /// reads them above the scan reads nothing but their lengths (`octet_length`, comparisons
    /// with `''`). The scan outputs them as strings of NUL bytes of those lengths.
    #[serde(default)]
    pub length_only_columns: Vec<String>,
}

impl PushDownInfo {
    pub fn virtual_predicate_refs(
        &self,
        filter_expr: Option<&Expr<String>>,
    ) -> Vec<VirtualPredicateRef> {
        let Some(virtual_column) = &self.virtual_column else {
            return Vec::new();
        };
        let mut referenced_columns = filter_expr.map(Expr::column_refs).unwrap_or_default();
        for (expr, _, _) in &self.order_by {
            referenced_columns.extend(expr.column_refs());
        }
        virtual_column
            .virtual_column_fields
            .iter()
            .filter(|field| referenced_columns.contains_key(&field.name))
            .map(|field| VirtualPredicateRef {
                name: field.name.clone(),
                source_column_id: field.source_column_id,
                query_column_id: field.query_column_id,
                encoded_path: field.key_paths.to_canonical_path(),
            })
            .collect()
    }

    /// Return the typed virtual column used by a single-column `ORDER BY ... LIMIT`.
    /// The ORDER BY column reference name and logical type must exactly match the
    /// query-time virtual field identity.
    pub fn order_by_virtual_column(&self) -> Option<&VirtualColumnField> {
        self.limit?;
        let [(RemoteExpr::ColumnRef { id, data_type, .. }, _, _)] = self.order_by.as_slice() else {
            return None;
        };
        if !supported_stat_type(data_type) {
            return None;
        }

        self.virtual_column
            .as_ref()?
            .virtual_column_fields
            .iter()
            .find(|field| {
                field.name.as_str() == id.as_str()
                    && DataType::from(field.data_type.as_ref()) == *data_type
            })
    }

    pub fn add_internal_column_dependencies<'a>(
        &mut self,
        schema: &TableSchema,
        internal_columns: impl Iterator<Item = &'a InternalColumn>,
    ) -> Result<()> {
        let dependency_ids = internal_columns
            .flat_map(InternalColumn::dependencies)
            .copied()
            .collect::<BTreeSet<_>>();
        if dependency_ids.is_empty() {
            return Ok(());
        }

        let mut dependency_indices = Vec::with_capacity(dependency_ids.len());
        for column_id in dependency_ids {
            let field = schema.field_of_column_id(column_id)?;
            dependency_indices.push(schema.index_of(field.name())?);
        }
        dependency_indices.sort_unstable();
        let dependencies = Projection::Columns(dependency_indices);

        if let Some(projection) = &mut self.projection {
            projection.merge(&dependencies);
        }
        if let Some(output_columns) = &mut self.output_columns {
            output_columns.merge(&dependencies);
        }
        if let Some(prewhere) = &mut self.prewhere {
            prewhere.output_columns.merge(&dependencies);
            prewhere
                .remain_columns
                .merge(&dependencies.difference(&prewhere.prewhere_columns));
        }
        Ok(())
    }

    /// Number of candidates to collect per FTS index for an exact score TopK.
    ///
    /// The planner's limit includes OFFSET. Keeping that many documents from every
    /// block preserves the global TopK, provided no later predicate can remove a
    /// candidate. Do not use a generic scan limit here: ascending scores, additional
    /// sort keys, prewhere, security filters and sampling need the full match set.
    /// The global ORDER BY and LIMIT must still run over the collected candidates.
    ///
    /// Eligibility is a subset of the score TopN block pruning in `TopNPruner`, which
    /// already assumes the best `limit` matched rows are sufficient. Truncated per-block
    /// score lists only raise its lower bound, so its pruning stays valid. Tied scores
    /// beyond the K-th candidate of a block are dropped; `ORDER BY score()` alone does
    /// not define their order, and a secondary sort key disables the pushdown.
    /// `IndexPredicateChecker` lets the planner push the limit for `score()` predicates
    /// too, so `filter_only_use_index` is the guard against residual filters here.
    pub fn inverted_index_top_k(&self) -> Option<usize> {
        let index = self.inverted_index.as_ref()?;
        let limit = self.limit.filter(|limit| *limit > 0)?;
        if !index.has_score
            || !self.is_deterministic
            || !self.filter_only_use_index()
            || self.prewhere.is_some()
            || self.secure_filters.is_some()
            || self.sample.is_some()
            || self.vector_index.is_some()
            || self.change_type.is_some()
        {
            return None;
        }

        match self.order_by.as_slice() {
            [(RemoteExpr::ColumnRef { id, data_type, .. }, false, _)]
                if id == SEARCH_SCORE_COL_NAME
                    && *data_type == DataType::Number(NumberDataType::Float32) =>
            {
                Some(limit)
            }
            _ => None,
        }
    }

    /// Score column whose index matches may stand in for the scan's output: the
    /// one index of the scan restricts it to the rows it found, and nothing else
    /// filters or rewrites them. Each block must still have `rows_only` matches
    /// with a score per row. Unlike `index_top_k_score`, this does not need the
    /// index to cut its matches to a Top-K: an FTS search without one (as for
    /// `ORDER BY score() ASC`) returns every match of the block.
    pub fn covering_index_score(&self) -> Option<InternalColumnType> {
        if self.prewhere.is_some()
            || self.secure_filters.is_some()
            || self.sample.is_some()
            || self.change_type.is_some()
        {
            return None;
        }
        match (&self.inverted_index, &self.vector_index) {
            (Some(_), None) if self.filter_only_use_index() => {
                Some(InternalColumnType::SearchScore)
            }
            (None, Some(_)) if self.filters.is_none() => Some(InternalColumnType::VectorScore),
            _ => None,
        }
    }

    /// Score column a zero-column scan may read from a pruned block: a covering
    /// index whose pruning also kept only its Top-K rows. The reader must still
    /// check that this particular block contains *all* output rows.
    pub fn index_top_k_score(&self) -> Option<InternalColumnType> {
        let key = self.covering_index_score()?;
        let top_k = match key {
            InternalColumnType::SearchScore => self.inverted_index_top_k(),
            InternalColumnType::VectorScore => self.vector_index_top_k(),
            _ => None,
        };
        top_k.map(|_| key)
    }

    /// The vector counterpart of `inverted_index_top_k`: a nearest-neighbour TopN
    /// ordered by the vector score alone, with nothing else restricting the scan.
    /// Farthest rows (`DESC`) are not covered: every row is scored, so the pruned
    /// candidates are not all the rows a block would output.
    pub fn vector_index_top_k(&self) -> Option<usize> {
        self.vector_index.as_ref()?;
        let limit = self.limit.filter(|limit| *limit > 0)?;
        if self.inverted_index.is_some()
            || self.filters.is_some()
            || self.prewhere.is_some()
            || self.secure_filters.is_some()
            || self.sample.is_some()
            || self.change_type.is_some()
        {
            return None;
        }

        match self.order_by.as_slice() {
            [(RemoteExpr::ColumnRef { id, .. }, true, _)] if id == VECTOR_SCORE_COL_NAME => {
                Some(limit)
            }
            _ => None,
        }
    }

    pub fn filter_only_use_index(&self) -> bool {
        let allow_search = self.inverted_index.is_some();
        if !allow_search {
            return false;
        }
        if let Some(filters) = &self.filters {
            remote_expr_only_uses_index_columns(&filters.filter)
        } else {
            false
        }
    }

    /// Whether the pushed down filter rejects every row the inverted index did
    /// not match: the match is the filter, or one of its top level conjuncts.
    ///
    /// Only then may a pruner drop the rows without a match, as whole blocks or
    /// as the granules of a block. In `id = 1 OR match(..)` or `NOT match(..)`
    /// those rows can still pass the filter. Without a pushed down filter, the
    /// filter stays above another operator (a join, a window, a limit) that has
    /// to see every row.
    pub fn filter_requires_index_match(&self) -> bool {
        if self.inverted_index.is_none() {
            return false;
        }
        match &self.filters {
            Some(filters) => remote_expr_requires_index_match(&filters.filter),
            None => false,
        }
    }

    pub fn has_secure_filters(&self) -> bool {
        self.secure_filters.is_some()
    }

    pub fn effective_filters(&self, fn_registry: &FunctionRegistry) -> Option<Filters> {
        match (&self.filters, &self.secure_filters) {
            (Some(f), Some(sf)) => {
                let a = f.filter.as_expr(fn_registry);
                let b = sf.filter.as_expr(fn_registry);
                let combined = check_function(None, "and_filters", &[], vec![a, b], fn_registry)
                    .expect("and_filters must be valid");

                let inv_a = f.inverted_filter.as_expr(fn_registry);
                let inv_b = sf.inverted_filter.as_expr(fn_registry);
                let combined_inv = check_function(None, "or", &[], vec![inv_a, inv_b], fn_registry)
                    .expect("or must be valid");

                Some(Filters {
                    filter: combined.as_remote_expr(),
                    inverted_filter: combined_inv.as_remote_expr(),
                })
            }
            (Some(f), None) => Some(f.clone()),
            (None, Some(sf)) => Some(sf.clone()),
            (None, None) => None,
        }
    }
}

fn remote_expr_only_uses_index_columns(expr: &RemoteExpr<String>) -> bool {
    // @TODO support other inverted index filter expr, like score() > 1.0
    if let RemoteExpr::ColumnRef { id, .. } = expr {
        if id == SEARCH_MATCHED_COL_NAME {
            return true;
        }
    }
    false
}

/// Whether `expr` is the index match, or a conjunction with the index match as
/// one of its conjuncts. Any other use of the match, such as `match(..) = true`,
/// is not recognized: the unmatched rows are then read, which is always correct.
fn remote_expr_requires_index_match(expr: &RemoteExpr<String>) -> bool {
    let mut conjuncts = vec![expr];
    while let Some(conjunct) = conjuncts.pop() {
        match conjunct {
            RemoteExpr::ColumnRef { id, .. } if id == SEARCH_MATCHED_COL_NAME => return true,
            RemoteExpr::FunctionCall { id, args, .. }
                if matches!(id.name().as_ref(), "and" | "and_filters") =>
            {
                conjuncts.extend(args);
            }
            _ => {}
        }
    }
    false
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
pub struct Filters {
    pub filter: RemoteExpr<String>,
    pub inverted_filter: RemoteExpr<String>,
}

/// TopK is a wrapper for topk push down items.
/// We only take the first column in order_by as the topk column.
#[derive(Debug, Clone)]
pub struct TopK {
    pub limit: usize,
    /// Record the leaf field of the topk column.
    /// - The `name` of `field` will be used to track column in the read block.
    /// - The `column_id` of `field` will be used to retrieve column stats from block meta
    ///   (only used for fuse engine, for parquet table, we will use `leaf_id`).
    pub field: TableField,
    pub asc: bool,
    /// The index in `table_schema.leaf_fields()`.
    /// It's only used for external parquet files reading.
    pub leaf_id: usize,
}

impl TopK {
    fn support_type(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Number(_)
                | DataType::Date
                | DataType::Timestamp
                | DataType::String
                | DataType::Decimal(_)
        )
    }
}

pub const TOPK_PUSHDOWN_THRESHOLD: usize = 1000;

impl PushDownInfo {
    pub fn top_k(&self, schema: &TableSchema) -> Option<TopK> {
        if !self.order_by.is_empty() && self.limit.is_some() {
            let order = &self.order_by[0];
            let limit = self.limit.unwrap();

            if limit > TOPK_PUSHDOWN_THRESHOLD {
                return None;
            }

            if let RemoteExpr::<String>::ColumnRef { id, data_type, .. } = &order.0 {
                // TODO: support sub column of nested type.
                if !TopK::support_type(data_type) {
                    return None;
                }
                let leaf_fields = schema.leaf_fields();
                leaf_fields
                    .iter()
                    .enumerate()
                    .find(|&(_, p)| p.name() == id)
                    .map(|(leaf_id, f)| TopK {
                        limit: self.limit.unwrap(),
                        field: f.clone(),
                        asc: order.1,
                        leaf_id,
                    })
            } else {
                None
            }
        } else {
            None
        }
    }

    pub fn prewhere_of_push_downs(push_downs: Option<&PushDownInfo>) -> Option<PrewhereInfo> {
        if let Some(PushDownInfo { prewhere, .. }) = push_downs {
            prewhere.clone()
        } else {
            None
        }
    }

    pub fn projection_of_push_downs(
        schema: &TableSchema,
        push_downs: Option<&PushDownInfo>,
    ) -> Projection {
        if let Some(PushDownInfo {
            projection: Some(prj),
            ..
        }) = push_downs
        {
            prj.clone()
        } else {
            let indices = (0..schema.fields().len()).collect::<Vec<usize>>();
            Projection::Columns(indices)
        }
    }

    pub fn virtual_columns_of_push_downs(
        push_downs: &Option<PushDownInfo>,
    ) -> Option<VirtualColumnInfo> {
        if let Some(PushDownInfo { virtual_column, .. }) = push_downs {
            virtual_column.clone()
        } else {
            None
        }
    }
}
