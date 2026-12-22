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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::FieldIndex;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_pipeline::core::SharedLockGuard;

use crate::BindContext;
use crate::ColumnBinding;
use crate::ColumnEntry;
use crate::ColumnSet;
use crate::MetadataRef;
use crate::ScalarExpr;
use crate::Symbol;
use crate::binder::MutationStrategy;
use crate::binder::MutationType;
use crate::plans::Operator;
use crate::plans::PhysicalOperator;
use crate::plans::RelOp;

#[derive(Clone, Debug, PartialEq)]
pub struct UnmatchedEvaluator {
    pub source_schema: DataSchemaRef,
    pub condition: Option<ScalarExpr>,
    pub values: Vec<ScalarExpr>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MatchedEvaluator {
    pub condition: Option<ScalarExpr>,
    // table_schema.idx -> update_expression
    // Some => update
    // None => delete
    pub update: Option<HashMap<FieldIndex, ScalarExpr>>,
}

impl MatchedEvaluator {
    pub fn update_depends_on_other_rows(&self) -> bool {
        self.update
            .as_ref()
            .is_some_and(|u| u.values().any(|rhs| rhs.depends_on_other_rows()))
    }
}

/// Whether every matched clause has a row-local condition, so that the rows no clause takes can
/// be filtered out before the matched rows are processed.
pub fn all_matched_clauses_guarded(s: &MutationStrategy, evs: &[MatchedEvaluator]) -> bool {
    use MutationStrategy::*;
    let ok = matches!(s, MatchedOnly | MixedMatched);
    let multi = evs.len() > 1;
    ok && !evs.is_empty()
        && evs.iter().all(|e| {
            !e.update_depends_on_other_rows()
                && e.condition
                    .as_ref()
                    .is_some_and(|c| !c.depends_on_other_rows() && (!multi || c.is_deterministic()))
        })
}

/// Adds the columns the matched conditions read to `req` if the target columns among them are at
/// most 8 fixed-size scalars, cheap to read in the target scan to filter the rows early.
pub fn extend_required_eager_guard_columns(
    metadata: &MetadataRef,
    tid: usize,
    evs: &[MatchedEvaluator],
    req: &mut ColumnSet,
) {
    use DataType::*;
    let mut cols = BTreeSet::new();
    for c in evs.iter().filter_map(|e| e.condition.as_ref()) {
        c.collect_used_columns(&mut cols);
    }
    let (mut extra, mut ok, meta) = (0usize, true, metadata.read());
    for col in &cols {
        if !req.contains(col)
            && let ColumnEntry::BaseTableColumn(c) = meta.column(*col)
            && c.table_index == tid
        {
            extra += 1;
            let t = DataType::from(&c.data_type);
            let t = t.remove_nullable();
            ok &= matches!(t, Boolean | Number(_) | Date | Timestamp | Decimal(_));
        }
    }
    if ok && extra <= 8 {
        req.extend(cols);
    }
}

/// Rewrites each matched target block once, keeping the updated rows in their block. Set by
/// the binder when the setting `enable_mutation_in_place_update` is on and the mutation
/// qualifies; `None` selects the RowFetch-based path.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct InPlaceUpdate {
    /// The fields of `schema_with_stream()` that a matched clause assigns. An assignment of a
    /// value the field already holds is dropped from the clauses and is not in the set.
    pub update_set: BTreeSet<FieldIndex>,
    /// The fields of the cluster key that a matched clause may change: assigned fields, and
    /// stored computed fields that depend on one. A patched block in which one of them
    /// changes is sorted again and gets new cluster statistics.
    pub cluster_key_writes: BTreeSet<FieldIndex>,
    pub dedup: DedupMode,
}

/// How rows that match one target row more than once are handled.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DedupMode {
    /// Two updates, or an update and a delete, of one target row fail with error 1135. Two
    /// deletes count once.
    Error,
    /// `UPDATE ... FROM` with `error_on_nondeterministic_update = 0`: each of these source
    /// columns takes, per target row, the first non-NULL value among the matched rows, the
    /// same as the `any()` rewrite of the RowFetch-based path.
    AnyPerColumn { columns: Vec<Symbol> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceLazyTable {
    pub table_index: usize,
    pub row_id_index: Symbol,
    pub lazy_columns: ColumnSet,
}

#[derive(Clone)]
pub struct Mutation {
    pub catalog_name: String,
    pub database_name: String,
    pub table_name: String,
    pub bind_context: Box<BindContext>,
    pub required_columns: Box<ColumnSet>,
    pub metadata: MetadataRef,
    pub mutation_type: MutationType,
    pub matched_evaluators: Vec<MatchedEvaluator>,
    pub unmatched_evaluators: Vec<UnmatchedEvaluator>,
    pub target_table_index: usize,
    pub target_scan_id: usize,
    pub target_field_symbols: BTreeMap<FieldIndex, Symbol>,
    pub strategy: MutationStrategy,
    pub distributed: bool,
    pub row_id_shuffle: bool,
    // when we use target table as build side or insert only, we will remove rowid columns.
    // also use for split
    pub row_id_index: Symbol,
    /// Eligible MERGE source Fuse tables whose payload columns are fetched lazily via RowFetch
    /// after the join (and matched guard filter), keeping only `_row_id` and join/guard columns
    /// through the join build and shuffle.
    pub source_lazy_tables: Vec<SourceLazyTable>,
    pub lock_guard: Option<SharedLockGuard>,
    // When the filter is always false, do nothing.
    pub no_effect: bool,

    // MutationStrategy::Direct related variables.
    pub predicate_column_index: Option<Symbol>,
    pub direct_filter: Vec<ScalarExpr>,
    pub truncate_table: bool,
    /// Present only for a MATERIALIZE TTL deletion. Rechecked after commit conflicts.
    pub expected_ttl: Option<String>,
    pub in_place: Option<InPlaceUpdate>,
}

impl std::fmt::Debug for Mutation {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("Mutation")
            .field("catalog", &self.catalog_name)
            .field("database", &self.database_name)
            .field("table", &self.table_name)
            .field("matched", &self.matched_evaluators)
            .field("unmatched", &self.unmatched_evaluators)
            .field("distributed", &self.distributed)
            .field("in_place", &self.in_place)
            .finish()
    }
}

pub const INSERT_NAME: &str = "number of rows inserted";
pub const UPDATE_NAME: &str = "number of rows updated";
pub const DELETE_NAME: &str = "number of rows deleted";

impl Mutation {
    // The order of output should be (insert, update, delete), this is
    // consistent with snowflake.
    fn mutation_operations(&self) -> (bool, bool, bool) {
        let insert = matches!(self.strategy, MutationStrategy::MixedMatched)
            || matches!(self.strategy, MutationStrategy::NotMatchedOnly);
        let mut update = false;
        let mut delete = false;
        for evaluator in &self.matched_evaluators {
            if evaluator.update.is_none() {
                delete = true
            } else {
                update = true
            }
        }
        (insert, update, delete)
    }

    fn mutation_table_schema(&self) -> Result<DataSchemaRef> {
        let (insert, update, delete) = self.mutation_operations();

        let fields = [
            (
                DataField::new(INSERT_NAME, DataType::Number(NumberDataType::UInt64)),
                insert,
            ),
            (
                DataField::new(UPDATE_NAME, DataType::Number(NumberDataType::UInt64)),
                update,
            ),
            (
                DataField::new(DELETE_NAME, DataType::Number(NumberDataType::UInt64)),
                delete,
            ),
        ];

        // Filter and collect the fields to include in the schema, only
        // fields with a corresponding true value in the mutation states
        // are included.
        let schema_fields: Vec<DataField> = fields
            .iter()
            .filter_map(
                |(field, include)| {
                    if *include { Some(field.clone()) } else { None }
                },
            )
            .collect();

        // Check if any fields are included, if none, return an error,
        // otherwise, return the schema.
        if schema_fields.is_empty() {
            Err(ErrorCode::BadArguments(
                "At least one matched or unmatched clause for merge into",
            ))
        } else {
            Ok(DataSchemaRefExt::create(schema_fields))
        }
    }

    pub fn schema(&self) -> DataSchemaRef {
        self.mutation_table_schema().unwrap()
    }

    /// Finds the `ColumnBinding` of top-level target column `field_name` (from `table.schema()` or
    /// `schema_with_stream()`), matching its physical `Metadata` entry so a table column-alias list
    /// such as `t AS d(b, a)` cannot confuse or hide the stored column.
    pub fn target_column_binding(&self, field_name: &str) -> Option<&ColumnBinding> {
        let meta = self.metadata.read();
        self.bind_context.columns.iter().find(|binding| {
            matches!(
                meta.column(binding.index),
                ColumnEntry::BaseTableColumn(col)
                    if col.table_index == self.target_table_index
                        && col.path_indices.is_none()
                        && col.column_name == field_name
            )
        })
    }

    /// Replaces non-target columns in `required_columns` with those referenced by the
    /// current mutation clauses, preserving target table columns already required and
    /// deferring `source_lazy_tables` payload columns in favor of their `_row_id`.
    pub fn refresh_clause_required_columns(&mut self) {
        debug_assert_ne!(self.strategy, MutationStrategy::Direct);
        let metadata = self.metadata.read();
        let is_target_col =
            |col| metadata.column(col).table_index() == Some(self.target_table_index);
        self.required_columns.retain(|&col| is_target_col(col));

        let mut clause_used = ColumnSet::new();
        for evaluator in &self.matched_evaluators {
            if let Some(condition) = &evaluator.condition {
                condition.collect_used_columns(&mut clause_used);
            }
            if let Some(update) = &evaluator.update {
                for expr in update.values() {
                    expr.collect_used_columns(&mut clause_used);
                }
            }
        }
        for evaluator in &self.unmatched_evaluators {
            if let Some(condition) = &evaluator.condition {
                condition.collect_used_columns(&mut clause_used);
            }
            for expr in &evaluator.values {
                expr.collect_used_columns(&mut clause_used);
            }
        }

        let mut all_source_lazy = ColumnSet::new();
        self.source_lazy_tables.retain_mut(|src| {
            src.lazy_columns.retain(|col| clause_used.contains(col));
            if src.lazy_columns.is_empty() {
                return false;
            }
            all_source_lazy.extend(src.lazy_columns.iter().copied());
            true
        });

        self.required_columns.extend(
            clause_used
                .into_iter()
                .filter(|&col| !is_target_col(col) && !all_source_lazy.contains(&col)),
        );
        for src in &self.source_lazy_tables {
            self.required_columns.insert(src.row_id_index);
        }
    }
}

impl Eq for Mutation {}

impl PartialEq for Mutation {
    fn eq(&self, other: &Self) -> bool {
        self.catalog_name == other.catalog_name
            && self.database_name == other.database_name
            && self.table_name == other.table_name
            && self.matched_evaluators == other.matched_evaluators
            && self.unmatched_evaluators == other.unmatched_evaluators
            && self.distributed == other.distributed
            && self.in_place == other.in_place
    }
}

impl std::hash::Hash for Mutation {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.row_id_index.hash(state);
        self.in_place.hash(state);
    }
}

impl Operator for Mutation {
    fn rel_op(&self) -> RelOp {
        RelOp::MergeInto
    }
}

impl PhysicalOperator for Mutation {}
