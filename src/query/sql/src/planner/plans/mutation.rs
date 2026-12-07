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

#[derive(Clone)]
pub struct Mutation {
    pub catalog_name: String,
    pub database_name: String,
    pub table_name: String,
    pub table_name_alias: Option<String>,
    pub bind_context: Box<BindContext>,
    pub required_columns: Box<ColumnSet>,
    pub metadata: MetadataRef,
    pub mutation_type: MutationType,
    pub matched_evaluators: Vec<MatchedEvaluator>,
    pub unmatched_evaluators: Vec<UnmatchedEvaluator>,
    pub target_table_index: usize,
    pub field_index_map: HashMap<FieldIndex, String>,
    pub strategy: MutationStrategy,
    pub distributed: bool,
    pub row_id_shuffle: bool,
    // when we use target table as build side or insert only, we will remove rowid columns.
    // also use for split
    pub row_id_index: Symbol,
    // an optimization:
    // if it's full_operation/mactehd only and we have only one update without condition here, we shouldn't run
    // evaluator, we can just do projection to get the right columns.But the limitation is below:
    // `update *`` or `update set t1.a = t2.a ...`, the right expr on the `=` must be only a column,
    // we don't support complex expressions.
    pub can_try_update_column_only: bool,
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
            .field(
                "can_try_update_column_only",
                &self.can_try_update_column_only,
            )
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
            && self.can_try_update_column_only == other.can_try_update_column_only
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
