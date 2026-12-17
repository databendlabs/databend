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

use std::borrow::Borrow;
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::OnceLock;

use databend_common_catalog::table_context::TableContext;
use databend_common_expression::ColumnId;
use databend_common_expression::Scalar;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_sql::DefaultExprBinder;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::repeated_sum_statistics;
use databend_storages_common_table_meta::meta::sum_statistics_type;
use databend_storages_common_table_meta::meta::supported_stat_type;
use log::warn;

use crate::statistics::reducers::reduce_column_statistics;
use crate::statistics::scalar_min_max;

/// The default of a leaf column, its type, and whether its statistics keep a sum.
type ColumnDefault = (Scalar, DataType, bool);

/// The default values of the leaf columns of a table schema, which give the column
/// statistics of the rows that do not store a column: a block written before ADD COLUMN
/// reads the column as its default value.
///
/// Statistics are completed only where the column is proven not stored. A block proves
/// it when it has neither statistics nor metadata of the column. A summary alone proves
/// nothing: it also lacks a column when a block stores the column without statistics,
/// as some older versions wrote them. So a segment summary is completed from the blocks
/// of the segment, by the writer of the segment and by ANALYZE for the snapshot summary,
/// and ADD COLUMN completes the snapshot summary once, when it creates the column.
///
/// Holds the leaf columns of a stored field whose type has statistics and whose missing value
/// is the same in every session: an initial default, or a default literal, see
/// `DefaultExprBinder::get_session_independent_missing_scalar`. A change of the default keeps
/// the value these rows read as the initial default (`do_set_data_type` in
/// `interpreter_table_modify_column.rs`), so their statistics stay valid. A timestamp stored
/// without an offset before #21319 is read in the reader's session time zone, so it cannot
/// contribute to shared statistics.
#[derive(Default)]
pub struct ColumnDefaults {
    /// The leaf columns of the stored fields whose type has statistics: the columns a
    /// summary can lack, known without binding the defaults.
    columns: Vec<ColumnId>,
    /// Bound when a summary first lacks one of `columns`: most summaries lack none.
    values: OnceLock<HashMap<ColumnId, ColumnDefault>>,
    source: Option<(Arc<dyn TableContext>, TableSchemaRef)>,
}

impl ColumnDefaults {
    pub fn new(ctx: Arc<dyn TableContext>, schema: TableSchemaRef) -> Self {
        let computed = schema
            .fields()
            .iter()
            .filter(|field| field.computed_expr().is_some())
            .flat_map(|field| field.leaf_column_ids())
            .collect::<HashSet<_>>();
        let columns = schema
            .leaf_fields()
            .into_iter()
            .filter(|field| !computed.contains(&field.column_id()))
            .filter(|field| supported_stat_type(&DataType::from(field.data_type())))
            .map(|field| field.column_id())
            .collect();
        Self {
            columns,
            values: OnceLock::new(),
            source: Some((ctx, schema)),
        }
    }

    /// The defaults of the fields that `wanted` keeps: the default expressions of the other
    /// fields are not bound. ADD COLUMN needs those of the new field only.
    pub fn of_fields(
        ctx: Arc<dyn TableContext>,
        schema: &TableSchema,
        wanted: impl Fn(&TableField) -> bool,
    ) -> Self {
        let values = Self::bind(ctx, schema, wanted);
        Self {
            columns: values.keys().copied().collect(),
            values: OnceLock::from(values),
            source: None,
        }
    }

    fn values(&self) -> &HashMap<ColumnId, ColumnDefault> {
        self.values.get_or_init(|| match &self.source {
            Some((ctx, schema)) => Self::bind(ctx.clone(), schema, |_| true),
            None => HashMap::new(),
        })
    }

    fn bind(
        ctx: Arc<dyn TableContext>,
        schema: &TableSchema,
        wanted: impl Fn(&TableField) -> bool,
    ) -> HashMap<ColumnId, ColumnDefault> {
        // Bound only for the fields with a default expression, most fields have none.
        let mut binder = None;
        let mut field_defaults = Vec::with_capacity(schema.num_fields());
        let mut skipped = HashSet::new();
        for field in schema.fields() {
            let value = if !wanted(field) || field.computed_expr().is_some() {
                None
            } else if field.default_expr().is_some()
                || schema.initial_default(field.column_id).is_some()
            {
                match binder.get_or_insert_with(|| DefaultExprBinder::try_new(ctx.clone())) {
                    Ok(binder) => binder
                        .get_session_independent_missing_scalar(schema, field)
                        .ok()
                        .flatten(),
                    Err(_) => None,
                }
            } else {
                Some(Scalar::default_value(&DataType::from(field.data_type())))
            };
            field_defaults.push(value.unwrap_or_else(|| {
                skipped.extend(field.leaf_column_ids());
                Scalar::default_value(&DataType::from(field.data_type()))
            }));
        }
        if let Some(Err(e)) = &binder {
            warn!("no column defaults from default expressions for statistics: {e}");
        }
        let leaf_types = schema
            .leaf_fields()
            .into_iter()
            .map(|field| (field.column_id(), DataType::from(field.data_type())))
            .collect::<HashMap<_, _>>();
        // Only top-level columns keep a sum, see `column_sums`.
        let summed = schema
            .fields()
            .iter()
            .filter(|field| sum_statistics_type(&DataType::from(field.data_type())).is_some())
            .map(|field| field.column_id)
            .collect::<HashSet<_>>();
        schema
            .field_leaf_default_values(&field_defaults)
            .into_iter()
            .filter(|(id, _)| !skipped.contains(id))
            .filter_map(|(id, value)| {
                let data_type = leaf_types.get(&id)?;
                supported_stat_type(data_type)
                    .then(|| (id, (value, data_type.clone(), summed.contains(&id))))
            })
            .collect()
    }

    /// The statistics of `rows` rows that read `column_id` as its default. Their size
    /// is 0: the rows store nothing of the column, and a size not proportional to the
    /// rows would make a summary and the sum of its parts differ.
    fn stats(&self, column_id: &ColumnId, rows: u64) -> Option<ColumnStatistics> {
        let (value, data_type, summed) = self.values().get(column_id)?;
        let (min, max) = scalar_min_max(data_type, value.clone())?;
        let (null_count, distinct_of_values) = if value.is_null() { (rows, 0) } else { (0, 1) };
        let sum = (*summed)
            .then(|| repeated_sum_statistics(value.as_ref(), rows as usize, data_type))
            .flatten();
        Some(ColumnStatistics::new(min, max, null_count, 0, Some(distinct_of_values)).with_sum(sum))
    }

    fn block_column_stats(
        &self,
        block: &BlockMeta,
        column_id: &ColumnId,
    ) -> Option<ColumnStatistics> {
        match block.col_stats.get(column_id) {
            Some(stats) => Some(stats.clone()),
            None if block.column_meta(column_id).is_none() => {
                self.stats(column_id, block.row_count)
            }
            None => None,
        }
    }

    /// Whether `summary` lacks no column that a default can complete, such as an array
    /// with no default for its leaves. Binds the defaults only if the summary lacks one
    /// of `columns`.
    pub fn is_complete(&self, summary: &Statistics) -> bool {
        summary.row_count == 0
            || (self.columns.iter())
                .filter(|id| !summary.col_stats.contains_key(id))
                .all(|id| !self.values().contains_key(id))
    }

    /// The summary of a segment of `blocks`, with the statistics of a column it lacks
    /// reduced from the blocks when each block has them or does not store the column.
    /// A column that a block stores without statistics stays unknown.
    pub fn segment_summary<'a, T: Borrow<BlockMeta>>(
        &self,
        summary: &'a Statistics,
        blocks: &[T],
    ) -> Cow<'a, Statistics> {
        let mut completed = Cow::Borrowed(summary);
        if blocks.is_empty() || self.is_complete(summary) {
            return completed;
        }
        for id in self.values().keys() {
            if summary.col_stats.contains_key(id) {
                continue;
            }
            let stats = blocks
                .iter()
                .map(|block| self.block_column_stats(block.borrow(), id))
                .collect::<Option<Vec<_>>>();
            if let Some(stats) = stats {
                completed
                    .to_mut()
                    .col_stats
                    .insert(*id, reduce_column_statistics(&stats));
            }
        }
        completed
    }

    /// Gives every row of `summary` the default of each column held. Only true when ADD
    /// COLUMN creates the columns (see [`Self::of_fields`]): no row stores them, as column
    /// ids are never reused.
    pub fn complete_new_columns(&self, summary: &mut Statistics) {
        if summary.row_count == 0 {
            return;
        }
        for id in self.values().keys() {
            if let Some(stats) = self.stats(id, summary.row_count) {
                summary.col_stats.insert(*id, stats);
            }
        }
    }
}
