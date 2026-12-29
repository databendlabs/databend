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

use std::sync::Arc;
use std::sync::LazyLock;

use arrow_array::RecordBatch;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TopKSorter;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_functions::local::LocalFunction;
use databend_common_functions::local_fn;
use databend_common_metrics::storage::metrics_inc_omit_filter_rowgroups;
use databend_common_metrics::storage::metrics_inc_omit_filter_rows;
use databend_common_storage::OperatorRegistry;
use futures::StreamExt;
use futures::future::try_join_all;
use opendal::Operator;
use opendal::Reader;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::arrow::arrow_reader::RowSelector;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::SchemaDescPtr;

use super::row_group_read::ReadStage;
use super::row_group_read::RowGroupRead;
use crate::DeleteType;
use crate::ParquetFileReader;
use crate::ParquetReaderBuilder;
use crate::ParquetSourceType;
use crate::parquet_part::DeleteTask;
use crate::parquet_reader::policy::POLICY_PREDICATE_ONLY;
use crate::parquet_reader::policy::PolicyBuilders;
use crate::parquet_reader::policy::PolicyType;
use crate::parquet_reader::predicate::ParquetPredicate;
use crate::parquet_reader::predicate::build_predicate;
use crate::parquet_reader::row_group::InMemoryRowGroup;
use crate::partition::ParquetRowGroupPart;
use crate::read_schema::ParquetSchemaResolver;
use crate::read_settings::ReadSettings;

static DELETES_FILE_SCHEMA: LazyLock<arrow_schema::Schema> = LazyLock::new(|| {
    arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("file_path", arrow_schema::DataType::Utf8, false),
        arrow_schema::Field::new("pos", arrow_schema::DataType::Int64, false),
    ])
});

static DELETES_FILE_TABLE_SCHEMA: LazyLock<Arc<TableSchema>> = LazyLock::new(|| {
    Arc::new(TableSchema::new(vec![
        TableField::new("file_path", TableDataType::String),
        TableField::new("pos", TableDataType::Number(NumberDataType::Int64)),
    ]))
});

static DELETES_FILE_PUSHDOWN_INFO: LazyLock<PushDownInfo> = LazyLock::new(|| PushDownInfo {
    projection: Some(Projection::Columns(vec![0, 1])),
    output_columns: None,
    filters: None,
    is_deterministic: false,
    prewhere: None,
    limit: None,
    order_by: vec![],
    virtual_column: None,
    lazy_materialization: false,
    change_type: None,
    inverted_index: None,
    vector_index: None,
    sample: None,
    read_partitions_pruning_mode: Default::default(),
    secure_filters: None,
    length_only_columns: vec![],
    runtime_filter_probe_columns: vec![],
});

enum DeleteResult {
    Positions(Vec<i64>),
    Equality {
        predicate: Expr<String>,
        related_columns: Vec<FieldIndex>,
    },
}

/// The rows of a data file, or of a run of its row groups, kept by its delete files.
#[derive(Debug)]
pub struct DeleteFilter {
    row_selection: RowSelection,
    /// Passes the rows kept by the equality delete files, if there are any.
    predicate: Option<Arc<ParquetPredicate>>,
}

impl DeleteFilter {
    /// Split off the first `num_rows` rows. Positions in delete files are global in the data
    /// file, so every row group must be split off in order, even the ones that are not read.
    pub(crate) fn split_off(&mut self, num_rows: usize) -> Self {
        Self {
            row_selection: self.row_selection.split_off(num_rows),
            predicate: self.predicate.clone(),
        }
    }
}

/// The reader to read a row group.
pub struct RowGroupReader {
    pub(super) ctx: Arc<dyn TableContext>,
    pub(super) op_registry: Arc<dyn OperatorRegistry>,

    pub(super) default_policy: PolicyType,
    pub(super) policy_builders: PolicyBuilders,

    pub(super) table_schema: TableSchemaRef,
    pub(super) schema_desc: SchemaDescPtr,
    pub(super) schema_desc_from: Option<String>,
    pub(super) schema_desc_from_arrow_fallback: bool,
    pub(super) arrow_schema: Option<arrow_schema::Schema>,
    pub(super) schema_resolver: Option<Arc<dyn ParquetSchemaResolver>>,
    // Options
    pub(super) batch_size: usize,
    /// The column leaves read by the default policy.
    pub(super) read_leaves: Vec<usize>,
}

impl RowGroupReader {
    pub fn operator<'a>(&self, location: &'a str) -> Result<(Operator, &'a str)> {
        Ok(self.op_registry.get_operator_path(location)?)
    }

    pub(crate) fn schema_resolver(&self) -> Option<&Arc<dyn ParquetSchemaResolver>> {
        self.schema_resolver.as_ref()
    }

    pub fn schema_desc(&self) -> &SchemaDescPtr {
        &self.schema_desc
    }

    pub fn schema_desc_from(&self) -> Option<&str> {
        self.schema_desc_from.as_deref()
    }

    pub fn schema_desc_from_arrow_fallback(&self) -> bool {
        self.schema_desc_from_arrow_fallback
    }

    /// The compressed bytes read from a row group, unless rows are filtered out first.
    pub(crate) fn read_bytes(&self, row_group: &RowGroupMetaData) -> u64 {
        self.read_leaves
            .iter()
            .map(|leaf| row_group.column(*leaf).byte_range().1)
            .sum()
    }

    /// Load the deletes of a data file, to be split by row group with
    /// [`DeleteFilter::split_off`].
    pub(crate) async fn load_deletes(
        &self,
        parquet_meta: &ParquetMetaData,
        data_file_path: &str,
        delete_files: &[DeleteTask],
    ) -> Result<DeleteFilter> {
        let futures = delete_files.iter().map(|delete| async {
            let (op, path) = self.op_registry.get_operator_path(&delete.path)?;
            match delete.ty {
                DeleteType::Position => {
                    let positional_deletes =
                        Self::load_position_deletes(self.ctx.clone(), op, path, data_file_path)
                            .await?;
                    Result::Ok(DeleteResult::Positions(positional_deletes))
                }
                DeleteType::Equality => {
                    let (predicate, related_columns) = Self::load_equality_deletes(
                        &self.ctx,
                        &self.table_schema,
                        &delete.equality_ids,
                        op,
                        path,
                    )
                    .await?;
                    Result::Ok(DeleteResult::Equality {
                        predicate,
                        related_columns,
                    })
                }
            }
        });

        let mut positional_deletes = Vec::new();
        let mut equality_predicates = Vec::new();

        let mut prewhere_columns = Vec::new();
        for result in try_join_all(futures).await? {
            match result {
                DeleteResult::Positions(positions) => {
                    positional_deletes.extend_from_slice(&positions);
                }
                DeleteResult::Equality {
                    predicate,
                    related_columns,
                } => {
                    equality_predicates.push(predicate);
                    prewhere_columns.extend_from_slice(&related_columns);
                }
            }
        }
        let num_rows = parquet_meta
            .row_groups()
            .iter()
            .map(|row_group| row_group.num_rows() as u64)
            .sum();
        let row_selection = Self::build_deletes_row_selection(num_rows, positional_deletes);
        let Some(equality_expr) = balanced_bool_tree(equality_predicates, local_fn!("and"))? else {
            return Ok(DeleteFilter {
                row_selection,
                predicate: None,
            });
        };
        prewhere_columns.sort();
        prewhere_columns.dedup();

        let prewhere_info = PrewhereInfo {
            output_columns: Projection::Columns(prewhere_columns.clone()),
            prewhere_columns: Projection::Columns(prewhere_columns),
            remain_columns: Projection::Columns(vec![]),
            filter: equality_expr.as_remote_expr(),
            virtual_column_ids: None,
        };
        let read_schema = self
            .schema_resolver
            .as_ref()
            .map(|resolver| resolver.read_schema());
        let (predicate, _) = build_predicate(
            self.ctx.get_function_context()?,
            &prewhere_info,
            &self.table_schema,
            &self.schema_desc,
            self.arrow_schema.as_ref(),
            read_schema.as_deref(),
        )?;
        Ok(DeleteFilter {
            row_selection,
            predicate: Some(predicate),
        })
    }

    /// Start to read a row group. Returns [None] if the TopK rows so far rule it out.
    pub(crate) fn start_read(
        self: &Arc<Self>,
        read_settings: &ReadSettings,
        part: ParquetRowGroupPart,
        topk_sorter: &Option<TopKSorter>,
        deletes: Option<DeleteFilter>,
    ) -> Result<Option<RowGroupRead>> {
        if let Some((sorter, min_max)) = topk_sorter.as_ref().zip(part.sort_min_max.as_ref()) {
            if sorter.never_match(min_max) {
                return Ok(None);
            }
        }
        let page_locations = part.page_locations.as_ref().map(|x| {
            x.iter()
                .map(|x| x.iter().map(PageLocation::from).collect())
                .collect::<Vec<Vec<_>>>()
        });
        let (op, path) = self.operator(&part.location)?;
        let row_group = InMemoryRowGroup::new(path, op, part.meta, page_locations, *read_settings);
        let mut part_selection = part
            .selectors
            .as_ref()
            .map(|x| x.iter().map(RowSelector::from).collect::<Vec<_>>())
            .map(RowSelection::from);

        let mut policy = self.default_policy;
        if part.omit_filter {
            // Remove predicate.
            // PRED_ONLY (0b01) -> NO_PREFETCH (0b00)
            // PRED_AND_TOPK (0b11) -> TOPK_ONLY (0b10)
            policy &= !POLICY_PREDICATE_ONLY;
            part_selection = None;
            metrics_inc_omit_filter_rowgroups(1);
            metrics_inc_omit_filter_rows(row_group.row_count() as u64);
        }

        let (delete_selection, delete_predicate) = match deletes {
            Some(deletes) => (Some(deletes.row_selection), deletes.predicate),
            None => (None, None),
        };
        let selection = match (part_selection, delete_selection) {
            (Some(result_selection), Some(delete_selection)) => {
                Some(result_selection.intersection(&delete_selection))
            }
            (selection, None) | (None, selection) => selection,
        };
        let stage = match delete_predicate {
            Some(predicate) => ReadStage::Delete(predicate),
            None => RowGroupRead::policy_stage(self.policy_builders[policy as usize].as_ref()),
        };

        Ok(Some(RowGroupRead {
            reader: self.clone(),
            policy,
            row_group,
            selection,
            stage,
        }))
    }

    async fn load_position_deletes(
        ctx: Arc<dyn TableContext>,
        op: Operator,
        path: &str,
        data_file_path: &str,
    ) -> Result<Vec<i64>> {
        let meta = op.stat(path).await?;
        let info = &DELETES_FILE_PUSHDOWN_INFO;

        let mut builder = ParquetReaderBuilder::create(
            ctx,
            Arc::new(op),
            DELETES_FILE_TABLE_SCHEMA.clone(),
            DELETES_FILE_SCHEMA.clone(),
        )?
        .with_push_downs(Some(info));
        let reader = builder.build_full_reader(ParquetSourceType::Iceberg, false)?;
        let mut stream = reader
            .prepare_data_stream(path, meta.content_length())
            .await?;
        let mut positional_deletes = Vec::new();

        while let Some(block) = reader.read_block_from_stream(&mut stream).await? {
            // A position delete file may hold deletes of several data files,
            // only the positions of the data file being read apply to it.
            let file_paths = block.get_by_offset(0).downcast::<StringType>()?;
            let positions = block.get_by_offset(1).downcast::<Int64Type>()?;
            positional_deletes.extend(
                file_paths
                    .iter()
                    .zip(positions.iter())
                    .filter(|(file_path, _)| *file_path == data_file_path)
                    .map(|(_, pos)| pos),
            );
        }
        Ok(positional_deletes)
    }

    async fn load_equality_deletes(
        ctx: &Arc<dyn TableContext>,
        table_schema: &TableSchema,
        equality_ids: &[i32],
        op: Operator,
        path: &str,
    ) -> Result<(Expr<String>, Vec<FieldIndex>)> {
        let batch_size = ctx.get_settings().get_parquet_max_block_size()? as usize;
        let meta = op.stat(path).await?;
        let reader: Reader = op.reader(path).await?;
        let reader = ParquetFileReader::new(reader, meta.content_length());
        let mut stream =
            ParquetRecordBatchStreamBuilder::new_with_options(reader, ArrowReaderOptions::new())
                .await?
                .with_batch_size(batch_size)
                .build()?;

        let mut row_matches = Vec::new();
        let mut related_columns = Vec::new();
        while let Some(record_batch) = stream.next().await {
            let record_batch = record_batch?;

            if record_batch.num_columns() == 0 {
                return Ok((true_expr(), Vec::new()));
            }

            collect_equality_delete_rows(
                table_schema,
                equality_ids,
                path,
                &record_batch,
                &mut row_matches,
                &mut related_columns,
            )?;
        }
        related_columns.sort();
        related_columns.dedup();

        Ok((build_equality_delete_filter(row_matches)?, related_columns))
    }

    /// Build the row selection of a data file from the positions deleted in it.
    ///
    /// Positions may come unsorted and repeated, since several position delete
    /// files can delete the same row. Positions out of the file are ignored.
    fn build_deletes_row_selection(num_rows: u64, positional_deletes: Vec<i64>) -> RowSelection {
        // The selection covers the whole file, and is split by row group when
        // reading each of them.
        RowSelection::from(deletes_row_selectors(num_rows, positional_deletes))
    }
}

/// The selectors of [`RowGroupReader::build_deletes_row_selection`], with
/// consecutive rows of the same kind in one selector.
fn deletes_row_selectors(num_rows: u64, mut positional_deletes: Vec<i64>) -> Vec<RowSelector> {
    positional_deletes.sort_unstable();
    positional_deletes.dedup();

    let mut results: Vec<RowSelector> = Vec::new();
    let mut current_idx: u64 = 0;
    for deleted_idx in positional_deletes
        .into_iter()
        .filter_map(|pos| u64::try_from(pos).ok())
        .take_while(|pos| *pos < num_rows)
    {
        if current_idx < deleted_idx {
            results.push(RowSelector::select((deleted_idx - current_idx) as usize));
            results.push(RowSelector::skip(1));
        } else {
            // The first row, or the row right after the previous deleted one.
            // Extend the skip of the previous one, so that a range of deleted
            // rows takes one selector instead of one per row.
            match results.last_mut() {
                Some(last) if last.skip => last.row_count += 1,
                _ => results.push(RowSelector::skip(1)),
            }
        }
        current_idx = deleted_idx + 1;
    }
    if current_idx < num_rows {
        results.push(RowSelector::select((num_rows - current_idx) as usize));
    }
    results
}

fn true_expr() -> Expr<String> {
    Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Boolean(true),
        data_type: DataType::Boolean,
    })
}

/// Combine boolean expressions with the binary function `func` (`and` / `or`)
/// as a balanced tree, so its depth is `log2(exprs.len())`.
///
/// Delete files can hold a huge number of rows, chaining one predicate per row
/// would build a tree deep enough to overflow the stack when it is checked,
/// evaluated or dropped recursively.
fn balanced_bool_tree(
    mut exprs: Vec<Expr<String>>,
    func: &LocalFunction,
) -> Result<Option<Expr<String>>> {
    while exprs.len() > 1 {
        let mut combined = Vec::with_capacity(exprs.len().div_ceil(2));
        let mut iter = exprs.into_iter();
        while let Some(lhs) = iter.next() {
            match iter.next() {
                Some(rhs) => combined.push(func.call(vec![lhs, rhs])?),
                None => combined.push(lhs),
            }
        }
        exprs = combined;
    }
    Ok(exprs.pop())
}

/// The filter keeping the rows that match none of the equality delete rows.
fn build_equality_delete_filter(row_matches: Vec<Expr<String>>) -> Result<Expr<String>> {
    match balanced_bool_tree(row_matches, local_fn!("or"))? {
        Some(any_match) => local_fn!("not").call(vec![any_match]),
        None => Ok(true_expr()),
    }
}

/// Append to `row_matches` one predicate per row of an equality delete batch,
/// true when a data row equals the delete row on all the equality columns.
/// A NULL in the delete row matches a NULL in the data row.
fn collect_equality_delete_rows(
    table_schema: &TableSchema,
    equality_ids: &[i32],
    path: &str,
    record_batch: &RecordBatch,
    row_matches: &mut Vec<Expr<String>>,
    related_columns: &mut Vec<FieldIndex>,
) -> Result<()> {
    if equality_ids.is_empty() {
        return Err(ErrorCode::StorageOther(format!(
            "Iceberg equality delete file {path} has no equality field ids"
        )));
    }

    let schema = record_batch.schema_ref();
    let mut columns = Vec::with_capacity(equality_ids.len());
    for field_id in equality_ids {
        let field_idx = schema
            .fields()
            .iter()
            .position(|field| parquet_field_id(field) == Some(*field_id))
            .ok_or_else(|| {
                if schema
                    .fields()
                    .iter()
                    .any(|field| has_nested_field_id(field, *field_id))
                {
                    ErrorCode::Unimplemented(format!(
                        "Iceberg equality delete on nested field id {field_id} is not supported, in delete file {path}"
                    ))
                } else {
                    ErrorCode::StorageOther(format!(
                        "Iceberg equality delete file {path} has no column with field id {field_id}"
                    ))
                }
            })?;
        let delete_field = TableField::from_foreign_arrow(schema.field(field_idx))?;
        // Iceberg identifies columns by field ID. The delete file keeps the name
        // from when it was written, which a later rename can reuse for another column.
        let (field_index, table_field) = table_schema
            .fields()
            .iter()
            .enumerate()
            .find(|(_, field)| field.column_id() as i32 == *field_id)
            .ok_or_else(|| {
                ErrorCode::UnknownColumn(format!(
                    "Unknown Iceberg field id {field_id} in equality delete file {path}"
                ))
            })?;
        related_columns.push(field_index);

        let value_type = DataType::from(delete_field.data_type());
        let values =
            Column::from_foreign_arrow(record_batch.column(field_idx).clone(), &value_type)?;
        let column_name = table_field.name().to_string();
        let column_expr = Expr::ColumnRef(ColumnRef {
            span: None,
            id: column_name.clone(),
            data_type: DataType::from(table_field.data_type()),
            display_name: column_name,
        });
        columns.push((column_expr, values, value_type.remove_nullable()));
    }

    row_matches.reserve(record_batch.num_rows());
    for row in 0..record_batch.num_rows() {
        let mut column_matches = Vec::with_capacity(columns.len());
        for (column_expr, values, value_type) in columns.iter() {
            let value = values.index(row).ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "Row {row} out of the equality delete column of length {}",
                    values.len()
                ))
            })?;
            column_matches.push(equality_delete_column_match(
                column_expr.clone(),
                value.to_owned(),
                value_type,
            )?);
        }
        if let Some(row_match) = balanced_bool_tree(column_matches, local_fn!("and"))? {
            row_matches.push(row_match);
        }
    }
    Ok(())
}

fn parquet_field_id(field: &arrow_schema::Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|value| value.parse::<i32>().ok())
}

/// Whether a field nested in `field`, such as a struct member, has the field id.
fn has_nested_field_id(field: &arrow_schema::Field, field_id: i32) -> bool {
    use arrow_schema::DataType as ArrowType;
    let children: &[arrow_schema::FieldRef] = match field.data_type() {
        ArrowType::Struct(fields) => &fields[..],
        ArrowType::List(f)
        | ArrowType::LargeList(f)
        | ArrowType::FixedSizeList(f, _)
        | ArrowType::Map(f, _) => std::slice::from_ref(f),
        _ => &[],
    };
    children.iter().any(|child| {
        parquet_field_id(child) == Some(field_id) || has_nested_field_id(child, field_id)
    })
}

/// A non-null predicate, true when the column value equals `value`.
fn equality_delete_column_match(
    column_expr: Expr<String>,
    value: Scalar,
    value_type: &DataType,
) -> Result<Expr<String>> {
    if matches!(value, Scalar::Null) {
        let is_not_null = local_fn!("is_not_null").call(vec![column_expr])?;
        return local_fn!("not").call(vec![is_not_null]);
    }

    let value_expr = Expr::Constant(Constant {
        span: None,
        scalar: value,
        data_type: value_type.clone(),
    });
    let eq = local_fn!("eq").call(vec![column_expr, value_expr])?;
    // `eq` is NULL when the column is NULL, which must not match a non-null value.
    local_fn!("is_true").call(vec![eq])
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_array::Array;
    use arrow_array::Int32Array;
    use arrow_array::StringArray;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Evaluator;
    use databend_common_expression::FromData;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::types::Int32Type;
    use databend_common_functions::BUILTIN_FUNCTIONS;

    use super::*;

    fn selectors(selection: RowSelection) -> Vec<(bool, usize)> {
        Vec::<RowSelector>::from(selection)
            .into_iter()
            .map(|selector| (selector.skip, selector.row_count))
            .collect()
    }

    #[test]
    fn test_deletes_row_selection_repeated_positions() {
        // Positions repeated by several delete files, unsorted, negative and
        // out of the file.
        let selection =
            RowGroupReader::build_deletes_row_selection(10, vec![5, 2, 5, -1, 3, 2, 9, 9, 42]);
        assert_eq!(selectors(selection), vec![
            (false, 2),
            (true, 2),
            (false, 1),
            (true, 1),
            (false, 3),
            (true, 1),
        ]);
    }

    #[test]
    fn test_deletes_row_selectors_dense_range() {
        // A range of deleted rows takes one selector, not one per row.
        let pairs = |selectors: Vec<RowSelector>| {
            selectors
                .into_iter()
                .map(|selector| (selector.skip, selector.row_count))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            pairs(deletes_row_selectors(
                1_000_002,
                (1..1_000_001).rev().collect()
            )),
            vec![(false, 1), (true, 1_000_000), (false, 1)]
        );
        assert_eq!(pairs(deletes_row_selectors(3, vec![1, 0])), vec![
            (true, 2),
            (false, 1)
        ]);
    }

    #[test]
    fn test_deletes_row_selection_split_by_row_group() {
        // A delete in the second row group only must keep the first one whole.
        let mut selection = RowGroupReader::build_deletes_row_selection(20, vec![15]);
        assert_eq!(selectors(selection.split_off(10)), vec![(false, 10)]);
        assert_eq!(selectors(selection.split_off(10)), vec![
            (false, 5),
            (true, 1),
            (false, 4)
        ]);

        assert_eq!(
            selectors(RowGroupReader::build_deletes_row_selection(3, vec![])),
            vec![(false, 3)]
        );
        assert_eq!(
            selectors(RowGroupReader::build_deletes_row_selection(3, vec![
                0, 1, 2
            ])),
            vec![(true, 3)]
        );
    }

    fn expr_depth(expr: &Expr<String>) -> usize {
        match expr {
            Expr::FunctionCall(call) => 1 + call.args.iter().map(expr_depth).max().unwrap_or(0),
            Expr::Cast(cast) => 1 + expr_depth(&cast.expr),
            _ => 1,
        }
    }

    fn table_schema() -> TableSchema {
        // Iceberg schemas keep field IDs in `column_id`; `TableSchema::new` would
        // reassign them from 0.
        TableSchema::new_from_column_ids(
            vec![
                TableField::new_from_column_id(
                    "a",
                    TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int32))),
                    1,
                ),
                TableField::new_from_column_id(
                    "b",
                    TableDataType::Nullable(Box::new(TableDataType::String)),
                    2,
                ),
            ],
            Default::default(),
            3,
        )
    }

    fn delete_batch(a: Vec<Option<i32>>, b: Vec<Option<&str>>) -> RecordBatch {
        let field = |name: &str, data_type, field_id: i32| {
            arrow_schema::Field::new(name, data_type, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                field_id.to_string(),
            )]))
        };
        let schema = arrow_schema::Schema::new(vec![
            field("a", arrow_schema::DataType::Int32, 1),
            field("b", arrow_schema::DataType::Utf8, 2),
        ]);
        RecordBatch::try_new(Arc::new(schema), vec![
            Arc::new(Int32Array::from(a)),
            Arc::new(StringArray::from(b)),
        ])
        .unwrap()
    }

    fn eval_filter(
        table_schema: &TableSchema,
        filter: &Expr<String>,
        block: &DataBlock,
    ) -> Vec<bool> {
        let filter = filter
            .clone()
            .project_column_ref(|name| table_schema.index_of(name))
            .unwrap();
        let func_ctx = FunctionContext::default();
        let evaluator = Evaluator::new(block, &func_ctx, &BUILTIN_FUNCTIONS);
        evaluator
            .run(&filter)
            .unwrap()
            .convert_to_full_column(&DataType::Boolean, block.num_rows())
            .as_boolean()
            .unwrap()
            .iter()
            .collect()
    }

    #[test]
    fn test_equality_deletes_match_all_columns() {
        let table_schema = table_schema();
        let batch = delete_batch(vec![Some(1), None], vec![Some("x"), Some("y")]);
        let mut row_matches = Vec::new();
        let mut related_columns = Vec::new();
        collect_equality_delete_rows(
            &table_schema,
            &[1, 2],
            "delete.parquet",
            &batch,
            &mut row_matches,
            &mut related_columns,
        )
        .unwrap();
        assert_eq!(related_columns, vec![0, 1]);
        let filter = build_equality_delete_filter(row_matches).unwrap();

        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_opt_data(vec![Some(1), Some(1), Some(2), None, None, Some(3)]),
            StringType::from_opt_data(vec![
                Some("x"),
                Some("z"),
                Some("x"),
                Some("y"),
                Some("x"),
                None,
            ]),
        ]);
        // Only (1, 'x') and (NULL, 'y') are deleted.
        assert_eq!(eval_filter(&table_schema, &filter, &block), vec![
            false, true, true, false, true, true
        ]);
    }

    #[test]
    fn test_equality_deletes_follow_field_id_after_rename() {
        // a (id 1) renamed to k, then b (id 2) renamed to a. The delete file still
        // stores the historical name `a` with field id 1 and value 3.
        let table_schema = TableSchema::new_from_column_ids(
            vec![
                TableField::new_from_column_id(
                    "k",
                    TableDataType::Number(NumberDataType::Int32),
                    1,
                ),
                TableField::new_from_column_id(
                    "a",
                    TableDataType::Number(NumberDataType::Int32),
                    2,
                ),
            ],
            Default::default(),
            3,
        );
        let field =
            arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false).with_metadata(
                HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())]),
            );
        let batch = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(vec![field])), vec![
            Arc::new(Int32Array::from(vec![3])),
        ])
        .unwrap();
        let mut row_matches = Vec::new();
        let mut related_columns = Vec::new();
        collect_equality_delete_rows(
            &table_schema,
            &[1],
            "delete.parquet",
            &batch,
            &mut row_matches,
            &mut related_columns,
        )
        .unwrap();
        assert_eq!(related_columns, vec![0]);
        let filter = build_equality_delete_filter(row_matches).unwrap();

        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1, 2, 3]),
            Int32Type::from_data(vec![3, 8, 9]),
        ]);
        // Only the row with original column a = 3 is deleted. Binding the delete
        // to the reused name `a` would instead drop the row with k = 1.
        assert_eq!(eval_filter(&table_schema, &filter, &block), vec![
            true, true, false
        ]);
    }

    #[test]
    fn test_equality_deletes_missing_field_id() {
        let table_schema = table_schema();
        let batch = delete_batch(vec![Some(1)], vec![Some("x")]);
        for equality_ids in [&[][..], &[3][..]] {
            let result = collect_equality_delete_rows(
                &table_schema,
                equality_ids,
                "delete.parquet",
                &batch,
                &mut Vec::new(),
                &mut Vec::new(),
            );
            assert!(result.is_err());
        }
    }

    #[test]
    fn test_equality_deletes_nested_field_id() {
        let field_id = |field: arrow_schema::Field, id: i32| {
            field.with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )]))
        };
        let child = Arc::new(field_id(
            arrow_schema::Field::new("x", arrow_schema::DataType::Int32, true),
            4,
        ));
        let column = arrow_array::StructArray::from(vec![(
            child,
            Arc::new(Int32Array::from(vec![Some(1)])) as arrow_array::ArrayRef,
        )]);
        let schema = arrow_schema::Schema::new(vec![field_id(
            arrow_schema::Field::new("s", column.data_type().clone(), true),
            3,
        )]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(column)]).unwrap();

        let err = collect_equality_delete_rows(
            &table_schema(),
            &[4],
            "delete.parquet",
            &batch,
            &mut Vec::new(),
            &mut Vec::new(),
        )
        .unwrap_err();
        assert_eq!(err.code(), ErrorCode::UNIMPLEMENTED);
        assert!(err.message().contains("nested field id 4"), "{err}");
    }

    #[test]
    fn test_equality_deletes_many_rows() {
        const NUM_DELETES: i32 = 20_000;

        let table_schema = table_schema();
        let batch = delete_batch(
            (0..NUM_DELETES).map(Some).collect(),
            (0..NUM_DELETES).map(|_| Some("x")).collect(),
        );
        let mut row_matches = Vec::new();
        collect_equality_delete_rows(
            &table_schema,
            &[1, 2],
            "delete.parquet",
            &batch,
            &mut row_matches,
            &mut Vec::new(),
        )
        .unwrap();
        let filter = build_equality_delete_filter(row_matches).unwrap();
        assert!(expr_depth(&filter) < 64, "depth {}", expr_depth(&filter));

        let remote = filter.as_remote_expr();
        let filter = remote.as_expr(&BUILTIN_FUNCTIONS);
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_opt_data(vec![Some(7), Some(NUM_DELETES), Some(7)]),
            StringType::from_opt_data(vec![Some("x"), Some("x"), Some("y")]),
        ]);
        assert_eq!(eval_filter(&table_schema, &filter, &block), vec![
            false, true, true
        ]);
    }
}
