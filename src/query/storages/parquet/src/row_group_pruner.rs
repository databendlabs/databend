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
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::TopK;
use databend_common_catalog::plan::VirtualColumnField;
use databend_common_catalog::runtime_filter_info::RuntimeFilterReady;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_pruner::RangeIndexInput;
use databend_storages_common_pruner::RangePruner;
use databend_storages_common_pruner::RangePrunerCreator;
use databend_storages_common_pruner::RuntimeFilterPruneContext;
use databend_storages_common_pruner::RuntimeStatsPruner;
use databend_storages_common_pruner::wait_runtime_filters;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use parquet::basic::LogicalType;
use parquet::basic::TimeUnit;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::statistics::Statistics;
use parquet::schema::types::SchemaDescriptor;

use crate::bloom_pruner::ParquetBloomPruner;
use crate::bloom_pruner::PlannedBloomFetch;
use crate::parquet_part::ParquetFileStats;
use crate::read_schema::ParquetReadSchema;
use crate::read_schema::ParquetSchemaResolver;
use crate::statistics::convert_column_statistics;

struct RuntimeBloomContext {
    ctx: Arc<dyn TableContext>,
    scan_id: usize,
    func_ctx: FunctionContext,
    schema: Arc<TableSchema>,
    virtual_fields: Vec<VirtualColumnField>,
    all_ready: Vec<Arc<RuntimeFilterReady>>,
    wait_done: AtomicBool,
    resolved: OnceLock<Option<ParquetBloomPruner>>,
}

/// Prunes the row groups of files whose columns are matched by file field IDs, with the pushed
/// down filter, Parquet Split-Block Bloom Filters (SBBF), and the runtime filters of joins.
pub struct RowGroupPruner {
    filter: Option<Arc<dyn RangePruner + Send + Sync>>,
    static_bloom_pruner: Option<ParquetBloomPruner>,
    runtime_bloom: Option<RuntimeBloomContext>,
    read_schema: Arc<ParquetReadSchema>,
    runtime_filters: Option<RuntimeFilterPruneContext>,
    columns: Vec<PruneColumn>,
}

struct PruneColumn {
    column_id: ColumnId,
    field_id: i32,
    data_type: TableDataType,
}

impl RowGroupPruner {
    /// Returns [None] when there is nothing to prune with.
    pub fn try_create(
        ctx: Arc<dyn TableContext>,
        scan_id: usize,
        table_schema: &TableSchema,
        read_schema: &Arc<ParquetReadSchema>,
        push_downs: Option<&PushDownInfo>,
    ) -> Result<Option<Self>> {
        // Give the columns ids of their own. The ids of an external table are file field IDs,
        // which the leaf ids derived for its nested columns can collide with.
        let schema = Arc::new(TableSchema::new(
            table_schema
                .fields()
                .iter()
                .map(|field| TableField::new(field.name(), field.data_type().clone()))
                .collect(),
        ));
        let mut column_ids = BTreeSet::new();
        let func_ctx = ctx.get_function_context()?;
        let virtual_fields: Vec<VirtualColumnField> = push_downs
            .and_then(|p| p.virtual_column.as_ref())
            .map(|vc| vc.virtual_column_fields.clone())
            .unwrap_or_default();

        let mut static_bloom_pruner = None;
        let filter = push_downs
            .and_then(|push_downs| push_downs.effective_filters(&BUILTIN_FUNCTIONS))
            .map(|filters| {
                let expr = filters.filter.as_expr(&BUILTIN_FUNCTIONS);
                for name in expr.column_refs().keys() {
                    column_ids.extend(schema.leaf_columns_of(name));
                }
                static_bloom_pruner = ParquetBloomPruner::try_create(
                    func_ctx.clone(),
                    &schema,
                    read_schema.as_ref(),
                    &virtual_fields,
                    &expr,
                );
                RangePrunerCreator::try_create(func_ctx.clone(), &schema, Some(&expr))
            })
            .transpose()?;
        let all_runtime_filter_ready = ctx.get_runtime_filter_ready(scan_id);
        let runtime_filters =
            RuntimeFilterPruneContext::try_create(ctx.clone(), scan_id, schema.clone())?;
        if let Some(runtime_filters) = &runtime_filters {
            column_ids.extend(runtime_filters.statistics_column_ids());
        }

        // Only top-level primitive columns: the statistics of a nested leaf do not tell the
        // NULLs of its parents.
        let columns = schema
            .fields()
            .iter()
            .filter(|field| {
                column_ids.contains(&field.column_id()) && can_prune_by(field.data_type())
            })
            .map(|field| {
                Ok(PruneColumn {
                    column_id: field.column_id(),
                    field_id: read_schema.field_id(field.name())?,
                    data_type: field.data_type().remove_nullable(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if columns.is_empty()
            && static_bloom_pruner.is_none()
            && all_runtime_filter_ready.is_empty()
        {
            return Ok(None);
        }

        let runtime_bloom = (!all_runtime_filter_ready.is_empty()).then(|| RuntimeBloomContext {
            ctx,
            scan_id,
            func_ctx,
            schema,
            virtual_fields,
            all_ready: all_runtime_filter_ready,
            wait_done: AtomicBool::new(false),
            resolved: OnceLock::new(),
        });

        Ok(Some(Self {
            filter,
            static_bloom_pruner,
            runtime_bloom,
            read_schema: read_schema.clone(),
            runtime_filters,
            columns,
        }))
    }

    #[inline]
    pub(crate) fn scan_id(&self) -> usize {
        self.runtime_bloom.as_ref().map_or(0, |rb| rb.scan_id)
    }

    #[inline]
    pub(crate) fn has_runtime_filters(&self) -> bool {
        self.runtime_bloom.is_some()
    }

    #[inline]
    pub(crate) fn all_runtime_filters_ready(&self) -> bool {
        self.runtime_bloom.as_ref().is_none_or(|rb| {
            rb.all_ready
                .iter()
                .all(|ready| ready.runtime_filter_watcher.subscribe().borrow().is_some())
        })
    }

    /// Wait for the runtime filters of the scan, if there are any to prune with.
    pub(crate) async fn runtime_stats_pruner(&self) -> Result<Option<Arc<RuntimeStatsPruner>>> {
        if let Some(rb) = &self.runtime_bloom
            && !rb.wait_done.load(Ordering::Acquire)
            && !self.all_runtime_filters_ready()
        {
            wait_runtime_filters(
                rb.scan_id,
                || false,
                rb.ctx.get_abort_notify(),
                &rb.all_ready,
            )
            .await?;
            rb.wait_done.store(true, Ordering::Release);
        }
        match &self.runtime_filters {
            Some(runtime_filters) => runtime_filters.runtime_stats_pruner().await,
            None => Ok(None),
        }
    }

    fn resolve_effective_bloom_pruner(&self) -> Option<ParquetBloomPruner> {
        let runtime_bloom = self.runtime_bloom.as_ref().and_then(|rb| {
            let runtime_entries = rb.ctx.get_runtime_filters(rb.scan_id);
            let inlists: Vec<_> = runtime_entries
                .iter()
                .filter(|e| e.enabled)
                .filter_map(|e| e.inlist.as_ref())
                .collect();
            (!inlists.is_empty())
                .then(|| {
                    ParquetBloomPruner::try_create_all(
                        rb.func_ctx.clone(),
                        &rb.schema,
                        self.read_schema.as_ref(),
                        &rb.virtual_fields,
                        inlists,
                    )
                })
                .flatten()
        });
        ParquetBloomPruner::combine(self.static_bloom_pruner.clone(), runtime_bloom)
    }

    fn with_bloom_pruner<R>(&self, f: impl FnOnce(&ParquetBloomPruner) -> R) -> Option<R> {
        let Some(rb) = &self.runtime_bloom else {
            return self.static_bloom_pruner.as_ref().map(f);
        };
        if let Some(cached) = rb.resolved.get() {
            return cached.as_ref().map(f);
        }
        if self.all_runtime_filters_ready() {
            let built = self.resolve_effective_bloom_pruner();
            let _ = rb.resolved.set(built);
            return rb.resolved.get().and_then(|opt| opt.as_ref()).map(f);
        }
        self.resolve_effective_bloom_pruner().as_ref().map(f)
    }

    /// Evaluates pushed-down range filters and join runtime filters against manifest-level
    /// per-file bounds before fetching the file's Parquet footer from object storage.
    pub(crate) fn should_keep_file(
        &self,
        file_stats: &ParquetFileStats,
        runtime_pruner: Option<&RuntimeStatsPruner>,
    ) -> bool {
        if file_stats.num_rows == 0 {
            return false;
        }
        let mut stats = StatisticsOfColumns::new();
        for column in &self.columns {
            let Some(bound) = file_stats
                .columns
                .iter()
                .find(|b| b.field_id == column.field_id)
            else {
                continue;
            };
            let expected = DataType::from(&column.data_type);
            if bound.min.as_ref().infer_data_type() != expected
                || bound.max.as_ref().infer_data_type() != expected
            {
                continue;
            }
            stats.insert(
                column.column_id,
                ColumnStatistics::new(
                    bound.min.clone(),
                    bound.max.clone(),
                    bound.null_count,
                    0,
                    None,
                ),
            );
        }
        self.filter.as_ref().is_none_or(|filter| {
            filter.should_keep(
                &RangeIndexInput::new(&stats, file_stats.num_rows, None),
                None,
            )
        }) && !runtime_pruner
            .is_some_and(|pruner| pruner.should_prune(Some(&stats), file_stats.num_rows as usize))
    }

    /// Whether each row group may have rows to read.
    pub(crate) fn prune(
        &self,
        file_schema: &SchemaDescriptor,
        row_groups: &[RowGroupMetaData],
        runtime_pruner: Option<&RuntimeStatsPruner>,
    ) -> Vec<bool> {
        // A column added after the file was written has no leaf in it.
        let leaves = self
            .columns
            .iter()
            .filter_map(|column| Some((find_root_leaf(file_schema, column.field_id)?, column)))
            .collect::<Vec<_>>();

        row_groups
            .iter()
            .map(|row_group| {
                let stats = leaves
                    .iter()
                    .filter_map(|(leaf, column)| {
                        let stats = column_statistics(row_group.column(*leaf), &column.data_type)?;
                        Some((column.column_id, stats))
                    })
                    .collect::<StatisticsOfColumns>();
                let num_rows = row_group.num_rows() as u64;
                self.filter.as_ref().is_none_or(|filter| {
                    filter.should_keep(&RangeIndexInput::new(&stats, num_rows, None), None)
                }) && !runtime_pruner
                    .is_some_and(|pruner| pruner.should_prune(Some(&stats), num_rows as usize))
            })
            .collect()
    }

    pub(crate) fn plan_bloom_fetch(
        &self,
        file_schema: &SchemaDescriptor,
        row_groups: &[RowGroupMetaData],
        surviving: &[bool],
        file_size: Option<u64>,
    ) -> Option<PlannedBloomFetch> {
        let plan = self.with_bloom_pruner(|bloom| {
            bloom.plan_fetch(
                self.read_schema.as_ref(),
                file_schema,
                row_groups,
                surviving,
                file_size,
            )
        })?;
        (!plan.is_empty()).then_some(plan)
    }

    pub(crate) fn evaluate_bloom_fetched(
        &self,
        row_groups: &[RowGroupMetaData],
        plan: &PlannedBloomFetch,
        fetched_slices: &[bytes::Bytes],
        surviving: &mut [bool],
    ) {
        self.with_bloom_pruner(|bloom| {
            bloom.evaluate_fetched(row_groups, plan, fetched_slices, surviving);
        });
    }
}

/// Exact non-null `(min, max)` bounds of the TopK sort column for a row group, allowing
/// `TopKSorter::never_match` to skip entire row groups once `K` better rows have been seen.
pub(crate) fn row_group_sort_min_max(
    file_schema: &SchemaDescriptor,
    row_group: &RowGroupMetaData,
    topk: &TopK,
    resolver: Option<&Arc<dyn ParquetSchemaResolver>>,
) -> Option<(Scalar, Scalar)> {
    let data_type = topk.field.data_type();
    if data_type.is_nullable_or_null() || !can_prune_by(data_type) {
        return None;
    }
    let leaf = match resolver {
        Some(resolver) => {
            let field_id = resolver.read_schema().field_id(topk.field.name()).ok()?;
            find_root_leaf(file_schema, field_id)?
        }
        None => file_schema.columns().iter().position(|col| {
            col.path().parts().len() == 1 && col.path().parts()[0] == *topk.field.name()
        })?,
    };
    let stats = column_statistics(row_group.column(leaf), data_type)?;
    if stats.null_count != 0 {
        return None;
    }
    Some((stats.min, stats.max))
}

/// Floats are left out: Parquet statistics ignore NaN, which is the greatest value in SQL.
fn can_prune_by(data_type: &TableDataType) -> bool {
    match data_type.remove_nullable() {
        TableDataType::Number(number) => !number.is_float(),
        TableDataType::Decimal(decimal) => matches!(
            decimal,
            DecimalDataType::Decimal128(_) | DecimalDataType::Decimal256(_)
        ),
        TableDataType::Boolean
        | TableDataType::Date
        | TableDataType::Timestamp
        | TableDataType::String => true,
        _ => false,
    }
}

fn find_root_leaf(file_schema: &SchemaDescriptor, field_id: i32) -> Option<usize> {
    file_schema.columns().iter().position(|column| {
        let info = column.self_type().get_basic_info();
        column.path().parts().len() == 1 && info.has_id() && info.id() == field_id
    })
}

/// The statistics of a column chunk, or [None] if they are missing or not exact enough.
fn column_statistics(
    column: &ColumnChunkMetaData,
    data_type: &TableDataType,
) -> Option<ColumnStatistics> {
    let stats = column.statistics()?;
    let null_count = stats.null_count_opt()?;
    if stats.is_min_max_deprecated() {
        return None;
    }
    if !matches!(data_type, TableDataType::Timestamp) {
        // The conversion of some physical types ignores the type of the column, such as of a
        // decimal stored as BYTE_ARRAY.
        let expected = DataType::from(data_type);
        return convert_column_statistics(stats, data_type).filter(|stats| {
            [&stats.min, &stats.max]
                .into_iter()
                .all(|scalar| scalar.as_ref().infer_data_type() == expected)
        });
    }
    // `convert_column_statistics` guesses the unit of timestamps from their magnitude, as staged
    // files may not tell it. Only trust the unit written in the file here.
    match (stats, column.column_descr().logical_type_ref()) {
        (
            Statistics::Int64(stats),
            Some(LogicalType::Timestamp {
                unit: TimeUnit::MICROS,
                ..
            }),
        ) => Some(ColumnStatistics::new(
            Scalar::Timestamp(*stats.min_opt()?),
            Scalar::Timestamp(*stats.max_opt()?),
            null_count,
            0,
            None,
        )),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Constant;
    use databend_common_expression::Expr;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::number::NumberScalar;
    use parquet::basic::Type as PhysicalType;
    use parquet::data_type::ByteArray;
    use parquet::file::statistics::ValueStatistics;
    use parquet::schema::parser::parse_message_type;

    use super::*;
    use crate::parquet_part::ParquetFileColumnBounds;

    fn file_schema(message: &str) -> SchemaDescriptor {
        SchemaDescriptor::new(Arc::new(parse_message_type(message).unwrap()))
    }

    fn statistics_of(
        message: &str,
        stats: Statistics,
        data_type: &TableDataType,
    ) -> Option<(Scalar, Scalar)> {
        let column = ColumnChunkMetaData::builder(file_schema(message).column(0))
            .set_statistics(stats)
            .build()
            .unwrap();
        column_statistics(&column, data_type).map(|stats| (stats.min, stats.max))
    }

    fn int64(min: i64, max: i64, null_count: Option<u64>) -> Statistics {
        Statistics::Int64(ValueStatistics::new(
            Some(min),
            Some(max),
            None,
            null_count,
            false,
        ))
    }

    #[test]
    fn test_timestamp_statistics_need_the_unit_of_the_file() {
        // 1970-01-01 00:16:40, which looks like seconds by its magnitude.
        let value = 1_000_000_000;
        let stats = || int64(0, value, Some(0));
        assert_eq!(
            statistics_of(
                "message m { optional int64 t (TIMESTAMP(MICROS, true)) = 1; }",
                stats(),
                &TableDataType::Timestamp
            ),
            Some((Scalar::Timestamp(0), Scalar::Timestamp(value)))
        );
        for message in [
            "message m { optional int64 t (TIMESTAMP(MILLIS, true)) = 1; }",
            "message m { optional int64 t = 1; }",
        ] {
            assert_eq!(
                statistics_of(message, stats(), &TableDataType::Timestamp),
                None,
                "{message}"
            );
        }
    }

    #[test]
    fn test_statistics_without_null_count_are_not_used() {
        let message = "message m { optional int64 a = 1; }";
        let data_type = TableDataType::Number(NumberDataType::Int64);
        assert!(statistics_of(message, int64(1, 2, Some(0)), &data_type).is_some());
        assert!(statistics_of(message, int64(1, 2, None), &data_type).is_none());
    }

    #[test]
    fn test_statistics_of_another_type_are_not_used() {
        let decimal = TableDataType::Decimal(DecimalDataType::Decimal128(
            DecimalSize::new_unchecked(7, 2),
        ));
        let bytes = |value: &str| Some(ByteArray::from(value));
        let stats = || {
            Statistics::ByteArray(ValueStatistics::new(
                bytes("1"),
                bytes("2"),
                None,
                Some(0),
                false,
            ))
        };
        let message = "message m { optional binary d (DECIMAL(7, 2)) = 1; }";
        assert_eq!(statistics_of(message, stats(), &decimal), None);
        let message = "message m { optional binary s (STRING) = 1; }";
        assert_eq!(
            statistics_of(message, stats(), &TableDataType::String),
            Some((Scalar::String("1".into()), Scalar::String("2".into())))
        );

        let message = "message m { optional int32 d (DECIMAL(7, 2)) = 1; }";
        let stats = Statistics::Int32(ValueStatistics::new(Some(1), Some(2), None, Some(0), false));
        assert!(statistics_of(message, stats, &decimal).is_some());
    }

    #[test]
    fn test_columns_are_found_by_field_id() {
        // `b` was renamed and reordered in the table, and `s.x` is not a top-level column.
        let schema = file_schema(
            "message m { optional group s = 3 { optional int32 x = 4; } optional int32 old_b = 2; }",
        );
        assert_eq!(schema.column(1).physical_type(), PhysicalType::INT32);
        assert_eq!(find_root_leaf(&schema, 2), Some(1));
        assert_eq!(find_root_leaf(&schema, 4), None);
        assert_eq!(find_root_leaf(&schema, 9), None);
    }

    #[test]
    fn test_can_prune_by() {
        let number = TableDataType::Number;
        assert!(can_prune_by(&number(NumberDataType::Int32).wrap_nullable()));
        assert!(can_prune_by(&TableDataType::Decimal(
            DecimalDataType::Decimal128(DecimalSize::new_unchecked(7, 2))
        )));
        assert!(!can_prune_by(&number(NumberDataType::Float64)));
        assert!(!can_prune_by(&TableDataType::Tuple {
            fields_name: vec!["x".to_string()],
            fields_type: vec![number(NumberDataType::Int32)],
        }));
    }

    #[test]
    fn test_should_keep_file_prunes_by_manifest_bounds() {
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "k",
            TableDataType::Number(NumberDataType::Int64).wrap_nullable(),
        )]));
        let col_id = schema.field(0).column_id();
        let i64_ty = DataType::Number(NumberDataType::Int64);
        let expr = check_function(
            None,
            "gte",
            &[],
            vec![
                Expr::ColumnRef(ColumnRef {
                    span: None,
                    id: "k".to_string(),
                    data_type: DataType::Nullable(Box::new(i64_ty.clone())),
                    display_name: "k".to_string(),
                }),
                Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::Int64(100)),
                    data_type: i64_ty,
                }),
            ],
            &BUILTIN_FUNCTIONS,
        )
        .unwrap();
        let filter =
            RangePrunerCreator::try_create(FunctionContext::default(), &schema, Some(&expr))
                .unwrap();
        let pruner = RowGroupPruner {
            filter: Some(filter),
            static_bloom_pruner: None,
            runtime_bloom: None,
            read_schema: Arc::new(ParquetReadSchema::new(arrow_schema::Schema::empty())),
            runtime_filters: None,
            columns: vec![PruneColumn {
                column_id: col_id,
                field_id: 7,
                data_type: TableDataType::Number(NumberDataType::Int64),
            }],
        };

        let disjoint = ParquetFileStats {
            num_rows: 1000,
            columns: vec![ParquetFileColumnBounds {
                field_id: 7,
                min: Scalar::Number(NumberScalar::Int64(10)),
                max: Scalar::Number(NumberScalar::Int64(80)),
                null_count: 0,
            }],
        };
        assert!(!pruner.should_keep_file(&disjoint, None));

        let overlapping = ParquetFileStats {
            num_rows: 1000,
            columns: vec![ParquetFileColumnBounds {
                field_id: 7,
                min: Scalar::Number(NumberScalar::Int64(50)),
                max: Scalar::Number(NumberScalar::Int64(150)),
                null_count: 0,
            }],
        };
        assert!(pruner.should_keep_file(&overlapping, None));

        let empty = ParquetFileStats {
            num_rows: 0,
            columns: overlapping.columns.clone(),
        };
        assert!(!pruner.should_keep_file(&empty, None));

        let missing_bounds = ParquetFileStats {
            num_rows: 1000,
            columns: vec![],
        };
        assert!(pruner.should_keep_file(&missing_bounds, None));

        let mismatched_type = ParquetFileStats {
            num_rows: 1000,
            columns: vec![ParquetFileColumnBounds {
                field_id: 7,
                min: Scalar::String("10".into()),
                max: Scalar::String("80".into()),
                null_count: 0,
            }],
        };
        assert!(pruner.should_keep_file(&mismatched_type, None));
    }
}
