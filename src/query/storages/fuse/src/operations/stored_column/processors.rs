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
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::gen_mutation_stream_meta;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::ORIGIN_BLOCK_ID_COL_NAME;
use databend_common_expression::ORIGIN_BLOCK_ROW_NUM_COL_NAME;
use databend_common_expression::ORIGIN_VERSION_COL_NAME;
use databend_common_expression::TableSchema;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_pipeline::sources::PrefetchAsyncSource;
use databend_common_pipeline_transforms::AsyncTransform;
use databend_common_pipeline_transforms::processors::BlockMetaTransform;
use databend_common_pipeline_transforms::processors::UnknownMode;
use databend_common_sql::StreamContext;
use databend_common_sql::parse_computed_field_index_expr;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use log::debug;
use log::info;
use opendal::Operator;

use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::BlockReadContext;
use crate::io::BlockReader;
use crate::io::BlockWriter;
use crate::operations::MutationLogEntry;
use crate::operations::MutationLogs;
use crate::operations::create_column_group_block_builder;
use crate::operations::rewritten_column_group;
use crate::operations::stored_column::meta::BuiltStoredColumnGroup;
use crate::operations::stored_column::meta::StoredColumnRefreshInput;
use crate::operations::stored_column::meta::StoredColumnRefreshPartInfo;
use crate::statistics::ClusterStatsState;

const STORED_COLUMN_PROGRESS_LOG_STEP: usize = 10;

/// Pre-compiled stream-origin materialization helper for `CHANGE_TRACKING = true` tables.
struct CompiledStreamOrigin {
    field_indices: [FieldIndex; 3],
    col_ids: [ColumnId; 3],
    stream_ctx: StreamContext,
}

/// Pre-compiled expression metadata for every `STORED` computed column in the table schema.
pub struct CompiledStoredColumns {
    /// Keyed by top-level `ColumnId` of the stored column.
    by_col_id: HashMap<ColumnId, CompiledStoredColumn>,
    /// Keyed by top-level `ColumnId` -> table schema `FieldIndex`.
    field_index_by_col_id: HashMap<ColumnId, FieldIndex>,
    /// Leaf column IDs for each `FieldIndex` in `schema_with_stream`.
    leaf_ids_by_field_idx: Vec<Vec<ColumnId>>,
    /// Present when `CHANGE_TRACKING = true` so blocks with NULL stream-origin columns
    /// materialize `_origin_version` / `_origin_block_id` / `_origin_block_row_num` into `_cg/`.
    stream_origin: Option<CompiledStreamOrigin>,
    func_ctx: FunctionContext,
}

struct CompiledStoredColumn {
    /// Original schema `FieldIndex`es referenced by the stored expression (sorted).
    dep_field_indices: Vec<FieldIndex>,
    /// Expression bound against `0..dep_field_indices.len()` and cast to `output_type`.
    expr: Expr<FieldIndex>,
    output_type: DataType,
}

impl CompiledStoredColumns {
    pub fn try_new(
        ctx: &Arc<dyn TableContext>,
        schema: &TableSchema,
        change_tracking: bool,
        table_version: u64,
    ) -> Result<Self> {
        let data_schema = Arc::new(DataSchema::from(schema));
        let mut by_col_id = HashMap::new();
        let mut field_index_by_col_id = HashMap::with_capacity(schema.fields().len());
        let mut leaf_ids_by_field_idx = Vec::with_capacity(schema.fields().len());

        for (field_idx, field) in schema.fields().iter().enumerate() {
            field_index_by_col_id.insert(field.column_id(), field_idx);
            leaf_ids_by_field_idx.push(field.leaf_column_ids());
            let Some(ComputedExpr::Stored(sql)) = field.computed_expr() else {
                continue;
            };
            let bound = parse_computed_field_index_expr(ctx.clone(), data_schema.clone(), sql)?;
            let output_type: DataType = field.data_type().into();
            let bound = check_cast(None, false, bound, &output_type, &BUILTIN_FUNCTIONS)?;
            let dep_field_indices: Vec<FieldIndex> = bound
                .column_refs()
                .keys()
                .copied()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let local_map: HashMap<FieldIndex, usize> = dep_field_indices
                .iter()
                .enumerate()
                .map(|(local, &orig)| (orig, local))
                .collect();
            let expr = bound.project_column_ref(|orig| {
                local_map.get(orig).copied().ok_or_else(|| {
                    ErrorCode::Internal(format!("Missing stored column dep index {orig}"))
                })
            })?;
            by_col_id.insert(field.column_id(), CompiledStoredColumn {
                dep_field_indices,
                expr,
                output_type,
            });
        }

        let func_ctx = ctx.get_function_context()?;
        let stream_origin = if change_tracking {
            let names = [
                ORIGIN_VERSION_COL_NAME,
                ORIGIN_BLOCK_ID_COL_NAME,
                ORIGIN_BLOCK_ROW_NUM_COL_NAME,
            ];
            let mut field_indices = [0usize; 3];
            let mut col_ids = [0u32; 3];
            let mut stream_fields = Vec::with_capacity(3);
            for (slot, name) in names.iter().enumerate() {
                let idx = schema.index_of(name)?;
                let field = &schema.fields()[idx];
                field_indices[slot] = idx;
                col_ids[slot] = field.column_id();
                stream_fields.push(field.clone());
            }
            let stream_schema = TableSchema::new(stream_fields);
            let stream_ctx = StreamContext::try_create_with_input_schema(
                func_ctx.clone(),
                &stream_schema,
                table_version,
                false,
                false,
            )?;
            Some(CompiledStreamOrigin {
                field_indices,
                col_ids,
                stream_ctx,
            })
        } else {
            None
        };

        Ok(Self {
            by_col_id,
            field_index_by_col_id,
            leaf_ids_by_field_idx,
            stream_origin,
            func_ctx,
        })
    }

    /// Minimal sorted original-schema field indices needed to refresh `part`:
    /// base dependencies of `target_column_ids`, `coalesce_column_ids`, and (when
    /// materializing stream identity) the three stream-origin columns.
    fn input_projection(&self, part: &StoredColumnRefreshPartInfo) -> Result<Vec<FieldIndex>> {
        let mut indices = BTreeSet::new();
        for col_id in &part.target_column_ids {
            let compiled = self.by_col_id.get(col_id).ok_or_else(|| {
                ErrorCode::Internal(format!("Unknown stored column id {col_id} during refresh"))
            })?;
            indices.extend(compiled.dep_field_indices.iter().copied());
        }
        for col_id in &part.coalesce_column_ids {
            let field_idx = self.field_index_by_col_id.get(col_id).ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "Unknown coalesce column id {col_id} during refresh"
                ))
            })?;
            indices.insert(*field_idx);
        }
        if part.materialize_stream_origin
            && let Some(origin) = &self.stream_origin
        {
            indices.extend(origin.field_indices);
        }
        Ok(indices.into_iter().collect())
    }

    fn leaf_ids_for_projection(&self, projection: &[FieldIndex]) -> HashSet<ColumnId> {
        let mut leaves = HashSet::with_capacity(projection.len());
        for &idx in projection {
            leaves.extend(self.leaf_ids_by_field_idx[idx].iter().copied());
        }
        leaves
    }
}

/// Stage 1 (Async I/O): prefetches ONLY the minimal base dependency (and any coalesced `_cg/`
/// or stream-origin) Parquet column chunks via a pre-built `BlockReadContext` (`CachePolicy::READ_ONLY`),
/// keeping all `BlockReader` schema/default construction off `GlobalIORuntime`.
pub struct StoredColumnRefreshSource {
    ctx: Arc<dyn TableContext>,
    read_ctx: BlockReadContext,
    compiled: Arc<CompiledStoredColumns>,
    settings: ReadSettings,
    prefetch_num: usize,
}

impl StoredColumnRefreshSource {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        read_ctx: BlockReadContext,
        compiled: Arc<CompiledStoredColumns>,
        settings: ReadSettings,
        prefetch_num: usize,
    ) -> Self {
        Self {
            ctx,
            read_ctx,
            compiled,
            settings,
            prefetch_num,
        }
    }
}

#[async_trait::async_trait]
impl PrefetchAsyncSource for StoredColumnRefreshSource {
    const NAME: &'static str = "StoredColumnRefreshSource";
    const SKIP_EMPTY_DATA_BLOCK: bool = false;

    fn is_full(&self, prefetched: &[DataBlock]) -> bool {
        prefetched.len() >= self.prefetch_num
    }

    async fn generate(&mut self) -> Result<Option<DataBlock>> {
        let Some(part) = self.ctx.get_partition() else {
            return Ok(None);
        };
        let part = StoredColumnRefreshPartInfo::from_part(&part)?.clone();
        let projection = self.compiled.input_projection(&part)?;
        let needed_leaf_ids = self.compiled.leaf_ids_for_projection(&projection);
        let read_res = self
            .read_ctx
            .read_files_for_columns(
                &self.settings,
                &part.block_meta.data_files(),
                &needed_leaf_ids,
            )
            .await?;
        Ok(Some(DataBlock::empty_with_meta(Box::new(
            StoredColumnRefreshInput {
                part,
                projection,
                read_res,
            },
        ))))
    }
}

/// Stage 2 (Sync CPU): deserializes minimal source chunks, evaluates target `STORED`
/// expressions (and materializes stream-origin columns when required), and serializes
/// a single `_cg/` Parquet + Bloom + HLL payload per block.
pub struct BuildStoredColumnTransform {
    ctx: Arc<dyn TableContext>,
    table: FuseTable,
    base_reader: Arc<BlockReader>,
    readers: HashMap<Vec<FieldIndex>, Arc<BlockReader>>,
    scan_progress: Arc<Progress>,
    compiled: Arc<CompiledStoredColumns>,
    storage_format: FuseStorageFormat,
    table_meta_timestamps: TableMetaTimestamps,
    builders: HashMap<Vec<ColumnId>, BlockBuilder>,
}

impl BuildStoredColumnTransform {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        table: FuseTable,
        base_reader: Arc<BlockReader>,
        compiled: Arc<CompiledStoredColumns>,
        storage_format: FuseStorageFormat,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Self {
        Self {
            scan_progress: ctx.get_scan_progress(),
            ctx,
            table,
            base_reader,
            readers: HashMap::new(),
            compiled,
            storage_format,
            table_meta_timestamps,
            builders: HashMap::new(),
        }
    }

    fn reader_for_projection(&mut self, projection: &[FieldIndex]) -> Result<Arc<BlockReader>> {
        if let Some(reader) = self.readers.get(projection) {
            return Ok(Arc::clone(reader));
        }
        let reader = self
            .base_reader
            .change_projection(Projection::Columns(projection.to_vec()))?;
        self.readers.insert(projection.to_vec(), reader.clone());
        Ok(reader)
    }

    fn builder_for_columns(&mut self, output_col_ids: &[ColumnId]) -> Result<&BlockBuilder> {
        if !self.builders.contains_key(output_col_ids) {
            let col_set: HashSet<ColumnId> = output_col_ids.iter().copied().collect();
            let builder = create_column_group_block_builder(
                self.ctx.clone(),
                &self.table,
                &col_set,
                self.table_meta_timestamps,
            )?;
            self.builders.insert(output_col_ids.to_vec(), builder);
        }
        Ok(&self.builders[output_col_ids])
    }
}

impl BlockMetaTransform<StoredColumnRefreshInput> for BuildStoredColumnTransform {
    const UNKNOWN_MODE: UnknownMode = UnknownMode::Pass;
    const NAME: &'static str = "BuildStoredColumnTransform";

    fn transform(&mut self, input: StoredColumnRefreshInput) -> Result<Vec<DataBlock>> {
        self.ctx
            .check_aborting()
            .map_err(|e| e.with_context("building stored column group"))?;

        let StoredColumnRefreshInput {
            part,
            projection,
            read_res,
        } = input;

        let block_reader = self.reader_for_projection(&projection)?;
        let num_rows = part.block_meta.row_count as usize;
        let input_block = block_reader.deserialize_files(
            num_rows,
            &part.block_meta.data_files(),
            read_res.columns_chunks()?,
            &self.storage_format,
        )?;
        self.scan_progress.incr(&ProgressValues {
            rows: input_block.num_rows(),
            bytes: input_block.memory_size(),
        });

        let extra_stream = if part.materialize_stream_origin { 3 } else { 0 };
        let mut output_entries: HashMap<ColumnId, BlockEntry> = HashMap::with_capacity(
            part.target_column_ids.len() + part.coalesce_column_ids.len() + extra_stream,
        );

        // Evaluate each target stored column expression on the decoded source columns.
        for &col_id in &part.target_column_ids {
            let compiled = self.compiled.by_col_id.get(&col_id).ok_or_else(|| {
                ErrorCode::Internal(format!("Unknown stored column id {col_id} during refresh"))
            })?;
            let dep_cols = compiled
                .dep_field_indices
                .iter()
                .map(|orig_idx| {
                    let offset = projection.binary_search(orig_idx).map_err(|_| {
                        ErrorCode::Internal(format!(
                            "Missing projected dependency field {orig_idx} during refresh"
                        ))
                    })?;
                    Ok(input_block.get_by_offset(offset).clone())
                })
                .collect::<Result<Vec<_>>>()?;
            let eval_block = DataBlock::new(dep_cols, num_rows);
            let evaluator =
                Evaluator::new(&eval_block, &self.compiled.func_ctx, &BUILTIN_FUNCTIONS);
            let val = evaluator.run(&compiled.expr)?;
            output_entries.insert(
                col_id,
                BlockEntry::new(val, || (compiled.output_type.clone(), num_rows)),
            );
        }

        // Carry over coalesced secondary `_cg/` columns untouched.
        for &col_id in &part.coalesce_column_ids {
            let orig_idx = self
                .compiled
                .field_index_by_col_id
                .get(&col_id)
                .ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "Unknown coalesce column id {col_id} during refresh"
                    ))
                })?;
            let offset = projection.binary_search(orig_idx).map_err(|_| {
                ErrorCode::Internal(format!(
                    "Missing projected coalesce field {orig_idx} during refresh"
                ))
            })?;
            output_entries.insert(col_id, input_block.get_by_offset(offset).clone());
        }

        // Materialize stream-origin columns for change-tracked blocks whose rows still carry
        // implicit (NULL) identity, so updating `block_meta.location` preserves stream semantics.
        if part.materialize_stream_origin
            && let Some(origin) = &self.compiled.stream_origin
        {
            let stream_cols = origin
                .field_indices
                .iter()
                .map(|orig_idx| {
                    let offset = projection.binary_search(orig_idx).map_err(|_| {
                        ErrorCode::Internal(format!(
                            "Missing projected stream field {orig_idx} during refresh"
                        ))
                    })?;
                    Ok(input_block.get_by_offset(offset).clone())
                })
                .collect::<Result<Vec<_>>>()?;
            let stream_block = DataBlock::new(stream_cols, num_rows);
            let stream_meta = gen_mutation_stream_meta(None, &part.block_meta.location.0)?;
            let materialized = origin.stream_ctx.apply(stream_block, &stream_meta)?;
            for (slot, &col_id) in origin.col_ids.iter().enumerate() {
                output_entries.insert(col_id, materialized.get_by_offset(slot).clone());
            }
        }

        // Drop decoded source columns before serializing the compact `_cg/` file.
        drop(input_block);

        // Assemble output columns in `builder.source_schema` field order.
        let mut key: Vec<ColumnId> = output_entries.keys().copied().collect();
        key.sort_unstable();
        let builder = self.builder_for_columns(&key)?;
        let ordered_cols = builder
            .source_schema
            .fields()
            .iter()
            .map(|f| {
                output_entries.remove(&f.column_id()).ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "Missing output entry for column '{}' (id={})",
                        f.name(),
                        f.column_id()
                    ))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let output_block = DataBlock::new(ordered_cols, num_rows);

        let serialized = builder.build(output_block, |block, _| {
            Ok(ClusterStatsState {
                data_block: block,
                cluster_stats: None,
                column_min_max: HashMap::new(),
            })
        })?;

        Ok(vec![DataBlock::empty_with_meta(Box::new(
            BuiltStoredColumnGroup {
                index: part.index,
                serialized,
            },
        ))])
    }
}

/// Stage 3 (Async I/O): uploads `_cg/` Parquet + Bloom files and emits
/// `MutationLogEntry::AppendColumnGroup`.
#[derive(Clone)]
pub struct WriteStoredColumnTransform {
    operator: Operator,
    processed: Arc<AtomicUsize>,
    total_blocks: usize,
}

impl WriteStoredColumnTransform {
    pub fn create(operator: Operator, processed: Arc<AtomicUsize>, total_blocks: usize) -> Self {
        Self {
            operator,
            processed,
            total_blocks,
        }
    }
}

#[async_trait::async_trait]
impl AsyncTransform for WriteStoredColumnTransform {
    const NAME: &'static str = "WriteStoredColumnTransform";

    async fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        let BuiltStoredColumnGroup { index, serialized } = block
            .get_owned_meta()
            .and_then(BuiltStoredColumnGroup::downcast_from)
            .ok_or_else(|| ErrorCode::Internal("Missing BuiltStoredColumnGroup meta"))?;

        let written = BlockWriter::write_down(&self.operator, serialized).await?;
        let column_group = rewritten_column_group(written);

        let done = self.processed.fetch_add(1, Ordering::Relaxed) + 1;
        if done == 1
            || done == self.total_blocks
            || done.is_multiple_of(STORED_COLUMN_PROGRESS_LOG_STEP)
        {
            info!(
                "Stored column refresh progress: {}/{}",
                done, self.total_blocks
            );
        } else {
            debug!(
                "Stored column refresh progress: {}/{}",
                done, self.total_blocks
            );
        }

        Ok(MutationLogs {
            entries: vec![MutationLogEntry::AppendColumnGroup {
                index,
                column_group: Box::new(column_group),
            }],
            ..Default::default()
        }
        .into())
    }
}
