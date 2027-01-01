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
use std::collections::HashMap;
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::LazyLock;

use arrow_array::Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_cast::cast;
use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::Expr;
use databend_common_expression::FunctionCall;
use databend_common_expression::FunctionID;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::decimal::DecimalDataType;
use databend_common_expression::types::decimal::DecimalSize;
use databend_common_functions::local::LocalFunction;
use databend_common_functions::local_fn;
use databend_common_storage::read_metadata_async;
use databend_storages_common_cache::CacheManager;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::future::try_join_all;
use futures::stream;
use lru::LruCache;
use opendal::Operator;
use opendal::Reader;
use parking_lot::Mutex;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::arrow::arrow_reader::RowSelector;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::statistics::Statistics as ParquetColumnStats;
use parquet::schema::types::SchemaDescriptor;
use roaring::RoaringTreemap;
use tokio::sync::OnceCell;

use super::RowGroupReader;
use super::deletion_vector::estimate_dv_treemap_bytes;
use super::deletion_vector::read_deletion_vector_blob;
use crate::DeleteType;
use crate::ParquetFileReader;
use crate::meta::read_metadata_async_cached;
use crate::parquet_part::DeleteTask;
use crate::parquet_reader::chunk_cache::ParquetChunkCache;
use crate::parquet_reader::predicate::ParquetPredicate;
use crate::parquet_reader::predicate::build_predicate;
use crate::read_schema::ParquetReadSchema;

/// Iceberg v2 reserved field IDs in position delete files (`file_path`, `pos`).
const POS_DELETE_FILE_PATH_ID: i32 = 2_147_483_546;
const POS_DELETE_POS_ID: i32 = 2_147_483_545;

#[derive(Clone, Debug)]
struct EqualityDeleteField {
    id: i32,
    table_field: TableField,
    arrow_field: arrow_schema::Field,
}

#[derive(Clone)]
struct EqualityDeleteClause {
    predicate: Expr<String>,
    fields: Vec<EqualityDeleteField>,
}

type PositionDeleteRgMap = Arc<HashMap<String, Vec<i64>>>;
type PositionDeleteRgKey = (String, usize);
type EqualityDeleteKey = (String, Vec<i32>);
type DeletionVectorKey = (String, u64, u64);
type PosFooterCell = Arc<OnceCell<ArrowReaderMetadata>>;
type PosRgCell = Arc<OnceCell<PositionDeleteRgMap>>;
type EqClauseCell = Arc<OnceCell<Option<EqualityDeleteClause>>>;
type DvBlobCell = Arc<OnceCell<Arc<RoaringTreemap>>>;

const MAX_CACHED_DELETE_FOOTERS: usize = 256;
const MAX_CACHED_DELETE_ENTRIES: usize = 2048;
const MAX_CONCURRENT_POS_DELETE_RGS: usize = 4;
const MAX_DECODED_POS_DELETE_BYTES: usize = 64 * 1024 * 1024;
const MAX_DECODED_EQ_DELETE_BYTES: usize = 32 * 1024 * 1024;
const MAX_DECODED_DV_BYTES: usize = 32 * 1024 * 1024;

struct SizedCell<V> {
    cell: Arc<OnceCell<V>>,
    bytes: usize,
}

struct ByteBoundedCellCache<K, V> {
    entries: LruCache<K, SizedCell<V>>,
    used_bytes: usize,
    max_bytes: usize,
}

impl<K: Eq + Hash + Clone, V> ByteBoundedCellCache<K, V> {
    fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            entries: LruCache::new(
                NonZeroUsize::new(max_entries.max(1)).expect("non-zero capacity"),
            ),
            used_bytes: 0,
            max_bytes,
        }
    }

    fn cell_for(&mut self, key: K) -> Arc<OnceCell<V>> {
        if let Some(entry) = self.entries.get(&key) {
            return entry.cell.clone();
        }
        let cell = Arc::new(OnceCell::new());
        if let Some((_, evicted)) = self.entries.push(key, SizedCell {
            cell: cell.clone(),
            bytes: 0,
        }) {
            self.used_bytes = self.used_bytes.saturating_sub(evicted.bytes);
        }
        cell
    }

    fn record_size(&mut self, key: &K, bytes: usize) {
        let recorded = bytes.max(1);
        if let Some(entry) = self.entries.get_mut(key)
            && entry.bytes == 0
        {
            entry.bytes = recorded;
            self.used_bytes = self.used_bytes.saturating_add(recorded);
        }
        while self.used_bytes > self.max_bytes {
            let Some((_, evicted)) = self.entries.pop_lru() else {
                self.used_bytes = 0;
                break;
            };
            self.used_bytes = self.used_bytes.saturating_sub(evicted.bytes);
        }
    }
}

fn estimate_pos_rg_bytes(map: &HashMap<String, Vec<i64>>) -> usize {
    map.iter()
        .map(|(path, vec)| {
            path.capacity() + vec.capacity() * size_of::<i64>() + size_of::<(String, Vec<i64>)>()
        })
        .sum()
}

fn estimate_expr_bytes(expr: &Expr<String>) -> usize {
    match expr {
        Expr::Constant(constant) => 96 + constant.scalar.as_ref().memory_size(),
        Expr::ColumnRef(col) => 96 + col.id.capacity() + col.display_name.capacity(),
        Expr::LambdaFunctionCall(_) => 96,
        Expr::Cast(cast) => 96 + estimate_expr_bytes(&cast.expr),
        Expr::FunctionCall(call) => 128 + call.args.iter().map(estimate_expr_bytes).sum::<usize>(),
    }
}

fn estimate_eq_clause_bytes(clause: &Option<EqualityDeleteClause>) -> usize {
    match clause {
        None => 64,
        Some(c) => {
            estimate_expr_bytes(&c.predicate)
                + c.fields.len() * size_of::<EqualityDeleteField>()
                + 64
        }
    }
}

/// Node-level bounded single-flight cache of decoded Iceberg delete files shared across all files
/// and row-group buckets in a scan. Position-delete footers and overlapping row groups are decoded
/// at most once per `(delete_path, rg_idx)` within the working-set byte budget, and equality-delete
/// clauses at most once per `(delete_path, equality_ids)`.
pub(crate) struct DeleteCache {
    pos_footers: Mutex<LruCache<String, PosFooterCell>>,
    pos_row_groups: Mutex<ByteBoundedCellCache<PositionDeleteRgKey, PositionDeleteRgMap>>,
    eq_clauses: Mutex<ByteBoundedCellCache<EqualityDeleteKey, Option<EqualityDeleteClause>>>,
    dv_blobs: Mutex<ByteBoundedCellCache<DeletionVectorKey, Arc<RoaringTreemap>>>,
}

impl Default for DeleteCache {
    fn default() -> Self {
        Self::with_limits(
            MAX_CACHED_DELETE_FOOTERS,
            MAX_CACHED_DELETE_ENTRIES,
            MAX_DECODED_POS_DELETE_BYTES,
            MAX_DECODED_EQ_DELETE_BYTES,
        )
    }
}

impl DeleteCache {
    pub(crate) fn global() -> &'static Arc<Self> {
        static GLOBAL_DELETE_CACHE: LazyLock<Arc<DeleteCache>> =
            LazyLock::new(|| Arc::new(DeleteCache::default()));
        &GLOBAL_DELETE_CACHE
    }

    fn with_limits(
        max_footers: usize,
        max_entries: usize,
        max_pos_bytes: usize,
        max_eq_bytes: usize,
    ) -> Self {
        Self {
            pos_footers: Mutex::new(LruCache::new(
                NonZeroUsize::new(max_footers.max(1)).expect("non-zero capacity"),
            )),
            pos_row_groups: Mutex::new(ByteBoundedCellCache::new(max_entries, max_pos_bytes)),
            eq_clauses: Mutex::new(ByteBoundedCellCache::new(max_entries, max_eq_bytes)),
            dv_blobs: Mutex::new(ByteBoundedCellCache::new(max_entries, MAX_DECODED_DV_BYTES)),
        }
    }

    fn pos_footer_cell(&self, key: &str) -> PosFooterCell {
        let mut map = self.pos_footers.lock();
        if let Some(cell) = map.get(key) {
            return cell.clone();
        }
        let cell = Arc::new(OnceCell::new());
        map.put(key.to_owned(), cell.clone());
        cell
    }

    fn pos_rg_cell(&self, key: &str, rg_idx: usize) -> PosRgCell {
        self.pos_row_groups
            .lock()
            .cell_for((key.to_owned(), rg_idx))
    }

    fn record_pos_rg(&self, key: &str, rg_idx: usize, map: &PositionDeleteRgMap) {
        let bytes = estimate_pos_rg_bytes(map);
        self.pos_row_groups
            .lock()
            .record_size(&(key.to_owned(), rg_idx), bytes);
    }

    fn eq_clause_cell(&self, key: &str, equality_ids: &[i32]) -> EqClauseCell {
        self.eq_clauses
            .lock()
            .cell_for((key.to_owned(), equality_ids.to_vec()))
    }

    fn record_eq_clause(
        &self,
        key: &str,
        equality_ids: &[i32],
        clause: &Option<EqualityDeleteClause>,
    ) {
        let bytes = estimate_eq_clause_bytes(clause);
        self.eq_clauses
            .lock()
            .record_size(&(key.to_owned(), equality_ids.to_vec()), bytes);
    }

    fn dv_cell(&self, key: &str, offset: u64, size: u64) -> DvBlobCell {
        self.dv_blobs
            .lock()
            .cell_for((key.to_owned(), offset, size))
    }

    fn record_dv(&self, key: &str, offset: u64, size: u64, bitmap: &RoaringTreemap) {
        let bytes = estimate_dv_treemap_bytes(bitmap);
        self.dv_blobs
            .lock()
            .record_size(&(key.to_owned(), offset, size), bytes);
    }
}

enum DeleteResult {
    Positions(Vec<i64>),
    DeletionVector(Arc<RoaringTreemap>),
    Equality(Option<EqualityDeleteClause>),
}

/// The rows of a data file, or of a run of its row groups, kept by its delete files.
#[derive(Debug)]
pub struct DeleteFilter {
    pub(super) row_selection: RowSelection,
    /// Passes the rows kept by the equality delete files, if there are any.
    pub(super) predicate: Option<Arc<ParquetPredicate>>,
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

fn build_delete_read_schema(
    arrow_fields: Vec<arrow_schema::Field>,
    table_read_schema: Option<&ParquetReadSchema>,
    file_non_null_fill_ids: &[i32],
) -> ParquetReadSchema {
    let mut non_null_fill_ids = table_read_schema
        .map(|schema| schema.non_null_fill_ids().clone())
        .unwrap_or_default();
    non_null_fill_ids.extend(file_non_null_fill_ids.iter().copied());
    let default_values = table_read_schema
        .map(|schema| schema.default_values().clone())
        .unwrap_or_default();
    ParquetReadSchema::new(arrow_schema::Schema::new(arrow_fields))
        .with_non_null_fill_ids(non_null_fill_ids)
        .with_default_values(default_values)
}

impl RowGroupReader {
    /// Load the deletes of a data file off `GlobalIORuntime`, to be split by row group
    /// with [`DeleteFilter::split_off`].
    pub(crate) async fn load_deletes(
        self: &Arc<Self>,
        parquet_meta: &ParquetMetaData,
        data_file_path: &str,
        file_non_null_fill_ids: &[i32],
        delete_files: &[DeleteTask],
    ) -> Result<DeleteFilter> {
        let num_rows: u64 = parquet_meta
            .row_groups()
            .iter()
            .map(|row_group| row_group.num_rows() as u64)
            .sum();
        let reader = self.clone();
        let data_file_path = data_file_path.to_owned();
        let file_non_null_fill_ids = file_non_null_fill_ids.to_vec();
        let delete_files = delete_files.to_vec();

        GlobalQueryRuntime::run("Parquet::load_deletes", async move {
            let batch_size = reader.ctx.get_settings().get_parquet_max_block_size()? as usize;
            let futures = delete_files.iter().map(|delete| {
                let reader = reader.clone();
                let data_file_path = data_file_path.as_str();
                async move {
                    let (op, path) = reader.op_registry.get_operator_path(&delete.path)?;
                    let scoped_key = if ParquetChunkCache::is_cacheable_operator(&op) {
                        format!("{}:{path}", ParquetChunkCache::storage_id(&op))
                    } else {
                        let addr = Arc::as_ptr(&op.clone().into_inner()) as *const () as usize;
                        format!("mem@{addr:x}:{path}")
                    };
                    match delete.ty {
                        DeleteType::Position => {
                            let positions = load_position_deletes_cached(
                                &reader.delete_cache,
                                &scoped_key,
                                op,
                                path,
                                data_file_path,
                                batch_size,
                            )
                            .await?;
                            Result::Ok(DeleteResult::Positions(positions))
                        }
                        DeleteType::Equality => {
                            let eq = load_equality_deletes_cached(
                                &reader.delete_cache,
                                &scoped_key,
                                &reader.table_schema,
                                &delete.equality_ids,
                                op,
                                path,
                                batch_size,
                            )
                            .await?;
                            Result::Ok(DeleteResult::Equality(eq))
                        }
                        DeleteType::DeletionVector {
                            content_offset,
                            content_size_in_bytes,
                        } => {
                            let dv = load_deletion_vector_cached(
                                &reader.delete_cache,
                                &scoped_key,
                                op,
                                path,
                                content_offset,
                                content_size_in_bytes,
                            )
                            .await?;
                            Result::Ok(DeleteResult::DeletionVector(dv))
                        }
                    }
                }
            });

            let mut positional_deletes = Vec::new();
            let mut deletion_vectors: Vec<Arc<RoaringTreemap>> = Vec::new();
            let mut equality_clauses = Vec::new();

            for result in try_join_all(futures).await? {
                match result {
                    DeleteResult::Positions(positions) => {
                        positional_deletes.extend_from_slice(&positions);
                    }
                    DeleteResult::DeletionVector(dv) => {
                        deletion_vectors.push(dv);
                    }
                    DeleteResult::Equality(Some(clause)) => {
                        equality_clauses.push(clause);
                    }
                    DeleteResult::Equality(None) => {}
                }
            }

            let row_selection = match (deletion_vectors.as_slice(), positional_deletes.is_empty()) {
                ([], _) => build_deletes_row_selection(num_rows, positional_deletes),
                ([single_dv], true) => {
                    build_deletes_row_selection_from_treemap(num_rows, single_dv.as_ref())
                }
                _ => {
                    let mut merged = deletion_vectors[0].as_ref().clone();
                    for extra_dv in &deletion_vectors[1..] {
                        merged |= extra_dv.as_ref();
                    }
                    for pos in positional_deletes {
                        if let Ok(pos_u64) = u64::try_from(pos) {
                            merged.insert(pos_u64);
                        }
                    }
                    build_deletes_row_selection_from_treemap(num_rows, &merged)
                }
            };
            let (equality_predicates, equality_fields) =
                unify_equality_delete_clauses(equality_clauses)?;
            let Some(equality_expr) = balanced_bool_tree(equality_predicates, local_fn!("and"))?
            else {
                return Ok(DeleteFilter {
                    row_selection,
                    predicate: None,
                });
            };

            let (table_fields, arrow_fields): (Vec<_>, Vec<_>) =
                equality_fields.into_values().unzip();
            let indices: Vec<usize> = (0..table_fields.len()).collect();
            let delete_table_schema =
                TableSchema::new_from_column_ids(table_fields, Default::default(), 0);
            let table_read_schema = reader
                .schema_resolver
                .as_ref()
                .map(|resolver| resolver.read_schema());
            let delete_read_schema = build_delete_read_schema(
                arrow_fields,
                table_read_schema.as_deref(),
                &file_non_null_fill_ids,
            );
            let prewhere_info = PrewhereInfo {
                output_columns: Projection::Columns(indices.clone()),
                prewhere_columns: Projection::Columns(indices),
                remain_columns: Projection::Columns(vec![]),
                filter: equality_expr.as_remote_expr(),
                virtual_column_ids: None,
            };
            let (predicate, _) = build_predicate(
                reader.ctx.get_function_context()?,
                &prewhere_info,
                &delete_table_schema,
                &reader.schema_desc,
                reader.arrow_schema.as_ref(),
                Some(&delete_read_schema),
            )?;
            Ok(DeleteFilter {
                row_selection,
                predicate: Some(predicate),
            })
        })
        .await
    }
}

async fn read_delete_arrow_metadata(op: &Operator, path: &str) -> Result<ArrowReaderMetadata> {
    let meta = if GlobalInstance::try_get::<Arc<CacheManager>>().is_some() {
        read_metadata_async_cached(path, op, None, path).await?
    } else {
        Arc::new(read_metadata_async(path, op, None).await?)
    };
    Ok(ArrowReaderMetadata::try_new(
        meta,
        ArrowReaderOptions::new(),
    )?)
}

async fn decode_position_delete_row_group(
    op: Operator,
    path: &str,
    arrow_meta: ArrowReaderMetadata,
    rg_idx: usize,
    path_leaf: usize,
    pos_leaf: usize,
    batch_size: usize,
) -> Result<PositionDeleteRgMap> {
    let reader: Reader = op.reader(path).await?;
    // `ParquetRecordBatchStreamBuilder::new_with_metadata` never calls `get_metadata`,
    // so `size = 0` avoids an extra `op.stat(path)` round-trip per row group.
    let file_reader = ParquetFileReader::new(reader, 0);
    let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(file_reader, arrow_meta);
    let projection = ProjectionMask::leaves(builder.parquet_schema(), [path_leaf, pos_leaf]);
    let (path_col_idx, pos_col_idx) = if path_leaf < pos_leaf { (0, 1) } else { (1, 0) };
    let mut stream = builder
        .with_row_groups(vec![rg_idx])
        .with_projection(projection)
        .with_batch_size(batch_size)
        .build()?;

    let mut by_file: HashMap<String, Vec<i64>> = HashMap::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let raw_paths = batch.column(path_col_idx);
        let paths_arr = if raw_paths.data_type() == &arrow_schema::DataType::Utf8 {
            raw_paths.clone()
        } else {
            cast(raw_paths.as_ref(), &arrow_schema::DataType::Utf8)?
        };
        let raw_pos = batch.column(pos_col_idx);
        let pos_arr = if raw_pos.data_type() == &arrow_schema::DataType::Int64 {
            raw_pos.clone()
        } else {
            cast(raw_pos.as_ref(), &arrow_schema::DataType::Int64)?
        };

        let file_paths = paths_arr
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                ErrorCode::ParquetFileInvalid("Invalid file_path column in position delete file")
            })?;
        let positions = pos_arr
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                ErrorCode::ParquetFileInvalid("Invalid pos column in position delete file")
            })?;

        for row in 0..batch.num_rows() {
            if !file_paths.is_null(row) && !positions.is_null(row) {
                let target = file_paths.value(row);
                let pos = positions.value(row);
                if let Some(vec) = by_file.get_mut(target) {
                    vec.push(pos);
                } else {
                    by_file.insert(target.to_owned(), vec![pos]);
                }
            }
        }
    }
    Ok(Arc::new(by_file))
}

async fn load_position_deletes_cached(
    cache: &DeleteCache,
    cache_key: &str,
    op: Operator,
    path: &str,
    data_file_path: &str,
    batch_size: usize,
) -> Result<Vec<i64>> {
    let footer_cell = cache.pos_footer_cell(cache_key);
    let arrow_meta = footer_cell
        .get_or_try_init(|| read_delete_arrow_metadata(&op, path))
        .await?;

    let file_schema = arrow_meta.parquet_schema();
    let (path_leaf, pos_leaf) = resolve_position_delete_leaves(file_schema, path)?;
    let selected_rgs = prune_position_delete_row_groups(
        arrow_meta.metadata().row_groups(),
        path_leaf,
        data_file_path.as_bytes(),
    );
    if selected_rgs.is_empty() {
        return Ok(Vec::new());
    }

    let mut rg_stream = stream::iter(selected_rgs)
        .map(|rg_idx| {
            let rg_cell = cache.pos_rg_cell(cache_key, rg_idx);
            let op = op.clone();
            let arrow_meta = arrow_meta.clone();
            async move {
                let map = rg_cell
                    .get_or_try_init(|| {
                        decode_position_delete_row_group(
                            op, path, arrow_meta, rg_idx, path_leaf, pos_leaf, batch_size,
                        )
                    })
                    .await?;
                cache.record_pos_rg(cache_key, rg_idx, map);
                Result::Ok(map.get(data_file_path).cloned().unwrap_or_default())
            }
        })
        .buffer_unordered(MAX_CONCURRENT_POS_DELETE_RGS);

    let mut positional_deletes = Vec::new();
    while let Some(positions) = rg_stream.try_next().await? {
        positional_deletes.extend_from_slice(&positions);
    }
    Ok(positional_deletes)
}

#[cfg(test)]
async fn load_position_deletes(
    op: Operator,
    path: &str,
    data_file_path: &str,
    batch_size: usize,
) -> Result<Vec<i64>> {
    let cache = DeleteCache::default();
    load_position_deletes_cached(&cache, path, op, path, data_file_path, batch_size).await
}

fn resolve_position_delete_leaves(
    file_schema: &SchemaDescriptor,
    path: &str,
) -> Result<(usize, usize)> {
    let find_leaf = |id: i32, fallback_name: &str| {
        file_schema
            .columns()
            .iter()
            .position(|col| {
                let info = col.self_type().get_basic_info();
                col.path().parts().len() == 1 && info.has_id() && info.id() == id
            })
            .or_else(|| {
                file_schema
                    .columns()
                    .iter()
                    .position(|col| col.path().parts() == [fallback_name])
            })
            .ok_or_else(|| {
                ErrorCode::ParquetFileInvalid(format!(
                    "Position delete file {path} is missing column '{fallback_name}' (field ID {id})"
                ))
            })
    };
    let path_leaf = find_leaf(POS_DELETE_FILE_PATH_ID, "file_path")?;
    let pos_leaf = find_leaf(POS_DELETE_POS_ID, "pos")?;
    Ok((path_leaf, pos_leaf))
}

fn prune_position_delete_row_groups(
    row_groups: &[RowGroupMetaData],
    path_leaf: usize,
    target_path: &[u8],
) -> Vec<usize> {
    row_groups
        .iter()
        .enumerate()
        .filter_map(|(idx, rg)| {
            if let Some(col_stats) = rg.column(path_leaf).statistics()
                && !col_stats.is_min_max_deprecated()
                && let ParquetColumnStats::ByteArray(stats) = col_stats
                && let (Some(min), Some(max)) = (stats.min_bytes_opt(), stats.max_bytes_opt())
                && (target_path < min || target_path > max)
            {
                return None;
            }
            Some(idx)
        })
        .collect()
}

async fn load_equality_deletes_cached(
    cache: &DeleteCache,
    cache_key: &str,
    table_schema: &TableSchema,
    equality_ids: &[i32],
    op: Operator,
    path: &str,
    batch_size: usize,
) -> Result<Option<EqualityDeleteClause>> {
    let cell = cache.eq_clause_cell(cache_key, equality_ids);
    let clause = cell
        .get_or_try_init(|| load_equality_deletes(table_schema, equality_ids, op, path, batch_size))
        .await?
        .clone();
    cache.record_eq_clause(cache_key, equality_ids, &clause);
    Ok(clause)
}

async fn load_deletion_vector_cached(
    cache: &DeleteCache,
    cache_key: &str,
    op: Operator,
    path: &str,
    content_offset: u64,
    content_size_in_bytes: u64,
) -> Result<Arc<RoaringTreemap>> {
    let cell = cache.dv_cell(cache_key, content_offset, content_size_in_bytes);
    let bitmap = cell
        .get_or_try_init(|| {
            read_deletion_vector_blob(op, path, content_offset, content_size_in_bytes)
        })
        .await?
        .clone();
    cache.record_dv(cache_key, content_offset, content_size_in_bytes, &bitmap);
    Ok(bitmap)
}

async fn load_equality_deletes(
    table_schema: &TableSchema,
    equality_ids: &[i32],
    op: Operator,
    path: &str,
    batch_size: usize,
) -> Result<Option<EqualityDeleteClause>> {
    let arrow_meta = read_delete_arrow_metadata(&op, path).await?;
    let reader: Reader = op.reader(path).await?;
    let reader = ParquetFileReader::new(reader, 0);
    let mut stream = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta)
        .with_batch_size(batch_size)
        .build()?;

    let mut row_matches = Vec::new();
    let mut fields = Vec::new();
    while let Some(record_batch) = stream.next().await {
        let record_batch = record_batch?;
        if record_batch.num_columns() == 0 {
            return Ok(None);
        }
        let batch_fields = collect_equality_delete_rows(
            table_schema,
            equality_ids,
            path,
            &record_batch,
            &mut row_matches,
        )?;
        if fields.is_empty() {
            fields = batch_fields;
        }
    }
    if row_matches.is_empty() {
        return Ok(None);
    }
    Ok(Some(EqualityDeleteClause {
        predicate: build_equality_delete_filter(row_matches)?,
        fields,
    }))
}

/// Build the row selection of a data file from the positions deleted in it.
///
/// Positions may come unsorted and repeated, since several position delete
/// files can delete the same row. Positions out of the file are ignored.
pub(super) fn build_deletes_row_selection(
    num_rows: u64,
    positional_deletes: Vec<i64>,
) -> RowSelection {
    // The selection covers the whole file, and is split by row group when
    // reading each of them.
    RowSelection::from(deletes_row_selectors(num_rows, positional_deletes))
}

pub(super) fn build_deletes_row_selection_from_treemap(
    num_rows: u64,
    deleted: &RoaringTreemap,
) -> RowSelection {
    let mut results: Vec<RowSelector> = Vec::new();
    let mut current_idx: u64 = 0;
    for deleted_idx in deleted.iter().take_while(|pos| *pos < num_rows) {
        if current_idx < deleted_idx {
            results.push(RowSelector::select((deleted_idx - current_idx) as usize));
            results.push(RowSelector::skip(1));
        } else {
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
    RowSelection::from(results)
}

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

fn eq_delete_col_name(field_id: i32) -> String {
    format!("__iceberg_eq_del_{field_id}")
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
) -> Result<Vec<EqualityDeleteField>> {
    if equality_ids.is_empty() {
        return Err(ErrorCode::StorageOther(format!(
            "Iceberg equality delete file {path} has no equality field ids"
        )));
    }

    let schema = record_batch.schema_ref();
    let mut columns = Vec::with_capacity(equality_ids.len());
    let mut resolved_fields = Vec::with_capacity(equality_ids.len());

    for &field_id in equality_ids {
        let field_idx = schema
            .fields()
            .iter()
            .position(|field| parquet_field_id(field) == Some(field_id))
            .ok_or_else(|| {
                if schema
                    .fields()
                    .iter()
                    .any(|field| has_nested_field_id(field, field_id))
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

        let col_name = eq_delete_col_name(field_id);
        // Bind by field ID: if the column still exists in `table_schema`, use its current
        // (possibly promoted) type; if it was later dropped, fall back to the delete file's
        // type so historical rows deleted before `DROP COLUMN` are still filtered out.
        let target_data_type = match table_schema
            .fields()
            .iter()
            .find(|field| field.column_id() as i32 == field_id)
        {
            Some(table_field) => table_field.data_type().wrap_nullable(),
            None => TableField::from_foreign_arrow(schema.field(field_idx))?
                .data_type()
                .wrap_nullable(),
        };
        let target_table_field =
            TableField::new_from_column_id(&col_name, target_data_type, field_id as u32);
        let target_arrow_field = arrow_schema::Field::from(&target_table_field).with_metadata(
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), field_id.to_string())]),
        );

        let raw_col = record_batch.column(field_idx);
        let aligned_col = if raw_col.data_type() == target_arrow_field.data_type() {
            raw_col.clone()
        } else {
            cast(raw_col.as_ref(), target_arrow_field.data_type())?
        };
        let expr_type = DataType::from(target_table_field.data_type());
        let values = Column::from_foreign_arrow(aligned_col, &expr_type)?;
        let column_expr = Expr::ColumnRef(ColumnRef {
            span: None,
            id: col_name.clone(),
            data_type: expr_type.clone(),
            display_name: col_name,
        });
        columns.push((column_expr, values, expr_type.remove_nullable()));
        resolved_fields.push(EqualityDeleteField {
            id: field_id,
            table_field: target_table_field,
            arrow_field: target_arrow_field,
        });
    }

    row_matches.reserve(record_batch.num_rows());
    for row in 0..record_batch.num_rows() {
        let mut column_matches = Vec::with_capacity(columns.len());
        for (column_expr, values, value_type) in &columns {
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
    Ok(resolved_fields)
}

fn parquet_field_id(field: &arrow_schema::Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|value| value.parse::<i32>().ok())
}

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
    local_fn!("is_true").call(vec![eq])
}

/// Widens two Iceberg primitive equality-delete column types when a column underwent schema
/// promotion (`Int32 -> Int64`, `Float32 -> Float64`, `Decimal(p1, s) -> Decimal(p2, s)`) and
/// was later dropped from `table_schema`, so multiple delete files referencing the same dropped
/// `field_id` agree on a single lossless synthetic read field and expression type.
fn widen_equality_delete_type(lhs: &TableDataType, rhs: &TableDataType) -> Option<TableDataType> {
    let lhs_inner = lhs.remove_nullable();
    let rhs_inner = rhs.remove_nullable();
    if lhs_inner == rhs_inner {
        return Some(lhs_inner.wrap_nullable());
    }
    let widened = match (&lhs_inner, &rhs_inner) {
        (TableDataType::Number(a), TableDataType::Number(b)) => {
            let signed_rank = |n: &NumberDataType| match n {
                NumberDataType::Int8 => Some(1u8),
                NumberDataType::Int16 => Some(2),
                NumberDataType::Int32 => Some(3),
                NumberDataType::Int64 => Some(4),
                _ => None,
            };
            let unsigned_rank = |n: &NumberDataType| match n {
                NumberDataType::UInt8 => Some(1u8),
                NumberDataType::UInt16 => Some(2),
                NumberDataType::UInt32 => Some(3),
                NumberDataType::UInt64 => Some(4),
                _ => None,
            };
            let float_rank = |n: &NumberDataType| match n {
                NumberDataType::Float32 => Some(1u8),
                NumberDataType::Float64 => Some(2),
                _ => None,
            };
            if let (Some(ra), Some(rb)) = (signed_rank(a), signed_rank(b)) {
                TableDataType::Number(if ra >= rb { *a } else { *b })
            } else if let (Some(ra), Some(rb)) = (unsigned_rank(a), unsigned_rank(b)) {
                TableDataType::Number(if ra >= rb { *a } else { *b })
            } else if let (Some(ra), Some(rb)) = (float_rank(a), float_rank(b)) {
                TableDataType::Number(if ra >= rb { *a } else { *b })
            } else {
                return None;
            }
        }
        (TableDataType::Decimal(da), TableDataType::Decimal(db))
            if da.size().scale() == db.size().scale() =>
        {
            let precision = da.size().precision().max(db.size().precision());
            let size = DecimalSize::new(precision, da.size().scale()).ok()?;
            TableDataType::Decimal(DecimalDataType::from(size))
        }
        _ => return None,
    };
    Some(widened.wrap_nullable())
}

fn rewrite_equality_predicate_types(
    expr: Expr<String>,
    widened_types: &HashMap<String, DataType>,
) -> Result<Expr<String>> {
    match expr {
        Expr::ColumnRef(mut col) => {
            if let Some(target_ty) = widened_types.get(&col.id)
                && &col.data_type != target_ty
            {
                col.data_type = target_ty.clone();
            }
            Ok(Expr::ColumnRef(col))
        }
        Expr::FunctionCall(call) => {
            let had_narrow_col = call.args.iter().any(|arg| {
                matches!(
                    arg,
                    Expr::ColumnRef(col)
                        if widened_types
                            .get(&col.id)
                            .is_some_and(|target| target != &col.data_type)
                )
            });
            let args = call
                .args
                .into_iter()
                .map(|arg| rewrite_equality_predicate_types(arg, widened_types))
                .collect::<Result<Vec<_>>>()?;
            let func_name = match call.id.as_ref() {
                FunctionID::Builtin { name, .. } | FunctionID::Factory { name, .. } => {
                    name.as_str()
                }
            };
            if had_narrow_col && func_name == "eq" && args.len() == 2 {
                local_fn!("eq").call(args)
            } else if had_narrow_col && func_name == "is_not_null" && args.len() == 1 {
                local_fn!("is_not_null").call(args)
            } else {
                Ok(Expr::FunctionCall(FunctionCall { args, ..call }))
            }
        }
        Expr::Cast(mut cast_expr) => {
            cast_expr.expr = Box::new(rewrite_equality_predicate_types(
                *cast_expr.expr,
                widened_types,
            )?);
            Ok(Expr::Cast(cast_expr))
        }
        other => Ok(other),
    }
}

type EqualityFieldMap = BTreeMap<i32, (TableField, arrow_schema::Field)>;

fn unify_equality_delete_clauses(
    clauses: Vec<EqualityDeleteClause>,
) -> Result<(Vec<Expr<String>>, EqualityFieldMap)> {
    let mut equality_fields: EqualityFieldMap = BTreeMap::new();
    let mut widened_expr_types: HashMap<String, DataType> = HashMap::new();
    let mut needs_rewrite = false;

    for clause in &clauses {
        for field in &clause.fields {
            match equality_fields.get_mut(&field.id) {
                None => {
                    equality_fields.insert(
                        field.id,
                        (field.table_field.clone(), field.arrow_field.clone()),
                    );
                }
                Some((existing_table_field, existing_arrow_field)) => {
                    if existing_table_field.data_type() != field.table_field.data_type() {
                        let widened = widen_equality_delete_type(
                            existing_table_field.data_type(),
                            field.table_field.data_type(),
                        )
                        .ok_or_else(|| {
                            ErrorCode::StorageOther(format!(
                                "Incompatible Iceberg equality delete types for field id {}: {:?} vs {:?}",
                                field.id,
                                existing_table_field.data_type(),
                                field.table_field.data_type()
                            ))
                        })?;
                        needs_rewrite = true;
                        let col_name = eq_delete_col_name(field.id);
                        let new_table_field =
                            TableField::new_from_column_id(&col_name, widened, field.id as u32);
                        let new_arrow_field = arrow_schema::Field::from(&new_table_field)
                            .with_metadata(HashMap::from([(
                                PARQUET_FIELD_ID_META_KEY.to_string(),
                                field.id.to_string(),
                            )]));
                        widened_expr_types
                            .insert(col_name, DataType::from(new_table_field.data_type()));
                        *existing_table_field = new_table_field;
                        *existing_arrow_field = new_arrow_field;
                    }
                }
            }
        }
    }

    let predicates = if needs_rewrite {
        clauses
            .into_iter()
            .map(|clause| rewrite_equality_predicate_types(clause.predicate, &widened_expr_types))
            .collect::<Result<Vec<_>>>()?
    } else {
        clauses.into_iter().map(|c| c.predicate).collect()
    };

    Ok((predicates, equality_fields))
}

#[cfg(test)]
mod tests {
    use arrow_array::Int32Array;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Evaluator;
    use databend_common_expression::FromData;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::TableDataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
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
        let selection = build_deletes_row_selection(10, vec![5, 2, 5, -1, 3, 2, 9, 9, 42]);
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
        let mut selection = build_deletes_row_selection(20, vec![15]);
        assert_eq!(selectors(selection.split_off(10)), vec![(false, 10)]);
        assert_eq!(selectors(selection.split_off(10)), vec![
            (false, 5),
            (true, 1),
            (false, 4)
        ]);

        assert_eq!(selectors(build_deletes_row_selection(3, vec![])), vec![(
            false, 3
        )]);
        assert_eq!(
            selectors(build_deletes_row_selection(3, vec![0, 1, 2])),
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
        delete_fields: &[EqualityDeleteField],
        filter: &Expr<String>,
        block: &DataBlock,
    ) -> Vec<bool> {
        let delete_schema = TableSchema::new_from_column_ids(
            delete_fields
                .iter()
                .map(|field| field.table_field.clone())
                .collect(),
            Default::default(),
            0,
        );
        let filter = filter
            .clone()
            .project_column_ref(|name| delete_schema.index_of(name))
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
        let fields = collect_equality_delete_rows(
            &table_schema,
            &[1, 2],
            "delete.parquet",
            &batch,
            &mut row_matches,
        )
        .unwrap();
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
        assert_eq!(eval_filter(&fields, &filter, &block), vec![
            false, true, true, false, true, true
        ]);
    }

    #[test]
    fn test_equality_deletes_follow_field_id_after_rename_promotion_and_drop() {
        // Field 1 renamed a -> k and promoted Int32 -> Int64; field 2 dropped from current schema.
        let table_schema = TableSchema::new_from_column_ids(
            vec![TableField::new_from_column_id(
                "k",
                TableDataType::Number(NumberDataType::Int64),
                1,
            )],
            Default::default(),
            3,
        );
        let batch = delete_batch(vec![Some(3)], vec![Some("gone")]);
        let mut row_matches = Vec::new();
        let fields = collect_equality_delete_rows(
            &table_schema,
            &[1, 2],
            "delete.parquet",
            &batch,
            &mut row_matches,
        )
        .unwrap();
        let filter = build_equality_delete_filter(row_matches).unwrap();

        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_opt_data(vec![Some(1), Some(3), Some(3)]),
            StringType::from_opt_data(vec![Some("gone"), Some("keep"), Some("gone")]),
        ]);
        assert_eq!(eval_filter(&fields, &filter, &block), vec![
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
        let fields = collect_equality_delete_rows(
            &table_schema,
            &[1, 2],
            "delete.parquet",
            &batch,
            &mut row_matches,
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
        assert_eq!(eval_filter(&fields, &filter, &block), vec![
            false, true, true
        ]);
    }

    #[tokio::test]
    async fn test_load_position_deletes_with_optional_row_struct_and_rg_pruning() {
        use bytes::Bytes;
        use opendal::services::Memory;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let field_id = |field: arrow_schema::Field, id: i32| {
            field.with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )]))
        };
        let row_struct_type = arrow_schema::DataType::Struct(
            vec![Arc::new(field_id(
                arrow_schema::Field::new("payload", arrow_schema::DataType::Utf8, true),
                1,
            ))]
            .into(),
        );
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            field_id(
                arrow_schema::Field::new("file_path", arrow_schema::DataType::Utf8, false),
                POS_DELETE_FILE_PATH_ID,
            ),
            field_id(
                arrow_schema::Field::new("pos", arrow_schema::DataType::Int64, false),
                POS_DELETE_POS_ID,
            ),
            field_id(
                arrow_schema::Field::new("row", row_struct_type.clone(), true),
                2_147_483_544,
            ),
        ]));

        let make_batch = |paths: Vec<&str>, pos: Vec<i64>| {
            let row_col = arrow_array::new_null_array(&row_struct_type, paths.len());
            RecordBatch::try_new(schema.clone(), vec![
                Arc::new(StringArray::from(paths)),
                Arc::new(Int64Array::from(pos)),
                row_col,
            ])
            .unwrap()
        };

        // Write 2 row groups sorted by file_path: RG 0 covers file-a, RG 1 covers file-c.
        let mut buf = Vec::new();
        let props = WriterProperties::builder()
            .set_max_row_group_size(2)
            .build();
        let mut writer = ArrowWriter::try_new(&mut buf, schema.clone(), Some(props)).unwrap();
        writer
            .write(&make_batch(
                vec!["s3://b/file-a.parquet", "s3://b/file-a.parquet"],
                vec![1, 4],
            ))
            .unwrap();
        writer
            .write(&make_batch(
                vec!["s3://b/file-c.parquet", "s3://b/file-c.parquet"],
                vec![0, 2],
            ))
            .unwrap();
        let meta = writer.close().unwrap();
        assert_eq!(meta.row_groups().len(), 2);

        let op = Operator::new(Memory::default()).unwrap().finish();
        op.write("pos_del.parquet", Bytes::from(buf)).await.unwrap();

        let deleted_a =
            load_position_deletes(op.clone(), "pos_del.parquet", "s3://b/file-a.parquet", 128)
                .await
                .unwrap();
        assert_eq!(deleted_a, vec![1, 4]);

        // file-b lies outside both row groups' min/max and file-z > max: pruned to 0 row groups.
        let deleted_z =
            load_position_deletes(op.clone(), "pos_del.parquet", "s3://b/file-z.parquet", 128)
                .await
                .unwrap();
        assert!(deleted_z.is_empty());

        // DeleteCache reuses decoded footer and row groups even after the underlying delete object
        // is deleted from storage, proving subsequent data files / buckets do 0 extra S3 reads.
        let cache = DeleteCache::default();
        let cached_a = load_position_deletes_cached(
            &cache,
            "s3://b/pos_del.parquet",
            op.clone(),
            "pos_del.parquet",
            "s3://b/file-a.parquet",
            128,
        )
        .await
        .unwrap();
        assert_eq!(cached_a, vec![1, 4]);
        op.delete("pos_del.parquet").await.unwrap();
        let cached_a_again = load_position_deletes_cached(
            &cache,
            "s3://b/pos_del.parquet",
            op,
            "pos_del.parquet",
            "s3://b/file-a.parquet",
            128,
        )
        .await
        .unwrap();
        assert_eq!(cached_a_again, vec![1, 4]);

        // Byte-bounded eviction drops least-recently-used decoded payloads once max_bytes is exceeded.
        let small_cache = DeleteCache::with_limits(8, 16, 256, 256);
        for rg in 0..4 {
            let cell = small_cache.pos_rg_cell("s3://b/del.parquet", rg);
            let map = cell
                .get_or_init(|| async {
                    Arc::new(HashMap::from([(
                        format!("s3://b/data-{rg}.parquet"),
                        vec![1_i64; 16],
                    )]))
                })
                .await;
            small_cache.record_pos_rg("s3://b/del.parquet", rg, map);
        }
        let guard = small_cache.pos_row_groups.lock();
        assert!(guard.used_bytes <= 256);
        assert!(guard.entries.len() < 4);
    }

    #[test]
    fn test_equality_delete_read_schema_preserves_missing_column_guards() {
        use std::collections::HashSet;

        use parquet::schema::parser::parse_message_type;
        use parquet::schema::types::SchemaDescriptor;

        let table_schema = table_schema();
        let big_payload = "x".repeat(64 * 1024);
        let batch = delete_batch(vec![Some(1)], vec![Some(big_payload.as_str())]);
        let mut row_matches = Vec::new();
        let fields = collect_equality_delete_rows(
            &table_schema,
            &[1, 2],
            "delete.parquet",
            &batch,
            &mut row_matches,
        )
        .unwrap();
        let predicate = build_equality_delete_filter(row_matches).unwrap();

        // Owned scalar payloads (64 KiB string) are charged toward the equality-delete byte budget.
        let clause = Some(EqualityDeleteClause {
            predicate,
            fields: fields.clone(),
        });
        assert!(estimate_eq_clause_bytes(&clause) >= 64 * 1024);

        let arrow_fields: Vec<_> = fields.iter().map(|f| f.arrow_field.clone()).collect();
        let delete_table_schema = TableSchema::new_from_column_ids(
            fields.iter().map(|f| f.table_field.clone()).collect(),
            Default::default(),
            0,
        );
        let file_without_col2 = SchemaDescriptor::new(Arc::new(
            parse_message_type("message file { OPTIONAL INT32 id = 1; }").unwrap(),
        ));

        // Unguarded evolved column (ID 2) NULL-fills cleanly.
        let unguarded = build_delete_read_schema(arrow_fields.clone(), None, &[]);
        let (_, leaves) = unguarded
            .project(
                &Projection::Columns(vec![0, 1]),
                &delete_table_schema,
                &file_without_col2,
            )
            .unwrap();
        assert_eq!(leaves, vec![0]);

        // Per-file identity-partition guard (ID 2) fails closed instead of comparing NULL.
        let file_guarded = build_delete_read_schema(arrow_fields.clone(), None, &[2]);
        assert!(
            file_guarded
                .project(
                    &Projection::Columns(vec![0, 1]),
                    &delete_table_schema,
                    &file_without_col2,
                )
                .is_err()
        );

        // Table-wide `initial-default` guard (ID 2) also fails closed.
        let table_read = ParquetReadSchema::new(arrow_schema::Schema::empty())
            .with_non_null_fill_ids(HashSet::from([2]));
        let table_guarded = build_delete_read_schema(arrow_fields, Some(&table_read), &[]);
        assert!(
            table_guarded
                .project(
                    &Projection::Columns(vec![0, 1]),
                    &delete_table_schema,
                    &file_without_col2,
                )
                .is_err()
        );
    }

    #[test]
    fn test_unify_equality_delete_clauses_widens_promoted_dropped_field() {
        // Column 1 (`k`) is currently Int64; column 2 was promoted Int32 -> Int64 and then
        // dropped from `table_schema`. Two equality-delete files (pre-promotion Int32 and
        // post-promotion Int64) apply to the same data file.
        let current_schema = TableSchema::new_from_column_ids(
            vec![TableField::new_from_column_id(
                "k",
                TableDataType::Number(NumberDataType::Int64),
                1,
            )],
            Default::default(),
            3,
        );

        let mk_field = |name: &str, dt: arrow_schema::DataType, id: i32| {
            arrow_schema::Field::new(name, dt, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )]))
        };

        let batch_old = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![
                mk_field("k", arrow_schema::DataType::Int32, 1),
                mk_field("dropped", arrow_schema::DataType::Int32, 2),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![Some(10)])),
                Arc::new(Int32Array::from(vec![Some(20)])),
            ],
        )
        .unwrap();
        let mut rows_old = Vec::new();
        let fields_old = collect_equality_delete_rows(
            &current_schema,
            &[1, 2],
            "del_old.parquet",
            &batch_old,
            &mut rows_old,
        )
        .unwrap();
        let clause_old = EqualityDeleteClause {
            predicate: build_equality_delete_filter(rows_old).unwrap(),
            fields: fields_old,
        };

        let big_val = 3_000_000_000_i64;
        let batch_new = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![
                mk_field("k", arrow_schema::DataType::Int64, 1),
                mk_field("dropped", arrow_schema::DataType::Int64, 2),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![Some(10), Some(11)])),
                Arc::new(Int64Array::from(vec![Some(big_val), None])),
            ],
        )
        .unwrap();
        let mut rows_new = Vec::new();
        let fields_new = collect_equality_delete_rows(
            &current_schema,
            &[1, 2],
            "del_new.parquet",
            &batch_new,
            &mut rows_new,
        )
        .unwrap();
        let clause_new = EqualityDeleteClause {
            predicate: build_equality_delete_filter(rows_new).unwrap(),
            fields: fields_new,
        };

        let (predicates, unified_map) =
            unify_equality_delete_clauses(vec![clause_old, clause_new]).unwrap();
        let unified_fields: Vec<EqualityDeleteField> = unified_map
            .into_iter()
            .map(|(id, (table_field, arrow_field))| EqualityDeleteField {
                id,
                table_field,
                arrow_field,
            })
            .collect();
        assert_eq!(
            unified_fields[1].table_field.data_type(),
            &TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64)))
        );

        let combined = balanced_bool_tree(predicates, local_fn!("and"))
            .unwrap()
            .unwrap();
        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_opt_data(vec![Some(10), Some(10), Some(11), Some(10)]),
            Int64Type::from_opt_data(vec![Some(20), Some(big_val), None, Some(99)]),
        ]);
        assert_eq!(eval_filter(&unified_fields, &combined, &block), vec![
            false, false, false, true
        ]);
    }

    #[test]
    fn test_build_delete_read_schema_propagates_v3_initial_defaults_and_non_null_fill_ids() {
        use std::collections::HashMap;
        use std::collections::HashSet;

        use arrow_array::Int32Array;
        use arrow_schema::DataType as ArrowDataType;
        use arrow_schema::Field as ArrowField;
        use arrow_schema::Schema as ArrowSchema;
        use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

        let mk_field = |name: &str, id: i32| {
            ArrowField::new(name, ArrowDataType::Int32, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )]))
        };
        let default_arr: arrow_array::ArrayRef = Arc::new(Int32Array::from(vec![42]));
        let table_read = ParquetReadSchema::new(ArrowSchema::new(vec![
            mk_field("id", 1),
            mk_field("v3_default_col", 2),
        ]))
        .with_non_null_fill_ids(HashSet::from([9]))
        .with_default_values(HashMap::from([(2, default_arr)]));

        let delete_read =
            build_delete_read_schema(vec![mk_field("v3_default_col", 2)], Some(&table_read), &[
                11,
            ]);
        assert!(delete_read.non_null_fill_ids().contains(&9));
        assert!(delete_read.non_null_fill_ids().contains(&11));
        let propagated = delete_read
            .default_values()
            .get(&2)
            .expect("initial-default array must propagate to equality-delete projection")
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(propagated.value(0), 42);
    }
}
