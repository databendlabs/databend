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

//! Iceberg v2/v3 position-delete, Puffin Deletion Vector, and equality-delete cache and row
//! selection assembly for [`RowGroupReader`].

use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::LazyLock;

use arrow_array::Array;
use arrow_array::Int64Array;
use arrow_array::StringArray;
use arrow_cast::cast;
use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableSchema;
use databend_common_functions::local_fn;
use databend_storages_common_cache::CacheManager;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::future::try_join_all;
use futures::stream;
use lru::LruCache;
use opendal::Operator;
use opendal::Reader;
use parking_lot::Mutex;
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
use super::equality_deletes::EqualityDeleteClause;
use super::equality_deletes::balanced_bool_tree;
use super::equality_deletes::estimate_eq_clause_bytes;
use super::equality_deletes::load_equality_deletes;
use super::equality_deletes::unify_equality_delete_clauses;
use crate::DeleteType;
use crate::ParquetFileReader;
use crate::meta::read_metadata_async_cached;
use crate::meta::read_parquet_footer_uncached;
use crate::parquet_part::DeleteTask;
use crate::parquet_reader::chunk_cache::ParquetChunkCache;
use crate::parquet_reader::predicate::ParquetPredicate;
use crate::parquet_reader::predicate::build_predicate;
use crate::read_schema::ParquetReadSchema;

/// Iceberg v2 reserved field IDs in position delete files (`file_path`, `pos`).
const POS_DELETE_FILE_PATH_ID: i32 = 2_147_483_546;
const POS_DELETE_POS_ID: i32 = 2_147_483_545;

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

/// Node-level bounded single-flight cache of decoded Iceberg delete files shared across all files
/// and row-group buckets in a scan.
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
            let table_read_schema = reader
                .schema_resolver
                .as_ref()
                .map(|resolver| resolver.read_schema());
            let nanos_ts_field_ids = Arc::new(
                table_read_schema
                    .as_deref()
                    .map(ParquetReadSchema::nanosecond_timestamp_field_ids)
                    .unwrap_or_default(),
            );
            let futures = delete_files.iter().map(|delete| {
                let reader = reader.clone();
                let nanos_ts_field_ids = nanos_ts_field_ids.clone();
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
                                nanos_ts_field_ids.as_ref(),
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

pub(super) async fn read_delete_arrow_metadata(
    op: &Operator,
    path: &str,
) -> Result<ArrowReaderMetadata> {
    let meta = if GlobalInstance::try_get::<Arc<CacheManager>>().is_some() {
        read_metadata_async_cached(path, op, None, path).await?
    } else {
        Arc::new(read_parquet_footer_uncached(op, path, None).await?)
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
    nanos_ts_field_ids: &HashSet<i32>,
    equality_ids: &[i32],
    op: Operator,
    path: &str,
    batch_size: usize,
) -> Result<Option<EqualityDeleteClause>> {
    let mut typed_key = String::with_capacity(cache_key.len() + equality_ids.len() * 16);
    typed_key.push_str(cache_key);
    for &id in equality_ids {
        typed_key.push('|');
        if nanos_ts_field_ids.contains(&id) {
            typed_key.push_str("ts_ns");
        } else if let Some(f) = table_schema
            .fields()
            .iter()
            .find(|f| f.column_id() as i32 == id)
        {
            typed_key.push_str(&format!("{:?}", f.data_type().remove_nullable()));
        }
    }
    let cell = cache.eq_clause_cell(&typed_key, equality_ids);
    let clause = cell
        .get_or_try_init(|| {
            load_equality_deletes(
                table_schema,
                nanos_ts_field_ids,
                equality_ids,
                op,
                path,
                batch_size,
            )
        })
        .await?
        .clone();
    cache.record_eq_clause(&typed_key, equality_ids, &clause);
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

pub(super) fn build_deletes_row_selection(
    num_rows: u64,
    positional_deletes: Vec<i64>,
) -> RowSelection {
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

#[cfg(test)]
mod tests {
    use arrow_array::Int32Array;
    use arrow_array::RecordBatch;
    use bytes::Bytes;
    use opendal::services::Memory;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use parquet::file::properties::WriterProperties;

    use super::*;

    fn selectors(selection: RowSelection) -> Vec<(bool, usize)> {
        Vec::<RowSelector>::from(selection)
            .into_iter()
            .map(|s| (s.skip, s.row_count))
            .collect()
    }

    #[test]
    fn test_row_selection_dedup_split_and_delete_read_schema_guards() {
        let selection = build_deletes_row_selection(10, vec![5, 2, 5, -1, 3, 2, 9, 9, 42]);
        assert_eq!(selectors(selection), vec![
            (false, 2),
            (true, 2),
            (false, 1),
            (true, 1),
            (false, 3),
            (true, 1),
        ]);

        let mut split = build_deletes_row_selection(20, vec![15]);
        assert_eq!(selectors(split.split_off(10)), vec![(false, 10)]);
        assert_eq!(selectors(split.split_off(10)), vec![
            (false, 5),
            (true, 1),
            (false, 4)
        ]);

        let mk_field = |name: &str, id: i32| {
            arrow_schema::Field::new(name, arrow_schema::DataType::Int32, true).with_metadata(
                HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]),
            )
        };
        let default_arr: arrow_array::ArrayRef = Arc::new(Int32Array::from(vec![42]));
        let table_read = ParquetReadSchema::new(arrow_schema::Schema::new(vec![
            mk_field("id", 1),
            mk_field("v3_default", 2),
        ]))
        .with_non_null_fill_ids(HashSet::from([9]))
        .with_default_values(HashMap::from([(2, default_arr)]));
        let delete_read =
            build_delete_read_schema(vec![mk_field("v3_default", 2)], Some(&table_read), &[11]);
        assert!(delete_read.non_null_fill_ids().contains(&9));
        assert!(delete_read.non_null_fill_ids().contains(&11));
        assert_eq!(delete_read.default_values().len(), 1);
    }

    #[tokio::test]
    async fn test_position_delete_rg_pruning_and_byte_bounded_cache_eviction() {
        let field_id = |field: arrow_schema::Field, id: i32| {
            field.with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )]))
        };
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            field_id(
                arrow_schema::Field::new("file_path", arrow_schema::DataType::Utf8, false),
                POS_DELETE_FILE_PATH_ID,
            ),
            field_id(
                arrow_schema::Field::new("pos", arrow_schema::DataType::Int64, false),
                POS_DELETE_POS_ID,
            ),
        ]));

        let mut buf = Vec::new();
        let props = WriterProperties::builder()
            .set_max_row_group_size(2)
            .build();
        let mut writer = ArrowWriter::try_new(&mut buf, schema.clone(), Some(props)).unwrap();
        for (p, positions) in [
            ("s3://b/file-a.parquet", [1, 4]),
            ("s3://b/file-c.parquet", [0, 2]),
        ] {
            let rb = RecordBatch::try_new(schema.clone(), vec![
                Arc::new(StringArray::from(vec![p, p])),
                Arc::new(Int64Array::from(positions.to_vec())),
            ])
            .unwrap();
            writer.write(&rb).unwrap();
        }
        writer.close().unwrap();

        let op = Operator::new(Memory::default()).unwrap().finish();
        op.write("pos_del.parquet", Bytes::from(buf)).await.unwrap();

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
        assert!(
            load_position_deletes_cached(
                &cache,
                "s3://b/pos_del.parquet",
                op.clone(),
                "pos_del.parquet",
                "s3://b/file-z.parquet",
                128,
            )
            .await
            .unwrap()
            .is_empty()
        );

        op.delete("pos_del.parquet").await.unwrap();
        assert_eq!(
            load_position_deletes_cached(
                &cache,
                "s3://b/pos_del.parquet",
                op,
                "pos_del.parquet",
                "s3://b/file-a.parquet",
                128,
            )
            .await
            .unwrap(),
            vec![1, 4]
        );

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
        assert!(guard.used_bytes <= 256 && guard.entries.len() < 4);
    }
}
