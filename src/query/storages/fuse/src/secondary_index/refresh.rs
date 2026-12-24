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

//! One attempt of `REFRESH INDEX`: bind the hidden table, align the directory with the base
//! table snapshot, and commit the index rows and the new directory in one snapshot.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::Scalar;
use databend_common_expression::TableField;
use databend_common_license::license::Feature::Vacuum;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::schema::DatabaseType;
use databend_common_meta_app::schema::SecondaryIndexBinding;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::secondary_index_table_name;
use databend_enterprise_features::vacuum::get_vacuum_handler;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockDirectoryMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnGroupFileMeta;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures::future::try_join_all;
use log::info;
use log::warn;
use opendal::Operator;
use opendal::raw::Access;
use opendal::raw::Layer;
use opendal::raw::LayeredAccess;
use opendal::raw::OpList;
use opendal::raw::OpRead;
use opendal::raw::OpWrite;
use opendal::raw::RpDelete;
use opendal::raw::RpList;
use opendal::raw::RpRead;
use opendal::raw::RpWrite;
use parking_lot::Mutex;
use uuid::Uuid;

use crate::FUSE_TBL_SEGMENT_STATISTICS_PREFIX;
use crate::FuseSegmentFormat;
use crate::FuseTable;
use crate::constants::FUSE_TBL_SEGMENT_PREFIX;
use crate::io::FuseCaches;
use crate::io::MetaWriter;
use crate::io::SegmentInfoReader;
use crate::io::TableFiles;
use crate::io::TableMetaLocationGenerator;
use crate::operations::ConflictResolveContext;
use crate::operations::is_auto_vacuum_enabled;
use crate::operations::set_maintenance_hint;
use crate::operations::vacuum_tables_from_info;
use crate::secondary_index::WrittenIndexRows;
use crate::secondary_index::directory::BlocksReader;
use crate::secondary_index::directory::BlocksWriter;
use crate::secondary_index::directory::read_segments;
use crate::secondary_index::directory::write_segments;
use crate::secondary_index::file_uuid;
use crate::secondary_index::index_block_id;
use crate::secondary_index::merge::DirectoryMerger;
use crate::secondary_index::merge::align_segments;
use crate::segment_format_from_location;
use crate::statistics::reducers::merge_statistics_mut;

/// Whether the cluster key ranges of the blocks `a` and `b` summarize overlap, so that a
/// recluster would merge them; also when either does not tell its range.
fn key_ranges_overlap(a: &Statistics, b: &Statistics) -> bool {
    if a.row_count == 0 || b.row_count == 0 {
        return false;
    }
    let (Some(a), Some(b)) = (&a.cluster_stats, &b.cluster_stats) else {
        return true;
    };
    let le = |x: &[Scalar], y: &[Scalar]| {
        x.iter()
            .map(Scalar::as_ref)
            .cmp(y.iter().map(Scalar::as_ref))
            != Ordering::Greater
    };
    a.cluster_key_id != b.cluster_key_id || (le(&a.min, &b.max) && le(&b.min, &a.max))
}

/// Segments whose metadata is read concurrently.
const SEGMENT_READ_BATCH: usize = 64;

fn refresh_error(msg: impl Into<String>) -> ErrorCode {
    ErrorCode::RefreshIndexError(msg.into())
}

/// The hidden table bound to the SECONDARY index `index` of `base`. Errors unless the index
/// names a live table that names `base` back.
pub async fn bind_index_table(
    ctx: &dyn TableContext,
    base: &FuseTable,
    index: &TableIndex,
) -> Result<Arc<dyn Table>> {
    let base_info = base.get_table_info();
    let catalog = ctx.get_catalog(base_info.catalog()).await?;
    let info = index_table_info(
        catalog.as_ref(),
        base.get_id(),
        index,
        base_info.database_name()?,
        base_info.db_type.clone(),
    )
    .await?;
    catalog.get_table_by_info(&info)
}

/// The hidden table of `binding`, in database `database` of catalog `catalog`, for automatic
/// maintenance, which has no base table to start from. Reads both tables by ID, and errors
/// unless the base table still has the index of the same version bound to the same table.
pub async fn bind_index_table_by_id(
    ctx: &dyn TableContext,
    catalog: &str,
    database: &str,
    binding: &SecondaryIndexBinding,
) -> Result<Arc<dyn Table>> {
    let catalog = ctx.get_catalog(catalog).await?;
    let gone = || {
        refresh_error(format!(
            "SECONDARY index {} of table {} was dropped or created again",
            binding.index_name, binding.table_id
        ))
    };
    let base = catalog
        .get_table_meta_by_id(binding.table_id)
        .await?
        .filter(|meta| meta.data.drop_on.is_none())
        .ok_or_else(gone)?;
    let index = base
        .data
        .indexes
        .get(&binding.index_name)
        .filter(|index| {
            index.index_type == TableIndexType::Secondary
                && index.version == binding.index_version
                && index.index_table_id().ok() == Some(binding.index_table_id)
        })
        .ok_or_else(gone)?;
    // A SECONDARY index is only created on tables of a normal database.
    let db_type = DatabaseType::NormalDB;
    let info =
        index_table_info(catalog.as_ref(), binding.table_id, index, database, db_type).await?;
    catalog.get_table_by_info(&info)
}

/// The info of the hidden table bound to the SECONDARY index `index` of the table
/// `base_id` in `catalog`, of the database `database` of type `db_type`.
async fn index_table_info(
    catalog: &dyn Catalog,
    base_id: u64,
    index: &TableIndex,
    database: &str,
    db_type: DatabaseType,
) -> Result<TableInfo> {
    let index_table_id = index.index_table_id().map_err(refresh_error)?;
    let missing = || {
        refresh_error(format!(
            "index table {index_table_id} of SECONDARY index {} does not exist",
            index.name
        ))
    };
    let seq_meta = catalog
        .get_table_meta_by_id(index_table_id)
        .await?
        .ok_or_else(missing)?;
    if seq_meta.data.drop_on.is_some() {
        return Err(missing());
    }
    if !seq_meta.data.is_secondary_index_table_of(base_id) {
        return Err(refresh_error(format!(
            "index table {index_table_id} of SECONDARY index {} does not belong to table {base_id}",
            index.name,
        )));
    }
    let name = secondary_index_table_name(base_id, &index.version);
    Ok(TableInfo {
        ident: TableIdent::new(index_table_id, seq_meta.seq),
        desc: format!("'{database}'.'{name}'"),
        name,
        meta: seq_meta.data,
        catalog_info: catalog.info(),
        db_type,
    })
}

/// The hidden tables of the SECONDARY indexes of `base` that can be bound.
pub async fn bound_index_tables(ctx: &dyn TableContext, base: &FuseTable) -> Vec<Arc<dyn Table>> {
    let mut tables = Vec::new();
    for index in base.get_table_info().meta.indexes.values() {
        if index.index_type != TableIndexType::Secondary {
            continue;
        }
        match bind_index_table(ctx, base, index).await {
            Ok(table) => tables.push(table),
            Err(e) => warn!(
                "skip index table of SECONDARY index {} on {}: {e}",
                index.name,
                base.get_table_info().desc
            ),
        }
    }
    tables
}

/// A block of the base table to build index rows for.
pub struct IndexBlock {
    pub block_id: Uuid,
    pub meta: Arc<BlockMeta>,
}

/// The parts of `meta` that reading the chunk of the column `column_id` needs. A refresh
/// holds the meta of each block it indexes until it builds the index rows: of a table of many
/// columns, the statistics and chunks of the other columns would take most of that memory.
fn index_read_meta(meta: &BlockMeta, column_id: ColumnId) -> BlockMeta {
    let chunk_of = |metas: &HashMap<ColumnId, ColumnMeta>| {
        metas
            .get(&column_id)
            .map(|chunk| HashMap::from([(column_id, chunk.clone())]))
            .unwrap_or_default()
    };
    // A split block keeps its groups, so it is read as one; only a group with the
    // column has a chunk to read.
    let column_groups = meta
        .column_groups
        .iter()
        .map(|group| ColumnGroupFileMeta {
            location: group.location.clone(),
            file_size: group.file_size,
            leaf_column_metas: chunk_of(&group.leaf_column_metas),
            bloom: None,
            compression: group.compression,
        })
        .collect();
    BlockMeta {
        row_count: meta.row_count,
        block_size: meta.block_size,
        file_size: meta.file_size,
        col_stats: HashMap::new(),
        col_metas: chunk_of(&meta.col_metas),
        cluster_stats: None,
        partition_stats: None,
        location: meta.location.clone(),
        bloom_filter_index_location: None,
        bloom_filter_index_size: 0,
        inverted_index_size: None,
        inverted_index_metas: None,
        ngram_filter_index_size: None,
        vector_index_size: None,
        vector_index_location: None,
        vector_index_metas: None,
        spatial_index_size: None,
        spatial_index_location: None,
        spatial_stats: None,
        vector_stats: None,
        packed_vector_stats: None,
        virtual_block_meta: None,
        virtual_path_statistics: None,
        column_groups,
        compression: meta.compression,
        create_on: meta.create_on,
    }
}

/// What an attempt found: nothing to commit, or a written directory and the blocks of the
/// base table it covers that have no index rows yet.
pub enum RefreshPlan {
    Unchanged,
    Changed {
        directory: BlockDirectoryMeta,
        blocks: Vec<IndexBlock>,
    },
}

/// OpenDAL layer that records every object path an attempt opens for writing, so an aborted
/// or definitely rejected refresh cleans up only this attempt's objects (including partial
/// blocks, bloom files, segments, `_hs/` stats, `_bd/` directories, and unpublished snapshots).
#[derive(Clone, Debug, Default)]
struct WriteTrackerLayer {
    written_paths: Arc<Mutex<BTreeSet<String>>>,
}

impl WriteTrackerLayer {
    fn new(written_paths: Arc<Mutex<BTreeSet<String>>>) -> Self {
        Self { written_paths }
    }
}

impl<A: Access> Layer<A> for WriteTrackerLayer {
    type LayeredAccess = WriteTrackerAccessor<A>;

    fn layer(&self, inner: A) -> Self::LayeredAccess {
        WriteTrackerAccessor {
            inner,
            written_paths: self.written_paths.clone(),
        }
    }
}

#[derive(Clone, Debug)]
struct WriteTrackerAccessor<A: Access> {
    inner: A,
    written_paths: Arc<Mutex<BTreeSet<String>>>,
}

impl<A: Access> LayeredAccess for WriteTrackerAccessor<A> {
    type Inner = A;
    type Reader = A::Reader;
    type Writer = A::Writer;
    type Lister = A::Lister;
    type Deleter = A::Deleter;

    fn inner(&self) -> &Self::Inner {
        &self.inner
    }

    async fn read(&self, path: &str, args: OpRead) -> opendal::Result<(RpRead, Self::Reader)> {
        self.inner.read(path, args).await
    }

    async fn write(&self, path: &str, args: OpWrite) -> opendal::Result<(RpWrite, Self::Writer)> {
        let normalized = path.trim_start_matches('/');
        if !normalized.is_empty() {
            self.written_paths.lock().insert(normalized.to_string());
        }
        self.inner.write(path, args).await
    }

    async fn list(&self, path: &str, args: OpList) -> opendal::Result<(RpList, Self::Lister)> {
        self.inner.list(path, args).await
    }

    async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
        self.inner.delete().await
    }
}

/// Removes unpublished paths written by an aborted attempt in VACUUM-safe order:
/// `_hs/` segment statistics are deleted strictly before their companion `_sg/`
/// segments. If deleting `_hs/` fails, companion `_sg/` files are retained so
/// VACUUM can still derive and collect both.
async fn cleanup_written_paths_with<F, Fut>(paths: BTreeSet<String>, mut delete_batch: F)
where
    F: FnMut(Vec<String>) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    if paths.is_empty() {
        return;
    }
    let mut stats_paths = Vec::new();
    let mut stats_set = HashSet::new();
    let mut segment_paths = Vec::new();
    let mut other_paths = Vec::new();

    for path in paths {
        let normalized = path.trim_start_matches('/').to_string();
        if normalized.is_empty() {
            continue;
        }
        match normalized.rsplit('/').nth(1) {
            Some(FUSE_TBL_SEGMENT_STATISTICS_PREFIX) => {
                stats_set.insert(normalized.clone());
                stats_paths.push(normalized);
            }
            Some(FUSE_TBL_SEGMENT_PREFIX) => {
                segment_paths.push(normalized);
            }
            _ => {
                other_paths.push(normalized);
            }
        }
    }

    let mut segments_with_stats = Vec::new();
    for seg in segment_paths {
        let derived =
            TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(&seg);
        if stats_set.contains(derived.trim_start_matches('/')) {
            segments_with_stats.push(seg);
        } else {
            other_paths.push(seg);
        }
    }

    if !stats_paths.is_empty() {
        match delete_batch(stats_paths).await {
            Ok(()) => other_paths.extend(segments_with_stats),
            Err(err) => {
                warn!(
                    "failed to clean up unpublished secondary index segment stats; keeping {} companion segment(s) for VACUUM: {err}",
                    segments_with_stats.len()
                );
            }
        }
    } else {
        other_paths.extend(segments_with_stats);
    }

    if !other_paths.is_empty()
        && let Err(err) = delete_batch(other_paths).await
    {
        warn!("failed to clean up unpublished secondary index objects: {err}");
    }
}

fn is_definite_meta_rejection(err: &ErrorCode) -> bool {
    matches!(
        err.code(),
        ErrorCode::TABLE_VERSION_MISMATCHED
            | ErrorCode::UNKNOWN_TABLE_ID
            | ErrorCode::UNKNOWN_TABLE
    )
}

/// One attempt to refresh a SECONDARY index, pinned to the snapshot of its hidden table and
/// then to the snapshot of the base table. A conflicting commit discards the attempt; the
/// caller starts a new one.
pub struct SecondaryIndexRefresh {
    base: Arc<dyn Table>,
    index: TableIndex,
    index_table: Arc<dyn Table>,
    /// The latest snapshot of the hidden table, with the index rows and the directory to extend.
    previous: Option<Arc<TableSnapshot>>,
    /// The snapshot of the base table to cover.
    target: Option<Arc<TableSnapshot>>,
    /// The indexed column, as the base table defines it now.
    field: TableField,
    timestamps: TableMetaTimestamps,
    /// Object paths opened for writing by this attempt, for cleanup on confirmed non-commit.
    written_paths: Arc<Mutex<BTreeSet<String>>>,
}

impl SecondaryIndexRefresh {
    pub async fn try_create(
        ctx: Arc<dyn TableContext>,
        base: Arc<dyn Table>,
        index_name: &str,
    ) -> Result<Self> {
        let fuse = FuseTable::try_from_table(base.as_ref())?;
        let index = fuse
            .get_table_info()
            .meta
            .indexes
            .get(index_name)
            .ok_or_else(|| refresh_error(format!("SECONDARY index {index_name} does not exist")))?
            .clone();
        if index.index_type != TableIndexType::Secondary {
            return Err(refresh_error(format!(
                "Index {index_name} is not a SECONDARY index"
            )));
        }
        let [column_id] = index.column_ids[..] else {
            return Err(refresh_error(format!(
                "SECONDARY index {index_name} must have exactly one column"
            )));
        };
        let index_table = bind_index_table(ctx.as_ref(), fuse, &index).await?;
        let hidden = FuseTable::try_from_table(index_table.as_ref())?;
        let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
        let previous = hidden.read_table_snapshot_with_policy(policy).await?;
        // The target is pinned after the index snapshot, so it is never older than what the
        // directory of that snapshot covers, unless a FLASHBACK of the base table made it so.
        let base = base.refresh(ctx.as_ref()).await?;
        let fuse = FuseTable::try_from_table(base.as_ref())?;
        if fuse.is_column_oriented() {
            return Err(refresh_error(
                "SECONDARY index does not support column-oriented segments",
            ));
        }
        let target = fuse.read_table_snapshot_with_policy(policy).await?;

        let invalid = |what: &str| {
            refresh_error(format!(
                "SECONDARY index {index_name} is invalid: {what}, drop and create it again"
            ))
        };
        let field = fuse
            .schema()
            .field_of_column_id(column_id)
            .map_err(|_| invalid("its column no longer exists"))?
            .clone();
        if matches!(field.computed_expr(), Some(ComputedExpr::Virtual(_))) {
            return Err(invalid("its column is a VIRTUAL computed column"));
        }
        // The snapshot may be older than the table definition, as after FLASHBACK.
        let target_type = match &target {
            Some(target) => target
                .schema
                .field_of_column_id(column_id)
                .map_err(|_| invalid("its column is not in the table snapshot"))?
                .data_type()
                .clone(),
            None => field.data_type().clone(),
        };
        let key_schema = match &previous {
            Some(previous) => previous.schema.clone(),
            None => hidden.schema().as_ref().clone(),
        };
        let key_type = key_schema
            .fields()
            .first()
            .ok_or_else(|| invalid("its index table has no index key"))?
            .data_type();
        if key_type.remove_nullable() != target_type.remove_nullable()
            || key_type.remove_nullable() != field.data_type().remove_nullable()
        {
            return Err(invalid(&format!(
                "its column has type {}, the index keys have type {key_type}",
                field.data_type()
            )));
        }
        let timestamps = ctx.get_table_meta_timestamps(hidden, previous.clone())?;
        Ok(Self {
            base,
            index,
            index_table,
            previous,
            target,
            field,
            timestamps,
            written_paths: Arc::new(Mutex::new(BTreeSet::new())),
        })
    }

    pub fn base(&self) -> &FuseTable {
        FuseTable::try_from_table(self.base.as_ref()).unwrap()
    }

    pub fn index_table(&self) -> &FuseTable {
        FuseTable::try_from_table(self.index_table.as_ref()).unwrap()
    }

    fn tracked_operator(&self) -> Operator {
        self.index_table()
            .get_operator()
            .layer(WriteTrackerLayer::new(self.written_paths.clone()))
    }

    pub(crate) fn tracked_index_table(&self) -> FuseTable {
        let mut hidden = self.index_table().clone();
        hidden.operator = self.tracked_operator();
        hidden
    }

    pub fn field(&self) -> &TableField {
        &self.field
    }

    pub fn timestamps(&self) -> TableMetaTimestamps {
        self.timestamps
    }

    /// What automatic maintenance of the hidden table is bound to.
    pub fn binding(&self) -> SecondaryIndexBinding {
        SecondaryIndexBinding {
            table_id: self.base.get_id(),
            index_name: self.index.name.clone(),
            index_version: self.index.version.clone(),
            index_table_id: self.index_table.get_id(),
        }
    }

    /// Aligns the directory of the hidden table with the target snapshot. Writes the new
    /// directory unless the target covers the same segments, and returns the blocks found
    /// only in segments the old directory does not cover.
    pub async fn plan(&self, ctx: Arc<dyn TableContext>) -> Result<RefreshPlan> {
        let mut segments = Vec::new();
        for location in self.target.iter().flat_map(|s| s.segments.iter()) {
            segments.push((file_uuid(&location.0)?, location));
        }
        segments.sort_by_key(|(id, _)| *id);
        if let Some(pair) = segments.windows(2).find(|w| w[0].0 == w[1].0) {
            return Err(ErrorCode::StorageOther(format!(
                "segments {} and {} of table {} have the same UUID",
                pair[0].1.0,
                pair[1].1.0,
                self.base.get_table_info().desc
            )));
        }
        let new_segments = segments.iter().map(|(id, _)| *id).collect::<Vec<_>>();

        let hidden = self.index_table();
        let operator = self.tracked_operator();
        // The old directory may be cached by queries; what the refresh reads of it is not
        // read again.
        let cache = FuseCaches::instance()
            .secondary_index
            .with_policy(CachePolicy::READ_ONLY.at_most(ctx.cache_policy()));
        let old = match &self.previous {
            None => None,
            Some(previous) => {
                let directory = previous.block_directory.as_ref().ok_or_else(|| {
                    ErrorCode::StorageOther(format!(
                        "snapshot {} of index table {} has no block directory",
                        previous.snapshot_id,
                        hidden.get_table_info().desc
                    ))
                })?;
                let old_segments =
                    read_segments(&operator, &directory.segments_location, Some(&cache)).await?;
                if *old_segments.ids == new_segments[..] {
                    return Ok(RefreshPlan::Unchanged);
                }
                Some((directory, old_segments))
            }
        };

        let old_segments = old.as_ref().map(|(_, s)| &s.ids[..]).unwrap_or_default();
        let alignment = align_segments(old_segments, &new_segments)?;
        let delta_segments = alignment
            .delta
            .iter()
            .map(|idx| (*idx, segments[*idx as usize].1))
            .collect::<Vec<_>>();
        let delta = self.delta_blocks(ctx.clone(), &delta_segments).await?;
        let delta_ids = delta
            .iter()
            .map(|(id, idx, _)| (*id, *idx))
            .collect::<Vec<_>>();

        let generator = hidden.meta_location_generator();
        let segments_location = generator.gen_block_directory_location(self.timestamps);
        // Write `segments` first so any error while writing `blocks` can cleanly abort its
        // multipart upload and delete the unpublished `segments` file without racing cancellation.
        if let Err(e) = write_segments(&operator, segments_location.clone(), &new_segments).await {
            self.cleanup_unpublished(ctx.clone()).await;
            return Err(e);
        }
        let merge_result = async {
            let mut writer = BlocksWriter::create(
                &operator,
                generator.gen_block_directory_location(self.timestamps),
            )
            .await?;
            let build = async {
                let mut merger = DirectoryMerger::new(&alignment.old_to_new, &delta_ids)?;
                let mut rows = Vec::new();
                if let Some((directory, _)) = &old {
                    let reader = BlocksReader::open(
                        &operator,
                        &directory.blocks_location,
                        directory.blocks_footer_offset,
                        Some(cache.clone()),
                    )
                    .await?;
                    for group in 0..reader.num_row_groups() {
                        ctx.check_aborting()
                            .map_err(|e| e.with_context("refreshing a SECONDARY index"))?;
                        let old_rows = reader.read_row_group(group).await?;
                        merger.merge_old(&old_rows.ids, &old_rows.segment_idx, &mut rows)?;
                        writer.push(&rows).await?;
                        rows.clear();
                    }
                }
                let added = merger.finish(&mut rows);
                writer.push(&rows).await?;
                Ok::<_, ErrorCode>(added)
            }
            .await;
            let added = match build {
                Ok(added) => added,
                Err(e) => {
                    writer.abort().await;
                    return Err(e);
                }
            };
            let num_rows = writer.num_rows();
            let (blocks_location, blocks_footer_offset) = writer.finish().await?;
            info!(
                "block directory of index table {}: {} blocks in {} segments, {} to index",
                hidden.get_table_info().desc,
                num_rows,
                new_segments.len(),
                added.len()
            );
            Ok::<_, ErrorCode>((added, blocks_location, blocks_footer_offset))
        }
        .await;
        let (added, blocks_location, blocks_footer_offset) = match merge_result {
            Ok(result) => result,
            Err(e) => {
                self.cleanup_unpublished(ctx.clone()).await;
                return Err(e);
            }
        };

        let mut delta = delta.into_iter().map(Some).collect::<Vec<_>>();
        let blocks = added
            .into_iter()
            .filter_map(|pos| delta[pos].take())
            .map(|(block_id, _, meta)| IndexBlock { block_id, meta })
            .collect();
        Ok(RefreshPlan::Changed {
            directory: BlockDirectoryMeta {
                segments_location,
                blocks_location,
                blocks_footer_offset,
            },
            blocks,
        })
    }

    /// `(block_id, new segment_idx, meta)` of every block of `segments`, sorted by block ID,
    /// each meta cut to the indexed column (see [`index_read_meta`]).
    ///
    /// The block ID is the UUID of the file the indexed column is stored in, which a partial
    /// update of other columns does not change; of the block itself if it does not store the
    /// column. Every block must store a STORED column.
    async fn delta_blocks(
        &self,
        ctx: Arc<dyn TableContext>,
        segments: &[(u32, &Location)],
    ) -> Result<Vec<(Uuid, u32, Arc<BlockMeta>)>> {
        let base = self.base();
        let column_id = self.field.column_id();
        let is_stored = matches!(self.field.computed_expr(), Some(ComputedExpr::Stored(_)));
        let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
        let cache = FuseCaches::instance().segments.with_policy(policy);
        let reader = SegmentInfoReader::new(base.get_operator(), base.schema());
        let file_owner = base.file_owner();

        for (_, location) in segments {
            if segment_format_from_location(&location.0) == FuseSegmentFormat::Column {
                return Err(refresh_error(
                    "SECONDARY index does not support column-oriented segments",
                ));
            }
        }
        let mut blocks = Vec::new();
        for batch in segments.chunks(SEGMENT_READ_BATCH) {
            ctx.check_aborting()
                .map_err(|e| e.with_context("refreshing a SECONDARY index"))?;
            let loaded = try_join_all(batch.iter().map(|(idx, location)| {
                let (cache, reader, file_owner) = (&cache, &reader, &file_owner);
                async move {
                    let segment = cache.get_for_table(file_owner, reader, location).await?;
                    Ok::<_, ErrorCode>((*idx, segment.block_metas()?))
                }
            }))
            .await?;
            for (segment_idx, metas) in loaded {
                for meta in metas {
                    let Some(block_id) = index_block_id(&meta, column_id, is_stored)? else {
                        return Err(refresh_error(format!(
                            "STORED column {0} is not materialized in every block of table {1}, run REFRESH STORED COLUMN {0} ON {1} first",
                            self.field.name(),
                            base.get_table_info().name
                        )));
                    };
                    blocks.push((
                        block_id,
                        segment_idx,
                        Arc::new(index_read_meta(&meta, column_id)),
                    ));
                }
            }
        }
        blocks.sort_by_key(|(id, _, _)| *id);
        if let Some(pair) = blocks.windows(2).find(|w| w[0].0 == w[1].0) {
            return Err(ErrorCode::StorageOther(format!(
                "blocks {} and {} of table {} have the same block id {}",
                pair[0].2.location.0,
                pair[1].2.location.0,
                base.get_table_info().desc,
                pair[0].0
            )));
        }
        Ok(blocks)
    }

    /// Best-effort removes all unpublished objects written by this attempt (`_bd/`, `_b/`,
    /// `_i/`, `_hs/`, `_sg/`, `_ss/`) after a confirmed non-commit (pre-Meta failure, aborted
    /// build pipeline, or definite Meta rejection). Never call when the Meta commit outcome is
    /// ambiguous.
    pub async fn cleanup_unpublished(&self, ctx: Arc<dyn TableContext>) {
        let paths = std::mem::take(&mut *self.written_paths.lock());
        if paths.is_empty() {
            return;
        }
        let operator = self.index_table().get_operator();
        cleanup_written_paths_with(paths, |batch| {
            let ctx = ctx.clone();
            let operator = operator.clone();
            async move {
                TableFiles::create(ctx, operator)
                    .remove_file_in_batch(&batch)
                    .await
            }
        })
        .await;
    }

    /// Commits a snapshot of the hidden table with the index rows `written` adds, if any, and
    /// `directory`, expecting the version of the hidden table the attempt started from.
    ///
    /// Automatic maintenance follows a commit that leaves enough imperfect blocks, as after
    /// any write, or index rows whose `index_key` ranges overlap: of sorted runs that overlap
    /// each other, or the rows the hidden table had. Full blocks do not count as imperfect,
    /// so only the recluster of the maintenance merges such runs.
    ///
    /// Fails with `TableVersionMismatched` if another statement committed to the hidden table
    /// meanwhile; DROP INDEX does too, as it drops the hidden table. The index is checked
    /// again first, so an attempt that outlives its index ends with an error instead.
    pub async fn commit(
        &self,
        ctx: Arc<dyn TableContext>,
        directory: BlockDirectoryMeta,
        written: Option<WrittenIndexRows>,
    ) -> Result<()> {
        let base_info = self.base.get_table_info();
        let catalog = match ctx.get_catalog(base_info.catalog()).await {
            Ok(c) => c,
            Err(e) => {
                self.cleanup_unpublished(ctx).await;
                return Err(e);
            }
        };
        let latest = match catalog.get_table_meta_by_id(base_info.ident.table_id).await {
            Ok(latest) => latest,
            Err(e) => {
                self.cleanup_unpublished(ctx).await;
                return Err(e);
            }
        };
        let rebound = latest
            .as_ref()
            .and_then(|meta| meta.data.indexes.get(&self.index.name))
            .is_some_and(|index| {
                index.version == self.index.version && index.options == self.index.options
            });
        if !rebound {
            self.cleanup_unpublished(ctx).await;
            return Err(refresh_error(format!(
                "SECONDARY index {} was dropped or created again during the refresh",
                self.index.name
            )));
        }

        let hidden = self.index_table();
        let cluster_key_info = hidden.cluster_key_info();
        let seq = Some(hidden.get_table_info().ident.seq);
        let previous = self.previous.clone();
        let mut overlapping = false;
        let snapshot_res = match written {
            None => match &previous {
                Some(previous) => TableSnapshot::try_from_previous(
                    previous.clone(),
                    cluster_key_info,
                    seq,
                    self.timestamps,
                ),
                None => TableSnapshot::try_new(
                    seq,
                    None,
                    hidden.schema().as_ref().clone(),
                    Default::default(),
                    vec![],
                    cluster_key_info,
                    None,
                    self.timestamps,
                ),
            },
            Some(written) => {
                let ConflictResolveContext::AppendOnly((merged, _)) =
                    written.commit_meta.conflict_resolve_context
                else {
                    self.cleanup_unpublished(ctx).await;
                    return Err(ErrorCode::Internal(
                        "index rows of a SECONDARY index are not an append",
                    ));
                };
                overlapping = written.sorted_runs > 1
                    || previous.as_ref().is_some_and(|previous| {
                        key_ranges_overlap(&previous.summary, &merged.merged_statistics)
                    });
                info!(
                    "index rows of index table {}: {} rows in {} blocks of {} sorted runs, overlapping: {overlapping}",
                    hidden.get_table_info().desc,
                    merged.merged_statistics.row_count,
                    merged.merged_statistics.block_count,
                    written.sorted_runs
                );
                let mut segments = merged.merged_segments;
                let mut summary = merged.merged_statistics;
                let mut table_statistics_location = None;
                if let Some(previous) = &previous {
                    segments.extend(previous.segments.iter().cloned());
                    merge_statistics_mut(
                        &mut summary,
                        &previous.summary,
                        cluster_key_info.as_ref(),
                    );
                    table_statistics_location = previous.table_statistics_location();
                }
                TableSnapshot::try_new(
                    seq,
                    previous,
                    hidden.schema().as_ref().clone(),
                    summary,
                    segments,
                    cluster_key_info,
                    table_statistics_location,
                    self.timestamps,
                )
            }
        };
        let mut snapshot = match snapshot_res {
            Ok(snapshot) => snapshot,
            Err(e) => {
                self.cleanup_unpublished(ctx).await;
                return Err(e);
            }
        };
        snapshot.block_directory = Some(directory);
        let imperfect_blocks = snapshot.summary.block_count - snapshot.summary.perfect_block_count;

        // Write the snapshot and prepare Meta inputs before issuing the Meta RPC: any failure
        // here is guaranteed unpublished and safe to clean up completely.
        let hidden_info = hidden.get_table_info();
        let location_generator = hidden.meta_location_generator();
        let tracked_operator = self.tracked_operator();
        let pre_meta = async {
            let snapshot_location = location_generator
                .gen_snapshot_location(&snapshot.snapshot_id, snapshot.format_version)?;
            snapshot
                .write_meta(&tracked_operator, &snapshot_location)
                .await?;
            let lvt_check = FuseTable::build_table_lvt_check(hidden_info, snapshot.timestamp)?;
            let hidden_catalog = ctx.get_catalog(hidden_info.catalog()).await?;
            Ok::<_, ErrorCode>((snapshot_location, lvt_check, hidden_catalog))
        }
        .await;
        let (snapshot_location, lvt_check, hidden_catalog) = match pre_meta {
            Ok(prepared) => prepared,
            Err(e) => {
                self.cleanup_unpublished(ctx).await;
                return Err(e);
            }
        };

        if let Err(e) = hidden
            .update_table_meta(
                ctx.as_ref(),
                hidden_catalog,
                hidden_info,
                location_generator,
                snapshot,
                snapshot_location,
                &None,
                &[],
                &hidden.get_operator(),
                lvt_check,
            )
            .await
        {
            // Clean up only when Meta definitely rejected the commit before applying writes.
            if is_definite_meta_rejection(&e) {
                self.cleanup_unpublished(ctx).await;
            }
            return Err(e);
        }
        set_maintenance_hint(
            ctx.as_ref(),
            hidden.get_table_info(),
            imperfect_blocks,
            overlapping,
        );
        self.purge_history(ctx).await;
        Ok(())
    }

    /// Vacuums the hidden table after a commit, as a commit of any table does when auto
    /// vacuum is on: its snapshots are kept for an hour.
    async fn purge_history(&self, ctx: Arc<dyn TableContext>) {
        let hidden = self.index_table();
        let licensed = LicenseManagerSwitch::instance()
            .check_enterprise_enabled(ctx.get_license_key(), Vacuum)
            .is_ok();
        if !licensed || !is_auto_vacuum_enabled(ctx.as_ref(), hidden).unwrap_or(false) {
            return;
        }
        let table_info = hidden.get_table_info().clone();
        {
            let txn_mgr = ctx.txn_mgr();
            let mut txn = txn_mgr.lock();
            if txn.is_active() {
                txn.defer_table_purge(table_info);
                return;
            }
        }
        if let Err(e) = vacuum_tables_from_info(vec![table_info], ctx, get_vacuum_handler()).await {
            warn!(
                "skip vacuum of index table {}: {e}",
                hidden.get_table_info().desc
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::NumberScalar;
    use databend_storages_common_table_meta::meta::ColumnStatistics;
    use databend_storages_common_table_meta::meta::Compression;
    use databend_storages_common_table_meta::meta::SingleColumnMeta;

    use super::*;

    fn chunk(offset: u64) -> ColumnMeta {
        ColumnMeta::Parquet(SingleColumnMeta::new(offset, 10, 100))
    }

    fn block(col_metas: HashMap<ColumnId, ColumnMeta>) -> BlockMeta {
        let stats = (0..3)
            .map(|id| {
                let value = Scalar::Number(NumberScalar::Int32(1));
                (id, ColumnStatistics::new(value.clone(), value, 0, 4, None))
            })
            .collect();
        BlockMeta::new(
            100,
            400,
            300,
            stats,
            col_metas,
            None,
            ("1/2/_b/a.parquet".to_string(), 0),
            Some(("1/2/_i_b_v2/a.parquet".to_string(), 0)),
            10,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Zstd,
            None,
        )
    }

    #[test]
    fn test_index_read_meta_keeps_the_indexed_chunk() {
        let meta = block((0..3).map(|id| (id, chunk(id as u64 * 10))).collect());
        let slim = index_read_meta(&meta, 1);
        assert!(slim.col_stats.is_empty());
        assert_eq!(slim.col_metas.len(), 1);
        assert_eq!(slim.column_meta(&1), meta.column_meta(&1));
        assert_eq!(slim.row_count, meta.row_count);
        assert_eq!(slim.location, meta.location);
        assert_eq!(slim.bloom_filter_index_location, None);

        // A split block: the chunk is in the second group, which stays where it is.
        let mut meta = block(HashMap::new());
        meta.column_groups = (0..2)
            .map(|group| ColumnGroupFileMeta {
                location: (format!("1/2/_b/g{group}.parquet"), 0),
                file_size: 30,
                leaf_column_metas: HashMap::from([(group, chunk(0)), (group + 2, chunk(10))]),
                bloom: None,
                compression: Compression::Zstd,
            })
            .collect();
        let slim = index_read_meta(&meta, 1);
        assert!(slim.is_split());
        let chunk = slim.column_chunk(&1).unwrap();
        assert_eq!(chunk.location, "1/2/_b/g1.parquet");
        let files = slim.data_files();
        assert_eq!(files.len(), 2);
        assert!(files[0].col_metas.is_empty());
        assert_eq!(files[1].col_metas.len(), 1);
        assert!(slim.column_chunk(&3).is_none());
    }

    #[tokio::test]
    async fn test_write_tracker_and_cleanup_deletes_stats_before_segments() {
        let base_op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let written_paths = Arc::new(Mutex::new(BTreeSet::new()));
        let tracked = base_op
            .clone()
            .layer(WriteTrackerLayer::new(written_paths.clone()));

        let seg_with_stats = "1/2/_sg/00000000000000000000000000000001_v4.json";
        let stats_path =
            TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(
                seg_with_stats,
            );
        let seg_without_stats = "1/2/_sg/00000000000000000000000000000002_v4.json";
        let block_path = "1/2/_b/00000000000000000000000000000003_v4.parquet";
        let bloom_path = "1/2/_i_b_v2/00000000000000000000000000000003_v4.parquet";
        let dir_path = "1/2/_bd/00000000000000000000000000000004_v1.parquet";
        let snap_path = "1/2/_ss/00000000000000000000000000000005_v5.json";
        let other_attempt = "1/2/_b/concurrent_attempt_v4.parquet";

        // Another concurrent attempt's object must never be touched.
        base_op.write(other_attempt, "keep").await.unwrap();
        for path in [
            seg_with_stats,
            &stats_path,
            seg_without_stats,
            block_path,
            bloom_path,
            dir_path,
            snap_path,
        ] {
            tracked.write(path, "data").await.unwrap();
        }

        let mut deleted_batches = Vec::new();
        let paths = std::mem::take(&mut *written_paths.lock());
        cleanup_written_paths_with(paths, |batch| {
            let op = base_op.clone();
            deleted_batches.push(batch.clone());
            async move {
                op.delete_iter(batch).await?;
                Ok(())
            }
        })
        .await;

        // First batch deletes `_hs/` stats strictly before the second batch deletes `_sg/`.
        assert_eq!(deleted_batches.len(), 2);
        assert_eq!(deleted_batches[0], vec![stats_path.clone()]);
        assert!(deleted_batches[1].contains(&seg_with_stats.to_string()));
        assert!(deleted_batches[1].contains(&seg_without_stats.to_string()));
        assert!(deleted_batches[1].contains(&block_path.to_string()));
        assert!(deleted_batches[1].contains(&bloom_path.to_string()));
        assert!(deleted_batches[1].contains(&dir_path.to_string()));
        assert!(deleted_batches[1].contains(&snap_path.to_string()));

        for path in [
            seg_with_stats,
            &stats_path,
            seg_without_stats,
            block_path,
            bloom_path,
            dir_path,
            snap_path,
        ] {
            assert!(
                !base_op.exists(path).await.unwrap(),
                "{path} should be gone"
            );
        }
        assert!(base_op.exists(other_attempt).await.unwrap());
    }

    #[tokio::test]
    async fn test_cleanup_keeps_companion_segment_when_stats_delete_fails() {
        let base_op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let written_paths = Arc::new(Mutex::new(BTreeSet::new()));
        let tracked = base_op
            .clone()
            .layer(WriteTrackerLayer::new(written_paths.clone()));

        let seg_with_stats = "1/2/_sg/00000000000000000000000000000010_v4.json";
        let stats_path =
            TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(
                seg_with_stats,
            );
        let seg_without_stats = "1/2/_sg/00000000000000000000000000000011_v4.json";
        let block_path = "1/2/_b/00000000000000000000000000000012_v4.parquet";

        for path in [seg_with_stats, &stats_path, seg_without_stats, block_path] {
            tracked.write(path, "data").await.unwrap();
        }

        let paths = std::mem::take(&mut *written_paths.lock());
        let mut call = 0;
        cleanup_written_paths_with(paths, |batch| {
            call += 1;
            let op = base_op.clone();
            async move {
                if call == 1 {
                    return Err(ErrorCode::StorageOther("injected stats delete error"));
                }
                op.delete_iter(batch).await?;
                Ok(())
            }
        })
        .await;

        // Stats and its companion segment stay so VACUUM can still derive `_hs/` from `_sg/`.
        assert!(base_op.exists(&stats_path).await.unwrap());
        assert!(base_op.exists(seg_with_stats).await.unwrap());
        // Unrelated objects and segments without stats are still cleaned up.
        assert!(!base_op.exists(seg_without_stats).await.unwrap());
        assert!(!base_op.exists(block_path).await.unwrap());
    }

    #[test]
    fn test_definite_meta_rejection_classification() {
        assert!(is_definite_meta_rejection(
            &ErrorCode::TableVersionMismatched("cas")
        ));
        assert!(is_definite_meta_rejection(&ErrorCode::UnknownTableId("id")));
        assert!(is_definite_meta_rejection(&ErrorCode::UnknownTable("t")));
        assert!(!is_definite_meta_rejection(&ErrorCode::StorageOther(
            "ambiguous"
        )));
        assert!(!is_definite_meta_rejection(&ErrorCode::Internal("timeout")));
    }
}
