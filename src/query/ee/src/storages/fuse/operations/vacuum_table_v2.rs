// Copyright 2023 Databend Cloud
//
// Licensed under the Elastic License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Logs from this module will show up as "[FUSE-VACUUM2] ...".
databend_common_tracing::register_module_tag!("[FUSE-VACUUM2]");

use std::collections::HashSet;
use std::hash::Hasher;
use std::sync::Arc;

use chrono::DateTime;
use chrono::Utc;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::LeastVisibleTime;
use databend_common_meta_app::schema::least_visible_time_ident::LeastVisibleTimeIdent;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::FuseCaches;
use databend_common_storages_fuse::io::SegmentsIO;
use databend_common_storages_fuse::io::TableFiles;
use databend_common_storages_fuse::io::TableMetaLocationGenerator;
use databend_common_storages_fuse::operations::is_gc_candidate_segment_block;
use databend_common_storages_fuse::operations::slice_summary;
use databend_storages_common_index::ExternalFile;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::VACUUM2_OBJECT_KEY_PREFIX;
use databend_storages_common_table_meta::meta::try_extract_uuid_v7_timestamp_from_path;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_USER_DICTIONARY_LOCATION;
use futures_util::TryStreamExt;
use log::info;
use log::warn;
use opendal::Operator;
use siphasher::sip128::Hasher128;
use siphasher::sip128::SipHasher24;

const VACUUM2_BLOCK_DELETE_CHUNK_SIZE: usize = 1000;
const VACUUM2_SEGMENT_READ_CHUNK_SIZE: usize = 1000;

/// Block GC progress counters used for status reporting.
struct BlockGcStats {
    /// Number of candidate block objects before protected-block filtering.
    ///
    /// This excludes directory entries and entries that are not eligible by the
    /// vacuum2 cutoff/safety rule, but includes blocks that are later kept
    /// because they are still referenced by the protected block set.
    scanned_blocks: usize,
    /// Number of data block objects successfully removed.
    removed_blocks: usize,
    /// Number of objects successfully removed, including data blocks and their
    /// derived index files.
    removed_files: usize,
}

/// Shared context for block-level GC.
///
/// Keep the safety-critical inputs in one place so the FS and object-store
/// paths use the same gc-root cutoff, protected block set, and index metadata.
struct BlockGcContext<'a> {
    /// Operator used to list, stat, and delete block-related objects.
    dal: &'a Operator,
    /// Query context used for settings, abort checks, and status reporting.
    ctx: &'a Arc<dyn TableContext>,
    /// Table description used only in status/error messages.
    table_desc: &'a str,
    /// Prefix of the table block object directory, i.e. `_b/`, or of its column group
    /// object directory, `_cg/`.
    block_location_prefix: &'a str,
    /// Timestamp-derived vacuum2 object-key cutoff. Objects at or after this
    /// prefix must not be vacuumed.
    until: String,
    /// GC-root snapshot timestamp used to build `until` and for status reporting.
    gc_root_timestamp: DateTime<Utc>,
    /// GC-root object metadata timestamp used by the common vacuum safety helper
    /// for legacy object-key handling.
    gc_root_meta_ts: DateTime<Utc>,
    /// Hashes of data block paths still referenced by the gc root or refs.
    gc_root_blocks: &'a HashSet<u128>,
    /// Start time of the block GC phase, used only for status reporting.
    start: std::time::Instant,
}

/// GC root context derived from the owner table before ref-aware cleanup starts.
///
/// It carries the refreshed owner used to select the GC root, so subsequent
/// cleanup observes the same schema and index references, together with the
/// selected timestamps, eligible snapshots, and protected segments.
struct GcRootSnapshotCtx {
    owner: Arc<dyn Table>,
    gc_root_timestamp: DateTime<Utc>,
    gc_root_meta_ts: DateTime<Utc>,
    protected_segments: HashSet<Location>,
    /// Segment zone map files referenced by the gc root or by tagged snapshots.
    protected_segment_zone_maps: HashSet<String>,
    /// Table snapshot statistics files referenced by protected snapshots, clones, or tags.
    protected_table_statistics: HashSet<String>,
    snapshots_to_gc: Vec<String>,
}

#[async_backtrace::framed]
pub async fn do_vacuum2(
    table: &dyn Table,
    ctx: Arc<dyn TableContext>,
    respect_flash_back: bool,
) -> Result<()> {
    // Maintenance, also from a table function or procedure: `CachePolicy::MAINTENANCE` for the
    // rest of the statement, whose reads are this vacuum's.
    ctx.set_cache_policy(ctx.cache_policy().at_most(CachePolicy::MAINTENANCE));
    let table_info = table.get_table_info();
    {
        if ctx.txn_mgr().lock().is_active() {
            info!(
                "Transaction is active, skipping vacuum, target table {}",
                table_info.desc
            );
            return Ok(());
        }
    }

    let fuse_table = FuseTable::try_from_table(table)?;
    let Some(GcRootSnapshotCtx {
        owner,
        gc_root_timestamp,
        gc_root_meta_ts,
        protected_segments,
        protected_segment_zone_maps,
        protected_table_statistics,
        snapshots_to_gc,
    }) = vacuum_base_snapshot_phase(fuse_table, &ctx, respect_flash_back).await?
    else {
        info!("Table {} has no snapshot, stopping vacuum", table_info.desc);
        return Ok(());
    };
    let fuse_table = FuseTable::try_from_table(owner.as_ref())?;
    let table_info = fuse_table.get_table_info();

    let start = std::time::Instant::now();
    let target_segment_prefix = fuse_table
        .meta_location_generator()
        .segment_location_prefix();
    let segment_zone_map_prefix = fuse_table
        .meta_location_generator()
        .segment_zone_map_location_prefix();
    let table_statistics_prefix = fuse_table
        .meta_location_generator()
        .snapshot_statistics_location_prefix();
    let (segment_entries, segment_zone_map_entries, table_statistics_entries) = futures_util::try_join!(
        fuse_table.list_files_until_timestamp(
            target_segment_prefix,
            gc_root_timestamp,
            false,
            Some(gc_root_meta_ts),
        ),
        fuse_table.list_files_until_timestamp(
            segment_zone_map_prefix,
            gc_root_timestamp,
            false,
            Some(gc_root_meta_ts),
        ),
        fuse_table.list_files_until_timestamp(
            table_statistics_prefix,
            gc_root_timestamp,
            false,
            Some(gc_root_meta_ts),
        ),
    )?;
    let segments_before_gc_root = segment_entries
        .into_iter()
        .map(|v| v.path().to_owned())
        .collect::<Vec<_>>();

    ctx.set_status_info(&format!(
        "Listed segments before gc_root for table {}, elapsed: {:?}, segment_dir: {:?}, gc_root_timestamp: {:?}, segments: {:?}",
        table_info.desc,
        start.elapsed(),
        target_segment_prefix,
        gc_root_timestamp,
        slice_summary(&segments_before_gc_root)
    ));

    let start = std::time::Instant::now();
    let protected_seg_paths = protected_segments
        .iter()
        .map(|(path, _)| path)
        .filter(|path| path.starts_with(target_segment_prefix))
        .collect::<HashSet<_>>();
    let segments_to_gc: Vec<String> = segments_before_gc_root
        .into_iter()
        .filter(|s| !protected_seg_paths.contains(s))
        .collect();
    let stats_to_gc = segments_to_gc
        .iter()
        .map(|v| TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(v))
        .collect::<Vec<_>>();
    ctx.set_status_info(&format!(
        "Filtered segments_to_gc for table {}, elapsed: {:?}, segments_to_gc: {:?}, stats_to_gc: {:?}",
        table_info.desc,
        start.elapsed(),
        slice_summary(&segments_to_gc),
        slice_summary(&stats_to_gc)
    ));

    // Segment zone map files are named like segments (UUID v7 under a vacuum2
    // prefix) and referenced only by snapshots, so the same selection applies:
    // everything before the gc root that no protected snapshot points to.
    let start = std::time::Instant::now();
    let mut segment_zone_maps_to_gc = Vec::new();
    for entry in segment_zone_map_entries {
        if !protected_segment_zone_maps.contains(entry.path()) {
            segment_zone_maps_to_gc.push(entry.path().to_owned());
        }
    }
    ctx.set_status_info(&format!(
        "Listed segment zone maps before gc_root for table {}, elapsed: {:?}, segment_zone_maps_to_gc: {:?}",
        table_info.desc,
        start.elapsed(),
        slice_summary(&segment_zone_maps_to_gc)
    ));

    let start = std::time::Instant::now();
    let mut table_statistics_to_gc = Vec::new();
    for entry in table_statistics_entries {
        if !protected_table_statistics.contains(entry.path()) {
            table_statistics_to_gc.push(entry.path().to_owned());
        }
    }
    ctx.set_status_info(&format!(
        "Listed table statistics before gc_root for table {}, elapsed: {:?}, table_statistics_to_gc: {:?}",
        table_info.desc,
        start.elapsed(),
        slice_summary(&table_statistics_to_gc)
    ));

    let start = std::time::Instant::now();
    let segments_io =
        SegmentsIO::create(ctx.clone(), fuse_table.get_operator(), fuse_table.schema());

    // Read all protection roots in chunks, but retain only block and index objects owned by the
    // target table. Clone descendants can reference segments stored under an ancestor's prefix.
    let protected_segments = protected_segments.into_iter().collect::<Vec<_>>();
    let total_chunks = protected_segments
        .len()
        .div_ceil(VACUUM2_SEGMENT_READ_CHUNK_SIZE);
    let target_block_prefix = fuse_table.meta_location_generator().block_location_prefix();
    let target_column_group_prefix = fuse_table
        .meta_location_generator()
        .column_group_location_prefix();
    let target_inverted_index_prefix = fuse_table
        .meta_location_generator()
        .inverted_index_v2_location_prefix();
    let mut gc_root_blocks = HashSet::new();
    let mut protected_inverted_index_locations = HashSet::new();
    let target_vector_index_prefix = fuse_table
        .meta_location_generator()
        .vector_index_v2_location_prefix();
    let target_legacy_vector_index_prefix = fuse_table
        .meta_location_generator()
        .block_vector_index_prefix();
    // Bundles (`vector_index_metas`) and legacy combined files (`vector_index_location`).
    let mut protected_vector_locations = HashSet::new();
    let target_spatial_index_prefix = fuse_table
        .meta_location_generator()
        .block_spatial_index_prefix();
    let mut protected_spatial_locations = HashSet::new();
    let target_bloom_index_prefix = fuse_table
        .meta_location_generator()
        .block_bloom_index_prefix();
    let mut protected_bloom_locations = HashSet::new();
    let target_virtual_block_prefix = fuse_table
        .meta_location_generator()
        .virtual_block_location_prefix();
    let mut protected_virtual_locations = HashSet::new();
    for (chunk_idx, segment_chunk) in protected_segments
        .chunks(VACUUM2_SEGMENT_READ_CHUNK_SIZE)
        .enumerate()
    {
        if let Err(err) = ctx.check_aborting() {
            return Err(err.with_context(format!(
                "aborted while reading protected segment chunk {}/{} for table {}",
                chunk_idx + 1,
                total_chunks,
                table_info.desc
            )));
        }

        let segments = segments_io
            .read_segments::<Arc<CompactSegmentInfo>>(segment_chunk, CachePolicy::READ_ONLY)
            .await?;
        for segment in segments {
            let blocks = segment?.block_metas()?;
            for block in &blocks {
                // Every group file of a split block holds columns of the block.
                for file in block.data_files() {
                    if file.location.starts_with(target_block_prefix)
                        || file.location.starts_with(target_column_group_prefix)
                    {
                        gc_root_blocks.insert(block_path_hash(file.location));
                    }
                }
                protected_vector_locations.extend(
                    block
                        .vector_index_metas
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .map(|meta| &meta.location.0)
                        .filter(|path| path.starts_with(target_vector_index_prefix))
                        .chain(
                            block
                                .vector_index_location
                                .as_ref()
                                .map(|location| &location.0)
                                .filter(|path| path.starts_with(target_legacy_vector_index_prefix)),
                        )
                        .cloned(),
                );
                protected_inverted_index_locations.extend(
                    block
                        .inverted_index_metas
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .filter(|meta| meta.location.0.starts_with(target_inverted_index_prefix))
                        .map(|meta| meta.location.0.clone()),
                );
                if let Some((path, _)) = block.spatial_index_location.as_ref()
                    && path.starts_with(target_spatial_index_prefix)
                {
                    protected_spatial_locations.insert(path.clone());
                }
                protected_bloom_locations.extend(
                    block
                        .bloom_index_locations()
                        .map(|location| &location.0)
                        .filter(|path| path.starts_with(target_bloom_index_prefix))
                        .cloned(),
                );
                if let Some(virtual_block_meta) = block.virtual_block_meta.as_ref() {
                    let path = virtual_block_meta
                        .virtual_location
                        .0
                        .trim_start_matches('/');
                    if path.starts_with(target_virtual_block_prefix) {
                        protected_virtual_locations.insert(path.to_owned());
                    }
                }
            }
        }
        ctx.set_status_info(&format!(
            "Read protected segment chunk for table {}, elapsed: {:?}, segment chunk: {}/{}, segments in chunk: {}, total protected blocks: {}",
            table_info.desc,
            start.elapsed(),
            chunk_idx + 1,
            total_chunks,
            segment_chunk.len(),
            gc_root_blocks.len()
        ));
    }
    ctx.set_status_info(&format!(
        "Read segments for table {}, elapsed: {:?}, total protected blocks: {}, protected inverted indexes: {}",
        table_info.desc,
        start.elapsed(),
        gc_root_blocks.len(),
        protected_inverted_index_locations.len(),
    ));

    // User dictionaries are referenced by index definitions in the table meta, not by snapshots:
    // pruning always tokenizes with the dictionary of the current index definition.
    let protected_dictionaries = table_info
        .meta
        .indexes
        .values()
        .filter_map(|index| {
            index
                .options
                .get(INVERTED_INDEX_OPT_USER_DICTIONARY_LOCATION)
                .cloned()
        })
        .collect::<HashSet<_>>();

    // Sweep all disjoint derived-object prefixes concurrently so empty namespaces overlap
    // into a single object-store LIST round-trip while still completing before segment and
    // snapshot removal. Column-oriented segments do not carry vector/spatial/virtual-column
    // block metas yet, so those three namespaces are skipped for column-oriented tables.
    let start = std::time::Instant::now();
    let operator = fuse_table.get_operator_ref();
    let is_column_oriented = fuse_table.is_column_oriented();
    let target_dict_prefix = fuse_table
        .meta_location_generator()
        .inverted_index_dict_location_prefix();
    let (
        removed_inverted_index_v2,
        removed_vector_index,
        removed_spatial_index,
        removed_bloom_index,
        removed_virtual_column,
        removed_dictionaries,
    ) = futures_util::try_join!(
        purge_inverted_index_v2_objects(
            operator,
            &ctx,
            target_inverted_index_prefix,
            &protected_inverted_index_locations,
            gc_root_timestamp,
            gc_root_meta_ts,
        ),
        async {
            if is_column_oriented {
                Ok(0)
            } else {
                let (v2, legacy) = futures_util::try_join!(
                    purge_vector_index_objects(
                        operator,
                        &ctx,
                        target_vector_index_prefix,
                        false,
                        &protected_vector_locations,
                        gc_root_timestamp,
                        gc_root_meta_ts,
                    ),
                    purge_vector_index_objects(
                        operator,
                        &ctx,
                        target_legacy_vector_index_prefix,
                        true,
                        &protected_vector_locations,
                        gc_root_timestamp,
                        gc_root_meta_ts,
                    ),
                )?;
                Ok(v2 + legacy)
            }
        },
        async {
            if is_column_oriented {
                Ok(0)
            } else {
                purge_spatial_index_objects(
                    operator,
                    &ctx,
                    target_spatial_index_prefix,
                    &protected_spatial_locations,
                    gc_root_timestamp,
                    gc_root_meta_ts,
                )
                .await
            }
        },
        async {
            if is_column_oriented {
                Ok(0)
            } else {
                purge_refreshed_bloom_index_objects(
                    operator,
                    &ctx,
                    target_bloom_index_prefix,
                    &protected_bloom_locations,
                    gc_root_timestamp,
                )
                .await
            }
        },
        async {
            if is_column_oriented {
                Ok(0)
            } else {
                purge_virtual_column_objects(
                    operator,
                    &ctx,
                    target_virtual_block_prefix,
                    &protected_virtual_locations,
                    gc_root_timestamp,
                    gc_root_meta_ts,
                )
                .await
            }
        },
        purge_inverted_index_dict_objects(
            operator,
            &ctx,
            target_dict_prefix,
            &protected_dictionaries,
            gc_root_timestamp,
        ),
    )?;
    ctx.set_status_info(&format!(
        "Removed unreferenced index/virtual-column objects for table {}, elapsed: {:?}, inverted_v2: {}, vector: {}, spatial: {}, bloom: {}, virtual_column: {}, dictionaries: {}",
        table_info.desc,
        start.elapsed(),
        removed_inverted_index_v2,
        removed_vector_index,
        removed_spatial_index,
        removed_bloom_index,
        removed_virtual_column,
        removed_dictionaries,
    ));

    let start = std::time::Instant::now();

    // Bloom indexes written along with a block are still derived from data-block paths. Current `_i_i_v2` objects are deleted
    // by the reference-aware scan above. Historical `_i_i` objects stay on the old block-addressed
    // path: they are not vacuumed here. Column group files are data files too, and their Bloom
    // indexes are derived from their paths the same way.
    let mut block_gc_stats = BlockGcStats {
        scanned_blocks: 0,
        removed_blocks: 0,
        removed_files: 0,
    };
    for block_location_prefix in [target_block_prefix, target_column_group_prefix] {
        let block_gc_ctx = BlockGcContext {
            dal: fuse_table.get_operator_ref(),
            ctx: &ctx,
            table_desc: table_info.desc.as_str(),
            block_location_prefix,
            until: FuseTable::vacuum2_until_prefix(block_location_prefix, gc_root_timestamp),
            gc_root_timestamp,
            gc_root_meta_ts,
            gc_root_blocks: &gc_root_blocks,
            start,
        };
        let stats = purge_blocks_before_gc_root(&block_gc_ctx).await?;
        block_gc_stats.scanned_blocks += stats.scanned_blocks;
        block_gc_stats.removed_blocks += stats.removed_blocks;
        block_gc_stats.removed_files += stats.removed_files;
    }
    ctx.set_status_info(&format!(
        "Filtered and removed blocks for table {}, elapsed: {:?}, blocks scanned: {}, blocks removed: {}, files removed: {}",
        table_info.desc,
        start.elapsed(),
        block_gc_stats.scanned_blocks,
        block_gc_stats.removed_blocks,
        block_gc_stats.removed_files,
    ));

    let file_remover = TableFiles::create(ctx.clone(), fuse_table.get_operator());

    // segment stats should be removed before segments.
    if !stats_to_gc.is_empty() {
        file_remover.remove_file_in_batch(&stats_to_gc).await?;
    }

    if !segments_to_gc.is_empty() {
        file_remover.remove_file_in_batch(&segments_to_gc).await?;
    }

    if !segment_zone_maps_to_gc.is_empty() {
        file_remover
            .remove_file_in_batch(&segment_zone_maps_to_gc)
            .await?;
    }

    // Evict snapshot caches from the local node.
    //
    // Note:
    // - Cached snapshots may also exist on other nodes in a multi-node cluster. If these remote
    //   caches are not synchronized, it could lead to incorrect results in operations like
    //   `fuse_snapshot(...)`. However, this does not compromise the safety of the table data.
    // - TODO: To ensure correctness in such cases, the table's Least Visible Timestamp (LVT),
    //   stored in the meta-server, should be utilized to determine snapshot visibility and
    //   resolve potential issues.
    // The disk cache drops them with the delete.
    let snapshot_cache = &FuseCaches::instance().snapshots;
    if !table_statistics_to_gc.is_empty() {
        for path in &table_statistics_to_gc {
            snapshot_cache.evict_stats(path);
        }
        file_remover
            .remove_file_in_batch(&table_statistics_to_gc)
            .await?;
    }

    for path in snapshots_to_gc.iter() {
        snapshot_cache.evict(path);
    }
    file_remover.remove_file_in_batch(&snapshots_to_gc).await?;

    let removed_files = removed_inverted_index_v2
        + removed_vector_index
        + removed_spatial_index
        + removed_bloom_index
        + removed_virtual_column
        + removed_dictionaries
        + block_gc_stats.removed_files
        + stats_to_gc.len()
        + segments_to_gc.len()
        + segment_zone_maps_to_gc.len()
        + table_statistics_to_gc.len()
        + snapshots_to_gc.len();
    ctx.set_status_info(&format!(
        "Removed files for table {}, elapsed: {:?}, files removed: {}",
        table_info.desc,
        start.elapsed(),
        removed_files,
    ));

    Ok(())
}

/// UUID v7 object names encode millisecond precision; floor `gc_root_timestamp` to the
/// same millisecond boundary as `FuseTable::vacuum2_until_prefix` so objects written later
/// within the same millisecond are never treated as older than `gc_root`.
fn uuid_v7_cutoff(gc_root_timestamp: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(gc_root_timestamp.timestamp_millis())
        .unwrap_or(gc_root_timestamp)
}

/// Removes user dictionary objects under `prefix` that no current index definition references.
///
/// Fresh UUID-v7 objects are kept even if their index has not committed yet.
async fn purge_inverted_index_dict_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    prefix: &str,
    protected_locations: &HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
) -> Result<usize> {
    let file_remover = TableFiles::create(Arc::clone(ctx), operator.clone());
    let uuid_cutoff = uuid_v7_cutoff(gc_root_timestamp);
    let mut lister = operator.lister_with(prefix).recursive(true).await?;
    let mut pending = Vec::with_capacity(VACUUM2_BLOCK_DELETE_CHUNK_SIZE);
    let mut removed = 0;

    while let Some(entry) = lister.try_next().await? {
        if let Err(err) = ctx.check_aborting() {
            return Err(err.with_context(format!(
                "aborted while scanning inverted-index user dictionaries under {prefix}"
            )));
        }
        if entry.metadata().is_dir() || protected_locations.contains(entry.path()) {
            continue;
        }
        if !entry
            .path()
            .rsplit('/')
            .next()
            .is_some_and(|name| name.starts_with(VACUUM2_OBJECT_KEY_PREFIX))
        {
            continue;
        }
        match try_extract_uuid_v7_timestamp_from_path(entry.path()) {
            Ok(Some(timestamp)) if timestamp < uuid_cutoff => {}
            Ok(_) => continue,
            Err(error) => {
                warn!(
                    "skip user dictionary with unparsable UUID during vacuum: path={}, error={}",
                    entry.path(),
                    error
                );
                continue;
            }
        }
        pending.push(entry.path().to_string());
        if pending.len() == VACUUM2_BLOCK_DELETE_CHUNK_SIZE {
            file_remover.remove_file_in_batch(&pending).await?;
            removed += pending.len();
            pending.clear();
        }
    }
    if !pending.is_empty() {
        file_remover.remove_file_in_batch(&pending).await?;
        removed += pending.len();
    }
    Ok(removed)
}

/// Removes vector index files under `prefix` not referenced by protected blocks.
///
/// Bundles (`_i_v_v2`, like inverted-index V2): only `h`-prefixed objects whose
/// UUID v7 is older than the GC root. Legacy combined files (`_i_v`,
/// `{uuid}_v{N}.parquet`): no longer written, so like legacy blocks they are
/// candidates once last modified a full transaction before the GC root.
async fn purge_vector_index_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    prefix: &str,
    legacy: bool,
    protected_locations: &HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
    gc_root_meta_ts: DateTime<Utc>,
) -> Result<usize> {
    let file_remover = TableFiles::create(Arc::clone(ctx), operator.clone());
    let uuid_cutoff = uuid_v7_cutoff(gc_root_timestamp);
    let mut lister = operator.lister_with(prefix).recursive(true).await?;
    let mut pending = Vec::with_capacity(VACUUM2_BLOCK_DELETE_CHUNK_SIZE);
    let mut removed = 0;

    while let Some(entry) = lister.try_next().await? {
        if let Err(err) = ctx.check_aborting() {
            return Err(err.with_context(format!(
                "aborted while scanning vector-index objects under {prefix}"
            )));
        }
        if entry.metadata().is_dir() || protected_locations.contains(entry.path()) {
            continue;
        }
        if !legacy {
            match try_extract_uuid_v7_timestamp_from_path(entry.path()) {
                Ok(Some(timestamp)) if timestamp < uuid_cutoff => {}
                Ok(_) => continue,
                Err(error) => {
                    warn!(
                        "skip vector-index bundle with unparsable UUID during vacuum: path={}, error={}",
                        entry.path(),
                        error
                    );
                    continue;
                }
            }
        }
        if !is_gc_candidate_segment_block(&entry, operator, gc_root_meta_ts).await? {
            continue;
        }
        pending.push(entry.path().to_string());
        if pending.len() == VACUUM2_BLOCK_DELETE_CHUNK_SIZE {
            let vector_meta_cache = &FuseCaches::instance().index_metas.vector;
            for path in &pending {
                vector_meta_cache.evict(path);
            }
            file_remover.remove_file_in_batch(&pending).await?;
            removed += pending.len();
            pending.clear();
        }
    }
    if !pending.is_empty() {
        let vector_meta_cache = &FuseCaches::instance().index_metas.vector;
        for path in &pending {
            vector_meta_cache.evict(path);
        }
        file_remover.remove_file_in_batch(&pending).await?;
        removed += pending.len();
    }
    Ok(removed)
}

/// Removes spatial index files under `prefix` not referenced by protected blocks.
///
/// New spatial index files (`h{uuid_v7}_v1.parquet`) are candidates when their UUID v7
/// timestamp precedes the GC root. Legacy files (`{uuid}_v1.parquet`, sorting before `h`)
/// remain candidates once last modified a full transaction before the GC root.
async fn purge_spatial_index_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    prefix: &str,
    protected_locations: &HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
    gc_root_meta_ts: DateTime<Utc>,
) -> Result<usize> {
    let file_remover = TableFiles::create(Arc::clone(ctx), operator.clone());
    let until = FuseTable::vacuum2_until_prefix(prefix, gc_root_timestamp);
    let uuid_cutoff = uuid_v7_cutoff(gc_root_timestamp);
    let mut lister = match operator.lister(prefix).await {
        Ok(lister) => lister,
        Err(err) if err.kind() == opendal::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err.into()),
    };
    let mut pending = Vec::with_capacity(VACUUM2_BLOCK_DELETE_CHUNK_SIZE);
    let mut removed = 0;

    while let Some(entry) = lister.try_next().await? {
        if let Err(err) = ctx.check_aborting() {
            return Err(err.with_context(format!(
                "aborted while scanning spatial-index objects under {prefix}"
            )));
        }
        if entry.metadata().is_dir() {
            continue;
        }
        let path = entry.path();
        if path >= until.as_str() {
            break;
        }
        if protected_locations.contains(path) {
            continue;
        }
        let last_part = path.rsplit('/').next().unwrap_or_default();
        if last_part.starts_with(VACUUM2_OBJECT_KEY_PREFIX) {
            match try_extract_uuid_v7_timestamp_from_path(path) {
                Ok(Some(timestamp)) if timestamp < uuid_cutoff => {}
                Ok(_) => continue,
                Err(error) => {
                    warn!(
                        "skip spatial-index object with unparsable UUID during vacuum: path={}, error={}",
                        path, error
                    );
                    continue;
                }
            }
        } else if !is_gc_candidate_segment_block(&entry, operator, gc_root_meta_ts).await? {
            continue;
        }
        pending.push(path.to_string());
        if pending.len() == VACUUM2_BLOCK_DELETE_CHUNK_SIZE {
            let spatial_meta_cache = &FuseCaches::instance().index_metas.spatial;
            for p in &pending {
                spatial_meta_cache.evict(p);
            }
            file_remover.remove_file_in_batch(&pending).await?;
            removed += pending.len();
            pending.clear();
        }
    }
    if !pending.is_empty() {
        let spatial_meta_cache = &FuseCaches::instance().index_metas.spatial;
        for p in &pending {
            spatial_meta_cache.evict(p);
        }
        file_remover.remove_file_in_batch(&pending).await?;
        removed += pending.len();
    }
    Ok(removed)
}

/// Removes the bloom index files that a refresh of ngram indexes wrote and that no protected
/// block references: `h{uuid_v7}_v{N}.parquet` older than the GC root. The files under `prefix`
/// without the `h` belong to the block of the same UUID and are removed with it.
async fn purge_refreshed_bloom_index_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    prefix: &str,
    protected_locations: &HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
) -> Result<usize> {
    let until = FuseTable::vacuum2_until_prefix(prefix, gc_root_timestamp);
    let uuid_cutoff = uuid_v7_cutoff(gc_root_timestamp);
    let refreshed_prefix = format!("{prefix}{VACUUM2_OBJECT_KEY_PREFIX}");
    let mut lister = match operator.lister(&refreshed_prefix).await {
        Ok(lister) => lister,
        Err(err) if err.kind() == opendal::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err.into()),
    };
    let mut orphans = Vec::new();
    while let Some(entry) = lister.try_next().await? {
        if let Err(err) = ctx.check_aborting() {
            return Err(err.with_context(format!(
                "aborted while scanning refreshed bloom indexes under {prefix}"
            )));
        }
        let path = entry.path();
        if path >= until.as_str() {
            break;
        }
        if entry.metadata().is_dir()
            || !path.starts_with(&refreshed_prefix)
            || protected_locations.contains(path)
        {
            continue;
        }
        match try_extract_uuid_v7_timestamp_from_path(path) {
            Ok(Some(timestamp)) if timestamp < uuid_cutoff => orphans.push(path.to_string()),
            Ok(_) => {}
            Err(error) => warn!(
                "skip bloom index with unparsable UUID during vacuum: path={path}, error={error}"
            ),
        }
    }

    let file_remover = TableFiles::create(Arc::clone(ctx), operator.clone());
    let bloom_meta_cache = &FuseCaches::instance().index_metas.bloom;
    for paths in orphans.chunks(VACUUM2_BLOCK_DELETE_CHUNK_SIZE) {
        for path in paths {
            bloom_meta_cache.evict(path);
        }
        file_remover.remove_file_in_batch(paths).await?;
    }
    Ok(orphans.len())
}

/// Removes virtual-column sidecar files under `_vb_v2/` not referenced by protected blocks.
///
/// New sidecars (`h{uuid_v7}.parquet`) carry the writer's `segment_block_timestamp` lease and
/// are candidates once their UUID v7 timestamp precedes the GC root. Legacy non-`h` sidecars
/// (`{uuid}.parquet`, sorting before `h`) remain candidates once last modified a full
/// transaction before the GC root.
async fn purge_virtual_column_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    prefix: &str,
    protected_locations: &HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
    gc_root_meta_ts: DateTime<Utc>,
) -> Result<usize> {
    let file_remover = TableFiles::create(Arc::clone(ctx), operator.clone());
    let until = FuseTable::vacuum2_until_prefix(prefix, gc_root_timestamp);
    let uuid_cutoff = uuid_v7_cutoff(gc_root_timestamp);
    let mut lister = match operator.lister(prefix).await {
        Ok(lister) => lister,
        Err(err) if err.kind() == opendal::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err.into()),
    };
    let mut pending = Vec::with_capacity(VACUUM2_BLOCK_DELETE_CHUNK_SIZE);
    let mut removed = 0;

    while let Some(entry) = lister.try_next().await? {
        if let Err(err) = ctx.check_aborting() {
            return Err(err.with_context(format!(
                "aborted while scanning virtual-column objects under {prefix}"
            )));
        }
        if entry.metadata().is_dir() {
            continue;
        }
        let path = entry.path();
        if path >= until.as_str() {
            break;
        }
        if protected_locations.contains(path) {
            continue;
        }
        let last_part = path.rsplit('/').next().unwrap_or_default();
        if last_part.starts_with(VACUUM2_OBJECT_KEY_PREFIX) {
            match try_extract_uuid_v7_timestamp_from_path(path) {
                Ok(Some(timestamp)) if timestamp < uuid_cutoff => {}
                Ok(_) => continue,
                Err(error) => {
                    warn!(
                        "skip virtual-column sidecar with unparsable UUID during vacuum: path={}, error={}",
                        path, error
                    );
                    continue;
                }
            }
        } else if !is_gc_candidate_segment_block(&entry, operator, gc_root_meta_ts).await? {
            continue;
        }
        pending.push(path.to_string());
        if pending.len() == VACUUM2_BLOCK_DELETE_CHUNK_SIZE {
            let virtual_meta_cache = &FuseCaches::instance().index_metas.virtual_column;
            for p in &pending {
                virtual_meta_cache.evict(p);
            }
            file_remover.remove_file_in_batch(&pending).await?;
            removed += pending.len();
            pending.clear();
        }
    }
    if !pending.is_empty() {
        let virtual_meta_cache = &FuseCaches::instance().index_metas.virtual_column;
        for p in &pending {
            virtual_meta_cache.evict(p);
        }
        file_remover.remove_file_in_batch(&pending).await?;
        removed += pending.len();
    }
    Ok(removed)
}

async fn purge_inverted_index_v2_objects(
    operator: &Operator,
    ctx: &Arc<dyn TableContext>,
    prefix: &str,
    protected_locations: &HashSet<String>,
    gc_root_timestamp: DateTime<Utc>,
    gc_root_meta_ts: DateTime<Utc>,
) -> Result<usize> {
    let file_remover = TableFiles::create(Arc::clone(ctx), operator.clone());
    let uuid_cutoff = uuid_v7_cutoff(gc_root_timestamp);
    let mut lister = operator.lister_with(prefix).recursive(true).await?;
    let mut pending = Vec::with_capacity(VACUUM2_BLOCK_DELETE_CHUNK_SIZE);
    let mut removed = 0;

    while let Some(entry) = lister.try_next().await? {
        if let Err(err) = ctx.check_aborting() {
            return Err(err.with_context(format!(
                "aborted while scanning inverted-index V2 objects under {prefix}"
            )));
        }
        if entry.metadata().is_dir() {
            continue;
        }
        // Sibling objects (`<bundle>.idx`, `<bundle>.pos`) share the bundle's protection and the
        // bundle's UUID; unrecognised names are left alone.
        let Some(bundle_location) = ExternalFile::bundle_location(entry.path()) else {
            warn!(
                "skip object with unrecognised inverted-index naming during vacuum: path={}",
                entry.path()
            );
            continue;
        };
        if protected_locations.contains(bundle_location) {
            continue;
        }
        let object_timestamp = match try_extract_uuid_v7_timestamp_from_path(bundle_location) {
            Ok(Some(timestamp)) => timestamp,
            Ok(None) => continue,
            Err(error) => {
                warn!(
                    "skip inverted-index V2 object with unparsable UUID during vacuum: path={}, error={}",
                    entry.path(),
                    error
                );
                continue;
            }
        };
        if object_timestamp >= uuid_cutoff {
            continue;
        }
        if !is_gc_candidate_segment_block(&entry, operator, gc_root_meta_ts).await? {
            continue;
        }
        pending.push(entry.path().to_string());
        if pending.len() == VACUUM2_BLOCK_DELETE_CHUNK_SIZE {
            file_remover.remove_file_in_batch(&pending).await?;
            removed += pending.len();
            pending.clear();
        }
    }
    if !pending.is_empty() {
        file_remover.remove_file_in_batch(&pending).await?;
        removed += pending.len();
    }
    Ok(removed)
}

/// Hash the full path, including legacy names, prefixes and format versions.
/// Keeping only 16 bytes per path avoids retaining a String and its heap allocation
/// for every protected block. A collision can only retain garbage, never delete a
/// protected block.
fn block_path_hash(path: &str) -> u128 {
    let mut hasher = SipHasher24::new();
    hasher.write(path.as_bytes());
    hasher.finish128().into()
}

async fn purge_blocks_before_gc_root(block_gc: &BlockGcContext<'_>) -> Result<BlockGcStats> {
    info!("Listing block files until prefix: {}", block_gc.until);

    purge_blocks_before_gc_root_object_store_streaming(block_gc).await
}

async fn purge_blocks_before_gc_root_object_store_streaming(
    block_gc: &BlockGcContext<'_>,
) -> Result<BlockGcStats> {
    let file_remover = TableFiles::create(Arc::clone(block_gc.ctx), block_gc.dal.clone());
    let mut lister = block_gc.dal.lister(block_gc.block_location_prefix).await?;
    let mut block_chunk = Vec::with_capacity(VACUUM2_BLOCK_DELETE_CHUNK_SIZE);
    let mut stats = BlockGcStats {
        scanned_blocks: 0,
        removed_blocks: 0,
        removed_files: 0,
    };

    block_gc.ctx.set_status_info(&format!(
        "Streaming block paths before gc_root for table {}, block_location_prefix: {:?}, gc_root_timestamp: {:?}",
        block_gc.table_desc, block_gc.block_location_prefix, block_gc.gc_root_timestamp
    ));

    while let Some(entry) = lister.try_next().await? {
        if entry.metadata().is_dir() {
            continue;
        }

        let path = entry.path();
        if path >= block_gc.until.as_str() {
            info!("entry path: {} >= until: {}", path, block_gc.until);
            break;
        }

        if !is_gc_candidate_segment_block(&entry, block_gc.dal, block_gc.gc_root_meta_ts).await? {
            continue;
        }

        stats.scanned_blocks += 1;
        if block_gc.gc_root_blocks.contains(&block_path_hash(path)) {
            continue;
        }

        block_chunk.push(path.to_owned());
        if block_chunk.len() == VACUUM2_BLOCK_DELETE_CHUNK_SIZE {
            purge_block_chunk(&file_remover, block_gc, &block_chunk, &mut stats).await?;
            block_chunk.clear();
        }
    }

    if !block_chunk.is_empty() {
        purge_block_chunk(&file_remover, block_gc, &block_chunk, &mut stats).await?;
    }

    Ok(stats)
}

async fn purge_block_chunk(
    file_remover: &TableFiles,
    block_gc: &BlockGcContext<'_>,
    block_chunk: &[String],
    stats: &mut BlockGcStats,
) -> Result<()> {
    if let Err(err) = block_gc.ctx.check_aborting() {
        return Err(err.with_context(format!(
            "aborted while removing block chunk for table {}, blocks removed: {}, current chunk size: {}",
            block_gc.table_desc,
            stats.removed_blocks,
            block_chunk.len()
        )));
    }

    let chunk_idx = stats.removed_blocks / VACUUM2_BLOCK_DELETE_CHUNK_SIZE + 1;
    let indexes_to_gc = collect_block_index_locations(block_chunk);
    block_gc.ctx.set_status_info(&format!(
        "Collected indexes_to_gc for table {}, elapsed: {:?}, block chunk: {}, blocks in chunk: {}, indexes_to_gc: {:?}",
        block_gc.table_desc,
        block_gc.start.elapsed(),
        chunk_idx,
        block_chunk.len(),
        slice_summary(&indexes_to_gc)
    ));

    if !indexes_to_gc.is_empty() {
        file_remover.remove_file_in_batch(&indexes_to_gc).await?;
        stats.removed_files += indexes_to_gc.len();
    }

    file_remover.remove_file_in_batch(block_chunk).await?;
    stats.removed_blocks += block_chunk.len();
    stats.removed_files += block_chunk.len();

    block_gc.ctx.set_status_info(&format!(
        "Removed block chunk for table {}, elapsed: {:?}, block chunk: {}, blocks scanned: {}, blocks removed in chunk: {}, total blocks removed: {}",
        block_gc.table_desc,
        block_gc.start.elapsed(),
        chunk_idx,
        stats.scanned_blocks,
        block_chunk.len(),
        stats.removed_blocks,
    ));

    Ok(())
}

fn collect_block_index_locations(blocks_to_gc: &[String]) -> Vec<String> {
    let mut indexes_to_gc = Vec::with_capacity(blocks_to_gc.len());
    for loc in blocks_to_gc {
        indexes_to_gc
            .push(TableMetaLocationGenerator::gen_bloom_index_location_from_block_location(loc));
    }
    indexes_to_gc
}

/// A missing snapshot in any history that GC must observe defers this round instead of failing
/// the statement: an unproven gap can never be swept over.
fn defer_on_incomplete_history<T>(result: Result<T>, what: &str) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(err) if err.code() == ErrorCode::STORAGE_NOT_FOUND => {
            info!("defer vacuum: incomplete {what} history: {err}");
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

#[async_backtrace::framed]
async fn vacuum_base_snapshot_phase(
    fuse_table: &FuseTable,
    ctx: &Arc<dyn TableContext>,
    respect_flash_back: bool,
) -> Result<Option<GcRootSnapshotCtx>> {
    let catalog = ctx
        .get_catalog(fuse_table.get_table_info().catalog())
        .await?;
    let owner_lvt = catalog
        .get_table_lvt(&LeastVisibleTimeIdent::new(
            ctx.get_tenant(),
            fuse_table.get_id(),
        ))
        .await?;
    let owner_seq = owner_lvt.as_ref().map_or(0, |v| v.seq);
    let refreshed = fuse_table.refresh(ctx.as_ref()).await?;
    let fuse_table = FuseTable::try_from_table(refreshed.as_ref())?;
    let owner_bound = owner_lvt
        .map(|v| v.data)
        .unwrap_or_else(LeastVisibleTime::unbounded);
    let concurrency = ctx.get_settings().get_max_threads()? as usize;
    let mut protected_segments = HashSet::new();
    // Select the owner first so a no-op VACUUM does not scan clone descendants. Descendant table
    // scans still share the configured concurrency budget with one another.
    let Some(Some(mut selection)) = defer_on_incomplete_history(
        fuse_table
            .prepare_snapshot_gc_selection(ctx, respect_flash_back, &owner_bound)
            .await,
        "owner",
    )?
    else {
        return Ok(None);
    };

    // Existing bindings always use the retention-bounded clone-aware protocol. This is a storage
    // safety rule, not a user-selectable mode: disabling CREATE TABLE CLONE must not make VACUUM
    // unsafe for clone groups that already exist.
    let Some(mut mark) = defer_on_incomplete_history(
        fuse_table
            .mark_clone_descendants(
                ctx.clone(),
                &catalog,
                &mut protected_segments,
                true,
                concurrency,
                |status| ctx.set_status_info(&status),
            )
            .await,
        "descendant",
    )?
    else {
        return Ok(None);
    };
    protected_segments.extend(selection.gc_root.segments.iter().cloned());
    // Snapshots after the gc root only point at its zone map or at ones built
    // later, so protecting it covers every live reference.
    let mut protected_segment_zone_maps = HashSet::new();
    protected_segment_zone_maps.extend(
        selection
            .gc_root
            .segment_zone_map_path()
            .map(str::to_string),
    );
    let mut protected_table_statistics = selection.protected_table_statistics;
    let mut updates = std::mem::take(&mut mark.lvt_updates);
    // Validate the owner's original fence too: FLASHBACK can change its head while descendants
    // are being marked. Existing clone bindings always use this one LVT publication protocol.
    updates.push((
        fuse_table.get_id(),
        owner_seq,
        selection.gc_root_lvt.clone(),
    ));
    if !catalog.set_table_lvts(&ctx.get_tenant(), &updates).await? {
        info!("defer vacuum: LVT fence changed after mark");
        return Ok(None);
    }
    // Like tags, clones created between the mark and publication were validated against the
    // previous fence. Protect them now instead of deferring the sweep.
    if defer_on_incomplete_history(
        fuse_table
            .mark_new_clone_descendants(
                ctx.clone(),
                &catalog,
                &mut mark,
                &mut protected_segments,
                concurrency,
                |status| ctx.set_status_info(&status),
            )
            .await,
        "new descendant",
    )?
    .is_none()
    {
        return Ok(None);
    }
    protected_table_statistics.extend(mark.protected_table_statistics);
    fuse_table
        .extend_clone_descendant_tag_references(
            &catalog,
            &mark.descendant_ids,
            concurrency,
            &mut protected_segments,
            &mut protected_table_statistics,
            ctx.cache_policy(),
        )
        .await?;
    fuse_table
        .protect_table_tag_references(
            &catalog,
            &selection.gc_root_path,
            &mut selection.snapshots_to_gc,
            &mut protected_segments,
            &mut protected_segment_zone_maps,
            &mut protected_table_statistics,
            ctx.cache_policy(),
        )
        .await?;

    selection
        .snapshots_to_gc
        .retain(|path| !mark.protected_snapshots.contains(path));

    Ok(Some(GcRootSnapshotCtx {
        owner: refreshed,
        gc_root_timestamp: selection.gc_root_lvt.time,
        gc_root_meta_ts: selection.gc_root_meta_ts,
        protected_segments,
        protected_segment_zone_maps,
        protected_table_statistics,
        snapshots_to_gc: selection.snapshots_to_gc,
    }))
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use databend_query::test_kits::TestFixture;
    use futures_util::StreamExt;
    use opendal::services::Memory;

    use super::*;
    use crate::test_kits::context::EESetup;

    #[test]
    fn test_collect_block_index_locations_keeps_per_block_order() {
        let blocks = vec![
            "1/2/_b/g0123456789abcdef0123456789abcdef_v2.parquet".to_string(),
            "1/2/_b/hfedcba9876543210fedcba9876543210_v2.parquet".to_string(),
        ];
        let indexes = collect_block_index_locations(&blocks);

        assert_eq!(indexes, vec![
            TableMetaLocationGenerator::gen_bloom_index_location_from_block_location(&blocks[0]),
            TableMetaLocationGenerator::gen_bloom_index_location_from_block_location(&blocks[1]),
        ]);
    }

    mod memory {
        use super::*;

        #[tokio::test(flavor = "multi_thread")]
        async fn inverted_index_v2_gc_keeps_protected_objects() -> anyhow::Result<()> {
            const PREFIX: &str = "1/2/_i_i_v2/";

            let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
            let query_ctx = fixture.new_query_ctx().await?;
            let ctx: Arc<dyn TableContext> = query_ctx;
            let dal = Operator::new(Memory::default())?.finish();

            let gc_root_timestamp = Utc
                .with_ymd_and_hms(2025, 1, 2, 0, 0, 0)
                .single()
                .expect("valid gc-root timestamp");
            let old_timestamp = gc_root_timestamp - chrono::Duration::minutes(2);
            let old_uuid =
                databend_storages_common_table_meta::meta::uuid_from_date_time(old_timestamp);
            let orphan_uuid = databend_storages_common_table_meta::meta::uuid_from_date_time(
                old_timestamp + chrono::Duration::milliseconds(1),
            );
            let after_cutoff_uuid = databend_storages_common_table_meta::meta::uuid_from_date_time(
                gc_root_timestamp + chrono::Duration::seconds(1),
            );

            let protected = format!("{PREFIX}generation/h{}.index", old_uuid.simple());
            let orphan = format!("{PREFIX}generation/h{}.index", orphan_uuid.simple());
            let after_cutoff = format!("{PREFIX}generation/h{}.index", after_cutoff_uuid.simple());
            let stray = format!("{PREFIX}generation/not-a-uuid.index");
            let outside = "1/2/_b/outside.parquet".to_string();
            // Sibling objects follow their bundle: protected stays, orphaned goes.
            let protected_idx = format!("{protected}.idx");
            let protected_pos = format!("{protected}.pos");
            let orphan_idx = format!("{orphan}.idx");
            dal.write(&protected, vec![1]).await?;
            dal.write(&orphan, vec![2]).await?;
            dal.write(&after_cutoff, vec![3]).await?;
            dal.write(&stray, vec![4]).await?;
            dal.write(&outside, vec![5]).await?;
            dal.write(&protected_idx, vec![6]).await?;
            dal.write(&protected_pos, vec![7]).await?;
            dal.write(&orphan_idx, vec![8]).await?;

            let protected_locations = HashSet::from([protected.clone()]);
            let removed = purge_inverted_index_v2_objects(
                &dal,
                &ctx,
                PREFIX,
                &protected_locations,
                gc_root_timestamp,
                Utc::now() + chrono::Duration::days(4),
            )
            .await?;

            assert_eq!(removed, 2);
            assert!(dal.exists(&protected).await?);
            assert!(dal.exists(&protected_idx).await?);
            assert!(dal.exists(&protected_pos).await?);
            assert!(!dal.exists(&orphan).await?);
            assert!(!dal.exists(&orphan_idx).await?);
            assert!(dal.exists(&after_cutoff).await?);
            assert!(dal.exists(&stray).await?);
            assert!(dal.exists(&outside).await?);
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn inverted_index_dict_gc_keeps_referenced_and_recent_objects() -> anyhow::Result<()>
        {
            const PREFIX: &str = "1/2/_i_i_d/";

            let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
            let query_ctx = fixture.new_query_ctx().await?;
            let ctx: Arc<dyn TableContext> = query_ctx;
            let dal = Operator::new(Memory::default())?.finish();
            let cutoff = Utc
                .with_ymd_and_hms(2025, 1, 2, 0, 0, 0)
                .single()
                .expect("valid gc-root timestamp");
            let location = |timestamp| {
                let uuid =
                    databend_storages_common_table_meta::meta::uuid_from_date_time(timestamp);
                format!("{PREFIX}h{}.csv", uuid.simple())
            };
            let referenced = location(cutoff - chrono::Duration::minutes(2));
            let orphan = location(cutoff - chrono::Duration::minutes(1));
            let at_cutoff = location(cutoff);
            let recent = location(cutoff + chrono::Duration::seconds(1));
            let malformed = format!("{PREFIX}hnot-a-uuid.csv");
            let content = b"AI,noun,AI\n".to_vec();
            for path in [&referenced, &orphan, &malformed] {
                dal.write(path, content.clone()).await?;
            }

            // Vacuum captured its protection set before a new DDL uploaded the same dictionary.
            // The new upload must have a fresh path and survive even without a protected reference.
            let protected = HashSet::from([referenced.clone()]);
            dal.write(&at_cutoff, content.clone()).await?;
            dal.write(&recent, content.clone()).await?;
            let removed =
                purge_inverted_index_dict_objects(&dal, &ctx, PREFIX, &protected, cutoff).await?;
            assert_eq!(removed, 1);
            assert!(!dal.exists(&orphan).await?);
            for path in [&referenced, &at_cutoff, &recent, &malformed] {
                assert!(dal.exists(path).await?);
            }
            assert_eq!(dal.read(&recent).await?.to_vec(), content);
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn sub_millisecond_gc_root_preserves_same_ms_recursive_index_objects()
        -> anyhow::Result<()> {
            let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
            let query_ctx = fixture.new_query_ctx().await?;
            let ctx: Arc<dyn TableContext> = query_ctx;
            let dal = Operator::new(Memory::default())?.finish();

            let base_ms = Utc
                .with_ymd_and_hms(2025, 1, 2, 0, 0, 0)
                .single()
                .expect("valid base timestamp");
            let sub_ms_gc_root = base_ms + chrono::Duration::microseconds(500);
            let old_uuid = databend_storages_common_table_meta::meta::uuid_from_date_time(
                base_ms - chrono::Duration::milliseconds(1),
            );
            let same_ms_uuid = databend_storages_common_table_meta::meta::uuid_from_date_time(
                base_ms + chrono::Duration::microseconds(900),
            );

            let inv_prefix = "1/2/_i_i_v2/";
            let inv_old = format!("{inv_prefix}v1/h{}.index", old_uuid.simple());
            let inv_same_ms = format!("{inv_prefix}v1/h{}.index", same_ms_uuid.simple());

            let vec_prefix = "1/2/_i_v_v2/";
            let vec_old = format!("{vec_prefix}v1/h{}.index", old_uuid.simple());
            let vec_same_ms = format!("{vec_prefix}v1/h{}.index", same_ms_uuid.simple());

            let dict_prefix = "1/2/_i_i_d/";
            let dict_old = format!("{dict_prefix}h{}.csv", old_uuid.simple());
            let dict_same_ms = format!("{dict_prefix}h{}.csv", same_ms_uuid.simple());

            for path in [
                &inv_old,
                &inv_same_ms,
                &vec_old,
                &vec_same_ms,
                &dict_old,
                &dict_same_ms,
            ] {
                dal.write(path, vec![1]).await?;
            }

            let empty = HashSet::new();
            let future_meta_ts = Utc::now() + chrono::Duration::days(4);
            assert_eq!(
                purge_inverted_index_v2_objects(
                    &dal,
                    &ctx,
                    inv_prefix,
                    &empty,
                    sub_ms_gc_root,
                    future_meta_ts,
                )
                .await?,
                1
            );
            assert_eq!(
                purge_vector_index_objects(
                    &dal,
                    &ctx,
                    vec_prefix,
                    false,
                    &empty,
                    sub_ms_gc_root,
                    future_meta_ts,
                )
                .await?,
                1
            );
            assert_eq!(
                purge_inverted_index_dict_objects(&dal, &ctx, dict_prefix, &empty, sub_ms_gc_root)
                    .await?,
                1
            );

            for removed in [&inv_old, &vec_old, &dict_old] {
                assert!(!dal.exists(removed).await?, "expected {removed} removed");
            }
            for preserved in [&inv_same_ms, &vec_same_ms, &dict_same_ms] {
                assert!(
                    dal.exists(preserved).await?,
                    "expected same-ms {preserved} preserved"
                );
            }
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn refreshed_bloom_index_gc_keeps_files_in_use() -> anyhow::Result<()> {
            const PREFIX: &str = "1/2/_i_b_v2/";

            let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
            let ctx: Arc<dyn TableContext> = fixture.new_query_ctx().await?;
            let dal = Operator::new(Memory::default())?.finish();
            let gc_root = Utc
                .with_ymd_and_hms(2025, 1, 2, 0, 0, 0)
                .single()
                .expect("valid gc-root timestamp");
            let path = |prefix: &str, seconds: i64| {
                let uuid = databend_storages_common_table_meta::meta::uuid_from_date_time(
                    gc_root + chrono::Duration::seconds(seconds),
                );
                format!("{PREFIX}{prefix}{}_v4.parquet", uuid.simple())
            };
            let orphan = path("h", -60);
            let kept = [
                // Referenced by a protected block.
                path("h", -120),
                // Written by a statement that has yet to commit.
                path("h", 0),
                path("h", 1),
                // Written along with a block, which vacuum removes it with.
                path("", -120),
                format!("{PREFIX}h000000000000-not-a-uuid_v4.parquet"),
            ];
            for path in kept.iter().chain([&orphan]) {
                dal.write(path, vec![1]).await?;
            }

            let protected = HashSet::from([kept[0].clone()]);
            let removed =
                purge_refreshed_bloom_index_objects(&dal, &ctx, PREFIX, &protected, gc_root)
                    .await?;
            assert_eq!(removed, 1);
            assert!(!dal.exists(&orphan).await?);
            for path in &kept {
                assert!(dal.exists(path).await?, "expected {path} to survive");
            }
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn spatial_index_gc_keeps_protected_and_recent_objects() -> anyhow::Result<()> {
            const PREFIX: &str = "1/2/_i_s/";

            let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
            let query_ctx = fixture.new_query_ctx().await?;
            let ctx: Arc<dyn TableContext> = query_ctx;
            let dal = Operator::new(Memory::default())?.finish();

            let gc_root_timestamp = Utc
                .with_ymd_and_hms(2025, 1, 2, 0, 0, 0)
                .single()
                .expect("valid gc-root timestamp");
            let mk_h_path = |ts| {
                let uuid = databend_storages_common_table_meta::meta::uuid_from_date_time(ts);
                format!("{PREFIX}h{}_v1.parquet", uuid.simple())
            };

            let protected = mk_h_path(gc_root_timestamp - chrono::Duration::minutes(2));
            let orphan = mk_h_path(gc_root_timestamp - chrono::Duration::minutes(1));
            let at_cutoff = mk_h_path(gc_root_timestamp);
            let after_cutoff = mk_h_path(gc_root_timestamp + chrono::Duration::seconds(1));
            let malformed_h = format!("{PREFIX}h000000000000-not-a-uuid_v1.parquet");
            let outside = "1/2/_b/outside.parquet".to_string();

            for path in [
                &protected,
                &orphan,
                &at_cutoff,
                &after_cutoff,
                &malformed_h,
                &outside,
            ] {
                dal.write(path, vec![1]).await?;
            }

            let protected_locations = HashSet::from([protected.clone()]);

            // On an object-store-like operator, h-prefixed orphans before cutoff are removed
            // while protected, cutoff, after-cutoff, and malformed entries survive.
            let removed = purge_spatial_index_objects(
                &dal,
                &ctx,
                PREFIX,
                &protected_locations,
                gc_root_timestamp,
                Utc::now(),
            )
            .await?;
            assert_eq!(removed, 1);
            assert!(!dal.exists(&orphan).await?);
            for path in [
                &protected,
                &at_cutoff,
                &after_cutoff,
                &malformed_h,
                &outside,
            ] {
                assert!(dal.exists(path).await?, "expected {path} to survive");
            }

            // Legacy non-h spatial index files rely on `last_modified` + ASSUMPTION_MAX_TXN_DURATION.
            // OpenDAL's Fs service populates `last_modified` (Memory does not).
            let fs_dir = tempfile::tempdir()?;
            let fs_dal = Operator::new(
                opendal::services::Fs::default().root(fs_dir.path().to_str().unwrap()),
            )?
            .finish();
            let legacy = format!("{PREFIX}0123456789abcdef41238123456789ab_v1.parquet");
            fs_dal.write(&legacy, vec![1]).await?;
            fs_dal.write(&protected, vec![1]).await?;

            // Recent gc_root_meta_ts: legacy file is within ASSUMPTION_MAX_TXN_DURATION and survives.
            let removed_recent = purge_spatial_index_objects(
                &fs_dal,
                &ctx,
                PREFIX,
                &protected_locations,
                gc_root_timestamp,
                Utc::now(),
            )
            .await?;
            assert_eq!(removed_recent, 0);
            assert!(fs_dal.exists(&legacy).await?);
            assert!(fs_dal.exists(&protected).await?);

            // Once gc_root_meta_ts advances past ASSUMPTION_MAX_TXN_DURATION, legacy file is removed.
            let removed_legacy = purge_spatial_index_objects(
                &fs_dal,
                &ctx,
                PREFIX,
                &protected_locations,
                gc_root_timestamp,
                Utc::now() + chrono::Duration::days(4),
            )
            .await?;
            assert_eq!(removed_legacy, 1);
            assert!(!fs_dal.exists(&legacy).await?);
            assert!(fs_dal.exists(&protected).await?);
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn streaming_virtual_column_gc_respects_protection_and_cutoff() -> anyhow::Result<()>
        {
            const CANDIDATE_SIDECARS: usize = VACUUM2_BLOCK_DELETE_CHUNK_SIZE + 2;
            const PREFIX: &str = "1/2/_vb_v2/";

            let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
            let query_ctx = fixture.new_query_ctx().await?;
            let ctx: Arc<dyn TableContext> = query_ctx;
            let dal = Operator::new(Memory::default())?.finish();

            let gc_root_timestamp = Utc
                .with_ymd_and_hms(2025, 1, 2, 0, 0, 0)
                .single()
                .expect("valid gc-root timestamp");
            let mk_h_path = |ts| {
                let uuid = databend_storages_common_table_meta::meta::uuid_from_date_time(ts);
                format!("{PREFIX}h{}.parquet", uuid.simple())
            };

            let old_start = gc_root_timestamp - chrono::Duration::minutes(2);
            let mut candidates = Vec::with_capacity(CANDIDATE_SIDECARS);
            for i in 0..CANDIDATE_SIDECARS {
                let path = mk_h_path(old_start + chrono::Duration::milliseconds(i as i64));
                dal.write(&path, vec![1]).await?;
                candidates.push(path);
            }
            let protected = candidates[0].clone();
            let at_cutoff = mk_h_path(gc_root_timestamp);
            let after_cutoff = mk_h_path(gc_root_timestamp + chrono::Duration::seconds(1));
            let malformed_h = format!("{PREFIX}h000000000000-not-a-uuid.parquet");
            let outside = "1/2/_b/outside.parquet".to_string();
            for path in [&at_cutoff, &after_cutoff, &malformed_h, &outside] {
                dal.write(path, vec![1]).await?;
            }

            let protected_locations = HashSet::from([protected.clone()]);
            let removed = purge_virtual_column_objects(
                &dal,
                &ctx,
                PREFIX,
                &protected_locations,
                gc_root_timestamp,
                Utc::now(),
            )
            .await?;
            assert_eq!(removed, CANDIDATE_SIDECARS - 1);
            for path in candidates.iter().skip(1) {
                assert!(!dal.exists(path).await?, "orphan sidecar survived: {path}");
            }
            for path in [
                &protected,
                &at_cutoff,
                &after_cutoff,
                &malformed_h,
                &outside,
            ] {
                assert!(dal.exists(path).await?, "expected {path} to survive");
            }

            // Legacy non-h sidecars rely on `last_modified` + ASSUMPTION_MAX_TXN_DURATION.
            let fs_dir = tempfile::tempdir()?;
            let fs_dal = Operator::new(
                opendal::services::Fs::default().root(fs_dir.path().to_str().unwrap()),
            )?
            .finish();
            let legacy = format!("{PREFIX}0123456789abcdef41238123456789ab.parquet");
            fs_dal.write(&legacy, vec![1]).await?;
            fs_dal.write(&protected, vec![1]).await?;

            let removed_recent = purge_virtual_column_objects(
                &fs_dal,
                &ctx,
                PREFIX,
                &protected_locations,
                gc_root_timestamp,
                Utc::now(),
            )
            .await?;
            assert_eq!(removed_recent, 0);
            assert!(fs_dal.exists(&legacy).await?);

            let removed_legacy = purge_virtual_column_objects(
                &fs_dal,
                &ctx,
                PREFIX,
                &protected_locations,
                gc_root_timestamp,
                Utc::now() + chrono::Duration::days(4),
            )
            .await?;
            assert_eq!(removed_legacy, 1);
            assert!(!fs_dal.exists(&legacy).await?);
            assert!(fs_dal.exists(&protected).await?);
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn dropped_spatial_index_removal_respects_before_timestamp() -> anyhow::Result<()> {
            let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
            let query_ctx = fixture.new_query_ctx().await?;
            let ctx: Arc<dyn TableContext> = query_ctx;
            let loc_gen = TableMetaLocationGenerator::new("1/2".to_string());
            let prefix = loc_gen.block_spatial_index_prefix();

            let cutoff = Utc
                .with_ymd_and_hms(2025, 3, 1, 12, 0, 0)
                .single()
                .expect("valid cutoff");
            let mk_h = |ts| {
                format!(
                    "{prefix}h{}_v1.parquet",
                    databend_storages_common_table_meta::meta::uuid_from_date_time(ts).simple()
                )
            };
            let old_h = mk_h(cutoff - chrono::Duration::seconds(5));
            let at_cutoff_h = mk_h(cutoff);
            let concurrent_new_h = mk_h(cutoff + chrono::Duration::seconds(5));
            let malformed_h = format!("{prefix}h000000000000-not-a-uuid_v1.parquet");

            let mem = Operator::new(Memory::default())?.finish();
            for path in [&old_h, &at_cutoff_h, &concurrent_new_h, &malformed_h] {
                mem.write(path, vec![1]).await?;
            }

            let (removed, complete) = FuseTable::remove_spatial_index_files_by_op(
                ctx.clone(),
                &mem,
                &loc_gen,
                cutoff + chrono::Duration::microseconds(500),
            )
            .await?;
            assert_eq!((removed, complete), (1, false));
            assert!(!mem.exists(&old_h).await?);
            assert!(mem.exists(&at_cutoff_h).await?);
            assert!(mem.exists(&concurrent_new_h).await?);
            assert!(mem.exists(&malformed_h).await?);

            // Sub-millisecond cutoff within the same millisecond must not sweep `at_cutoff_h`
            // because UUID v7 timestamps truncate to millisecond precision.
            let (removed_same_ms, complete_same_ms) = FuseTable::remove_spatial_index_files_by_op(
                ctx.clone(),
                &mem,
                &loc_gen,
                cutoff + chrono::Duration::microseconds(900),
            )
            .await?;
            assert_eq!((removed_same_ms, complete_same_ms), (0, false));
            assert!(mem.exists(&at_cutoff_h).await?);

            // Once `before_timestamp` advances past the previously leased objects, cleanup
            // removes them and reports `complete = true` (malformed anomalies do not block
            // tombstone reclamation).
            let (removed_after_lease, complete_after_lease) =
                FuseTable::remove_spatial_index_files_by_op(
                    ctx.clone(),
                    &mem,
                    &loc_gen,
                    cutoff + chrono::Duration::seconds(10),
                )
                .await?;
            assert_eq!((removed_after_lease, complete_after_lease), (2, true));
            assert!(!mem.exists(&at_cutoff_h).await?);
            assert!(!mem.exists(&concurrent_new_h).await?);
            assert!(mem.exists(&malformed_h).await?);

            let dir = tempfile::tempdir()?;
            let fs =
                Operator::new(opendal::services::Fs::default().root(dir.path().to_str().unwrap()))?
                    .finish();
            let legacy = format!("{prefix}0123456789abcdef41238123456789ab_v1.parquet");
            fs.write(&legacy, vec![1]).await?;

            // Legacy non-h file written after `before_timestamp` survives concurrent cleanup
            // and leaves `complete = false` so its tombstone is retained for retry.
            let (removed_before_write, complete_before_write) =
                FuseTable::remove_spatial_index_files_by_op(
                    ctx.clone(),
                    &fs,
                    &loc_gen,
                    Utc::now() - chrono::Duration::minutes(1),
                )
                .await?;
            assert_eq!((removed_before_write, complete_before_write), (0, false));
            assert!(fs.exists(&legacy).await?);

            // Legacy non-h file written before `before_timestamp` is removed and completes.
            let (removed_after_write, complete_after_write) =
                FuseTable::remove_spatial_index_files_by_op(
                    ctx,
                    &fs,
                    &loc_gen,
                    Utc::now() + chrono::Duration::minutes(1),
                )
                .await?;
            assert_eq!((removed_after_write, complete_after_write), (1, true));
            assert!(!fs.exists(&legacy).await?);
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn streaming_block_gc_keeps_protected_and_cutoff_blocks() -> anyhow::Result<()> {
            const CANDIDATE_BLOCKS: usize = VACUUM2_BLOCK_DELETE_CHUNK_SIZE + 2;
            const BLOCK_PREFIX: &str = "1/2/_b/";

            let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
            let query_ctx = fixture.new_query_ctx().await?;
            let ctx: Arc<dyn TableContext> = query_ctx;
            let dal = Operator::new(Memory::default())?.finish();

            let gc_root_timestamp = Utc
                .with_ymd_and_hms(2025, 1, 2, 0, 0, 0)
                .single()
                .expect("valid gc-root timestamp");
            let old_timestamp = gc_root_timestamp - chrono::Duration::minutes(2);
            let mut candidates = Vec::with_capacity(CANDIDATE_BLOCKS);
            for i in 0..CANDIDATE_BLOCKS {
                let timestamp = old_timestamp + chrono::Duration::milliseconds(i as i64);
                let uuid =
                    databend_storages_common_table_meta::meta::uuid_from_date_time(timestamp);
                let path = format!("{}h{}_v2.parquet", BLOCK_PREFIX, uuid.simple());
                dal.write(&path, vec![i as u8]).await?;
                candidates.push(path);
            }

            let protected_block = candidates[0].clone();
            // Keep the referenced v1 block, but delete the unreferenced v2 block
            // with the same UUID in the same directory.
            let protected_other_version = candidates[1].replace("_v2.parquet", "_v1.parquet");
            dal.write(&protected_other_version, vec![1]).await?;
            let after_cutoff_uuid = databend_storages_common_table_meta::meta::uuid_from_date_time(
                gc_root_timestamp + chrono::Duration::seconds(1),
            );
            let after_cutoff_block =
                format!("{}h{}_v2.parquet", BLOCK_PREFIX, after_cutoff_uuid.simple());
            dal.write(&after_cutoff_block, vec![1]).await?;

            let protected_blocks = HashSet::from([
                block_path_hash(&protected_block),
                block_path_hash(&protected_other_version),
            ]);
            let block_gc = BlockGcContext {
                dal: &dal,
                ctx: &ctx,
                table_desc: "streaming-gc-test",
                block_location_prefix: BLOCK_PREFIX,
                until: FuseTable::vacuum2_until_prefix(BLOCK_PREFIX, gc_root_timestamp),
                gc_root_timestamp,
                gc_root_meta_ts: gc_root_timestamp,
                gc_root_blocks: &protected_blocks,
                start: std::time::Instant::now(),
            };

            let stats = purge_blocks_before_gc_root(&block_gc).await?;

            assert_eq!(stats.scanned_blocks, CANDIDATE_BLOCKS + 1);
            assert_eq!(stats.removed_blocks, CANDIDATE_BLOCKS - 1);
            // Each removed block also contributes its derived bloom-index path.
            assert_eq!(stats.removed_files, (CANDIDATE_BLOCKS - 1) * 2);
            assert!(dal.exists(&protected_block).await?);
            assert!(dal.exists(&protected_other_version).await?);
            assert!(dal.exists(&after_cutoff_block).await?);
            for path in candidates.iter().skip(1) {
                assert!(!dal.exists(path).await?, "garbage block survived: {path}");
            }

            Ok(())
        }
    }

    mod real_s3 {
        use opendal::Scheme;
        use opendal::services::S3;

        use super::*;

        /// Exercises the AWS S3 continuation-token boundary while vacuum deletes the page that
        /// was just listed. CI supplies credentials through the runner's AWS credential chain.
        #[tokio::test(flavor = "multi_thread")]
        #[ignore = "requires an explicitly configured real AWS S3 bucket"]
        async fn streaming_block_gc_across_list_pages() -> anyhow::Result<()> {
            const CANDIDATE_BLOCKS: usize = VACUUM2_BLOCK_DELETE_CHUNK_SIZE + 2;
            const BLOCK_PREFIX: &str = "1/2/_b/";

            let bucket = std::env::var("DATABEND_TEST_S3_BUCKET")?;
            let region = std::env::var("DATABEND_TEST_S3_REGION")?;
            let configured_root = std::env::var("DATABEND_TEST_S3_ROOT").unwrap_or_default();
            let test_id =
                databend_storages_common_table_meta::meta::uuid_from_date_time(Utc::now())
                    .simple()
                    .to_string();
            let configured_root = configured_root.trim_matches('/');
            let test_root = if configured_root.is_empty() {
                format!("vacuum2/{test_id}/")
            } else {
                format!("{configured_root}/vacuum2/{test_id}/")
            };

            let builder = S3::default()
                .bucket(&bucket)
                .root(&test_root)
                .region(&region);
            let dal = Operator::new(builder)?.finish();

            let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
            let query_ctx = fixture.new_query_ctx().await?;
            let ctx: Arc<dyn TableContext> = query_ctx;

            let test_result: anyhow::Result<()> = async {
                let gc_root_timestamp = Utc
                    .with_ymd_and_hms(2025, 1, 2, 0, 0, 0)
                    .single()
                    .expect("valid gc-root timestamp");
                let old_timestamp = gc_root_timestamp - chrono::Duration::minutes(2);
                let candidates = futures_util::stream::iter(0..CANDIDATE_BLOCKS)
                    .map(|i| {
                        let dal = dal.clone();
                        async move {
                            let timestamp =
                                old_timestamp + chrono::Duration::milliseconds(i as i64);
                            let uuid =
                                databend_storages_common_table_meta::meta::uuid_from_date_time(
                                    timestamp,
                                );
                            let path = format!("{}h{}_v2.parquet", BLOCK_PREFIX, uuid.simple());
                            dal.write(&path, vec![i as u8]).await?;
                            Ok::<_, opendal::Error>(path)
                        }
                    })
                    .buffered(32)
                    .try_collect::<Vec<_>>()
                    .await?;

                // AWS S3 returns at most 1000 keys per ListObjectsV2 page. Vacuum deletes those
                // first 1000 keys before requesting the page containing this protected key.
                let protected_block = candidates.last().unwrap().clone();
                let after_cutoff_uuid =
                    databend_storages_common_table_meta::meta::uuid_from_date_time(
                        gc_root_timestamp + chrono::Duration::seconds(1),
                    );
                let after_cutoff_block =
                    format!("{}h{}_v2.parquet", BLOCK_PREFIX, after_cutoff_uuid.simple());
                dal.write(&after_cutoff_block, vec![1]).await?;

                let protected_blocks = HashSet::from([block_path_hash(&protected_block)]);
                let block_gc = BlockGcContext {
                    dal: &dal,
                    ctx: &ctx,
                    table_desc: "real-s3-streaming-gc-test",
                    block_location_prefix: BLOCK_PREFIX,
                    until: FuseTable::vacuum2_until_prefix(BLOCK_PREFIX, gc_root_timestamp),
                    gc_root_timestamp,
                    gc_root_meta_ts: gc_root_timestamp,
                    gc_root_blocks: &protected_blocks,
                    start: std::time::Instant::now(),
                };
                anyhow::ensure!(
                    dal.info().scheme() == Scheme::S3.into_static(),
                    "expected an S3 operator"
                );

                let stats = purge_blocks_before_gc_root(&block_gc).await?;

                anyhow::ensure!(stats.scanned_blocks == CANDIDATE_BLOCKS);
                anyhow::ensure!(stats.removed_blocks == CANDIDATE_BLOCKS - 1);
                anyhow::ensure!(stats.removed_files == (CANDIDATE_BLOCKS - 1) * 2);
                anyhow::ensure!(dal.exists(&protected_block).await?);
                anyhow::ensure!(dal.exists(&after_cutoff_block).await?);
                for path in candidates.iter().take(CANDIDATE_BLOCKS - 1) {
                    anyhow::ensure!(!dal.exists(path).await?, "garbage block survived: {path}");
                }

                Ok(())
            }
            .await;

            let cleanup_result = dal.remove_all("").await;
            test_result?;
            cleanup_result?;
            Ok(())
        }
    }
}
