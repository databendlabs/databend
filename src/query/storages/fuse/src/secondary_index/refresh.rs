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

//! Align the block directory with the base snapshot and publish it with the posting runs.

use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::ThreadTracker;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_expression::TableField;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::UpdateMultiTableMetaReq;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexHead;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexId;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexSnapshot;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexUpdate;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_session::IndexBuildGuard;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures::future::try_join_all;
use log::info;
use uuid::Uuid;

use super::IndexObject;
use super::IndexWrite;
use super::catch_index_panic;
use super::index_version;
use super::run_index_task;
use super::until_aborted;
use super::validate_snapshot;
use crate::FuseSegmentFormat;
use crate::FuseTable;
use crate::io::FuseCaches;
use crate::io::SegmentInfoReader;
use crate::io::TableFiles;
use crate::secondary_index::IndexWorkers;
use crate::secondary_index::file_uuid;
use crate::secondary_index::index_block_id;
use crate::secondary_index::lsm::build::BuildStats;
use crate::secondary_index::lsm::build::IndexBlock;
use crate::secondary_index::lsm::build::index_read_meta;
use crate::secondary_index::lsm::bulk::BulkLoad;
use crate::secondary_index::lsm::compaction;
use crate::secondary_index::lsm::directory::DirectoryMerger;
use crate::secondary_index::lsm::directory::align_segments;
use crate::secondary_index::lsm::manifest::Manifest;
use crate::secondary_index::lsm::parquet::BlocksReader;
use crate::secondary_index::lsm::parquet::BlocksWriter;
use crate::secondary_index::lsm::parquet::read_segments;
use crate::secondary_index::lsm::parquet::write_segments;
use crate::secondary_index::lsm::serialize;
use crate::segment_format_from_location;

/// Segments whose metadata is read concurrently.
const SEGMENT_READ_BATCH: usize = 64;

fn refresh_error(msg: impl Into<String>) -> ErrorCode {
    ErrorCode::RefreshIndexError(msg.into())
}

struct Publication {
    id: SecondaryIndexId,
    seq: u64,
    previous: SecondaryIndexHead,
    write: IndexWrite,
}

impl Publication {
    async fn load(
        ctx: &dyn TableContext,
        table: &FuseTable,
        version: &str,
        time: chrono::DateTime<chrono::Utc>,
    ) -> Result<Self> {
        let write = IndexWrite {
            version: index_version(version)?,
            time,
        };
        let id = SecondaryIndexId {
            table_id: table.get_id(),
            version: version.to_owned(),
        };
        let catalog = ctx.get_catalog(table.get_table_info().catalog()).await?;
        let current = catalog
            .get_secondary_indexes(&ctx.get_tenant(), std::slice::from_ref(&id))
            .await?
            .pop()
            .flatten()
            .filter(|v| v.seq > 0)
            .ok_or_else(|| refresh_error("SECONDARY index version no longer exists"))?;
        if let Some(snapshot) = &current.data.snapshot {
            validate_snapshot(table, version, snapshot)?;
        }
        Ok(Self {
            id,
            seq: current.seq,
            previous: current.data,
            write,
        })
    }

    async fn publish(
        &self,
        ctx: &dyn TableContext,
        base: &FuseTable,
        snapshot: SecondaryIndexSnapshot,
        manifest: &Manifest,
        build: Option<Arc<dyn IndexBuildGuard>>,
        submitted: &mut bool,
    ) -> Result<()> {
        let catalog = ctx.get_catalog(base.get_table_info().catalog()).await?;
        base.get_operator()
            .write(&snapshot.manifest, serialize(manifest)?)
            .await?;
        let update = SecondaryIndexUpdate {
            id: self.id.clone(),
            seq: self.seq,
            previous: self.previous.clone(),
            snapshot,
            first_write_ms: self.write.time.timestamp_millis(),
            builds: build.iter().map(|b| b.attempt().to_owned()).collect(),
        };
        ctx.check_aborting()
            .map_err(|e| e.with_context("publishing a SECONDARY index"))?;
        *submitted = true;
        catalog
            .update_multi_table_meta(&ctx.get_tenant(), UpdateMultiTableMetaReq {
                secondary_indexes: vec![update],
                ..Default::default()
            })
            .await?;
        if let Some(build) = build {
            let txn = ctx.txn_mgr();
            let mut txn = txn.lock();
            if txn.is_active() {
                txn.hold_index_build(build);
            }
        }
        Ok(())
    }
}

struct Prepared {
    directory: SecondaryIndexSnapshot,
    manifest: Manifest,
    blocks: Vec<IndexBlock>,
    build: Option<Arc<dyn IndexBuildGuard>>,
    moved: usize,
    removed: usize,
}

fn is_definite_meta_rejection(err: &ErrorCode) -> bool {
    matches!(
        err.code(),
        ErrorCode::TABLE_VERSION_MISMATCHED
            | ErrorCode::UNRESOLVABLE_CONFLICT
            | ErrorCode::UNKNOWN_TABLE_ID
            | ErrorCode::UNKNOWN_TABLE
    )
}

/// Pin the publication before reading the target so a retry cannot move
/// coverage backwards unless the base table itself was rewound.
pub struct SecondaryIndexRefresh {
    base: Arc<dyn Table>,
    index: TableIndex,
    publication: Publication,
    /// The snapshot of the base table to cover.
    target: Option<Arc<TableSnapshot>>,
    /// The indexed column, as the base table defines it now.
    field: TableField,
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
        let publication =
            Publication::load(ctx.as_ref(), fuse, &index.version, chrono::Utc::now()).await?;
        let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
        // The target is pinned after the index snapshot, so it is never older than what the
        // directory of that snapshot covers, unless a FLASHBACK of the base table made it so.
        let base = base.refresh(ctx.as_ref()).await?;
        let fuse = FuseTable::try_from_table(base.as_ref())?;
        if fuse.get_table_info().meta.drop_on.is_some() {
            return Err(ErrorCode::UnknownTableId(format!(
                "Table {} was dropped",
                fuse.get_id()
            )));
        }
        if fuse.get_table_info().meta.indexes.get(index_name) != Some(&index) {
            return Err(refresh_error(
                "SECONDARY index definition changed during refresh",
            ));
        }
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
        let key_type = &publication.previous.key_type;
        if key_type.remove_nullable() != target_type.remove_nullable()
            || key_type.remove_nullable() != field.data_type().remove_nullable()
        {
            return Err(invalid(&format!(
                "its column has type {}, the index keys have type {key_type}",
                field.data_type()
            )));
        }
        Ok(Self {
            base,
            index,
            publication,
            target,
            field,
        })
    }

    pub(super) fn base_table(&self) -> Arc<dyn Table> {
        self.base.clone()
    }

    pub fn base(&self) -> &FuseTable {
        FuseTable::try_from_table(self.base.as_ref()).unwrap()
    }

    pub fn field(&self) -> &TableField {
        &self.field
    }

    pub(super) fn write(&self) -> IndexWrite {
        self.publication.write
    }

    async fn plan(
        &self,
        ctx: Arc<dyn TableContext>,
        workers: &dyn IndexWorkers,
        created: &mut Vec<String>,
    ) -> Result<Option<Prepared>> {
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

        let operator = self.base().get_operator();
        // The old directory may be cached by queries; what the refresh reads of it is not
        // read again.
        let cache = FuseCaches::instance()
            .secondary_index
            .with_policy(CachePolicy::READ_ONLY.at_most(ctx.cache_policy()));
        let previous = self.publication.previous.snapshot.as_ref();
        let (mut manifest, old_segments) = if let Some(meta) = previous {
            let segments =
                read_segments(&operator, &meta.segments_location(), Some(&cache)).await?;
            if *segments.ids == new_segments[..] {
                return Ok(None);
            }
            (
                Manifest::read(&operator, meta, &cache).await?,
                Some(segments),
            )
        } else {
            (Manifest::default(), None)
        };
        let old_segments = old_segments
            .as_ref()
            .map(|s| &s.ids[..])
            .unwrap_or_default();
        let alignment = align_segments(old_segments, &new_segments)?;
        let delta_segments = alignment
            .delta
            .iter()
            .map(|idx| (*idx, segments[*idx as usize].1))
            .collect::<Vec<_>>();
        let delta = self.delta_blocks(ctx.clone(), &delta_segments).await?;
        let delta_ids = delta
            .iter()
            .map(|(id, idx, pos, _)| (*id, *idx, *pos))
            .collect::<Vec<_>>();
        let mut merger = DirectoryMerger::new(&manifest.directory, &alignment, &delta_ids);
        if let Some(meta) = previous {
            let reader = BlocksReader::open(
                &operator,
                &meta.blocks_location(),
                meta.blocks_footer_offset,
                Some(cache),
            )
            .await?;
            for group in 0..reader.num_row_groups() {
                ctx.check_aborting()
                    .map_err(|e| e.with_context("maintaining a SECONDARY index"))?;
                let rows = reader.read_row_group(group).await?;
                merger.merge_old(&rows.ids, &rows.block_seq, &rows.segment_idx)?;
            }
        }
        let merged = merger.finish(manifest.next_block_seq)?;
        manifest.directory = merged.directory;
        manifest.next_block_seq = merged.next_block_seq;
        // Only additions get fresh sequences. If all live sequences are new,
        // no historical posting can contribute, including on a full rewrite.
        let replace = merged.added.len() as u64 == manifest.directory.live_seqs.len();
        if replace {
            manifest.runs.clear();
        }
        // Register before the first directory object is visible to VACUUM.
        let build = if replace && !merged.added.is_empty() {
            if self.write().time.timestamp_millis() < self.publication.previous.gc_before_ms {
                return Err(ErrorCode::TableVersionMismatched(
                    "SECONDARY index build predates the GC fence",
                ));
            }
            Some(
                workers
                    .protect_build(&self.publication.id, self.publication.seq)
                    .await?,
            )
        } else {
            None
        };
        let generator = self.base().meta_location_generator();
        let segments_location =
            generator.gen_secondary_index_location(self.write(), IndexObject::Segments);
        created.push(segments_location.0.clone());
        write_segments(&operator, segments_location.clone(), &new_segments).await?;
        let blocks_location =
            generator.gen_secondary_index_location(self.write(), IndexObject::Blocks);
        created.push(blocks_location.0.clone());
        let mut writer = BlocksWriter::create(&operator, blocks_location).await?;
        if let Err(e) = writer.push(&merged.rows).await {
            writer.abort().await;
            return Err(e);
        }
        let (blocks_location, blocks_footer_offset) = writer.finish().await?;
        let blocks = merged
            .added
            .into_iter()
            .map(|(i, seq)| IndexBlock {
                seq,
                meta: delta[i].3.clone(),
            })
            .collect();
        Ok(Some(Prepared {
            manifest,
            blocks,
            build,
            moved: merged.moved,
            removed: merged.removed,
            directory: SecondaryIndexSnapshot {
                format_version: SecondaryIndexSnapshot::VERSION,
                manifest: generator
                    .gen_secondary_index_location(self.write(), IndexObject::Manifest)
                    .0,
                segments: segments_location.0,
                blocks: blocks_location.0,
                blocks_footer_offset,
            },
        }))
    }

    /// `(block_id, new segment_idx, ordinal, meta)` of every block of `segments`, sorted by block ID,
    /// each meta cut to the indexed column (see [`index_read_meta`]).
    ///
    /// The block ID is the UUID of the file the indexed column is stored in, which a partial
    /// update of other columns does not change; of the block itself if it does not store the
    /// column. Every block must store a STORED column.
    async fn delta_blocks(
        &self,
        ctx: Arc<dyn TableContext>,
        segments: &[(u32, &Location)],
    ) -> Result<Vec<(Uuid, u32, u32, Arc<BlockMeta>)>> {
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
                for (position, meta) in metas.into_iter().enumerate() {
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
                        u32::try_from(position)?,
                        Arc::new(index_read_meta(&meta, column_id)),
                    ));
                }
            }
        }
        blocks.sort_by_key(|(id, _, _, _)| *id);
        if let Some(pair) = blocks.windows(2).find(|w| w[0].0 == w[1].0) {
            return Err(ErrorCode::StorageOther(format!(
                "blocks {} and {} of table {} have the same block id {}",
                pair[0].3.location.0,
                pair[1].3.location.0,
                base.get_table_info().desc,
                pair[0].0
            )));
        }
        Ok(blocks)
    }

    /// None means that no commit was necessary. Some(0) is a directory-only
    /// refresh and still schedules dead-file removal and scrub.
    pub async fn execute(
        self,
        ctx: Arc<dyn TableContext>,
        workers: Arc<dyn IndexWorkers>,
    ) -> Result<Option<u64>> {
        run_index_task(async move {
            let mut created = Vec::new();
            let mut submitted = false;
            // A coordinator allocation failure must also reach the cleanup below.
            let result = catch_index_panic(until_aborted(
                ctx.as_ref(),
                self.execute_inner(ctx.clone(), workers.as_ref(), &mut submitted, &mut created),
            ))
            .await;
            if let Err(e) = &result
                && (!submitted || is_definite_meta_rejection(e))
            {
                // Late worker outputs and ambiguous commits are left to VACUUM.
                let files = TableFiles::create(ctx, self.base().get_operator());
                for batch in created.chunks(1000) {
                    if let Err(err) = files.remove_file_in_batch(batch).await {
                        log::warn!("failed to remove unpublished SECONDARY index files: {err}");
                    }
                }
            }
            result
        })
        .await
    }

    async fn execute_inner(
        &self,
        ctx: Arc<dyn TableContext>,
        workers: &dyn IndexWorkers,
        submitted: &mut bool,
        created: &mut Vec<String>,
    ) -> Result<Option<u64>> {
        let start = Instant::now();
        let io = || {
            ThreadTracker::io_stats()
                .map(|s| s.snapshot())
                .unwrap_or_default()
        };
        let before = io();
        let Some(Prepared {
            directory,
            mut manifest,
            blocks,
            build,
            moved,
            removed,
        }) = self.plan(ctx.clone(), workers, created).await?
        else {
            info!(event = "secondary_index.refresh", refreshed_blocks = 0, moved_blocks = 0, removed_blocks = 0,
                dir_merge_ms = start.elapsed().as_millis() as u64, scan_base_ms = 0, build_sst_ms = 0, commit_ms = 0,
                sst_bytes_written = 0, sst_count = 0, s3_gets = io().delta_since(&before).read_count, s3_puts = 0;
                "Secondary index unchanged");
            return Ok(None);
        };
        let dir_merge_ms = start.elapsed().as_millis() as u64;
        let refreshed = blocks.len() as u64;
        let (mut runs, stats) = if build.is_some() {
            let start = Instant::now();
            let output = workers.bulk_load(BulkLoad::new(self, blocks)).await?;
            created.extend(output.run.files.iter().map(|file| file.location.0.clone()));
            let elapsed = start.elapsed().as_millis() as u64;
            let scan_base_ms = output.scan_ms.min(elapsed);
            (vec![output.run], BuildStats {
                scan_base_ms,
                build_sst_ms: elapsed - scan_base_ms,
            })
        } else {
            self.build_incremental(ctx.clone(), workers, blocks, created)
                .await?
        };
        let sst_bytes_written: u64 = runs
            .iter()
            .flat_map(|r| r.files.iter())
            .map(|file| file.file_size)
            .sum();
        let sst_count: usize = runs.iter().map(|r| r.files.len()).sum();
        if build.is_some() {
            let mut bottom = manifest.base_level.max(2);
            while sst_bytes_written > compaction::level_capacity(bottom) {
                bottom += 1;
            }
            manifest.base_level = bottom;
            runs[0].level = bottom;
        }
        manifest.runs.extend(runs);
        let start = Instant::now();
        created.push(directory.manifest.clone());
        self.publication
            .publish(
                ctx.as_ref(),
                self.base(),
                directory,
                &manifest,
                build,
                submitted,
            )
            .await?;
        let io = io().delta_since(&before);
        info!(event = "secondary_index.refresh", index = self.index.name.as_str(),
            refreshed_blocks = refreshed, moved_blocks = moved, removed_blocks = removed,
            dir_merge_ms = dir_merge_ms, scan_base_ms = stats.scan_base_ms, build_sst_ms = stats.build_sst_ms,
            commit_ms = start.elapsed().as_millis() as u64, sst_bytes_written = sst_bytes_written, sst_count = sst_count,
            s3_gets = io.read_count, s3_puts = io.write_count, runs = manifest.runs.len();
            "Secondary index refreshed");
        Ok(Some(refreshed))
    }
}

/// Reapply a completed merge only while every input still belongs to the
/// latest manifest. Keep its directory and all concurrent new runs.
pub async fn maintain_index(
    ctx: Arc<dyn TableContext>,
    workers: Arc<dyn IndexWorkers>,
    table: Arc<dyn Table>,
    version: String,
) -> Result<()> {
    let coordinator = ctx.clone();
    until_aborted(
        coordinator.as_ref(),
        run_index_task(async move {
            let budget = ctx
                .get_settings()
                .get_secondary_index_lsm_compact_budget_bytes()?;
            if budget == 0 {
                return Ok(());
            }
            let cache = FuseCaches::instance()
                .secondary_index
                .with_policy(CachePolicy::READ_ONLY.at_most(ctx.cache_policy()));
            let base = FuseTable::try_from_table(table.as_ref())?;
            let time = chrono::Utc::now();
            let mut edits = None;
            let mut backoff = crate::operations::set_backoff(None, None, None);
            loop {
                ctx.check_aborting()
                    .map_err(|e| e.with_context("maintaining a SECONDARY index"))?;
                let publication = Publication::load(ctx.as_ref(), base, &version, time).await?;
                if time.timestamp_millis() < publication.previous.gc_before_ms {
                    return Ok(());
                }
                let Some(mut meta) = publication.previous.snapshot.clone() else {
                    return Ok(());
                };
                let op = base.get_operator();
                let mut manifest = Manifest::read(&op, &meta, &cache).await?;
                match &edits {
                    None => {
                        let changes = compaction::maintain(
                            &mut manifest,
                            budget,
                            workers.as_ref(),
                            base.get_table_info(),
                            publication.write,
                            ctx.get_settings().get_max_threads()? as usize,
                        )
                        .await?;
                        if changes.is_empty() {
                            return Ok(());
                        }
                        edits = Some(changes);
                    }
                    Some(changes) => {
                        for change in changes {
                            if !change.apply(&mut manifest)? {
                                return Ok(());
                            }
                        }
                    }
                }
                meta.manifest = base
                    .meta_location_generator()
                    .gen_secondary_index_location(publication.write, IndexObject::Manifest)
                    .0;
                let path = meta.manifest.clone();
                let result = publication
                    .publish(ctx.as_ref(), base, meta, &manifest, None, &mut false)
                    .await;
                // Each rebase writes a new manifest, but reuses the merged SSTs.
                if let Err(e) = &result
                    && is_definite_meta_rejection(e)
                    && let Err(err) = op.delete(&path).await
                {
                    log::warn!(
                        "failed to remove unpublished SECONDARY index manifest {path}: {err}"
                    );
                }
                match result {
                    Err(e)
                        if matches!(
                            e.code(),
                            ErrorCode::TABLE_VERSION_MISMATCHED | ErrorCode::UNRESOLVABLE_CONFLICT
                        ) =>
                    {
                        let Some(delay) = backoff.next_backoff() else {
                            return Err(e);
                        };
                        tokio::time::sleep(delay).await;
                    }
                    result => return result,
                }
            }
        }),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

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
