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

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_nums;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::OneBlockSource;
use databend_common_pipeline_transforms::processors::TransformPipelineHelper;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::RefreshSelection;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Table;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockHLLState;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::DraftVirtualBlockMeta;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::RawBlockHLL;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures_util::TryStreamExt;
use log::debug;
use log::info;
use opendal::ErrorKind;
use opendal::Operator;

use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::constants::FUSE_TBL_VIRTUAL_BLOCK_PREFIX;
use crate::constants::FUSE_TBL_VIRTUAL_BLOCK_PREFIX_V1;
use crate::io::BlockReader;
use crate::io::FuseCaches;
use crate::io::JsonPathStatisticsBuilder;
use crate::io::SegmentInfoReader;
use crate::io::TableFiles;
use crate::io::TableMetaLocationGenerator;
use crate::io::VirtualColumnBuilder;
use crate::io::VirtualColumnLayoutPlanner;
use crate::io::WriteSettings;
use crate::io::read::read_segment_stats;
use crate::io::write_data;
use crate::operations::BlockMetaIndex;
use crate::operations::CommitSink;
use crate::operations::MutationGenerator;
use crate::operations::MutationLogEntry;
use crate::operations::MutationLogs;
use crate::operations::TableMutationAggregator;
use crate::operations::ensure_legacy_block;

#[derive(Clone, Debug)]
pub struct VirtualColumnRefreshResult {
    pub block_location: String,
    pub draft_virtual_block_meta: DraftVirtualBlockMeta,
    pub column_hlls: Option<RawBlockHLL>,
}

#[derive(Clone, Debug, Default)]
pub struct VirtualColumnVacuumResult {
    pub removed_files: u64,
    pub need_commit: bool,
    pub need_cleanup: bool,
}

// Refresh virtual columns in two phases:
// 1) Prepare virtual column files for selected blocks (slow path, no commit).
// 2) Re-read the latest snapshot and commit updated block metas (fast path).

// Prepare is intentionally lock-free: it only writes virtual files and returns draft metas.
#[async_backtrace::framed]
pub async fn prepare_refresh_virtual_column(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    limit: Option<u64>,
    overwrite: bool,
    selection: Option<RefreshSelection>,
) -> Result<Vec<VirtualColumnRefreshResult>> {
    if !fuse_table.enable_virtual_column() {
        return Err(ErrorCode::VirtualColumnError(
            "Virtual column write is disabled for table, set table option enable_virtual_column=true first",
        ));
    }
    let start = Instant::now();
    let Some(snapshot) = fuse_table
        .read_table_snapshot_with_policy(ctx.cache_policy())
        .await?
    else {
        // no snapshot
        info!(
            "Prepare virtual column refresh finished in {} ms (no snapshot)",
            start.elapsed().as_millis()
        );
        return Ok(vec![]);
    };
    let table_schema = fuse_table.schema();

    // Collect source fields used by virtual columns.
    let mut fields = Vec::new();
    let mut field_indices = Vec::new();
    for (i, f) in table_schema.fields().iter().enumerate() {
        if f.data_type().remove_nullable() != TableDataType::Variant
            || matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_)))
        {
            continue;
        }
        fields.push(f.clone());
        field_indices.push(i);
    }

    let source_schema = Arc::new(TableSchema {
        fields,
        ..table_schema.as_ref().clone()
    });

    let virtual_column_builder = VirtualColumnBuilder::try_create(
        source_schema.clone(),
        fuse_table.virtual_column_layout_policy(),
    )?;
    info!(
        "Preparing virtual column refresh for table_id={} with {} variant source fields",
        fuse_table.get_id(),
        field_indices.len()
    );

    let projection = Projection::Columns(field_indices);
    let block_reader =
        fuse_table.create_block_reader(ctx.clone(), projection, CachePolicy::READ_ONLY)?;

    let segment_reader = SegmentInfoReader::new(fuse_table.get_operator(), table_schema);
    let file_owner = fuse_table.file_owner();
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let segment_cache = FuseCaches::instance().segments.with_policy(policy);

    let write_settings = fuse_table.get_write_settings();
    let storage_format = write_settings.storage_format;

    let operator = fuse_table.get_operator_ref();

    let limit = limit.unwrap_or_default() as usize;
    let segment_filter = selection.as_ref().and_then(|sel| match sel {
        RefreshSelection::SegmentLocation(loc) => Some(loc.clone()),
        _ => None,
    });
    let block_filter = selection.as_ref().and_then(|sel| match sel {
        RefreshSelection::BlockLocation(loc) => Some(loc.clone()),
        _ => None,
    });
    let mut matched_selection = false;
    let mut reached_limit = false;
    let mut skipped_has_sidecar = 0usize;
    let mut selected_blocks = 0usize;
    let settings = ReadSettings::from_ctx(&ctx)?;
    // Refresh plans one complete segment at a time. All blocks rebuilt in a
    // segment share one adaptive direct/shared layout, while materialization is
    // deferred to bounded workers without retaining decoded source blocks.
    let mut virtual_column_tasks = Vec::new();
    for (location, ver) in snapshot.segments.iter() {
        if reached_limit {
            break;
        }
        if let Some(target) = segment_filter.as_ref() {
            if location != target {
                continue;
            }
            matched_selection = true;
        }
        let segment_info = segment_cache
            .get_for_table(&file_owner, &segment_reader, &(location.to_string(), *ver))
            .await?;
        let block_metas = segment_info.block_metas()?;
        let stats = match segment_info.summary.additional_stats_loc() {
            Some(loc) => {
                let mut stats =
                    Arc::unwrap_or_clone(read_segment_stats(operator.clone(), loc, policy).await?);
                stats.align_to_blocks(block_metas.len())?;
                Some(stats)
            }
            _ => None,
        };
        if let Some(target) = block_filter.as_ref() {
            if !block_metas
                .iter()
                .any(|block_meta| &block_meta.location.0 == target)
            {
                continue;
            }
            // A block selection identifies its owning segment. Refresh planning
            // and materialization remain segment-scoped.
            matched_selection = true;
        }
        let mut segment_blocks = Vec::new();
        for (block_idx, block_meta) in block_metas.iter().enumerate() {
            let mut has_legacy_virtual = false;
            let has_sidecar_data = block_meta.virtual_block_meta.as_ref().is_some_and(|meta| {
                if TableMetaLocationGenerator::is_legacy_virtual_block_location(
                    &meta.virtual_location.0,
                ) {
                    has_legacy_virtual = true;
                }
                meta.virtual_column_size > 0
            });
            if !overwrite && has_sidecar_data && !has_legacy_virtual {
                skipped_has_sidecar += 1;
                continue;
            }

            segment_blocks.push((
                block_meta.clone(),
                stats
                    .as_ref()
                    .and_then(|value| value.block_hlls.get(block_idx))
                    .cloned(),
            ));
        }
        if segment_blocks.is_empty() {
            if block_filter.is_some() && matched_selection {
                reached_limit = true;
            }
            continue;
        }
        // LIMIT is segment-granular: never split the work of one segment.
        if limit > 0 && selected_blocks > 0 && selected_blocks + segment_blocks.len() > limit {
            break;
        }

        // Reuse complete segment-local path metadata when available. Otherwise
        // scan one source block at a time, collect bounded statistics, and release
        // the decoded Variant data before continuing.
        let mut planner =
            VirtualColumnLayoutPlanner::create(fuse_table.virtual_column_layout_policy());
        let mut scanned_path_builder = None;
        let mut scanned_rows = 0u64;
        let mut metadata_reused_blocks = 0usize;
        let mut scanned_blocks = 0usize;
        let selected_locations = segment_blocks
            .iter()
            .map(|(meta, _)| meta.location.0.clone())
            .collect::<HashSet<_>>();
        let mut build_tasks = Vec::with_capacity(segment_blocks.len());
        for (block_meta, column_hlls) in segment_blocks {
            if !planner.add_block_if_complete(
                segment_info.summary.virtual_segment_schema.as_ref(),
                &block_meta,
            ) {
                ensure_legacy_block(&block_meta, "virtual column refresh")?;
                let block = block_reader
                    .read_by_meta(&settings, &block_meta, &storage_format)
                    .await?;
                if scanned_path_builder.is_none() {
                    scanned_path_builder = Some(JsonPathStatisticsBuilder::try_create(
                        source_schema.clone(),
                        fuse_table.virtual_column_layout_policy(),
                    )?);
                }
                scanned_path_builder.as_mut().unwrap().add_block(&block)?;
                scanned_rows += block.num_rows() as u64;
                scanned_blocks += 1;
            } else {
                metadata_reused_blocks += 1;
            }
            build_tasks.push(VirtualColumnBuildTask {
                block_location: block_meta.location.0.clone(),
                block_meta,
                column_hlls,
            });
        }
        if let Some(mut scanned_path_builder) = scanned_path_builder {
            let scanned_statistics = scanned_path_builder.finalize();
            planner.add_draft_statistics(&scanned_statistics, scanned_rows);
        }
        debug!(
            "Virtual column refresh planning reused metadata for {} blocks and scanned {} blocks",
            metadata_reused_blocks, scanned_blocks
        );
        planner.add_blocks(
            segment_info.summary.virtual_segment_schema.as_ref(),
            block_metas
                .iter()
                .filter(|meta| !selected_locations.contains(meta.location.0.as_str()))
                .map(AsRef::as_ref),
        );
        let Some(layout) = planner.build() else {
            continue;
        };
        selected_blocks += build_tasks.len();
        virtual_column_tasks.push(VirtualColumnSegmentBuildTask {
            layout: Arc::new(layout),
            blocks: build_tasks,
        });
        if limit > 0 && selected_blocks >= limit || block_filter.is_some() {
            reached_limit = true;
        }
    }
    if let (Some(sel), false) = (selection.as_ref(), matched_selection) {
        let message = match sel {
            RefreshSelection::SegmentLocation(loc) => {
                format!("segment_location '{loc}' not found")
            }
            RefreshSelection::BlockLocation(loc) => {
                format!("block_location '{loc}' not found")
            }
        };
        return Err(ErrorCode::VirtualColumnError(message));
    }

    if virtual_column_tasks.is_empty() {
        info!(
            "Prepare virtual column refresh finished in {} ms (no tasks, skipped: {} with sidecar)",
            start.elapsed().as_millis(),
            skipped_has_sidecar,
        );
        return Ok(vec![]);
    }

    let block_nums = virtual_column_tasks
        .iter()
        .map(|segment| segment.blocks.len())
        .sum::<usize>();
    info!(
        "Prepared {} blocks for virtual column refresh (limit={}, overwrite={})",
        block_nums, limit, overwrite
    );

    let result = build_virtual_columns(
        ctx,
        block_reader,
        storage_format,
        operator.clone(),
        write_settings.clone(),
        virtual_column_builder,
        virtual_column_tasks,
    )
    .await;
    if result.is_ok() {
        info!(
            "Prepare virtual column refresh finished in {} ms",
            start.elapsed().as_millis()
        );
    }
    result
}

// Commit is a short phase that only updates snapshot metadata using the prepared drafts.
#[async_backtrace::framed]
pub async fn commit_refresh_virtual_column(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    pipeline: &mut Pipeline,
    results: Vec<VirtualColumnRefreshResult>,
) -> Result<u64> {
    let start = Instant::now();
    if results.is_empty() {
        info!(
            "Commit virtual column refresh finished in {} ms (empty results)",
            start.elapsed().as_millis()
        );
        return Ok(0);
    }

    let Some(latest_snapshot) = fuse_table
        .read_table_snapshot_with_policy(ctx.cache_policy())
        .await?
    else {
        info!(
            "Commit virtual column refresh finished in {} ms (no snapshot)",
            start.elapsed().as_millis()
        );
        return Ok(0);
    };
    let table_schema = fuse_table.schema();
    let segment_reader = SegmentInfoReader::new(fuse_table.get_operator(), table_schema);
    let file_owner = fuse_table.file_owner();
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let segment_cache = FuseCaches::instance().segments.with_policy(policy);

    let mut results_by_block = HashMap::with_capacity(results.len());
    for result in results {
        results_by_block.insert(result.block_location.clone(), result);
    }

    let mut mutation_entries = Vec::new();
    let mut applied_blocks = 0;
    for (segment_idx, (location, ver)) in latest_snapshot.segments.iter().enumerate() {
        let segment_info = segment_cache
            .get_for_table(&file_owner, &segment_reader, &(location.to_string(), *ver))
            .await?;
        for (block_idx, block_meta) in segment_info.block_metas()?.into_iter().enumerate() {
            let block_location = &block_meta.location.0;
            let Some(result) = results_by_block.get(block_location) else {
                continue;
            };
            applied_blocks += 1;
            let extended_block_meta = ExtendedBlockMeta {
                block_meta: Arc::unwrap_or_clone(block_meta.clone()),
                draft_virtual_block_meta: Some(result.draft_virtual_block_meta.clone()),
                column_hlls: result.column_hlls.clone().map(BlockHLLState::Serialized),
                column_top_n: None,
            };
            let entry = MutationLogEntry::ReplacedBlock {
                index: BlockMetaIndex {
                    segment_idx,
                    block_idx,
                },
                block_meta: Arc::new(extended_block_meta),
                ttl_filtered: false,
            };
            mutation_entries.push(entry);
        }
    }

    if mutation_entries.is_empty() {
        info!(
            "Commit virtual column refresh finished in {} ms (no updates)",
            start.elapsed().as_millis()
        );
        return Ok(0);
    }

    info!(
        "Prepared {} block meta updates for virtual column refresh",
        applied_blocks
    );

    let meta = MutationLogs {
        entries: mutation_entries,
        ..Default::default()
    };
    let block = DataBlock::from(meta);
    pipeline.add_source(
        move |output| OneBlockSource::create(output, block.clone()),
        1,
    )?;

    let table_meta_timestamps =
        ctx.get_table_meta_timestamps(fuse_table, Some(latest_snapshot.clone()))?;
    pipeline.add_async_accumulating_transformer(|| {
        TableMutationAggregator::create(
            fuse_table,
            ctx.clone(),
            latest_snapshot.segments.clone(),
            Default::default(),
            vec![],
            Statistics::default(),
            MutationKind::Refresh,
            table_meta_timestamps,
        )
    });

    let snapshot_gen = MutationGenerator::new(Some(latest_snapshot), MutationKind::Refresh);
    pipeline.add_sink(|input| {
        // Allow OCC retries so concurrent inserts do not fail refresh commits.
        CommitSink::try_create(
            fuse_table,
            ctx.clone(),
            None,
            Default::default(),
            snapshot_gen.clone(),
            input,
            None,
            None,
            table_meta_timestamps,
            false,
            None,
        )
    })?;

    let applied_blocks = applied_blocks as u64;
    info!(
        "Commit virtual column refresh finished in {} ms",
        start.elapsed().as_millis()
    );
    Ok(applied_blocks)
}

#[async_backtrace::framed]
pub async fn do_vacuum_virtual_column(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    pipeline: &mut Pipeline,
) -> Result<VirtualColumnVacuumResult> {
    let start = Instant::now();
    let Some(latest_snapshot) = fuse_table
        .read_table_snapshot_with_policy(ctx.cache_policy())
        .await?
    else {
        info!(
            "Vacuum virtual column finished in {} ms (no snapshot)",
            start.elapsed().as_millis()
        );
        return Ok(VirtualColumnVacuumResult::default());
    };

    let mutation_entries =
        prepare_vacuum_virtual_column_mutations(&ctx, fuse_table, latest_snapshot.clone()).await?;

    let removed_files = mutation_entries.len() as u64;
    let need_commit = !mutation_entries.is_empty();
    if need_commit {
        let block = DataBlock::from(MutationLogs {
            entries: mutation_entries,
            ..Default::default()
        });
        pipeline.add_source(
            move |output| OneBlockSource::create(output, block.clone()),
            1,
        )?;

        let table_meta_timestamps =
            ctx.get_table_meta_timestamps(fuse_table, Some(latest_snapshot.clone()))?;
        pipeline.add_async_accumulating_transformer(|| {
            TableMutationAggregator::create(
                fuse_table,
                ctx.clone(),
                latest_snapshot.segments.clone(),
                Default::default(),
                vec![],
                Statistics::default(),
                MutationKind::Refresh,
                table_meta_timestamps,
            )
        });

        let prev_snapshot_id = latest_snapshot.snapshot_id;
        let snapshot_gen = MutationGenerator::new(Some(latest_snapshot), MutationKind::Refresh);
        pipeline.add_sink(|input| {
            CommitSink::try_create(
                fuse_table,
                ctx.clone(),
                None,
                Default::default(),
                snapshot_gen.clone(),
                input,
                None,
                Some(prev_snapshot_id),
                table_meta_timestamps,
                false,
                None,
            )
        })?;
    }

    info!(
        "Prepared virtual column vacuum in {} ms, removed {} files, need_commit={}",
        start.elapsed().as_millis(),
        removed_files,
        need_commit
    );

    Ok(VirtualColumnVacuumResult {
        removed_files,
        need_commit,
        need_cleanup: true,
    })
}

#[async_backtrace::framed]
pub async fn cleanup_vacuum_virtual_column_files(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
) -> Result<u64> {
    // Unconditionally remove legacy virtual column files. Safe even if historical
    // snapshots still reference them — missing virtual columns are tolerated and
    // queries fall back to reading from the original variant column.
    let operator = fuse_table.get_operator();
    let table_data_prefix = fuse_table
        .meta_location_generator()
        .prefix()
        .trim_start_matches('/');

    // remove legacy virtual column dir
    let v1_prefix = format!(
        "{}/{}/",
        table_data_prefix, FUSE_TBL_VIRTUAL_BLOCK_PREFIX_V1
    );
    operator.remove_all(&v1_prefix).await?;

    // remove orphan virtual column files
    let Some(snapshot_referenced_segments) = fuse_table
        .get_snapshot_referenced_segments(ctx.clone(), |status| ctx.set_status_info(&status))
        .await?
    else {
        return Ok(0);
    };

    let table_schema = fuse_table.schema();
    let segment_reader = SegmentInfoReader::new(fuse_table.get_operator(), table_schema);
    let file_owner = fuse_table.file_owner();
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let segment_cache = FuseCaches::instance().segments.with_policy(policy);

    let mut referenced_virtual_locations = HashSet::new();
    for (location, ver) in &snapshot_referenced_segments {
        let segment = segment_cache
            .get_for_table(&file_owner, &segment_reader, &(location.to_string(), *ver))
            .await?;

        for block_meta in segment.block_metas()?.into_iter() {
            if let Some(virtual_block_meta) = &block_meta.virtual_block_meta {
                let virtual_location = virtual_block_meta.virtual_location.0.as_str();
                if !virtual_location.is_empty() {
                    referenced_virtual_locations.insert(virtual_location.to_string());
                }
            }
        }
    }

    let mut all_virtual_locations = Vec::new();
    let operator = fuse_table.get_operator();
    let table_data_prefix = fuse_table
        .meta_location_generator()
        .prefix()
        .trim_start_matches('/');
    let v2_prefix = format!("{}/{}/", table_data_prefix, FUSE_TBL_VIRTUAL_BLOCK_PREFIX);
    collect_virtual_locations(&operator, &v2_prefix, &mut all_virtual_locations).await?;

    let files_to_remove: Vec<_> = all_virtual_locations
        .into_iter()
        .filter(|location| !referenced_virtual_locations.contains(location))
        .collect();

    if files_to_remove.is_empty() {
        return Ok(0);
    }

    let op = TableFiles::create(ctx, fuse_table.get_operator());
    op.remove_file_in_batch(&files_to_remove).await?;

    Ok(files_to_remove.len() as u64)
}

#[async_backtrace::framed]
async fn prepare_vacuum_virtual_column_mutations(
    ctx: &Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    latest_snapshot: Arc<TableSnapshot>,
) -> Result<Vec<MutationLogEntry>> {
    let table_schema = fuse_table.schema();
    let segment_reader = SegmentInfoReader::new(fuse_table.get_operator(), table_schema.clone());
    let file_owner = fuse_table.file_owner();
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let segment_cache = FuseCaches::instance().segments.with_policy(policy);

    let mut mutation_entries = Vec::new();

    for (segment_idx, (location, ver)) in latest_snapshot.segments.iter().enumerate() {
        let segment_info = segment_cache
            .get_for_table(&file_owner, &segment_reader, &(location.to_string(), *ver))
            .await?;

        let additional_stats_loc = segment_info.summary.additional_stats_loc();
        let mut segment_stats = None;
        let blocks = segment_info.block_metas()?;
        let block_count = blocks.len();

        for (block_idx, block_meta) in blocks.into_iter().enumerate() {
            let Some(virtual_block_meta) = &block_meta.virtual_block_meta else {
                continue;
            };

            let virtual_location = &virtual_block_meta.virtual_location.0;
            if virtual_location.is_empty() {
                continue;
            }

            if TableMetaLocationGenerator::is_legacy_virtual_block_location(virtual_location) {
                let mut new_block_meta = Arc::unwrap_or_clone(block_meta.clone());
                new_block_meta.virtual_block_meta = None;

                if segment_stats.is_none() {
                    segment_stats = match additional_stats_loc.clone() {
                        Some(loc) => {
                            let mut stats = Arc::unwrap_or_clone(
                                read_segment_stats(
                                    fuse_table.get_operator_ref().clone(),
                                    loc,
                                    policy,
                                )
                                .await?,
                            );
                            stats.align_to_blocks(block_count)?;
                            Some(stats)
                        }
                        None => None,
                    };
                }

                let column_hlls = segment_stats
                    .as_ref()
                    .and_then(|v| v.block_hlls.get(block_idx))
                    .cloned();

                mutation_entries.push(MutationLogEntry::ReplacedBlock {
                    index: BlockMetaIndex {
                        segment_idx,
                        block_idx,
                    },
                    block_meta: Arc::new(ExtendedBlockMeta {
                        block_meta: new_block_meta,
                        draft_virtual_block_meta: None,
                        column_hlls: column_hlls.map(BlockHLLState::Serialized),
                        column_top_n: None,
                    }),
                    ttl_filtered: false,
                });

                continue;
            }
        }
    }

    Ok(mutation_entries)
}
#[async_backtrace::framed]
async fn collect_virtual_locations(
    operator: &Operator,
    prefix: &str,
    files: &mut Vec<String>,
) -> Result<()> {
    let mut lister = match operator.lister_with(prefix).recursive(true).await {
        Ok(lister) => lister,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };

    while let Some(entry) = lister.try_next().await? {
        if entry.metadata().is_dir() {
            continue;
        }
        files.push(entry.path().to_string());
    }
    Ok(())
}

const VIRTUAL_COLUMN_PROGRESS_LOG_STEP: usize = 10;

struct VirtualColumnSegmentBuildTask {
    blocks: Vec<VirtualColumnBuildTask>,
    layout: Arc<VirtualColumnLayout>,
}

struct VirtualColumnBuildTask {
    block_location: String,
    block_meta: Arc<BlockMeta>,
    column_hlls: Option<RawBlockHLL>,
}

#[async_backtrace::framed]
async fn build_virtual_columns(
    ctx: Arc<dyn TableContext>,
    block_reader: Arc<BlockReader>,
    storage_format: FuseStorageFormat,
    operator: Operator,
    write_settings: WriteSettings,
    virtual_column_builder: VirtualColumnBuilder,
    tasks: Vec<VirtualColumnSegmentBuildTask>,
) -> Result<Vec<VirtualColumnRefreshResult>> {
    let block_nums = tasks.iter().map(|task| task.blocks.len()).sum::<usize>();
    let max_threads = ctx.get_settings().get_max_threads()? as usize;
    let max_threads = std::cmp::min(block_nums, max_threads).max(1);
    info!(
        "Virtual column build will process {} blocks with {} async workers",
        block_nums, max_threads
    );
    let processed = Arc::new(AtomicUsize::new(0));
    let settings = ReadSettings::from_ctx(&ctx)?;

    let results: Vec<Result<_, _>> = execute_futures_in_parallel(
        tasks.into_iter().flat_map(|segment_task| {
            segment_task.blocks.into_iter().map(move |task| {
                (task, segment_task.layout.clone())
            })
        }).map(move |(task, layout)| {
            let block_reader = block_reader.clone();
            let operator = operator.clone();
            let write_settings = write_settings.clone();
            let mut virtual_column_builder = virtual_column_builder
                .clone()
                .with_adaptive_layout(layout);
            let processed = processed.clone();
            let storage_format = storage_format;
            let settings = settings;
            async move {
                ensure_legacy_block(&task.block_meta, "virtual column refresh")?;
                let block = block_reader
                    .read_by_meta(&settings, &task.block_meta, &storage_format)
                    .await?;
                virtual_column_builder.add_block(&block)?;
                let virtual_column_state =
                    virtual_column_builder.finalize(&write_settings, &task.block_meta.location)?;

                if let Some(virtual_columns) = &virtual_column_state
                    .draft_virtual_block_meta
                    .virtual_columns
                    && virtual_columns.virtual_column_size > 0
                {
                    let start = Instant::now();

                    let virtual_column_size = virtual_columns.virtual_column_size;
                    let location = &virtual_columns.virtual_location.0;

                    write_data(virtual_column_state.data, &operator, location).await?;

                    metrics_inc_block_virtual_column_write_nums(1);
                    metrics_inc_block_virtual_column_write_bytes(virtual_column_size);
                    metrics_inc_block_virtual_column_write_milliseconds(
                        start.elapsed().as_millis() as u64,
                    );
                    info!(
                        "Virtual column written for block {} at {} ({} bytes)",
                        task.block_location, location, virtual_column_size
                    );
                } else {
                    info!(
                        "No virtual column data produced for block {} (rows={}); no sidecar file will be written",
                        task.block_location,
                        block.num_rows()
                    );
                }

                let processed_blocks = processed.fetch_add(1, Ordering::Relaxed) + 1;
                if processed_blocks == 1
                    || processed_blocks == block_nums
                    || processed_blocks.is_multiple_of(VIRTUAL_COLUMN_PROGRESS_LOG_STEP)
                {
                    info!(
                        "Virtual column build progress: {}/{}",
                        processed_blocks, block_nums
                    );
                } else {
                    debug!(
                        "Virtual column build progress: {}/{}",
                        processed_blocks, block_nums
                    );
                }

                Ok(VirtualColumnRefreshResult {
                    block_location: task.block_location,
                    draft_virtual_block_meta: virtual_column_state.draft_virtual_block_meta,
                    column_hlls: task.column_hlls,
                })
            }
        }),
        max_threads,
        max_threads * 2,
        "virtual-column-refresh-worker".to_owned(),
    )
    .await?;

    let mut output = Vec::with_capacity(results.len());
    for result in results {
        output.push(result?);
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use databend_common_exception::Result;
    use opendal::Operator;
    use opendal::services::Memory;

    use super::collect_virtual_locations;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_collect_virtual_locations_empty_prefix() -> Result<()> {
        let operator = Operator::new(Memory::default())?.finish();
        let mut files = Vec::new();
        collect_virtual_locations(&operator, "missing/_vb_v2/", &mut files).await?;
        assert!(files.is_empty());
        Ok(())
    }
}
