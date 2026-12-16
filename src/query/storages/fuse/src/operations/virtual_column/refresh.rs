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
use std::sync::Arc;

use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::OneBlockSource;
use databend_common_pipeline_transforms::processors::TransformPipelineHelper;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::RefreshSelection;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Table;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockHLLState;
use databend_storages_common_table_meta::meta::DraftVirtualBlockMeta;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::RawBlockHLL;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableSnapshot;

use super::plan::VirtualColumnRefreshPartInfo;
use super::plan::plan_refresh_virtual_column;
use super::plan::virtual_column_source_fields;
use super::processors::build_virtual_column_state;
use super::processors::write_virtual_column_sidecar;
use crate::FuseTable;
use crate::io::FuseCaches;
use crate::io::SegmentInfoReader;
use crate::io::VirtualColumnBuilder;
use crate::operations::BlockMetaIndex;
use crate::operations::CommitSink;
use crate::operations::MutationGenerator;
use crate::operations::MutationLogEntry;
use crate::operations::MutationLogs;
use crate::operations::TableMutationAggregator;

#[derive(Clone, Debug)]
pub struct VirtualColumnRefreshResult {
    pub block_location: String,
    pub draft_virtual_block_meta: DraftVirtualBlockMeta,
    pub column_hlls: Option<RawBlockHLL>,
}

/// Standalone refresh helper used by storage integration tests; shares the
/// single-pass planner and zero-copy builder/upload helpers.
#[async_backtrace::framed]
pub async fn prepare_refresh_virtual_column(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    limit: Option<u64>,
    overwrite: bool,
    selection: Option<RefreshSelection>,
) -> Result<Vec<VirtualColumnRefreshResult>> {
    let Some(planned) =
        plan_refresh_virtual_column(ctx.clone(), fuse_table, limit, overwrite, selection).await?
    else {
        return Ok(vec![]);
    };

    let (source_schema, field_indices) = virtual_column_source_fields(&fuse_table.schema());
    let builder_template =
        VirtualColumnBuilder::try_create(source_schema, fuse_table.virtual_column_layout_policy())?;
    let block_reader = fuse_table.create_block_reader(
        ctx.clone(),
        Projection::Columns(field_indices),
        CachePolicy::READ_ONLY,
    )?;
    let write_settings = fuse_table.get_write_settings();
    let operator = fuse_table.get_operator();
    let settings = ReadSettings::from_ctx(&ctx)?;
    let workers = (ctx.get_settings().get_max_threads()? as usize)
        .min(planned.parts.len())
        .max(1);
    let table_meta_timestamps =
        ctx.get_table_meta_timestamps(fuse_table, Some(planned.snapshot.clone()))?;
    let location_generator = fuse_table.meta_location_generator().clone();
    let segment_layouts = Arc::new(planned.segment_layouts);
    let presampled = planned.presampled_blocks;

    execute_futures_in_parallel(
        planned.parts.partitions.into_iter().map(|part_ptr| {
            let (
                block_reader,
                operator,
                write_settings,
                builder_template,
                location_generator,
                segment_layouts,
                presampled,
            ) = (
                block_reader.clone(),
                operator.clone(),
                write_settings.clone(),
                builder_template.clone(),
                location_generator.clone(),
                segment_layouts.clone(),
                presampled.clone(),
            );
            async move {
                let part = VirtualColumnRefreshPartInfo::from_part(&part_ptr)?;
                let cached = presampled.lock().remove(&part.block_meta.location.0);
                let block = match cached {
                    Some(b) => b,
                    None => {
                        block_reader
                            .read_by_meta(
                                &settings,
                                &part.block_meta,
                                &write_settings.storage_format,
                            )
                            .await?
                    }
                };
                let state = build_virtual_column_state(
                    &builder_template,
                    &segment_layouts,
                    part.index.segment_idx,
                    &write_settings,
                    &part.block_meta.location,
                    &location_generator,
                    Some(table_meta_timestamps),
                    block,
                )?;
                let draft_virtual_block_meta =
                    write_virtual_column_sidecar(&operator, state).await?;
                Result::<_>::Ok(VirtualColumnRefreshResult {
                    block_location: part.block_meta.location.0.clone(),
                    draft_virtual_block_meta,
                    column_hlls: None,
                })
            }
        }),
        workers,
        workers * 2,
        "virtual-column-refresh-worker".to_owned(),
    )
    .await?
    .into_iter()
    .collect()
}

#[async_backtrace::framed]
pub async fn commit_refresh_virtual_column(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    pipeline: &mut Pipeline,
    results: Vec<VirtualColumnRefreshResult>,
) -> Result<u64> {
    if results.is_empty() {
        return Ok(0);
    }
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let Some(latest_snapshot) = fuse_table.read_table_snapshot_with_policy(policy).await? else {
        return Ok(0);
    };
    let segment_reader = SegmentInfoReader::new(fuse_table.get_operator(), fuse_table.schema());
    let file_owner = fuse_table.file_owner();
    let segment_cache = FuseCaches::instance().segments.with_policy(policy);
    let results_by_block: HashMap<_, _> = results
        .into_iter()
        .map(|r| (r.block_location.clone(), r))
        .collect();

    let mut mutation_entries = Vec::new();
    for (segment_idx, (location, ver)) in latest_snapshot.segments.iter().enumerate() {
        let segment_info = segment_cache
            .get_for_table(&file_owner, &segment_reader, &(location.to_string(), *ver))
            .await?;
        for (block_idx, block_meta) in segment_info.block_metas()?.into_iter().enumerate() {
            let Some(result) = results_by_block.get(&block_meta.location.0) else {
                continue;
            };
            mutation_entries.push(MutationLogEntry::ReplacedBlock {
                ttl_filtered: false,
                index: BlockMetaIndex {
                    segment_idx,
                    block_idx,
                },
                block_meta: Arc::new(ExtendedBlockMeta {
                    block_meta: Arc::unwrap_or_clone(block_meta.clone()),
                    draft_virtual_block_meta: Some(result.draft_virtual_block_meta.clone()),
                    column_hlls: result.column_hlls.clone().map(BlockHLLState::Serialized),
                    column_top_n: None,
                }),
            });
        }
    }
    if mutation_entries.is_empty() {
        return Ok(0);
    }

    let applied_blocks = mutation_entries.len() as u64;
    add_refresh_commit_pipeline(
        ctx,
        fuse_table,
        pipeline,
        latest_snapshot,
        mutation_entries,
        false,
    )?;
    Ok(applied_blocks)
}

/// Attaches the single-block `MutationLogs` -> `TableMutationAggregator`
/// (`MutationKind::Refresh`) -> `CommitSink` pipeline shared by standalone
/// refresh and virtual-column vacuum commits.
pub(super) fn add_refresh_commit_pipeline(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    pipeline: &mut Pipeline,
    latest_snapshot: Arc<TableSnapshot>,
    mutation_entries: Vec<MutationLogEntry>,
    check_prev_snapshot: bool,
) -> Result<()> {
    let block = DataBlock::from(MutationLogs {
        entries: mutation_entries,
        ..Default::default()
    });
    pipeline.add_source(move |out| OneBlockSource::create(out, block.clone()), 1)?;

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

    let prev_snapshot_id = check_prev_snapshot.then_some(latest_snapshot.snapshot_id);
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
            prev_snapshot_id,
            table_meta_timestamps,
            false,
            None,
        )
    })
}
