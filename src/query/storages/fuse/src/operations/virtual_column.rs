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

use std::any::Any;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::plan::PartInfo;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartInfoType;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::local_block_meta_serde;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_nums;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::OneBlockSource;
use databend_common_pipeline::sources::PrefetchAsyncSource;
use databend_common_pipeline_transforms::processors::AsyncTransform;
use databend_common_pipeline_transforms::processors::BlockMetaTransform;
use databend_common_pipeline_transforms::processors::TransformPipelineHelper;
use databend_common_pipeline_transforms::processors::UnknownMode;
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
use parking_lot::Mutex;

use crate::BlockReadResult;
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
use crate::io::VirtualColumnState;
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

/// Number of equidistant blocks sampled per legacy segment when persisted path
/// statistics are absent. Sampled `DataBlock`s are retained locally so local
/// workers build `_vb_v2` directly from memory without re-reading S3.
const LEGACY_LAYOUT_SAMPLE_BLOCKS: usize = 8;

const VIRTUAL_COLUMN_PROGRESS_LOG_STEP: usize = 10;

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

/// Fine-grained 1-block partition unit for distributed virtual-column sidecar
/// generation. Segment-wide `VirtualColumnLayout`s are carried once per node on
/// `SidecarRefreshSource` rather than duplicated per block.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Clone, Debug)]
pub struct VirtualColumnRefreshPartInfo {
    pub index: BlockMetaIndex,
    pub block_meta: Arc<BlockMeta>,
}

#[typetag::serde(name = "virtual_column_refresh_part")]
impl PartInfo for VirtualColumnRefreshPartInfo {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, info: &Box<dyn PartInfo>) -> bool {
        info.as_any()
            .downcast_ref::<VirtualColumnRefreshPartInfo>()
            .is_some_and(|other| self == other)
    }

    fn hash(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.index.segment_idx.hash(&mut hasher);
        self.index.block_idx.hash(&mut hasher);
        hasher.finish()
    }

    fn part_type(&self) -> PartInfoType {
        PartInfoType::BlockLevel
    }
}

impl VirtualColumnRefreshPartInfo {
    pub fn create(index: BlockMetaIndex, block_meta: Arc<BlockMeta>) -> PartInfoPtr {
        Arc::new(Box::new(Self { index, block_meta }))
    }

    pub fn from_part(info: &PartInfoPtr) -> Result<&Self> {
        info.as_any().downcast_ref::<Self>().ok_or_else(|| {
            ErrorCode::Internal("Cannot downcast PartInfo to VirtualColumnRefreshPartInfo")
        })
    }
}

/// Planned round of distributed virtual-column sidecar generation.
pub struct PlannedVirtualColumnRefresh {
    pub snapshot: Arc<TableSnapshot>,
    pub parts: Partitions,
    pub segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
    pub presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
    pub planned_block_locations: Vec<String>,
    pub has_more: bool,
}

pub fn virtual_column_source_fields(table_schema: &TableSchemaRef) -> (TableSchemaRef, Vec<usize>) {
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
    (source_schema, field_indices)
}

/// Plans one bounded round of virtual-column sidecar work using:
/// 1. Concurrent `SegmentInfo` reads (`CachePolicy::READ_ONLY`), zero `SegmentStatistics` reads.
/// 2. `O(1)` metadata-first `VirtualColumnLayoutPlanner::add_blocks` (0 block reads whenever
///    persisted `virtual_path_statistics` or `virtual_block_meta` cover `>= min(N, 8)` blocks).
/// 3. Constant `K = min(N, 8)` equidistant block sampling for legacy segments without metadata,
///    forwarding those decoded `DataBlock`s in `presampled_blocks` to avoid local re-reads.
#[async_backtrace::framed]
pub async fn plan_refresh_virtual_column(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    limit: Option<u64>,
    overwrite: bool,
    selection: Option<RefreshSelection>,
    round_block_budget: Option<usize>,
    excluded_blocks: &HashSet<String>,
) -> Result<Option<PlannedVirtualColumnRefresh>> {
    if !fuse_table.enable_virtual_column() {
        return Err(ErrorCode::VirtualColumnError(
            "Virtual column write is disabled for table, set table option enable_virtual_column=true first",
        ));
    }
    let start = Instant::now();
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let Some(snapshot) = fuse_table.read_table_snapshot_with_policy(policy).await? else {
        info!(
            "Plan virtual column refresh finished in {} ms (no snapshot)",
            start.elapsed().as_millis()
        );
        return Ok(None);
    };

    let table_schema = fuse_table.schema();
    let (source_schema, field_indices) = virtual_column_source_fields(&table_schema);
    if field_indices.is_empty() {
        return Err(ErrorCode::VirtualColumnError(
            "Virtual column only support variant type, but this table don't have variant type fields",
        ));
    }
    // Validate builder creation early (same error semantics as before).
    let _ = VirtualColumnBuilder::try_create(
        source_schema.clone(),
        fuse_table.virtual_column_layout_policy(),
    )?;

    let segment_filter = selection.as_ref().and_then(|sel| match sel {
        RefreshSelection::SegmentLocation(loc) => Some(loc.clone()),
        _ => None,
    });
    let block_filter = selection.as_ref().and_then(|sel| match sel {
        RefreshSelection::BlockLocation(loc) => Some(loc.clone()),
        _ => None,
    });

    let mut candidate_segments = Vec::new();
    let mut matched_selection = false;
    for (segment_idx, (location, ver)) in snapshot.segments.iter().enumerate() {
        if let Some(target) = segment_filter.as_ref() {
            if location != target {
                continue;
            }
            matched_selection = true;
        }
        candidate_segments.push((segment_idx, (location.clone(), *ver)));
    }

    if candidate_segments.is_empty() {
        if let Some(RefreshSelection::SegmentLocation(loc)) = selection.as_ref() {
            return Err(ErrorCode::VirtualColumnError(format!(
                "segment_location '{loc}' not found"
            )));
        }
        return Ok(None);
    }

    let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let seg_workers = max_threads.min(candidate_segments.len()).max(1);
    let operator = fuse_table.get_operator();
    let file_owner = fuse_table.file_owner();

    let loaded_segments = execute_futures_in_parallel(
        candidate_segments
            .into_iter()
            .map(|(segment_idx, loc_ver)| {
                let operator = operator.clone();
                let schema = table_schema.clone();
                let file_owner = file_owner.clone();
                async move {
                    let segment_reader = SegmentInfoReader::new(operator, schema);
                    let segment_cache = FuseCaches::instance().segments.with_policy(policy);
                    let seg = segment_cache
                        .get_for_table(&file_owner, &segment_reader, &loc_ver)
                        .await?;
                    Result::<_>::Ok((segment_idx, seg))
                }
            }),
        seg_workers,
        seg_workers * 2,
        "vc-refresh-read-segments".to_owned(),
    )
    .await?
    .into_iter()
    .collect::<Result<Vec<_>>>()?;

    let user_limit = limit.unwrap_or_default() as usize;
    let effective_budget = match (user_limit > 0, round_block_budget) {
        (true, _) => user_limit,
        (false, Some(budget)) => budget,
        (false, None) => 0,
    };

    let layout_policy = fuse_table.virtual_column_layout_policy();
    let storage_format = fuse_table.get_write_settings().storage_format;
    let read_settings = ReadSettings::from_ctx(&ctx)?;
    let mut lazy_block_reader: Option<Arc<BlockReader>> = None;

    let mut part_infos = Vec::new();
    let mut segment_layouts = HashMap::new();
    let mut presampled_map = HashMap::new();
    let mut planned_locations = Vec::new();
    let mut selected_blocks = 0usize;
    let mut has_more = false;

    for (segment_idx, segment_info) in loaded_segments {
        let block_metas = segment_info.block_metas()?;
        if let Some(target) = block_filter.as_ref() {
            if !block_metas.iter().any(|bm| &bm.location.0 == target) {
                continue;
            }
            matched_selection = true;
        }

        let mut segment_selected: Vec<(usize, Arc<BlockMeta>)> = Vec::new();
        for (block_idx, block_meta) in block_metas.iter().enumerate() {
            if excluded_blocks.contains(&block_meta.location.0) {
                continue;
            }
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
                continue;
            }
            ensure_legacy_block(block_meta, "virtual column refresh")?;
            segment_selected.push((block_idx, block_meta.clone()));
        }

        if segment_selected.is_empty() {
            if block_filter.is_some() && matched_selection {
                break;
            }
            continue;
        }

        // Segment-granular limit / round budget: never split one segment across commits.
        if effective_budget > 0
            && selected_blocks > 0
            && selected_blocks + segment_selected.len() > effective_budget
        {
            if user_limit == 0 {
                has_more = true;
            }
            break;
        }

        // Metadata-first layout planning (reuses direct column stats + persisted path stats).
        let mut planner = VirtualColumnLayoutPlanner::create(layout_policy);
        planner.add_blocks(
            segment_info.summary.virtual_segment_schema.as_ref(),
            block_metas.iter().map(AsRef::as_ref),
        );

        let blocks_with_meta = block_metas
            .iter()
            .filter(|bm| {
                bm.virtual_block_meta.is_some()
                    || bm
                        .virtual_path_statistics
                        .as_ref()
                        .is_some_and(|s| !s.is_empty())
            })
            .count();
        let min_meta_needed = block_metas.len().min(LEGACY_LAYOUT_SAMPLE_BLOCKS);

        if blocks_with_meta < min_meta_needed {
            // Legacy segment without persisted path statistics: sample up to K=8
            // equidistant blocks concurrently and cache decoded DataBlocks for reuse.
            let reader = match &lazy_block_reader {
                Some(r) => r.clone(),
                None => {
                    let r = fuse_table.create_block_reader(
                        ctx.clone(),
                        Projection::Columns(field_indices.clone()),
                        CachePolicy::READ_ONLY,
                    )?;
                    lazy_block_reader = Some(r.clone());
                    r
                }
            };
            let sample_count = segment_selected.len().min(LEGACY_LAYOUT_SAMPLE_BLOCKS);
            let sample_targets: Vec<Arc<BlockMeta>> = (0..sample_count)
                .map(|i| {
                    let pos = i * segment_selected.len() / sample_count;
                    segment_selected[pos].1.clone()
                })
                .collect();
            let sample_workers = max_threads.min(sample_targets.len()).max(1);
            let sampled_blocks = execute_futures_in_parallel(
                sample_targets.into_iter().map(|bm| {
                    let reader = reader.clone();
                    let settings = read_settings;
                    async move {
                        let block = reader.read_by_meta(&settings, &bm, &storage_format).await?;
                        Result::<_>::Ok((bm.location.0.clone(), block))
                    }
                }),
                sample_workers,
                sample_workers * 2,
                "vc-refresh-sample-layout".to_owned(),
            )
            .await?
            .into_iter()
            .collect::<Result<Vec<_>>>()?;

            let mut path_builder =
                JsonPathStatisticsBuilder::try_create(source_schema.clone(), layout_policy)?;
            let mut sampled_rows = 0u64;
            for (loc, block) in sampled_blocks {
                path_builder.add_block(&block)?;
                sampled_rows += block.num_rows() as u64;
                presampled_map.insert(loc, block);
            }
            let draft_stats = path_builder.finalize();
            planner.add_draft_statistics(&draft_stats, sampled_rows);
            debug!(
                "Virtual column refresh sampled {} blocks ({} rows) for segment {}",
                sample_count, sampled_rows, segment_idx
            );
        }

        if let Some(layout) = planner.build() {
            segment_layouts.insert(segment_idx, Arc::new(layout));
        }

        selected_blocks += segment_selected.len();
        for (block_idx, block_meta) in segment_selected {
            planned_locations.push(block_meta.location.0.clone());
            part_infos.push(VirtualColumnRefreshPartInfo::create(
                BlockMetaIndex {
                    segment_idx,
                    block_idx,
                },
                block_meta,
            ));
        }

        if block_filter.is_some() {
            break;
        }
        if effective_budget > 0 && selected_blocks >= effective_budget {
            if user_limit == 0 {
                // Check whether subsequent segments still have unrefreshed work.
                has_more = true;
            }
            break;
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

    if part_infos.is_empty() {
        return Ok(None);
    }

    info!(
        "Planned {} blocks across {} segments for virtual column refresh in {} ms",
        part_infos.len(),
        segment_layouts.len().max(1),
        start.elapsed().as_millis()
    );

    Ok(Some(PlannedVirtualColumnRefresh {
        snapshot,
        parts: Partitions::create(PartitionsShuffleKind::Mod, part_infos),
        segment_layouts,
        presampled_blocks: Arc::new(Mutex::new(presampled_map)),
        planned_block_locations: planned_locations,
        has_more,
    }))
}

pub enum VirtualColumnRefreshInput {
    Raw {
        index: BlockMetaIndex,
        block_meta: Arc<BlockMeta>,
        read_res: BlockReadResult,
    },
    PreDecoded {
        index: BlockMetaIndex,
        block_meta: Arc<BlockMeta>,
        block: DataBlock,
    },
}

local_block_meta_serde!(VirtualColumnRefreshInput);

#[typetag::serde(name = "virtual_column_refresh_input")]
impl BlockMetaInfo for VirtualColumnRefreshInput {}

impl std::fmt::Debug for VirtualColumnRefreshInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VirtualColumnRefreshInput").finish()
    }
}

pub struct BuiltVirtualColumnSidecar {
    pub index: BlockMetaIndex,
    pub block_meta: Arc<BlockMeta>,
    pub state: VirtualColumnState,
}

local_block_meta_serde!(BuiltVirtualColumnSidecar);

#[typetag::serde(name = "built_virtual_column_sidecar")]
impl BlockMetaInfo for BuiltVirtualColumnSidecar {}

impl std::fmt::Debug for BuiltVirtualColumnSidecar {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuiltVirtualColumnSidecar").finish()
    }
}

/// Async source processor: downloads raw compressed Parquet Variant column
/// chunks from S3 (`CachePolicy::READ_ONLY`) without blocking async threads on
/// decompression, and reuses any locally pre-sampled `DataBlock`s in-memory.
pub struct VirtualColumnRefreshSource {
    ctx: Arc<dyn TableContext>,
    block_reader: Arc<BlockReader>,
    presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
    prefetch_num: usize,
}

impl VirtualColumnRefreshSource {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        block_reader: Arc<BlockReader>,
        presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
        prefetch_num: usize,
    ) -> Self {
        Self {
            ctx,
            block_reader,
            presampled_blocks,
            prefetch_num,
        }
    }
}

#[async_trait::async_trait]
impl PrefetchAsyncSource for VirtualColumnRefreshSource {
    const NAME: &'static str = "VirtualColumnRefreshSource";
    const SKIP_EMPTY_DATA_BLOCK: bool = false;

    fn is_full(&self, prefetched: &[DataBlock]) -> bool {
        prefetched.len() >= self.prefetch_num
    }

    async fn generate(&mut self) -> Result<Option<DataBlock>> {
        let Some(part) = self.ctx.get_partition() else {
            return Ok(None);
        };
        let part = VirtualColumnRefreshPartInfo::from_part(&part)?;
        ensure_legacy_block(&part.block_meta, "virtual column refresh")?;

        let cached = self
            .presampled_blocks
            .lock()
            .remove(&part.block_meta.location.0);
        if let Some(block) = cached {
            return Ok(Some(DataBlock::empty_with_meta(Box::new(
                VirtualColumnRefreshInput::PreDecoded {
                    index: part.index.clone(),
                    block_meta: part.block_meta.clone(),
                    block,
                },
            ))));
        }

        let settings = ReadSettings::from_ctx(&self.ctx)?;
        let read_res = self
            .block_reader
            .read_files_by_merge_io(&settings, &part.block_meta.data_files(), &None)
            .await?;
        Ok(Some(DataBlock::empty_with_meta(Box::new(
            VirtualColumnRefreshInput::Raw {
                index: part.index.clone(),
                block_meta: part.block_meta.clone(),
                read_res,
            },
        ))))
    }
}

/// Synchronous CPU transform: decompresses source Parquet chunks, runs the
/// zero-copy `VirtualColumnBuilder`, releases the source `DataBlock`, and emits
/// the serialized `_vb_v2` Parquet buffer to the async upload stage.
pub struct BuildVirtualColumnTransform {
    scan_progress: Arc<Progress>,
    block_reader: Arc<BlockReader>,
    storage_format: FuseStorageFormat,
    write_settings: WriteSettings,
    builder_template: VirtualColumnBuilder,
    segment_layouts: Arc<HashMap<usize, Arc<VirtualColumnLayout>>>,
}

impl BuildVirtualColumnTransform {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        block_reader: Arc<BlockReader>,
        storage_format: FuseStorageFormat,
        write_settings: WriteSettings,
        builder_template: VirtualColumnBuilder,
        segment_layouts: Arc<HashMap<usize, Arc<VirtualColumnLayout>>>,
    ) -> Self {
        Self {
            scan_progress: ctx.get_scan_progress(),
            block_reader,
            storage_format,
            write_settings,
            builder_template,
            segment_layouts,
        }
    }
}

impl BlockMetaTransform<VirtualColumnRefreshInput> for BuildVirtualColumnTransform {
    const UNKNOWN_MODE: UnknownMode = UnknownMode::Pass;
    const NAME: &'static str = "BuildVirtualColumnTransform";

    fn transform(&mut self, input: VirtualColumnRefreshInput) -> Result<Vec<DataBlock>> {
        let (index, block_meta, block) = match input {
            VirtualColumnRefreshInput::Raw {
                index,
                block_meta,
                read_res,
            } => {
                let block = self.block_reader.deserialize_files(
                    block_meta.row_count as usize,
                    &block_meta.data_files(),
                    read_res.columns_chunks()?,
                    &self.storage_format,
                )?;
                (index, block_meta, block)
            }
            VirtualColumnRefreshInput::PreDecoded {
                index,
                block_meta,
                block,
            } => (index, block_meta, block),
        };

        self.scan_progress.incr(&ProgressValues {
            rows: block.num_rows(),
            bytes: block.memory_size(),
        });

        let mut vc_builder = match self.segment_layouts.get(&index.segment_idx) {
            Some(layout) => self
                .builder_template
                .clone()
                .with_adaptive_layout(layout.clone()),
            None => self.builder_template.clone(),
        };
        vc_builder.add_block(&block)?;
        drop(block);
        let state = vc_builder.finalize(&self.write_settings, &block_meta.location)?;

        Ok(vec![DataBlock::empty_with_meta(Box::new(
            BuiltVirtualColumnSidecar {
                index,
                block_meta,
                state,
            },
        ))])
    }
}

/// Async upload transform: writes `_vb_v2` Parquet bytes to object storage and
/// emits standard `MutationLogs` (`ReplacedBlock`) for `Exchange` / `CommitSink`.
pub struct WriteVirtualColumnTransform {
    operator: Operator,
    processed: Arc<AtomicUsize>,
    total_blocks: usize,
}

impl WriteVirtualColumnTransform {
    pub fn create(operator: Operator, processed: Arc<AtomicUsize>, total_blocks: usize) -> Self {
        Self {
            operator,
            processed,
            total_blocks,
        }
    }
}

#[async_trait::async_trait]
impl AsyncTransform for WriteVirtualColumnTransform {
    const NAME: &'static str = "WriteVirtualColumnTransform";

    async fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        let built = block
            .get_owned_meta()
            .and_then(BuiltVirtualColumnSidecar::downcast_from)
            .ok_or_else(|| ErrorCode::Internal("Missing BuiltVirtualColumnSidecar meta"))?;

        if let Some(virtual_columns) = &built.state.draft_virtual_block_meta.virtual_columns
            && virtual_columns.virtual_column_size > 0
        {
            let start = Instant::now();
            let virtual_column_size = virtual_columns.virtual_column_size;
            let location = &virtual_columns.virtual_location.0;
            write_data(built.state.data, &self.operator, location).await?;

            metrics_inc_block_virtual_column_write_nums(1);
            metrics_inc_block_virtual_column_write_bytes(virtual_column_size);
            metrics_inc_block_virtual_column_write_milliseconds(start.elapsed().as_millis() as u64);
        }

        let done = self.processed.fetch_add(1, Ordering::Relaxed) + 1;
        if done == 1
            || done == self.total_blocks
            || done.is_multiple_of(VIRTUAL_COLUMN_PROGRESS_LOG_STEP)
        {
            info!(
                "Virtual column build progress: {}/{}",
                done, self.total_blocks
            );
        } else {
            debug!(
                "Virtual column build progress: {}/{}",
                done, self.total_blocks
            );
        }

        let extended = ExtendedBlockMeta {
            block_meta: Arc::unwrap_or_clone(built.block_meta),
            draft_virtual_block_meta: Some(built.state.draft_virtual_block_meta),
            column_hlls: None,
            column_top_n: None,
        };
        let entry = MutationLogEntry::ReplacedBlock {
            index: built.index,
            block_meta: Arc::new(extended),
        };
        Ok(DataBlock::from(MutationLogs {
            entries: vec![entry],
            ..Default::default()
        }))
    }
}

/// Library-level helper preserved for standalone storage integration tests;
/// shares the exact single-pass `plan_refresh_virtual_column` planner and
/// zero-copy `VirtualColumnBuilder`.
#[async_backtrace::framed]
pub async fn prepare_refresh_virtual_column(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    limit: Option<u64>,
    overwrite: bool,
    selection: Option<RefreshSelection>,
) -> Result<Vec<VirtualColumnRefreshResult>> {
    let Some(planned) = plan_refresh_virtual_column(
        ctx.clone(),
        fuse_table,
        limit,
        overwrite,
        selection,
        None,
        &HashSet::new(),
    )
    .await?
    else {
        return Ok(vec![]);
    };

    let table_schema = fuse_table.schema();
    let (source_schema, field_indices) = virtual_column_source_fields(&table_schema);
    let builder_template =
        VirtualColumnBuilder::try_create(source_schema, fuse_table.virtual_column_layout_policy())?;
    let block_reader = fuse_table.create_block_reader(
        ctx.clone(),
        Projection::Columns(field_indices),
        CachePolicy::READ_ONLY,
    )?;
    let write_settings = fuse_table.get_write_settings();
    let storage_format = write_settings.storage_format;
    let operator = fuse_table.get_operator();
    let settings = ReadSettings::from_ctx(&ctx)?;

    let block_nums = planned.parts.len();
    let max_threads = (ctx.get_settings().get_max_threads()? as usize)
        .min(block_nums)
        .max(1);
    let segment_layouts = Arc::new(planned.segment_layouts);
    let presampled = planned.presampled_blocks;

    let results = execute_futures_in_parallel(
        planned.parts.partitions.into_iter().map(|part_ptr| {
            let block_reader = block_reader.clone();
            let operator = operator.clone();
            let write_settings = write_settings.clone();
            let builder_template = builder_template.clone();
            let segment_layouts = segment_layouts.clone();
            let presampled = presampled.clone();
            async move {
                let part = VirtualColumnRefreshPartInfo::from_part(&part_ptr)?;
                let cached = presampled.lock().remove(&part.block_meta.location.0);
                let block = match cached {
                    Some(b) => b,
                    None => {
                        block_reader
                            .read_by_meta(&settings, &part.block_meta, &storage_format)
                            .await?
                    }
                };
                let mut vc_builder = match segment_layouts.get(&part.index.segment_idx) {
                    Some(layout) => builder_template.with_adaptive_layout(layout.clone()),
                    None => builder_template,
                };
                vc_builder.add_block(&block)?;
                drop(block);
                let state = vc_builder.finalize(&write_settings, &part.block_meta.location)?;
                if let Some(vc) = &state.draft_virtual_block_meta.virtual_columns
                    && vc.virtual_column_size > 0
                {
                    let start = Instant::now();
                    write_data(state.data, &operator, &vc.virtual_location.0).await?;
                    metrics_inc_block_virtual_column_write_nums(1);
                    metrics_inc_block_virtual_column_write_bytes(vc.virtual_column_size);
                    metrics_inc_block_virtual_column_write_milliseconds(
                        start.elapsed().as_millis() as u64,
                    );
                }
                Result::<_>::Ok(VirtualColumnRefreshResult {
                    block_location: part.block_meta.location.0.clone(),
                    draft_virtual_block_meta: state.draft_virtual_block_meta,
                    column_hlls: None,
                })
            }
        }),
        max_threads,
        max_threads * 2,
        "virtual-column-refresh-worker".to_owned(),
    )
    .await?
    .into_iter()
    .collect::<Result<Vec<_>>>()?;

    Ok(results)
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
    let table_schema = fuse_table.schema();
    let segment_reader = SegmentInfoReader::new(fuse_table.get_operator(), table_schema);
    let file_owner = fuse_table.file_owner();
    let segment_cache = FuseCaches::instance().segments.with_policy(policy);

    let mut results_by_block = HashMap::with_capacity(results.len());
    for result in results {
        results_by_block.insert(result.block_location.clone(), result);
    }

    let mut mutation_entries = Vec::new();
    let mut applied_blocks = 0u64;
    for (segment_idx, (location, ver)) in latest_snapshot.segments.iter().enumerate() {
        let segment_info = segment_cache
            .get_for_table(&file_owner, &segment_reader, &(location.to_string(), *ver))
            .await?;
        for (block_idx, block_meta) in segment_info.block_metas()?.into_iter().enumerate() {
            let Some(result) = results_by_block.get(&block_meta.location.0) else {
                continue;
            };
            applied_blocks += 1;
            let extended_block_meta = ExtendedBlockMeta {
                block_meta: Arc::unwrap_or_clone(block_meta.clone()),
                draft_virtual_block_meta: Some(result.draft_virtual_block_meta.clone()),
                column_hlls: result.column_hlls.clone().map(BlockHLLState::Serialized),
                column_top_n: None,
            };
            mutation_entries.push(MutationLogEntry::ReplacedBlock {
                index: BlockMetaIndex {
                    segment_idx,
                    block_idx,
                },
                block_meta: Arc::new(extended_block_meta),
            });
        }
    }

    if mutation_entries.is_empty() {
        return Ok(0);
    }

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
            None,
            table_meta_timestamps,
            false,
            None,
        )
    })?;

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
    let operator = fuse_table.get_operator();
    let table_data_prefix = fuse_table
        .meta_location_generator()
        .prefix()
        .trim_start_matches('/');

    let v1_prefix = format!(
        "{}/{}/",
        table_data_prefix, FUSE_TBL_VIRTUAL_BLOCK_PREFIX_V1
    );
    operator.remove_all(&v1_prefix).await?;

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
