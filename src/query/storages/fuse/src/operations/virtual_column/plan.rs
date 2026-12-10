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
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;
use std::time::Instant;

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
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_sql::plans::RefreshSelection;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Table;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures_util::StreamExt;
use log::debug;
use log::info;
use parking_lot::Mutex;

use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io::BlockReader;
use crate::io::FuseCaches;
use crate::io::JsonPathStatisticsBuilder;
use crate::io::SegmentInfoReader;
use crate::io::TableMetaLocationGenerator;
use crate::io::VirtualColumnBuilder;
use crate::io::VirtualColumnLayoutPlanner;
use crate::io::VirtualColumnLayoutPolicy;
use crate::operations::BlockMetaIndex;
use crate::operations::ensure_legacy_block;

/// Equidistant blocks sampled per legacy segment lacking persisted path stats.
/// Retained in memory (up to `MAX_PRESAMPLED_BYTES`) so local workers build
/// `_vb_v2` without re-reading S3.
const LEGACY_LAYOUT_SAMPLE_BLOCKS: usize = 8;
const MAX_PRESAMPLED_BYTES: usize = 512 * 1024 * 1024;

/// Block-level partition unit for distributed virtual-column sidecar generation.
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
            .downcast_ref::<Self>()
            .is_some_and(|other| self == other)
    }

    fn hash(&self) -> u64 {
        let mut h = DefaultHasher::new();
        self.index.segment_idx.hash(&mut h);
        self.index.block_idx.hash(&mut h);
        h.finish()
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

/// Planned distributed virtual-column sidecar refresh.
pub struct PlannedVirtualColumnRefresh {
    pub snapshot: Arc<TableSnapshot>,
    pub parts: Partitions,
    pub segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
    pub presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
}

pub fn virtual_column_source_fields(table_schema: &TableSchemaRef) -> (TableSchemaRef, Vec<usize>) {
    let mut fields = Vec::new();
    let mut indices = Vec::new();
    for (i, f) in table_schema.fields().iter().enumerate() {
        if f.data_type().remove_nullable() == TableDataType::Variant
            && !matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_)))
        {
            fields.push(f.clone());
            indices.push(i);
        }
    }
    (
        Arc::new(TableSchema {
            fields,
            ..table_schema.as_ref().clone()
        }),
        indices,
    )
}

#[inline]
fn equidistant_sample_indices(total: usize, max_samples: usize) -> Vec<usize> {
    let sample_count = total.min(max_samples);
    (0..sample_count)
        .map(|i| i * total / sample_count)
        .collect()
}

#[inline]
fn has_persisted_virtual_metadata(bm: &BlockMeta) -> bool {
    bm.virtual_block_meta.as_ref().is_some_and(|m| {
        !TableMetaLocationGenerator::is_legacy_virtual_block_location(&m.virtual_location.0)
    }) || bm
        .virtual_path_statistics
        .as_ref()
        .is_some_and(|s| !s.is_empty())
}

#[inline]
fn needs_legacy_segment_sampling(block_metas: &[Arc<BlockMeta>]) -> bool {
    let blocks_with_meta = block_metas
        .iter()
        .filter(|bm| has_persisted_virtual_metadata(bm))
        .count();
    blocks_with_meta < block_metas.len().min(LEGACY_LAYOUT_SAMPLE_BLOCKS)
}

#[inline]
fn segment_prefetch_window(user_limit: usize, has_block_filter: bool, max_threads: usize) -> usize {
    if user_limit > 0 {
        user_limit.div_ceil(8).clamp(1, max_threads)
    } else if has_block_filter {
        max_threads.clamp(1, 4)
    } else {
        max_threads.max(1)
    }
}

fn unmatched_selection_error(selection: &RefreshSelection) -> ErrorCode {
    let msg = match selection {
        RefreshSelection::SegmentLocation(loc) => format!("segment_location '{loc}' not found"),
        RefreshSelection::BlockLocation(loc) => format!("block_location '{loc}' not found"),
    };
    ErrorCode::VirtualColumnError(msg)
}

#[inline]
fn exceeds_segment_limit(
    user_limit: usize,
    already_selected: usize,
    segment_blocks: usize,
) -> bool {
    user_limit > 0 && already_selected > 0 && already_selected + segment_blocks > user_limit
}

fn needs_sidecar_refresh(block_meta: &BlockMeta, overwrite: bool) -> bool {
    let Some(meta) = block_meta.virtual_block_meta.as_ref() else {
        return true;
    };
    overwrite
        || meta.virtual_column_size == 0
        || TableMetaLocationGenerator::is_legacy_virtual_block_location(&meta.virtual_location.0)
}

/// Plans virtual-column sidecar generation in a single metadata pass:
/// 1. Concurrent `SegmentInfo` reads (`CachePolicy::READ_ONLY`), zero `SegmentStats` reads.
/// 2. `O(1)` metadata-first layout planning when `>= min(N, 8)` blocks carry metadata.
/// 3. Concurrent equidistant `K = min(N, 8)` block sampling for legacy segments,
///    retaining decoded `DataBlock`s (up to `MAX_PRESAMPLED_BYTES`) to avoid local re-reads.
#[async_backtrace::framed]
pub async fn plan_refresh_virtual_column(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    limit: Option<u64>,
    overwrite: bool,
    selection: Option<RefreshSelection>,
) -> Result<Option<PlannedVirtualColumnRefresh>> {
    if !fuse_table.enable_virtual_column() {
        return Err(ErrorCode::VirtualColumnError(
            "Virtual column write is disabled for table, set table option enable_virtual_column=true first",
        ));
    }

    let start = Instant::now();
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let Some(snapshot) = fuse_table.read_table_snapshot_with_policy(policy).await? else {
        if let Some(sel) = selection.as_ref() {
            return Err(unmatched_selection_error(sel));
        }
        return Ok(None);
    };

    let table_schema = fuse_table.schema();
    let (source_schema, field_indices) = virtual_column_source_fields(&table_schema);
    if field_indices.is_empty() {
        return Err(ErrorCode::VirtualColumnError(
            "Virtual column only support variant type, but this table don't have variant type fields",
        ));
    }
    let layout_policy = fuse_table.virtual_column_layout_policy();
    let _ = VirtualColumnBuilder::try_create(source_schema.clone(), layout_policy)?;

    let (seg_filter, block_filter) = match selection.as_ref() {
        Some(RefreshSelection::SegmentLocation(loc)) => (Some(loc.clone()), None),
        Some(RefreshSelection::BlockLocation(loc)) => (None, Some(loc.as_str())),
        None => (None, None),
    };

    let mut matched_selection = seg_filter.as_deref().is_some_and(|target| {
        snapshot
            .segments
            .iter()
            .any(|(loc, _)| loc.as_str() == target)
    });

    let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let user_limit = limit.unwrap_or_default() as usize;
    let seg_prefetch = segment_prefetch_window(user_limit, block_filter.is_some(), max_threads);
    let operator = fuse_table.get_operator();
    let file_owner = fuse_table.file_owner();

    let snap_for_iter = snapshot.clone();
    let candidate_iter = (0..snap_for_iter.segments.len()).filter_map(move |seg_idx| {
        let loc_ver = &snap_for_iter.segments[seg_idx];
        if seg_filter
            .as_deref()
            .is_some_and(|target| loc_ver.0.as_str() != target)
        {
            return None;
        }
        Some((seg_idx, loc_ver.clone()))
    });

    let mut segment_stream =
        futures_util::stream::iter(candidate_iter.map(|(seg_idx, loc_ver)| {
            let (operator, schema, file_owner) =
                (operator.clone(), table_schema.clone(), file_owner.clone());
            async move {
                let reader = SegmentInfoReader::new(operator, schema);
                let seg = FuseCaches::instance()
                    .segments
                    .with_policy(policy)
                    .get_for_table(&file_owner, &reader, &loc_ver)
                    .await?;
                Result::<_>::Ok((seg_idx, seg))
            }
        }))
        .buffered(seg_prefetch);

    let storage_format = fuse_table.get_write_settings().storage_format;
    let read_settings = ReadSettings::from_ctx(&ctx)?;
    let mut lazy_reader: Option<Arc<BlockReader>> = None;

    let mut part_infos = Vec::new();
    let mut segment_layouts = HashMap::new();
    let mut presampled_map = HashMap::new();
    let mut presampled_bytes = 0usize;
    let mut selected_blocks = 0usize;

    while let Some(loaded) = segment_stream.next().await {
        let (segment_idx, segment_info) = loaded?;
        let block_metas = segment_info.block_metas()?;
        if let Some(target) = block_filter {
            if !block_metas.iter().any(|bm| bm.location.0 == target) {
                continue;
            }
            matched_selection = true;
        }

        let segment_selected: Vec<(usize, Arc<BlockMeta>)> = block_metas
            .iter()
            .enumerate()
            .filter(|(_, bm)| needs_sidecar_refresh(bm, overwrite))
            .map(|(idx, bm)| (idx, bm.clone()))
            .collect();

        if segment_selected.is_empty() {
            if block_filter.is_some() && matched_selection {
                break;
            }
            continue;
        }

        // LIMIT is segment-granular: decide whether this segment fits BEFORE
        // validating blocks or reading further segments.
        if exceeds_segment_limit(user_limit, selected_blocks, segment_selected.len()) {
            break;
        }
        for (_, bm) in &segment_selected {
            ensure_legacy_block(bm, "virtual column refresh")?;
        }

        let mut planner = VirtualColumnLayoutPlanner::create(layout_policy);
        planner.add_blocks(
            segment_info.summary.virtual_segment_schema.as_ref(),
            block_metas.iter().map(AsRef::as_ref),
        );

        let untracked_blocks: Vec<Arc<BlockMeta>> = block_metas
            .iter()
            .filter(|bm| !has_persisted_virtual_metadata(bm))
            .cloned()
            .collect();

        if (!planner.has_observed_paths() || needs_legacy_segment_sampling(&block_metas))
            && !untracked_blocks.is_empty()
        {
            let reader = match &lazy_reader {
                Some(r) => r.clone(),
                None => {
                    let r = fuse_table.create_block_reader(
                        ctx.clone(),
                        Projection::Columns(field_indices.clone()),
                        CachePolicy::READ_ONLY,
                    )?;
                    lazy_reader = Some(r.clone());
                    r
                }
            };
            sample_legacy_segment_layout(
                segment_idx,
                &untracked_blocks,
                reader,
                read_settings,
                storage_format,
                &source_schema,
                layout_policy,
                max_threads,
                &mut planner,
                &mut presampled_map,
                &mut presampled_bytes,
            )
            .await?;
        }

        let Some(layout) = planner.build() else {
            if block_filter.is_some() && matched_selection {
                break;
            }
            continue;
        };
        segment_layouts.insert(segment_idx, Arc::new(layout));

        selected_blocks += segment_selected.len();
        for (block_idx, bm) in segment_selected {
            part_infos.push(VirtualColumnRefreshPartInfo::create(
                BlockMetaIndex {
                    segment_idx,
                    block_idx,
                },
                bm,
            ));
        }

        if block_filter.is_some() || (user_limit > 0 && selected_blocks >= user_limit) {
            break;
        }
    }

    if let (Some(sel), false) = (selection.as_ref(), matched_selection) {
        return Err(unmatched_selection_error(sel));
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
    }))
}

#[allow(clippy::too_many_arguments)]
fn admit_sampled_block(
    location: String,
    block: DataBlock,
    source_schema: &TableSchemaRef,
    layout_policy: VirtualColumnLayoutPolicy,
    planner: &mut VirtualColumnLayoutPlanner,
    sampled_rows: &mut u64,
    presampled_map: &mut HashMap<String, DataBlock>,
    presampled_bytes: &mut usize,
    max_presampled_bytes: usize,
) -> Result<bool> {
    let mut path_builder =
        JsonPathStatisticsBuilder::try_create(source_schema.clone(), layout_policy)?;
    path_builder.add_block(&block)?;
    let rows = block.num_rows() as u64;
    *sampled_rows += rows;
    let stats = path_builder.finalize();
    let has_paths = !stats.is_empty();
    planner.add_draft_statistics(&stats, rows);
    let mem = block.memory_size();
    if has_paths && presampled_bytes.saturating_add(mem) <= max_presampled_bytes {
        *presampled_bytes += mem;
        presampled_map.insert(location, block);
    }
    Ok(has_paths)
}

/// Streams concurrent compressed reads (`workers` in flight), then decodes and
/// admits at most ONE `DataBlock` at a time in deterministic sample order so
/// buffered futures never retain decoded blocks beyond `MAX_PRESAMPLED_BYTES`.
#[allow(clippy::too_many_arguments)]
async fn consume_compressed_samples<T, R, Fut>(
    targets: Vec<T>,
    workers: usize,
    stop_on_first_path: bool,
    fetch_compressed: impl FnMut(T) -> Fut,
    mut decode_one: impl FnMut(R) -> Result<(String, DataBlock)>,
    source_schema: &TableSchemaRef,
    layout_policy: VirtualColumnLayoutPolicy,
    planner: &mut VirtualColumnLayoutPlanner,
    sampled_rows: &mut u64,
    presampled_map: &mut HashMap<String, DataBlock>,
    presampled_bytes: &mut usize,
    max_presampled_bytes: usize,
) -> Result<usize>
where
    Fut: std::future::Future<Output = Result<R>>,
{
    let concurrency = workers.min(targets.len()).max(1);
    let mut stream =
        futures_util::stream::iter(targets.into_iter().map(fetch_compressed)).buffered(concurrency);
    let mut inspected = 0usize;

    while let Some(raw) = stream.next().await {
        let (loc, block) = decode_one(raw?)?;
        inspected += 1;
        let has_paths = admit_sampled_block(
            loc,
            block,
            source_schema,
            layout_policy,
            planner,
            sampled_rows,
            presampled_map,
            presampled_bytes,
            max_presampled_bytes,
        )?;
        if stop_on_first_path && has_paths {
            break;
        }
    }
    Ok(inspected)
}

#[allow(clippy::too_many_arguments)]
#[async_backtrace::framed]
async fn sample_legacy_segment_layout(
    segment_idx: usize,
    untracked_blocks: &[Arc<BlockMeta>],
    reader: Arc<BlockReader>,
    read_settings: ReadSettings,
    storage_format: FuseStorageFormat,
    source_schema: &TableSchemaRef,
    layout_policy: VirtualColumnLayoutPolicy,
    max_threads: usize,
    planner: &mut VirtualColumnLayoutPlanner,
    presampled_map: &mut HashMap<String, DataBlock>,
    presampled_bytes: &mut usize,
) -> Result<()> {
    let sample_indices =
        equidistant_sample_indices(untracked_blocks.len(), LEGACY_LAYOUT_SAMPLE_BLOCKS);
    let sample_targets: Vec<Arc<BlockMeta>> = sample_indices
        .iter()
        .map(|&idx| untracked_blocks[idx].clone())
        .collect();
    let mut sampled_rows = 0u64;

    let mut inspected = consume_compressed_samples(
        sample_targets,
        max_threads,
        false,
        |bm| {
            let reader = reader.clone();
            async move {
                let read_res = reader
                    .read_files_by_merge_io(&read_settings, &bm.data_files(), &None)
                    .await?;
                Result::<_>::Ok((bm, read_res))
            }
        },
        |(bm, read_res)| {
            let block = reader.deserialize_files(
                bm.row_count as usize,
                &bm.data_files(),
                read_res.columns_chunks()?,
                &storage_format,
            )?;
            Ok((bm.location.0.clone(), block))
        },
        source_schema,
        layout_policy,
        planner,
        &mut sampled_rows,
        presampled_map,
        presampled_bytes,
        MAX_PRESAMPLED_BYTES,
    )
    .await?;

    // If the equidistant sample observed zero paths across a >8-block segment,
    // inspect the remaining untracked blocks before concluding the segment is
    // pathless, stopping immediately at the first discovered path.
    if !planner.has_observed_paths() && sample_indices.len() < untracked_blocks.len() {
        let mut next_sample = 0usize;
        let mut remaining_targets =
            Vec::with_capacity(untracked_blocks.len() - sample_indices.len());
        for (idx, bm) in untracked_blocks.iter().enumerate() {
            if next_sample < sample_indices.len() && sample_indices[next_sample] == idx {
                next_sample += 1;
            } else {
                remaining_targets.push(bm.clone());
            }
        }
        inspected += consume_compressed_samples(
            remaining_targets,
            max_threads,
            true,
            |bm| {
                let reader = reader.clone();
                async move {
                    let read_res = reader
                        .read_files_by_merge_io(&read_settings, &bm.data_files(), &None)
                        .await?;
                    Result::<_>::Ok((bm, read_res))
                }
            },
            |(bm, read_res)| {
                let block = reader.deserialize_files(
                    bm.row_count as usize,
                    &bm.data_files(),
                    read_res.columns_chunks()?,
                    &storage_format,
                )?;
                Ok((bm.location.0.clone(), block))
            },
            source_schema,
            layout_policy,
            planner,
            &mut sampled_rows,
            presampled_map,
            presampled_bytes,
            MAX_PRESAMPLED_BYTES,
        )
        .await?;
    }

    debug!(
        "Virtual column refresh sampled {} blocks ({} rows) for segment {}",
        inspected, sampled_rows, segment_idx
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ComputedExpr;
    use databend_common_expression::TableField;
    use databend_storages_common_table_meta::meta::Compression;
    use databend_storages_common_table_meta::meta::VirtualBlockMeta;

    use super::*;

    fn test_block_meta(virtual_block_meta: Option<VirtualBlockMeta>) -> BlockMeta {
        BlockMeta::new(
            10,
            1,
            1,
            HashMap::new(),
            HashMap::new(),
            None,
            ("1/b/block.parquet".to_string(), 0),
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            virtual_block_meta,
            Compression::Lz4,
            None,
        )
    }

    #[test]
    fn test_virtual_column_source_fields_filters_only_physical_variants() {
        let virtual_variant = TableField::new("v_virt", TableDataType::Variant)
            .with_computed_expr(Some(ComputedExpr::Virtual("v1['a']".to_string())));
        let schema = Arc::new(TableSchema::new(vec![
            TableField::new("id", TableDataType::String),
            TableField::new("v1", TableDataType::Variant),
            TableField::new(
                "v2",
                TableDataType::Nullable(Box::new(TableDataType::Variant)),
            ),
            virtual_variant,
        ]));

        let (src_schema, indices) = virtual_column_source_fields(&schema);
        assert_eq!(indices, vec![1, 2]);
        let names: Vec<_> = src_schema
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(names, vec!["v1", "v2"]);
    }

    #[test]
    fn test_needs_sidecar_refresh_and_part_info() {
        let missing = test_block_meta(None);
        assert!(needs_sidecar_refresh(&missing, false));

        let empty_v2 = test_block_meta(Some(VirtualBlockMeta {
            virtual_column_metas: HashMap::new(),
            virtual_column_size: 0,
            virtual_location: ("1/_vb_v2/block.parquet".to_string(), 0),
            virtual_columns_complete: true,
        }));
        assert!(needs_sidecar_refresh(&empty_v2, false));

        let legacy_v1 = test_block_meta(Some(VirtualBlockMeta {
            virtual_column_metas: HashMap::new(),
            virtual_column_size: 128,
            virtual_location: ("1/_vb/block.parquet".to_string(), 0),
            virtual_columns_complete: true,
        }));
        assert!(needs_sidecar_refresh(&legacy_v1, false));

        let fresh_v2 = test_block_meta(Some(VirtualBlockMeta {
            virtual_column_metas: HashMap::new(),
            virtual_column_size: 128,
            virtual_location: ("1/_vb_v2/block.parquet".to_string(), 0),
            virtual_columns_complete: true,
        }));
        assert!(!needs_sidecar_refresh(&fresh_v2, false));
        assert!(needs_sidecar_refresh(&fresh_v2, true));

        let p1 = VirtualColumnRefreshPartInfo::create(
            BlockMetaIndex {
                segment_idx: 2,
                block_idx: 5,
            },
            Arc::new(fresh_v2.clone()),
        );
        let p2 = VirtualColumnRefreshPartInfo::create(
            BlockMetaIndex {
                segment_idx: 2,
                block_idx: 5,
            },
            Arc::new(fresh_v2),
        );
        assert!(p1.part_type() == PartInfoType::BlockLevel);
        assert_eq!(p1.hash(), p2.hash());
        assert!(p1.equals(&p2));
        let downcast = VirtualColumnRefreshPartInfo::from_part(&p1).unwrap();
        assert_eq!(downcast.index.segment_idx, 2);
        assert_eq!(downcast.index.block_idx, 5);
    }

    #[test]
    fn test_equidistant_sampling_metadata_threshold_and_segment_limit() {
        use databend_storages_common_table_meta::meta::VirtualColumnPathStatistics;

        assert!(equidistant_sample_indices(0, 8).is_empty());
        assert_eq!(equidistant_sample_indices(1, 8), vec![0]);
        assert_eq!(equidistant_sample_indices(5, 8), vec![0, 1, 2, 3, 4]);
        assert_eq!(equidistant_sample_indices(8, 8), vec![
            0, 1, 2, 3, 4, 5, 6, 7
        ]);
        for total in [9usize, 78, 838] {
            let idx = equidistant_sample_indices(total, 8);
            assert_eq!(idx.len(), 8);
            assert_eq!(idx[0], 0);
            assert!(*idx.last().unwrap() < total);
            assert!(idx.windows(2).all(|w| w[0] < w[1]));
        }

        // Segment-granular LIMIT never starves the first segment even if larger than user_limit,
        // and stops before a subsequent segment that would push total blocks past user_limit.
        assert!(!exceeds_segment_limit(0, 100, 50));
        assert!(!exceeds_segment_limit(5, 0, 12));
        assert!(!exceeds_segment_limit(5, 3, 2));
        assert!(exceeds_segment_limit(5, 3, 3));

        // Metadata threshold: < min(N, 8) blocks with virtual metadata triggers legacy sampling.
        let bare = Arc::new(test_block_meta(None));
        let mut empty_stats_bm = test_block_meta(None);
        empty_stats_bm.virtual_path_statistics = Some(HashMap::new());
        let with_v2 = Arc::new(test_block_meta(Some(VirtualBlockMeta {
            virtual_column_metas: HashMap::new(),
            virtual_column_size: 64,
            virtual_location: ("1/_vb_v2/b.parquet".to_string(), 0),
            virtual_columns_complete: true,
        })));
        let mut with_stats_bm = test_block_meta(None);
        with_stats_bm.virtual_path_statistics =
            Some(HashMap::from([(0, VirtualColumnPathStatistics {
                path_statistics_complete: true,
                path_counts: vec![(0, 5)],
            })]));
        let with_stats = Arc::new(with_stats_bm);

        assert!(!needs_legacy_segment_sampling(&[]));
        assert!(needs_legacy_segment_sampling(&[
            bare.clone(),
            Arc::new(empty_stats_bm)
        ]));
        assert!(!needs_legacy_segment_sampling(&[
            with_v2.clone(),
            with_stats.clone()
        ]));
        let mut ten_blocks: Vec<Arc<BlockMeta>> = (0..7).map(|_| with_stats.clone()).collect();
        ten_blocks.extend((0..3).map(|_| bare.clone()));
        assert!(
            needs_legacy_segment_sampling(&ten_blocks),
            "7 < min(10, 8) must still sample"
        );
        ten_blocks[7] = with_v2;
        assert!(
            !needs_legacy_segment_sampling(&ten_blocks),
            "8 >= min(10, 8) uses O(1) metadata layout"
        );
    }

    #[test]
    fn test_refresh_part_info_flight_serde_roundtrip() {
        let bm = Arc::new(test_block_meta(None));
        let parts = Partitions::create(PartitionsShuffleKind::Mod, vec![
            VirtualColumnRefreshPartInfo::create(
                BlockMetaIndex {
                    segment_idx: 3,
                    block_idx: 11,
                },
                bm,
            ),
        ]);
        let wire = serde_json::to_vec(&parts).unwrap();
        let decoded: Partitions = serde_json::from_slice(&wire).unwrap();
        assert_eq!(decoded.len(), 1);
        let info = VirtualColumnRefreshPartInfo::from_part(&decoded.partitions[0]).unwrap();
        assert_eq!(info.index, BlockMetaIndex {
            segment_idx: 3,
            block_idx: 11,
        });
        assert_eq!(info.block_meta.location.0, "1/b/block.parquet");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_prefetch_window_split_block_limit_streaming_cap_and_mixed_segment() -> Result<()>
    {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        use databend_common_expression::FromData;
        use databend_common_expression::types::VariantType;
        use databend_storages_common_table_meta::meta::ColumnGroupFileMeta;
        use databend_storages_common_table_meta::meta::VirtualColumnPathStatistics;
        use databend_storages_common_table_meta::meta::VirtualSegmentColumnPath;
        use databend_storages_common_table_meta::meta::VirtualSegmentPath;
        use databend_storages_common_table_meta::meta::VirtualSegmentSchema;

        // 1. Loophole 6: LIMIT 1 uses window=1 and never polls an unreadable trailing segment.
        assert_eq!(segment_prefetch_window(1, false, 16), 1);
        assert_eq!(segment_prefetch_window(8, false, 16), 1);
        assert_eq!(segment_prefetch_window(9, false, 16), 2);
        assert_eq!(segment_prefetch_window(0, false, 16), 16);

        let trailing_polls = Arc::new(AtomicUsize::new(0));
        let polls_clone = trailing_polls.clone();
        let mut seg_stream = futures_util::stream::iter((0..3usize).map(move |seg_idx| {
            let polls = polls_clone.clone();
            async move {
                if seg_idx > 0 {
                    polls.fetch_add(1, Ordering::SeqCst);
                    return Err::<usize, ErrorCode>(ErrorCode::StorageOther(
                        "unreadable trailing segment",
                    ));
                }
                Ok(1usize)
            }
        }))
        .buffered(segment_prefetch_window(1, false, 16));

        let first_selected = seg_stream.next().await.unwrap()?;
        assert_eq!(first_selected, 1);
        drop(seg_stream);
        assert_eq!(
            trailing_polls.load(Ordering::SeqCst),
            0,
            "LIMIT 1 must stop before polling segment beyond window"
        );

        // 2. Loophole 7: segment budget check precedes ensure_legacy_block validation.
        let mut split_bm = test_block_meta(None);
        split_bm.column_groups = vec![ColumnGroupFileMeta {
            location: ("1/_cg/g1.parquet".to_string(), 0),
            file_size: 16,
            leaf_column_metas: HashMap::new(),
            bloom: None,
            compression: Compression::Lz4,
        }];
        assert!(
            ensure_legacy_block(&split_bm, "virtual column refresh").is_err(),
            "explicitly selected split block must still error"
        );
        assert!(
            exceeds_segment_limit(2, 1, 2),
            "LIMIT 2 with 1 selected block skips a 2-block trailing segment before validation"
        );

        // 3. Loophole 8: unmatched selection error formatting for both segment and block filters.
        let blk_err = unmatched_selection_error(&RefreshSelection::BlockLocation(
            "1/b/stale.parquet".to_string(),
        ));
        assert!(
            blk_err
                .message()
                .contains("block_location '1/b/stale.parquet' not found")
        );
        let seg_err = unmatched_selection_error(&RefreshSelection::SegmentLocation(
            "1/_sg/stale.json".to_string(),
        ));
        assert!(
            seg_err
                .message()
                .contains("segment_location '1/_sg/stale.json' not found")
        );

        // 4. Concurrent compressed reads with 8 workers + delayed first read:
        //    buffered futures hold only compressed payloads; decoding happens one
        //    block at a time right before admission so live decoded bytes stay
        //    bounded by `cache_cap + 1 block` even when read #0 finishes last.
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Variant,
        )]));
        let col_id = schema.fields[0].column_id;
        let policy = VirtualColumnLayoutPolicy {
            max_direct_columns: 1,
            max_path_statistics: 16,
        };
        let mut streaming_planner = VirtualColumnLayoutPlanner::create(policy);
        let big_val = format!(r#"{{"a":"{}"}}"#, "z".repeat(64 * 1024))
            .parse::<jsonb::OwnedJsonb>()
            .unwrap()
            .to_vec();
        let single_block =
            DataBlock::new_from_columns(vec![VariantType::from_data(vec![big_val.clone()])]);
        let one_mem = single_block.memory_size();
        let cap = one_mem * 2 + 16; // room for at most 2 decoded blocks in cache

        #[derive(Debug)]
        struct DecodedBlockDropGuard {
            live: Arc<AtomicUsize>,
            bytes: usize,
        }
        impl Drop for DecodedBlockDropGuard {
            fn drop(&mut self) {
                self.live.fetch_sub(self.bytes, Ordering::SeqCst);
            }
        }
        databend_common_expression::local_block_meta_serde!(DecodedBlockDropGuard);
        #[typetag::serde(name = "test_decoded_block_drop_guard")]
        impl databend_common_expression::BlockMetaInfo for DecodedBlockDropGuard {}

        let live_decoded_bytes = Arc::new(AtomicUsize::new(0));
        let peak_decoded_bytes = Arc::new(AtomicUsize::new(0));
        let trailing_finished = Arc::new(AtomicUsize::new(0));
        let all_trailing_done = Arc::new(tokio::sync::Notify::new());

        let mut presampled_map = HashMap::new();
        let mut presampled_bytes = 0usize;
        let mut sampled_rows = 0u64;

        let inspected = consume_compressed_samples(
            (0..8usize).collect(),
            8,
            false,
            |i| {
                let done_counter = trailing_finished.clone();
                let notify = all_trailing_done.clone();
                let payload = big_val.clone();
                async move {
                    if i == 0 {
                        // Delay read #0 until all 7 concurrent worker reads have completed.
                        while done_counter.load(Ordering::SeqCst) < 7 {
                            notify.notified().await;
                        }
                    } else if done_counter.fetch_add(1, Ordering::SeqCst) + 1 == 7 {
                        notify.notify_one();
                    }
                    // Only compressed bytes (represented by raw payload) sit in Buffered(8).
                    Ok((format!("1/b/s{i}.parquet"), payload))
                }
            },
            |(loc, payload)| {
                let base_blk =
                    DataBlock::new_from_columns(vec![VariantType::from_data(vec![payload])]);
                let mem = base_blk.memory_size();
                let rows = base_blk.num_rows();
                let now = live_decoded_bytes.fetch_add(mem, Ordering::SeqCst) + mem;
                peak_decoded_bytes.fetch_max(now, Ordering::SeqCst);
                let tracked_blk = DataBlock::new_with_meta(
                    base_blk.take_columns(),
                    rows,
                    Some(Box::new(DecodedBlockDropGuard {
                        live: live_decoded_bytes.clone(),
                        bytes: mem,
                    })),
                );
                Ok((loc, tracked_blk))
            },
            &schema,
            policy,
            &mut streaming_planner,
            &mut sampled_rows,
            &mut presampled_map,
            &mut presampled_bytes,
            cap,
        )
        .await?;
        assert_eq!(inspected, 8);
        assert_eq!(trailing_finished.load(Ordering::SeqCst), 7);
        assert_eq!(sampled_rows, 8);
        assert_eq!(presampled_map.len(), 2);
        assert_eq!(
            live_decoded_bytes.load(Ordering::SeqCst),
            2 * one_mem,
            "6 rejected samples must already be dropped; only 2 cached blocks remain live"
        );
        let observed_peak = peak_decoded_bytes.load(Ordering::SeqCst);
        assert!(
            observed_peak <= cap + one_mem,
            "peak live decoded bytes {observed_peak} exceeded cache cap {cap} + one block {one_mem}"
        );
        drop(presampled_map);
        assert_eq!(live_decoded_bytes.load(Ordering::SeqCst), 0);

        // 5. Loophole 11: mixed segment samples only untracked blocks so persisted counts
        //    are never double-counted.
        //    Block 0 (persisted): a=6, b=10 (10 rows). Block 1 (untracked): a=5 (10 rows).
        //    True totals: a=11 > b=10 (winner = "a"). Double-counting Block 0 would yield b=20 > a=17!
        let vschema = VirtualSegmentSchema {
            column_paths: vec![VirtualSegmentColumnPath {
                source_column_id: col_id,
                paths: vec![
                    VirtualSegmentPath {
                        path: "a".to_string(),
                        column_id: 100,
                    },
                    VirtualSegmentPath {
                        path: "b".to_string(),
                        column_id: 101,
                    },
                ],
            }],
        };
        let mut persisted_bm = test_block_meta(None);
        persisted_bm.row_count = 10;
        persisted_bm.location = ("1/b/persisted.parquet".to_string(), 0);
        persisted_bm.virtual_path_statistics =
            Some(HashMap::from([(col_id, VirtualColumnPathStatistics {
                path_statistics_complete: true,
                path_counts: vec![(100, 6), (101, 10)],
            })]));
        let mut untracked_bm = test_block_meta(None);
        untracked_bm.row_count = 10;
        untracked_bm.location = ("1/b/untracked.parquet".to_string(), 0);

        let mixed_blocks = vec![Arc::new(persisted_bm), Arc::new(untracked_bm)];
        assert!(needs_legacy_segment_sampling(&mixed_blocks));
        let untracked_only: Vec<_> = mixed_blocks
            .iter()
            .filter(|bm| !has_persisted_virtual_metadata(bm))
            .collect();
        assert_eq!(untracked_only.len(), 1);
        assert_eq!(untracked_only[0].location.0, "1/b/untracked.parquet");

        let mut planner = VirtualColumnLayoutPlanner::create(policy);
        planner.add_blocks(Some(&vschema), mixed_blocks.iter().map(AsRef::as_ref));
        let mut sample_pb = JsonPathStatisticsBuilder::try_create(schema.clone(), policy)?;
        let jb = |s: &str| s.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let mut b1_rows: Vec<Vec<u8>> = (0..5).map(|_| jb(r#"{"a":1}"#)).collect();
        b1_rows.extend((0..5).map(|_| jb("{}")));
        sample_pb.add_block(&DataBlock::new_from_columns(vec![VariantType::from_data(
            b1_rows,
        )]))?;
        planner.add_draft_statistics(&sample_pb.finalize(), 10);
        let layout = planner.build().unwrap();
        assert_eq!(layout.direct_paths.len(), 1);
        assert_eq!(layout.direct_paths[0].path, "a");

        // 6. Loophole 4: opposite async completion order produces identical direct paths
        //    even under a 1-path statistics cap.
        let one_cap_policy = VirtualColumnLayoutPolicy {
            max_direct_columns: 1,
            max_path_statistics: 1,
        };
        let mut layouts_by_order = Vec::new();
        for delay_first in [false, true] {
            let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
            let mut gate_tx = Some(gate_tx);
            let mut gate_rx = Some(gate_rx);
            let s0 = DataBlock::new_from_columns(vec![VariantType::from_data(vec![jb(
                r#"{"alpha":1}"#,
            )])]);
            let s1 = DataBlock::new_from_columns(vec![VariantType::from_data(vec![
                jb(r#"{"beta":1}"#),
                jb(r#"{"beta":2}"#),
            ])]);
            let items = vec![
                ("1/b/0.parquet".to_string(), s0),
                ("1/b/1.parquet".to_string(), s1),
            ];
            let mut ordered_stream = futures_util::stream::iter(items.into_iter().enumerate().map(
                |(idx, (loc, blk))| {
                    let wait = if (idx == 0) == delay_first {
                        gate_rx.take()
                    } else {
                        None
                    };
                    let notify = if (idx == 0) != delay_first {
                        gate_tx.take()
                    } else {
                        None
                    };
                    async move {
                        if let Some(rx) = wait {
                            let _ = rx.await;
                        }
                        if let Some(tx) = notify {
                            let _ = tx.send(());
                        }
                        (loc, blk)
                    }
                },
            ))
            .buffered(2);

            let mut p = VirtualColumnLayoutPlanner::create(one_cap_policy);
            let mut rows = 0u64;
            let mut cache = HashMap::new();
            let mut bytes = 0usize;
            while let Some((loc, blk)) = ordered_stream.next().await {
                admit_sampled_block(
                    loc,
                    blk,
                    &schema,
                    one_cap_policy,
                    &mut p,
                    &mut rows,
                    &mut cache,
                    &mut bytes,
                    MAX_PRESAMPLED_BYTES,
                )?;
            }
            layouts_by_order.push(p.build().unwrap());
        }
        assert_eq!(layouts_by_order[0], layouts_by_order[1]);
        assert_eq!(layouts_by_order[0].direct_paths[0].path, "beta");

        // 7. Loophole 5: lazy segment iterator clones locations only for the active prefetch window.
        let cloned_locs = Arc::new(AtomicUsize::new(0));
        let locs: Vec<(String, u64)> = (0..1000).map(|i| (format!("1/_sg/{i}.json"), 2)).collect();
        let clones_ref = cloned_locs.clone();
        let window = segment_prefetch_window(1, false, 16);
        let mut lazy_seg_stream =
            futures_util::stream::iter(locs.iter().enumerate().map(move |(idx, loc_ver)| {
                clones_ref.fetch_add(1, Ordering::SeqCst);
                let cloned = loc_ver.clone();
                async move { (idx, cloned) }
            }))
            .buffered(window);
        let first = lazy_seg_stream.next().await.unwrap();
        assert_eq!(first.0, 0);
        drop(lazy_seg_stream);
        assert!(
            cloned_locs.load(Ordering::SeqCst) <= window + 1,
            "LIMIT 1 cloned {} segment locations instead of <= {}",
            cloned_locs.load(Ordering::SeqCst),
            window + 1
        );
        Ok(())
    }
}
