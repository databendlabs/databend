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

databend_common_tracing::register_module_tag!("[FUSE-MUTATION]");

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::plan::ClusterLevelLogStats;
use databend_common_catalog::plan::RetainedBlockMeta;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoPtr;
use databend_common_expression::BlockThresholds;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::Expr;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_pipeline_transforms::processors::AsyncAccumulatingTransform;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::parse_cluster_keys;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::SegmentStatistics;
use databend_storages_common_table_meta::meta::AdditionalStatsMeta;
use databend_storages_common_table_meta::meta::BlockHLL;
use databend_storages_common_table_meta::meta::BlockHLLState;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::BlockTopN;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::RawBlockHLL;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::Versioned;
use databend_storages_common_table_meta::meta::VirtualSegmentSchema;
use databend_storages_common_table_meta::meta::column_oriented_segment::VirtualBlockInput;
use databend_storages_common_table_meta::meta::decode_column_hll;
use databend_storages_common_table_meta::meta::encode_column_hll;
use databend_storages_common_table_meta::meta::merge_column_hll_mut;
use databend_storages_common_table_meta::meta::merge_column_top_n_mut;
use itertools::Itertools;
use log::debug;
use log::info;
use log::warn;
use opendal::Operator;

use crate::FuseTable;
use crate::io::CachedMetaWriter;
use crate::io::SegmentsIO;
use crate::io::TableFileOwner;
use crate::io::TableMetaLocationGenerator;
use crate::io::build_virtual_segment_schema;
use crate::io::read::read_segment_stats;
use crate::operations::common::CommitMeta;
use crate::operations::common::ConflictResolveContext;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::operations::common::RefreshSegmentChange;
use crate::operations::common::RewrittenColumnGroup;
use crate::operations::common::SnapshotChanges;
use crate::operations::common::SnapshotMerged;
use crate::operations::mutation::BlockIndex;
use crate::operations::mutation::SegmentIndex;
use crate::statistics::ColumnDefaults;
use crate::statistics::cluster_stats_from_col_stats;
use crate::statistics::prepare_cluster_key_exprs;
use crate::statistics::reducers::merge_statistics_mut;
use crate::statistics::reducers::reduce_block_metas;
use crate::statistics::same_partition;
use crate::statistics::sort_by_cluster_stats;

/// Metadata carried with one block until its output segment is written.
struct PendingSegmentBlock {
    block_meta: Arc<BlockMeta>,
    hll: Option<RawBlockHLL>,
    top_n: Option<BlockTopN>,
    virtual_input: VirtualBlockInput,
    merge_existing_hll: bool,
}

impl PendingSegmentBlock {
    fn inherit_existing_on_refresh(
        &mut self,
        kind: MutationKind,
        existing: Option<&PendingSegmentBlock>,
        old_virtual_schema: &Option<Arc<VirtualSegmentSchema>>,
    ) {
        if !matches!(kind, MutationKind::Refresh) {
            return;
        }
        if let Some(existing) = existing {
            if self.hll.is_none() {
                self.hll = existing.hll.clone();
            }
            if self.top_n.is_none() {
                self.top_n = existing.top_n.clone();
            }
        }
        if matches!(self.virtual_input, VirtualBlockInput::None)
            && self.block_meta.virtual_block_meta.is_some()
        {
            // Index refresh preserves persisted virtual metadata. Do not
            // override the draft generated by virtual-column refresh.
            self.virtual_input = VirtualBlockInput::Existing {
                schema: old_virtual_schema.clone(),
            };
        }
    }

    /// Inherits per-column HLLs of unchanged columns from `existing` when an in-place
    /// replacement only recomputed HLLs for columns whose values actually changed.
    fn merge_existing_hll(&mut self, existing: Option<&PendingSegmentBlock>) -> Result<()> {
        let Some(existing_raw) = existing.and_then(|b| b.hll.as_ref()) else {
            return Ok(());
        };
        let Some(mut merged) = decode_column_hll(existing_raw)? else {
            return Ok(());
        };
        if let Some(new_raw) = self.hll.as_ref()
            && let Some(new_hll) = decode_column_hll(new_raw)?
        {
            merged.extend(new_hll);
        }
        self.hll = (!merged.is_empty())
            .then(|| encode_column_hll(&merged))
            .transpose()?;
        Ok(())
    }

    fn from_retained(
        block: RetainedBlockMeta,
        virtual_schemas: &[Option<Arc<VirtualSegmentSchema>>],
    ) -> Result<Self> {
        let schema = virtual_schemas
            .get(block.virtual_schema_index)
            .cloned()
            .ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "Retained block virtual schema index {} is outside its container",
                    block.virtual_schema_index
                ))
            })?;
        Ok(Self {
            block_meta: block.block_meta,
            hll: block.hll,
            top_n: block.top_n,
            virtual_input: VirtualBlockInput::Existing { schema },
            merge_existing_hll: false,
        })
    }

    /// Records the column group file a partial UPDATE or stored-column refresh wrote for this
    /// block. The per-block HLL and top-n of the rewritten columns describe their old values:
    /// the HLL takes the new ones, the top-n drops them, as an UPDATE that rewrites the whole
    /// block does. Rewriting a `VARIANT` or indexed column also drops stale virtual sidecars
    /// and affected table indexes on this block (while preserving them for columns carried over
    /// unchanged via `unchanged_column_ids`).
    fn append_rewritten_column_group(
        &mut self,
        column_group: RewrittenColumnGroup,
        table_schema: &TableSchema,
        table_indexes: &BTreeMap<String, TableIndex>,
    ) -> Result<()> {
        let RewrittenColumnGroup {
            group,
            col_stats,
            column_hlls,
            unchanged_column_ids,
        } = column_group;
        let rewritten = group
            .leaf_column_metas
            .keys()
            .copied()
            .collect::<HashSet<_>>();
        let unchanged: HashSet<ColumnId> = unchanged_column_ids.into_iter().collect();
        let changed_top_level_ids: HashSet<ColumnId> = table_schema
            .fields()
            .iter()
            .filter(|field| {
                !unchanged.contains(&field.column_id())
                    && field
                        .leaf_column_ids()
                        .iter()
                        .any(|leaf_id| rewritten.contains(leaf_id))
            })
            .map(|field| field.column_id())
            .collect();
        let invalidates_virtual_sidecar = (self.block_meta.virtual_block_meta.is_some()
            || self.block_meta.virtual_path_statistics.is_some())
            && table_schema.fields().iter().any(|field| {
                field.data_type().remove_nullable() == TableDataType::Variant
                    && changed_top_level_ids.contains(&field.column_id())
            });
        let block_meta = Arc::make_mut(&mut self.block_meta);
        block_meta.append_rewritten_column_group(group, col_stats)?;
        if invalidates_virtual_sidecar {
            block_meta.virtual_block_meta = None;
            block_meta.virtual_path_statistics = None;
            self.virtual_input = VirtualBlockInput::None;
        }
        invalidate_affected_table_indexes(block_meta, table_indexes, &changed_top_level_ids);

        let mut hll = self
            .hll
            .as_ref()
            .map(decode_column_hll)
            .transpose()?
            .flatten()
            .unwrap_or_default();
        hll.retain(|id, _| !rewritten.contains(id));
        match column_hlls {
            Some(BlockHLLState::Deserialized(new)) => hll.extend(new),
            Some(BlockHLLState::Serialized(new)) => {
                hll.extend(decode_column_hll(&new)?.unwrap_or_default())
            }
            None => {}
        }
        self.hll = (!hll.is_empty())
            .then(|| encode_column_hll(&hll))
            .transpose()?;
        if let Some(top_n) = &mut self.top_n {
            top_n.retain(|id, _| !rewritten.contains(id));
        }
        Ok(())
    }
}

pub struct TableMutationAggregator {
    ctx: Arc<dyn TableContext>,
    table_id: u64,

    base_segments: Vec<Location>,
    merged_blocks: Vec<Arc<ExtendedBlockMeta>>,
    retained_blocks: Vec<RetainedBlockMeta>,
    retained_virtual_schemas: Vec<Option<Arc<VirtualSegmentSchema>>>,
    output_level_stats: BTreeMap<Option<i32>, ClusterLevelLogStats>,

    mutations: HashMap<SegmentIndex, BlockMutations>,
    extended_mutations: HashMap<SegmentIndex, ExtendedBlockMutations>,
    appended_segments: Vec<Location>,
    appended_statistics: Statistics,
    removed_segment_indexes: Vec<SegmentIndex>,
    removed_statistics: Statistics,
    hll: BlockHLL,
    top_n: BlockTopN,
    logical_updated_rows: u64,
    logical_deleted_rows: u64,
    write_segment_ctx: WriteSegmentCtx,

    processed_log_entries: usize,
}

// takes in table mutation logs and aggregates them (former mutation_transform)
#[async_trait::async_trait]
impl AsyncAccumulatingTransform for TableMutationAggregator {
    const NAME: &'static str = "MutationAggregator";
    const SYNC_TRANSFORM: bool = true;

    fn transform_sync(&mut self, data: DataBlock) -> Result<Option<DataBlock>> {
        let mutation_logs = MutationLogs::try_from(data)?;
        self.logical_updated_rows += mutation_logs.logical_updated_rows;
        self.logical_deleted_rows += mutation_logs.logical_deleted_rows;
        self.processed_log_entries += mutation_logs.entries.len();
        for entry in mutation_logs.entries {
            self.accumulate_log_entry(entry)?;
        }
        Ok(None)
    }

    #[async_backtrace::framed]
    async fn transform(&mut self, data: DataBlock) -> Result<Option<DataBlock>> {
        self.transform_sync(data)
    }

    #[async_backtrace::framed]
    async fn on_finish(&mut self, _output: bool) -> Result<Option<DataBlock>> {
        info!(
            event = "mutation.aggregated",
            operation = self.write_segment_ctx.kind.to_string().to_ascii_lowercase().as_str(),
            table_id = self.table_id,
            entry_count = self.processed_log_entries;
            "Mutation logs aggregated"
        );
        self.generate_append_segments().await?;
        let operation = match self.write_segment_ctx.kind {
            MutationKind::Insert => Some("insert"),
            MutationKind::Recluster => Some("recluster"),
            _ => None,
        };
        if let Some(operation) = operation
            && !self.output_level_stats.is_empty()
        {
            // Newly written blocks collected by this aggregator only; segment reuse is
            // not rewrite output. These statistics precede CommitSink and do not imply
            // a successful commit. Keep all levels together, even across multiple tasks.
            info!(
                event = "mutation.output_written",
                operation,
                table_id = self.table_id,
                output_levels :serde = self.output_level_stats.values().collect::<Vec<_>>();
                "Mutation output written"
            );
        }

        let mut new_segment_locs = Vec::new();
        new_segment_locs.extend(self.appended_segments.clone());

        let conflict_resolve_context = match self.write_segment_ctx.kind {
            MutationKind::Insert => ConflictResolveContext::AppendOnly((
                SnapshotMerged {
                    merged_segments: std::mem::take(&mut self.appended_segments),
                    merged_statistics: std::mem::take(&mut self.appended_statistics),
                },
                self.write_segment_ctx.schema.clone(),
            )),
            MutationKind::Recluster => {
                let mut new_segments = std::mem::take(&mut self.appended_segments);
                let new_segments_len = new_segments.len();
                let removed_segments_len = self.removed_segment_indexes.len();
                let replaced_segments_len = new_segments_len.min(removed_segments_len);
                let mut appended_segments = Vec::new();
                let mut replaced_segments = HashMap::with_capacity(replaced_segments_len);
                if new_segments_len > removed_segments_len {
                    // The remain new segments will be appended.
                    let appended = new_segments.split_off(removed_segments_len);
                    appended_segments.extend(appended.into_iter().rev());
                }

                for (i, location) in new_segments.into_iter().enumerate() {
                    // The old segments will be replaced with the news.
                    replaced_segments.insert(self.removed_segment_indexes[i], location);
                }

                ConflictResolveContext::ModifiedSegmentExistsInLatest(SnapshotChanges {
                    appended_segments,
                    removed_segment_indexes: self.removed_segment_indexes[replaced_segments_len..]
                        .to_vec(),
                    replaced_segments,
                    removed_statistics: self.removed_statistics.clone(),
                    merged_statistics: std::mem::take(&mut self.appended_statistics),
                })
            }
            _ => self.apply_mutation(&mut new_segment_locs).await?,
        };
        let meta = CommitMeta::new(
            conflict_resolve_context,
            new_segment_locs,
            self.table_id,
            self.logical_updated_rows,
            self.logical_deleted_rows,
            std::mem::take(&mut self.hll),
            std::mem::take(&mut self.top_n),
        );
        debug!("mutations {:?}", meta);
        let block_meta: BlockMetaInfoPtr = Box::new(meta);

        Ok(Some(DataBlock::empty_with_meta(block_meta)))
    }
}

impl TableMutationAggregator {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        table: &FuseTable,
        ctx: Arc<dyn TableContext>,
        base_segments: Vec<Location>,
        merged_blocks: Vec<Arc<ExtendedBlockMeta>>,
        removed_segment_indexes: Vec<usize>,
        removed_statistics: Statistics,
        kind: MutationKind,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Self {
        let cluster_key_exprs = table
            .resolve_cluster_keys()
            .map(|cluster_keys| {
                parse_cluster_keys(ctx.clone(), Arc::new(table.clone()), cluster_keys)
                    .map(|keys| keys.into_stats_keys())
            })
            .transpose()
            .expect("table cluster keys should be valid")
            .unwrap_or_default();
        let write_segment_ctx = WriteSegmentCtx {
            dal: table.get_operator(),
            location_gen: table.meta_location_generator().clone(),
            thresholds: table.get_block_thresholds(),
            cluster_key_info: table.cluster_key_info(),
            partition_key_count: table.partition_key_count(),
            partition_key_id: table.partition_key_id(),
            cluster_key_exprs: Arc::from(cluster_key_exprs),
            schema: table.schema(),
            indexes: Arc::new(table.get_table_info().meta.indexes.clone()),
            file_owner: table.file_owner(),
            kind,
            table_meta_timestamps,
            // The rewritten segments are not read again soon: look them up, do not cache them.
            cache_policy: CachePolicy::READ_ONLY.at_most(ctx.cache_policy()),
            column_defaults: Arc::new(ColumnDefaults::new(ctx.clone(), table.schema())),
        };
        TableMutationAggregator {
            ctx,
            mutations: HashMap::new(),
            extended_mutations: HashMap::new(),
            appended_segments: vec![],
            base_segments,
            merged_blocks,
            retained_blocks: Vec::new(),
            retained_virtual_schemas: Vec::new(),
            output_level_stats: BTreeMap::new(),
            appended_statistics: Statistics::default(),
            removed_segment_indexes,
            removed_statistics,
            hll: HashMap::new(),
            top_n: HashMap::new(),
            logical_updated_rows: 0,
            logical_deleted_rows: 0,
            write_segment_ctx,
            processed_log_entries: 0,
            table_id: table.get_id(),
        }
    }

    pub fn with_retained_blocks(
        mut self,
        blocks: Vec<RetainedBlockMeta>,
        virtual_schemas: Vec<Option<Arc<VirtualSegmentSchema>>>,
    ) -> Self {
        self.retained_blocks = blocks;
        self.retained_virtual_schemas = virtual_schemas;
        self
    }

    fn accumulate_top_n(&mut self, top_n: Option<BlockTopN>) -> Result<()> {
        if let Some(top_n) = top_n
            && !top_n.is_empty()
        {
            merge_column_top_n_mut(&mut self.top_n, top_n)?;
        }
        Ok(())
    }

    pub fn accumulate_log_entry(&mut self, log_entry: MutationLogEntry) -> Result<()> {
        match log_entry {
            MutationLogEntry::ReplacedBlock { index, block_meta } => {
                // UPDATE replacement blocks contain its after-images. MERGE/REPLACE
                // replacement blocks only preserve unmatched rows; their added
                // images arrive as AppendBlock entries.
                if matches!(self.write_segment_ctx.kind, MutationKind::Update) {
                    BlockHLLState::merge_column_hll(&mut self.hll, &block_meta.column_hlls);
                }
                match self.extended_mutations.entry(index.segment_idx) {
                    Entry::Occupied(mut v) => {
                        v.get_mut().push_replaced(index.block_idx, block_meta);
                    }
                    Entry::Vacant(v) => {
                        v.insert(ExtendedBlockMutations::new_replacement(
                            index.block_idx,
                            block_meta,
                        ));
                    }
                }
            }
            MutationLogEntry::ReplacedBlockPartialHll { index, block_meta } => {
                if matches!(
                    self.write_segment_ctx.kind,
                    MutationKind::Update | MutationKind::MergeInto
                ) {
                    BlockHLLState::merge_column_hll(&mut self.hll, &block_meta.column_hlls);
                }
                match self.extended_mutations.entry(index.segment_idx) {
                    Entry::Occupied(mut v) => {
                        v.get_mut()
                            .push_replaced_partial_hll(index.block_idx, block_meta);
                    }
                    Entry::Vacant(v) => {
                        v.insert(ExtendedBlockMutations::new_replacement_partial_hll(
                            index.block_idx,
                            block_meta,
                        ));
                    }
                }
            }
            MutationLogEntry::AppendBlock {
                block_meta,
                merge_hll,
            } => {
                // Count newly written blocks only, not preloaded remained_blocks.
                if matches!(self.write_segment_ctx.kind, MutationKind::Recluster) {
                    ClusterLevelLogStats::accumulate(
                        &mut self.output_level_stats,
                        &block_meta.block_meta,
                    );
                }
                // MERGE and REPLACE append logical INSERT/UPDATE after-images.
                if merge_hll
                    || matches!(
                        self.write_segment_ctx.kind,
                        MutationKind::MergeInto | MutationKind::Replace
                    )
                {
                    BlockHLLState::merge_column_hll(&mut self.hll, &block_meta.column_hlls);
                }
                self.accumulate_top_n(block_meta.column_top_n.clone())?;
                self.merged_blocks.push(block_meta);
            }
            MutationLogEntry::AppendColumnGroup {
                index,
                column_group,
            } => {
                BlockHLLState::merge_column_hll(&mut self.hll, &column_group.column_hlls);
                self.mutations
                    .entry(index.segment_idx)
                    .or_default()
                    .appended_column_groups
                    .push((index.block_idx, *column_group));
            }
            MutationLogEntry::DeletedBlock { index } => {
                self.extended_mutations
                    .entry(index.segment_idx)
                    .and_modify(|v| v.push_deleted(index.block_idx))
                    .or_insert(ExtendedBlockMutations::new_deletion(index.block_idx));
            }
            MutationLogEntry::DeletedSegment { deleted_segment } => {
                self.removed_segment_indexes.push(deleted_segment.index);
                // Not completed with defaults: that would read the segment again. A column
                // the summary lacks becomes unknown in the snapshot, until ANALYZE.
                merge_statistics_mut(
                    &mut self.removed_statistics,
                    &deleted_segment.summary,
                    self.write_segment_ctx.cluster_key_info.as_ref(),
                );
            }
            MutationLogEntry::AppendSegment {
                segment_location,
                format_version,
                summary,
                hll,
                top_n,
                level_stats,
            } => {
                if matches!(self.write_segment_ctx.kind, MutationKind::Insert) {
                    for stats in level_stats {
                        let total = self.output_level_stats.entry(stats.level).or_default();
                        total.level = stats.level;
                        total.block_count += stats.block_count;
                        total.row_count += stats.row_count;
                        total.block_size += stats.block_size;
                        total.file_size += stats.file_size;
                    }
                }
                merge_statistics_mut(
                    &mut self.appended_statistics,
                    &summary,
                    self.write_segment_ctx.cluster_key_info.as_ref(),
                );
                if matches!(self.write_segment_ctx.kind, MutationKind::Insert) && !hll.is_empty() {
                    merge_column_hll_mut(&mut self.hll, &hll);
                }
                self.accumulate_top_n(Some(top_n))?;

                self.appended_segments
                    .push((segment_location, format_version));
            }
            MutationLogEntry::CompactExtras { extras } => {
                let replaced_blocks = &mut self
                    .mutations
                    .entry(extras.segment_index)
                    .or_default()
                    .replaced_blocks;
                // Each extras entry owns its schema-index namespace. Resolve it
                // before blocks from different entries are mixed or sorted.
                for (idx, block) in extras.unchanged_blocks {
                    replaced_blocks.push((
                        idx,
                        PendingSegmentBlock::from_retained(block, &extras.virtual_schemas)?,
                    ));
                }

                self.removed_segment_indexes
                    .extend(extras.removed_segment_indexes);
                merge_statistics_mut(
                    &mut self.removed_statistics,
                    &extras.removed_segment_summary,
                    self.write_segment_ctx.cluster_key_info.as_ref(),
                );
            }
            MutationLogEntry::DoNothing => (),
        }
        Ok(())
    }

    async fn generate_append_segments(&mut self) -> Result<()> {
        if self.merged_blocks.is_empty() && self.retained_blocks.is_empty() {
            return Ok(());
        }

        let mut merged_blocks = self.accumulate_merged_blocks()?;

        if let Some(cluster_key_info) = self.write_segment_ctx.cluster_key_info.as_ref() {
            let id = cluster_key_info.cluster_key_id();
            // sort ascending.
            merged_blocks.sort_by(|a, b| {
                sort_by_cluster_stats(
                    a.block_meta.cluster_stats.as_ref(),
                    b.block_meta.cluster_stats.as_ref(),
                    id,
                )
            });
        }

        let mut partition_groups: Vec<Vec<PendingSegmentBlock>> = Vec::new();
        for block in merged_blocks {
            if partition_groups
                .last()
                .and_then(|group| group.last())
                .is_none_or(|previous| {
                    !same_partition(
                        previous.block_meta.partition_stats.as_ref(),
                        block.block_meta.partition_stats.as_ref(),
                        self.write_segment_ctx.partition_key_count,
                        self.write_segment_ctx.partition_key_id,
                    )
                })
            {
                partition_groups.push(Vec::new());
            }
            partition_groups.last_mut().unwrap().push(block);
        }

        let mut tasks = Vec::new();
        for partition_blocks in partition_groups {
            let segments_num = (partition_blocks.len()
                / self.write_segment_ctx.thresholds.block_per_segment)
                .max(1);
            let chunk_size = partition_blocks.len().div_ceil(segments_num);
            for chunk in &partition_blocks.into_iter().chunks(chunk_size) {
                let mut new_blocks = Vec::new();
                let mut new_hlls = Vec::new();
                let mut new_top_ns = Vec::new();
                let mut virtual_inputs = Vec::new();
                for block in chunk {
                    new_blocks.push(block.block_meta);
                    new_hlls.push(block.hll);
                    new_top_ns.push(block.top_n.unwrap_or_default());
                    virtual_inputs.push(block.virtual_input);
                }
                // Only compaction/reclustering output may be force-marked perfect to keep
                // those operations at a fixed point. REPLACE/MERGE append after-images
                // must retain the physical perfect-block count from reduce_block_metas.
                let force_all_blocks_perfect = matches!(
                    self.write_segment_ctx.kind,
                    MutationKind::Compact | MutationKind::Recluster
                ) && new_blocks.len() > 1;

                let ctx = self.write_segment_ctx.clone();
                tasks.push(async move {
                    // SegmentStatistics encoding and Zstd compression are CPU-heavy. Perform them
                    // in the bounded worker pool rather than serially before the first write.
                    let stats = generate_segment_stats(new_hlls, new_top_ns)?;
                    ctx.write_segment(new_blocks, stats, force_all_blocks_perfect, virtual_inputs)
                        .await
                });
            }
        }

        let max_threads = self.ctx.get_settings().get_max_threads()? as usize;
        let worker_count = max_threads.min(tasks.len());
        let new_segments = execute_futures_in_parallel(
            tasks,
            worker_count,
            worker_count,
            "fuse-write-segments-worker".to_owned(),
        )
        .await?
        .into_iter()
        .collect::<Result<Vec<_>>>()?;

        for (location, stats) in new_segments {
            merge_statistics_mut(
                &mut self.appended_statistics,
                &stats,
                self.write_segment_ctx.cluster_key_info.as_ref(),
            );
            self.appended_segments.push(location);
        }

        Ok(())
    }

    async fn apply_mutation(
        &mut self,
        new_segment_locs: &mut Vec<Location>,
    ) -> Result<ConflictResolveContext> {
        let start = Instant::now();
        let mut count = 0;

        self.accumulate_extended_mutations()?;

        let appended_segments = std::mem::take(&mut self.appended_segments);
        let appended_statistics = std::mem::take(&mut self.appended_statistics);

        let is_refresh = matches!(self.write_segment_ctx.kind, MutationKind::Refresh);
        let mut replaced_segments = HashMap::new();
        let mut refresh_replaced_segments = HashMap::new();
        let mut merged_statistics = Statistics::default();
        let chunk_size = self.ctx.get_settings().get_max_threads()? as usize;
        let segment_indices = self.mutations.keys().cloned().collect::<Vec<_>>();
        for chunk in segment_indices.chunks(chunk_size) {
            let results = self.partial_apply_mutation(chunk.to_vec()).await?;
            for result in results {
                if let Some((location, summary)) = result.new_segment_info {
                    // replace the old segment location with the new one.
                    let new_segment_loc = location;
                    new_segment_locs.push(new_segment_loc.clone());
                    if is_refresh && let Some(origin_summary) = &result.origin_summary {
                        refresh_replaced_segments.insert(
                            result.index,
                            RefreshSegmentChange::new(
                                new_segment_loc.clone(),
                                origin_summary,
                                &summary,
                            ),
                        );
                    }
                    merge_statistics_mut(
                        &mut merged_statistics,
                        &summary,
                        self.write_segment_ctx.cluster_key_info.as_ref(),
                    );
                    replaced_segments.insert(result.index, new_segment_loc);
                } else {
                    self.removed_segment_indexes.push(result.index);
                }

                if let Some(origin_summary) = result.origin_summary {
                    merge_statistics_mut(
                        &mut self.removed_statistics,
                        &origin_summary,
                        self.write_segment_ctx.cluster_key_info.as_ref(),
                    );
                }
            }

            // Refresh status
            {
                count += chunk.len();
                let status = format!(
                    "{}: generate new segment files:{}/{}, cost:{:?}",
                    self.write_segment_ctx.kind,
                    count,
                    segment_indices.len(),
                    start.elapsed()
                );
                self.ctx.set_status_info(&status);
            }
        }

        info!(
            table_id = self.table_id,
            removed_segment_indexes :? = self.removed_segment_indexes;
            "Mutation segment removals collected"
        );

        if is_refresh
            && appended_segments.is_empty()
            && self.removed_segment_indexes.is_empty()
            && refresh_replaced_segments.len() == replaced_segments.len()
        {
            return Ok(ConflictResolveContext::RefreshSegments(
                refresh_replaced_segments,
            ));
        }

        merge_statistics_mut(
            &mut merged_statistics,
            &appended_statistics,
            self.write_segment_ctx.cluster_key_info.as_ref(),
        );

        Ok(ConflictResolveContext::ModifiedSegmentExistsInLatest(
            SnapshotChanges {
                appended_segments,
                replaced_segments,
                removed_segment_indexes: std::mem::take(&mut self.removed_segment_indexes),
                merged_statistics,
                removed_statistics: std::mem::take(&mut self.removed_statistics),
            },
        ))
    }

    async fn partial_apply_mutation(
        &mut self,
        segment_indices: Vec<usize>,
    ) -> Result<Vec<SegmentLite>> {
        let mut tasks = Vec::with_capacity(segment_indices.len());
        for index in segment_indices {
            let segment_mutation = self.mutations.remove(&index).unwrap();
            let location = self.base_segments.get(index).cloned();
            let write_segment_ctx = self.write_segment_ctx.clone();

            tasks.push(async move {
                let mut force_all_blocks_perfect = false;
                if let Some(loc) = location {
                    // read the old segment
                    let compact_segment_info = SegmentsIO::read_compact_segment(
                        write_segment_ctx.dal.clone(),
                        loc,
                        write_segment_ctx.schema.clone(),
                        write_segment_ctx.cache_policy,
                    )
                    .await
                    .map_err(|err| {
                        write_segment_ctx
                            .file_owner
                            .missing_file_error("Segment file", err)
                    })?;
                    let mut segment_info = SegmentInfo::try_from(compact_segment_info)?;
                    // The removed rows, those that do not store a column included.
                    if let Cow::Owned(summary) = write_segment_ctx
                        .column_defaults
                        .segment_summary(&segment_info.summary, &segment_info.blocks)
                    {
                        segment_info.summary = summary;
                    }
                    let old_virtual_schema = segment_info
                        .summary
                        .virtual_segment_schema
                        .clone()
                        .map(Arc::new);
                    let stats = match segment_info.summary.additional_stats_loc() {
                        Some(loc) => {
                            let stats = read_segment_stats(
                                write_segment_ctx.dal.clone(),
                                loc,
                                write_segment_ctx.cache_policy,
                            )
                            .await?;
                            let mut stats = (*stats).clone();
                            stats.align_to_blocks(segment_info.blocks.len())?;
                            Some(stats)
                        }
                        _ => None,
                    };

                    // take away the blocks, they are being mutated
                    let mut block_editor = std::mem::take(&mut segment_info.blocks)
                        .into_iter()
                        .enumerate()
                        .map(|(block_idx, block_meta)| {
                            let hll = stats
                                .as_ref()
                                .and_then(|v| v.block_hlls.get(block_idx))
                                .cloned();
                            let top_n = stats
                                .as_ref()
                                .and_then(|stats| stats.block_top_ns.get(block_idx))
                                .cloned();
                            (block_idx, PendingSegmentBlock {
                                block_meta,
                                hll,
                                top_n,
                                virtual_input: VirtualBlockInput::Existing {
                                    schema: old_virtual_schema.clone(),
                                },
                                merge_existing_hll: false,
                            })
                        })
                        .collect::<BTreeMap<usize, _>>();

                    for (idx, mut new_meta) in segment_mutation.replaced_blocks {
                        new_meta.inherit_existing_on_refresh(
                            write_segment_ctx.kind,
                            block_editor.get(&idx),
                            &old_virtual_schema,
                        );
                        if new_meta.merge_existing_hll {
                            new_meta.merge_existing_hll(block_editor.get(&idx))?;
                        }
                        block_editor.insert(idx, new_meta);
                    }
                    for (idx, column_group) in segment_mutation.appended_column_groups {
                        block_editor
                            .get_mut(&idx)
                            .ok_or_else(|| {
                                ErrorCode::Internal(format!(
                                    "column group of missing block {idx} of segment {index}"
                                ))
                            })?
                            .append_rewritten_column_group(
                                column_group,
                                write_segment_ctx.schema.as_ref(),
                                write_segment_ctx.indexes.as_ref(),
                            )?;
                    }
                    for idx in segment_mutation.deleted_blocks {
                        block_editor.remove(&idx);
                    }

                    if block_editor.is_empty() {
                        return Ok(SegmentLite {
                            index,
                            new_segment_info: None,
                            origin_summary: Some(segment_info.summary),
                        });
                    }

                    let mut new_blocks = Vec::with_capacity(block_editor.len());
                    let mut new_hlls = Vec::with_capacity(block_editor.len());
                    let mut new_top_ns = Vec::with_capacity(block_editor.len());
                    let mut virtual_inputs = Vec::with_capacity(block_editor.len());
                    for (_, block) in block_editor {
                        new_blocks.push(block.block_meta);
                        new_hlls.push(block.hll);
                        new_top_ns.push(block.top_n.unwrap_or_default());
                        virtual_inputs.push(block.virtual_input);
                    }
                    let stats = generate_segment_stats(new_hlls, new_top_ns)?;
                    let new_segment_info = write_segment_ctx
                        .write_segment(new_blocks, stats, force_all_blocks_perfect, virtual_inputs)
                        .await?;
                    Ok(SegmentLite {
                        index,
                        new_segment_info: Some(new_segment_info),
                        origin_summary: Some(segment_info.summary),
                    })
                } else {
                    // Only compact builds replacement segments without corresponding
                    // entries in base_segments. Treating a missing base segment from
                    // any other mutation as compact output could silently corrupt its
                    // segment statistics.
                    if !matches!(write_segment_ctx.kind, MutationKind::Compact) {
                        return Err(ErrorCode::Internal(format!(
                            "{} mutation references missing base segment index {}",
                            write_segment_ctx.kind, index
                        )));
                    }
                    assert!(segment_mutation.deleted_blocks.is_empty());
                    // There are more than 1 blocks, means that the blocks can no longer be compacted.
                    // They can be marked as perfect blocks.
                    force_all_blocks_perfect = segment_mutation.replaced_blocks.len() > 1;
                    let mut new_blocks = Vec::new();
                    let mut new_hlls = Vec::new();
                    let mut new_top_ns = Vec::new();
                    let mut virtual_inputs = Vec::new();
                    for (_, block) in segment_mutation
                        .replaced_blocks
                        .into_iter()
                        .sorted_by(|a, b| a.0.cmp(&b.0))
                    {
                        new_blocks.push(block.block_meta);
                        new_hlls.push(block.hll);
                        new_top_ns.push(block.top_n.unwrap_or_default());
                        virtual_inputs.push(block.virtual_input);
                    }
                    let stats = generate_segment_stats(new_hlls, new_top_ns)?;
                    let new_segment_info = write_segment_ctx
                        .write_segment(new_blocks, stats, force_all_blocks_perfect, virtual_inputs)
                        .await?;
                    Ok(SegmentLite {
                        index,
                        new_segment_info: Some(new_segment_info),
                        origin_summary: None,
                    })
                }
            });
        }

        let threads_nums = self.ctx.get_settings().get_max_threads()? as usize;

        execute_futures_in_parallel(
            tasks,
            threads_nums,
            threads_nums * 2,
            "fuse-req-segments-worker".to_owned(),
        )
        .await?
        .into_iter()
        .collect::<Result<Vec<_>>>()
    }

    // Preserve draft virtual metadata until the final output segment is known.
    fn accumulate_extended_mutations(&mut self) -> Result<()> {
        if self.extended_mutations.is_empty() {
            return Ok(());
        }

        let extended_mutations = std::mem::take(&mut self.extended_mutations);
        for (segment_idx, extended_block_mutations) in extended_mutations {
            for (block_idx, extended_block_meta, merge_existing_hll) in
                extended_block_mutations.replaced_blocks
            {
                let ExtendedBlockMeta {
                    block_meta,
                    draft_virtual_block_meta,
                    column_hlls,
                    column_top_n,
                } = Arc::unwrap_or_clone(extended_block_meta);
                let column_hlls = BlockHLLState::encode_column_hll(column_hlls)?;
                let virtual_input = draft_virtual_block_meta
                    .map(VirtualBlockInput::Draft)
                    .unwrap_or(VirtualBlockInput::None);
                let replacement = PendingSegmentBlock {
                    block_meta: Arc::new(block_meta),
                    hll: column_hlls,
                    top_n: column_top_n,
                    virtual_input,
                    merge_existing_hll,
                };
                match self.mutations.entry(segment_idx) {
                    Entry::Occupied(mut v) => v.get_mut().push_replaced(block_idx, replacement),
                    Entry::Vacant(v) => {
                        v.insert(BlockMutations::new_replacement(block_idx, replacement));
                    }
                }
            }

            for block_idx in extended_block_mutations.deleted_blocks {
                self.mutations
                    .entry(segment_idx)
                    .and_modify(|v| v.push_deleted(block_idx))
                    .or_insert(BlockMutations::new_deletion(block_idx));
            }
        }
        Ok(())
    }

    fn accumulate_merged_blocks(&mut self) -> Result<Vec<PendingSegmentBlock>> {
        let mut blocks = std::mem::take(&mut self.merged_blocks)
            .into_iter()
            .map(|extended_block_meta| {
                let ExtendedBlockMeta {
                    block_meta,
                    draft_virtual_block_meta,
                    column_hlls,
                    column_top_n,
                } = Arc::unwrap_or_clone(extended_block_meta);
                Ok(PendingSegmentBlock {
                    block_meta: Arc::new(block_meta),
                    hll: BlockHLLState::encode_column_hll(column_hlls)?,
                    top_n: column_top_n,
                    virtual_input: draft_virtual_block_meta
                        .map(VirtualBlockInput::Draft)
                        .unwrap_or(VirtualBlockInput::None),
                    merge_existing_hll: false,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let virtual_schemas = std::mem::take(&mut self.retained_virtual_schemas);
        for block in std::mem::take(&mut self.retained_blocks) {
            blocks.push(PendingSegmentBlock::from_retained(block, &virtual_schemas)?);
        }
        Ok(blocks)
    }
}

#[derive(Default)]
struct ExtendedBlockMutations {
    replaced_blocks: Vec<(BlockIndex, Arc<ExtendedBlockMeta>, bool)>,
    deleted_blocks: Vec<BlockIndex>,
}

impl ExtendedBlockMutations {
    fn new_replacement(block_idx: BlockIndex, block_meta: Arc<ExtendedBlockMeta>) -> Self {
        ExtendedBlockMutations {
            replaced_blocks: vec![(block_idx, block_meta, false)],
            deleted_blocks: vec![],
        }
    }

    fn new_replacement_partial_hll(
        block_idx: BlockIndex,
        block_meta: Arc<ExtendedBlockMeta>,
    ) -> Self {
        ExtendedBlockMutations {
            replaced_blocks: vec![(block_idx, block_meta, true)],
            deleted_blocks: vec![],
        }
    }

    fn new_deletion(block_idx: BlockIndex) -> Self {
        ExtendedBlockMutations {
            replaced_blocks: vec![],
            deleted_blocks: vec![block_idx],
        }
    }

    fn push_replaced(&mut self, block_idx: BlockIndex, block_meta: Arc<ExtendedBlockMeta>) {
        self.replaced_blocks.push((block_idx, block_meta, false));
    }

    fn push_replaced_partial_hll(
        &mut self,
        block_idx: BlockIndex,
        block_meta: Arc<ExtendedBlockMeta>,
    ) {
        self.replaced_blocks.push((block_idx, block_meta, true));
    }

    fn push_deleted(&mut self, block_idx: BlockIndex) {
        self.deleted_blocks.push(block_idx)
    }
}

#[derive(Default)]
struct BlockMutations {
    replaced_blocks: Vec<(BlockIndex, PendingSegmentBlock)>,
    appended_column_groups: Vec<(BlockIndex, RewrittenColumnGroup)>,
    deleted_blocks: Vec<BlockIndex>,
}

impl BlockMutations {
    fn new_replacement(block_idx: BlockIndex, replacement: PendingSegmentBlock) -> Self {
        BlockMutations {
            replaced_blocks: vec![(block_idx, replacement)],
            appended_column_groups: vec![],
            deleted_blocks: vec![],
        }
    }

    fn new_deletion(block_idx: BlockIndex) -> Self {
        BlockMutations {
            replaced_blocks: vec![],
            appended_column_groups: vec![],
            deleted_blocks: vec![block_idx],
        }
    }

    fn push_replaced(&mut self, block_idx: BlockIndex, replacement: PendingSegmentBlock) {
        self.replaced_blocks.push((block_idx, replacement));
    }

    fn push_deleted(&mut self, block_idx: BlockIndex) {
        self.deleted_blocks.push(block_idx)
    }
}

struct SegmentLite {
    // segment index.
    index: usize,
    // new segment location and summary.
    new_segment_info: Option<(Location, Statistics)>,
    // origin segment summary.
    origin_summary: Option<Statistics>,
}

#[derive(Clone)]
struct WriteSegmentCtx {
    dal: Operator,
    location_gen: TableMetaLocationGenerator,
    thresholds: BlockThresholds,
    cluster_key_info: Option<ClusterKeyInfo>,
    partition_key_count: usize,
    partition_key_id: Option<u32>,
    cluster_key_exprs: Arc<[Expr<usize>]>,
    schema: TableSchemaRef,
    indexes: Arc<BTreeMap<String, TableIndex>>,
    file_owner: Arc<TableFileOwner>,
    kind: MutationKind,
    table_meta_timestamps: TableMetaTimestamps,
    cache_policy: CachePolicy,
    /// Gives the statistics of the rows that do not store a column, in the summaries
    /// written and removed.
    column_defaults: Arc<ColumnDefaults>,
}

impl WriteSegmentCtx {
    async fn write_segment(
        &self,
        mut blocks: Vec<Arc<BlockMeta>>,
        stats: Option<Vec<u8>>,
        force_all_blocks_perfect: bool,
        mut virtual_inputs: Vec<VirtualBlockInput>,
    ) -> Result<(Location, Statistics)> {
        let location = self
            .location_gen
            .gen_segment_info_location(self.table_meta_timestamps, false);
        let virtual_schema = build_virtual_segment_schema(&mut blocks, &mut virtual_inputs)?;
        let mut new_summary =
            reduce_block_metas(&blocks, self.thresholds, self.cluster_key_info.as_ref())?;
        // A mutation carries blocks over unchanged, such as blocks written before ADD
        // COLUMN that do not store the column.
        if let Cow::Owned(summary) = self.column_defaults.segment_summary(&new_summary, &blocks) {
            new_summary = summary;
        }
        new_summary.virtual_segment_schema = virtual_schema;
        if force_all_blocks_perfect {
            // To fix issue #13217.
            if new_summary.block_count > new_summary.perfect_block_count {
                warn!(
                    "{}: generate new segment: {}, perfect_block_count: {}, block_count: {}",
                    self.kind, location, new_summary.perfect_block_count, new_summary.block_count,
                );
                new_summary.perfect_block_count = new_summary.block_count;
            }
        }
        if new_summary.cluster_stats.is_none()
            && let Some(cluster_key_info) = self.cluster_key_info.as_ref()
            && !self.cluster_key_exprs.is_empty()
        {
            let prepared_exprs =
                prepare_cluster_key_exprs(&self.cluster_key_exprs, self.schema.as_ref());
            new_summary.cluster_stats = Some(cluster_stats_from_col_stats(
                &prepared_exprs,
                &new_summary.col_stats,
                new_summary.row_count,
                cluster_key_info.cluster_key_id(),
                0,
            ));
        }
        if let Some(stats) = stats {
            let segment_stats_location =
                TableMetaLocationGenerator::gen_segment_stats_location_from_segment_location(
                    location.as_str(),
                );
            let additional_stats_meta = AdditionalStatsMeta {
                size: stats.len() as u64,
                location: (segment_stats_location.clone(), SegmentStatistics::VERSION),
                ..Default::default()
            };
            self.dal.write(&segment_stats_location, stats).await?;
            new_summary.additional_stats_meta = Some(additional_stats_meta);
        }

        // create new segment info after all block-local ids have been remapped.
        let new_segment = SegmentInfo::new(blocks, new_summary.clone());
        new_segment
            .write_meta_through_cache(&self.dal, &location)
            .await?;
        Ok((new_segment.location(location), new_summary))
    }
}

fn invalidate_affected_table_indexes(
    block_meta: &mut BlockMeta,
    table_indexes: &BTreeMap<String, TableIndex>,
    changed_top_level_ids: &HashSet<ColumnId>,
) {
    if table_indexes.is_empty() || changed_top_level_ids.is_empty() {
        return;
    }
    for index in table_indexes.values() {
        if !index
            .column_ids
            .iter()
            .any(|id| changed_top_level_ids.contains(id))
        {
            continue;
        }
        match index.index_type {
            TableIndexType::Inverted => {
                if let Some(metas) = &mut block_meta.inverted_index_metas {
                    let prev_len = metas.len();
                    metas.retain(|meta| meta.index_name != index.name);
                    if metas.len() != prev_len {
                        let total: u64 = metas.iter().map(|meta| meta.size).sum();
                        block_meta.inverted_index_size = (total > 0).then_some(total);
                    }
                }
            }
            TableIndexType::Vector => {
                let mut changed = false;
                if let Some(metas) = &mut block_meta.vector_index_metas {
                    let prev_len = metas.len();
                    metas.retain(|meta| meta.index_name != index.name);
                    changed |= metas.len() != prev_len;
                }
                if block_meta.vector_index_location.take().is_some() {
                    changed = true;
                }
                if changed {
                    let total: u64 = block_meta
                        .vector_index_metas
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .map(|meta| meta.size)
                        .sum();
                    block_meta.vector_index_size = (total > 0).then_some(total);
                }
                let mut stats = block_meta.all_vector_column_statistics();
                let prev_len = stats.len();
                stats.retain(|(col_id, _), _| !index.column_ids.contains(col_id));
                if stats.len() != prev_len {
                    block_meta.set_vector_column_statistics((!stats.is_empty()).then_some(stats));
                }
            }
            TableIndexType::Spatial => {
                block_meta.spatial_index_location = None;
                block_meta.spatial_index_size = None;
                block_meta.spatial_stats = None;
            }
            TableIndexType::Ngram => {
                let other_ngram_remains = table_indexes.values().any(|other| {
                    other.index_type == TableIndexType::Ngram
                        && !other
                            .column_ids
                            .iter()
                            .any(|id| changed_top_level_ids.contains(id))
                });
                if !other_ngram_remains {
                    block_meta.ngram_filter_index_size = None;
                }
            }
            TableIndexType::Bloom => {}
        }
    }
}

fn generate_segment_stats(
    hlls: Vec<Option<RawBlockHLL>>,
    top_ns: Vec<BlockTopN>,
) -> Result<Option<Vec<u8>>> {
    if hlls.iter().all(Option::is_none) && top_ns.iter().all(HashMap::is_empty) {
        Ok(None)
    } else {
        let blocks = hlls.into_iter().map(|x| x.unwrap_or_default()).collect();
        let data = SegmentStatistics::new(blocks, top_ns).to_bytes()?;
        Ok(Some(data))
    }
}

#[cfg(test)]
mod tests {
    use databend_storages_common_table_meta::meta::ColumnTopN;
    use databend_storages_common_table_meta::meta::Compression;
    use databend_storages_common_table_meta::meta::DraftVirtualBlockMeta;
    use databend_storages_common_table_meta::meta::VirtualBlockMeta;

    use super::*;

    fn dummy_block_meta(virtual_block_meta: Option<VirtualBlockMeta>) -> Arc<BlockMeta> {
        Arc::new(BlockMeta::new(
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
        ))
    }

    #[test]
    fn test_refresh_replacement_preserves_hll_top_n_and_virtual_schema() {
        let old_hll = Some(vec![1u8, 2, 3]);
        let old_top_n = Some(BlockTopN::from([(7, ColumnTopN::with_capacity(4))]));
        let old_vschema = Some(Arc::new(VirtualSegmentSchema::default()));
        let persisted_vbm = VirtualBlockMeta {
            virtual_column_metas: HashMap::new(),
            virtual_column_size: 128,
            virtual_location: ("1/_vb_v2/b.parquet".to_string(), 0),
            virtual_columns_complete: true,
        };
        let existing = PendingSegmentBlock {
            block_meta: dummy_block_meta(Some(persisted_vbm.clone())),
            hll: old_hll.clone(),
            top_n: old_top_n.clone(),
            virtual_input: VirtualBlockInput::Existing {
                schema: old_vschema.clone(),
            },
            merge_existing_hll: false,
        };

        // 1. Virtual-column refresh: preserves HLL & Top-N while keeping new Draft virtual input.
        let mut vc_replacement = PendingSegmentBlock {
            block_meta: dummy_block_meta(None),
            hll: None,
            top_n: None,
            virtual_input: VirtualBlockInput::Draft(DraftVirtualBlockMeta {
                virtual_columns: None,
                path_statistics: None,
            }),
            merge_existing_hll: false,
        };
        vc_replacement.inherit_existing_on_refresh(
            MutationKind::Refresh,
            Some(&existing),
            &old_vschema,
        );
        assert_eq!(vc_replacement.hll, old_hll);
        assert_eq!(vc_replacement.top_n, old_top_n);
        assert!(matches!(
            vc_replacement.virtual_input,
            VirtualBlockInput::Draft(_)
        ));

        // 2. Index refresh: preserves HLL, Top-N, AND upgrades None -> Existing virtual input.
        let mut idx_replacement = PendingSegmentBlock {
            block_meta: dummy_block_meta(Some(persisted_vbm)),
            hll: None,
            top_n: None,
            virtual_input: VirtualBlockInput::None,
            merge_existing_hll: false,
        };
        idx_replacement.inherit_existing_on_refresh(
            MutationKind::Refresh,
            Some(&existing),
            &old_vschema,
        );
        assert_eq!(idx_replacement.hll, old_hll);
        assert_eq!(idx_replacement.top_n, old_top_n);
        assert!(matches!(
            idx_replacement.virtual_input,
            VirtualBlockInput::Existing { schema: Some(_) }
        ));

        // 3. Explicit new HLL / Top-N on Refresh overrides existing values.
        let new_hll = Some(vec![9u8]);
        let new_top_n = Some(BlockTopN::from([(7, ColumnTopN::with_capacity(8))]));
        let mut explicit = PendingSegmentBlock {
            block_meta: dummy_block_meta(None),
            hll: new_hll.clone(),
            top_n: new_top_n.clone(),
            virtual_input: VirtualBlockInput::None,
            merge_existing_hll: false,
        };
        explicit.inherit_existing_on_refresh(MutationKind::Refresh, Some(&existing), &old_vschema);
        assert_eq!(explicit.hll, new_hll);
        assert_eq!(explicit.top_n, new_top_n);

        // 4. Non-Refresh mutations (e.g. Update) must NOT inherit stale pre-update HLL/Top-N.
        let mut update_replacement = PendingSegmentBlock {
            block_meta: dummy_block_meta(None),
            hll: None,
            top_n: None,
            virtual_input: VirtualBlockInput::None,
            merge_existing_hll: false,
        };
        update_replacement.inherit_existing_on_refresh(
            MutationKind::Update,
            Some(&existing),
            &old_vschema,
        );
        assert!(update_replacement.hll.is_none());
        assert!(update_replacement.top_n.is_none());
    }

    #[test]
    fn test_append_rewritten_column_group_invalidates_virtual_sidecar_and_indexes() {
        use databend_common_expression::TableField;
        use databend_common_expression::types::NumberDataType;
        use databend_storages_common_table_meta::meta::BlockIndexMeta;
        use databend_storages_common_table_meta::meta::ColumnGroupFileMeta;
        use databend_storages_common_table_meta::meta::ColumnMeta;
        use databend_storages_common_table_meta::meta::SingleColumnMeta;
        use databend_storages_common_table_meta::meta::VirtualColumnPathStatistics;

        let schema = TableSchema::new(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::Int64)),
            TableField::new(
                "v",
                TableDataType::Nullable(Box::new(TableDataType::Variant)),
            ),
            TableField::new("s", TableDataType::String),
            TableField::new("s2", TableDataType::String),
        ]);
        let id_col = schema.field(0).column_id();
        let var_col = schema.field(1).column_id();
        let s_col = schema.field(2).column_id();
        let s2_col = schema.field(3).column_id();
        let indexes = BTreeMap::from([
            ("idx_s".to_string(), TableIndex {
                index_type: TableIndexType::Inverted,
                name: "idx_s".to_string(),
                column_ids: vec![s_col],
                sync_creation: false,
                version: "v1".to_string(),
                options: BTreeMap::new(),
            }),
            ("idx_s2".to_string(), TableIndex {
                index_type: TableIndexType::Inverted,
                name: "idx_s2".to_string(),
                column_ids: vec![s2_col],
                sync_creation: false,
                version: "v1".to_string(),
                options: BTreeMap::new(),
            }),
            ("sp_s".to_string(), TableIndex {
                index_type: TableIndexType::Spatial,
                name: "sp_s".to_string(),
                column_ids: vec![s_col],
                sync_creation: false,
                version: "v1".to_string(),
                options: BTreeMap::new(),
            }),
        ]);
        let persisted_vbm = VirtualBlockMeta {
            virtual_column_metas: HashMap::new(),
            virtual_column_size: 128,
            virtual_location: ("1/_vb_v2/b.parquet".to_string(), 0),
            virtual_columns_complete: true,
        };
        let old_vschema = Some(Arc::new(VirtualSegmentSchema::default()));
        let make_meta = || {
            ColumnMeta::Parquet(SingleColumnMeta {
                offset: 0,
                len: 32,
                num_values: 10,
            })
        };
        let make_block = || {
            let mut bm = Arc::unwrap_or_clone(dummy_block_meta(Some(persisted_vbm.clone())));
            for col in [id_col, var_col, s_col, s2_col] {
                bm.col_metas.insert(col, make_meta());
            }
            bm.virtual_path_statistics =
                Some(HashMap::from([(var_col, VirtualColumnPathStatistics {
                    path_counts: vec![(0, 10)],
                    path_statistics_complete: true,
                })]));
            bm.inverted_index_size = Some(300);
            bm.inverted_index_metas = Some(vec![
                BlockIndexMeta {
                    index_name: "idx_s".to_string(),
                    location: ("1/_i_i/idx_s".to_string(), 1),
                    size: 100,
                    index_version: "v1".to_string(),
                },
                BlockIndexMeta {
                    index_name: "idx_s2".to_string(),
                    location: ("1/_i_i/idx_s2".to_string(), 1),
                    size: 200,
                    index_version: "v1".to_string(),
                },
            ]);
            bm.spatial_index_location = Some(("1/_i_s/b.parquet".to_string(), 1));
            bm.spatial_index_size = Some(50);
            PendingSegmentBlock {
                block_meta: Arc::new(bm),
                hll: None,
                top_n: None,
                virtual_input: VirtualBlockInput::Existing {
                    schema: old_vschema.clone(),
                },
                merge_existing_hll: false,
            }
        };
        let make_cg = |col_ids: &[u32], unchanged: Vec<u32>| RewrittenColumnGroup {
            group: ColumnGroupFileMeta {
                location: ("1/_cg/g.parquet".to_string(), 0),
                file_size: 64,
                leaf_column_metas: col_ids.iter().map(|&id| (id, make_meta())).collect(),
                bloom: None,
                compression: Compression::Lz4,
            },
            col_stats: HashMap::new(),
            column_hlls: None,
            unchanged_column_ids: unchanged,
        };

        // 1. Rewriting an unindexed non-VARIANT column preserves virtual sidecar and all indexes.
        let mut non_variant = make_block();
        non_variant
            .append_rewritten_column_group(make_cg(&[id_col], vec![]), &schema, &indexes)
            .unwrap();
        assert!(non_variant.block_meta.virtual_block_meta.is_some());
        assert!(non_variant.block_meta.virtual_path_statistics.is_some());
        assert!(matches!(
            non_variant.virtual_input,
            VirtualBlockInput::Existing { schema: Some(_) }
        ));
        assert_eq!(non_variant.block_meta.inverted_index_size, Some(300));
        assert!(non_variant.block_meta.spatial_index_location.is_some());

        // 2. Rewriting a VARIANT column drops the stale virtual sidecar and path stats.
        let mut variant = make_block();
        variant
            .append_rewritten_column_group(make_cg(&[var_col], vec![]), &schema, &indexes)
            .unwrap();
        assert!(variant.block_meta.virtual_block_meta.is_none());
        assert!(variant.block_meta.virtual_path_statistics.is_none());
        assert!(matches!(variant.virtual_input, VirtualBlockInput::None));
        assert_eq!(variant.block_meta.inverted_index_size, Some(300));

        // 3. Rewriting `s` invalidates `idx_s` and spatial index while keeping `idx_s2` intact;
        // coalesced `v` marked unchanged does not drop the virtual sidecar.
        let mut indexed = make_block();
        indexed
            .append_rewritten_column_group(
                make_cg(&[s_col, var_col], vec![var_col]),
                &schema,
                &indexes,
            )
            .unwrap();
        assert!(indexed.block_meta.virtual_block_meta.is_some());
        assert_eq!(indexed.block_meta.inverted_index_size, Some(200));
        let remaining: Vec<&str> = indexed
            .block_meta
            .inverted_index_metas
            .as_deref()
            .unwrap()
            .iter()
            .map(|m| m.index_name.as_str())
            .collect();
        assert_eq!(remaining, vec!["idx_s2"]);
        assert!(indexed.block_meta.spatial_index_location.is_none());
        assert!(indexed.block_meta.spatial_index_size.is_none());
    }
}
