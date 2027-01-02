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

//! Table-wide vector recluster: one region model for all source blocks, one read of the
//! source, and output blocks planned only once the rows of every region are known.
//!
//! ```text
//! source -> assign, scatter and spill -> plan blocks -> restore and concat -> layout
//! ```
//! Rows stay in memory while they fit; otherwise the largest regions go to the spill
//! storage. Data blocks and indexes are written once.

use std::any::Any;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_base::runtime::Thread;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::AbortChecker;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::local_block_meta_serde;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::UInt64Type;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::BlockMetaTransform;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::Transform;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::UnknownMode;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_spill::SpilledBlock;
use databend_common_spill::Spiller;
use databend_storages_common_index::RegionSize;
use databend_storages_common_index::VectorLayoutModel;
use databend_storages_common_index::VectorRegionModel;
use databend_storages_common_index::for_each_vector_row;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::VectorDistanceType;
use databend_storages_common_table_meta::table::VECTOR_REFINE_PAGE_ROWS;
use futures_util::StreamExt;
use futures_util::stream;
use log::info;
use tokio::sync::Notify;
use tokio::sync::OnceCell;
use tokio::sync::oneshot;

use super::planner::VectorReclusterBlock;
use super::transform::layout_training_rows;
use super::transform::sample_layout_points;
use crate::FuseBlockPartInfo;
use crate::FuseTable;
use crate::io::BlockReader;
use crate::io::RowSelection;
use crate::operations::recluster::base::NodeTaskPlan;
use crate::operations::recluster::base::current_node_memory_budget;
use crate::statistics::ClusterStatsGenerator;

/// Regions of about this fraction of a block, so that merged ones fill blocks evenly.
const REGIONS_PER_BLOCK: usize = 8;
const MIN_REGIONS: usize = 8;
const MAX_REGIONS: usize = 1024;
const TRAINING_ROWS_PER_REGION: usize = 128;
const MIN_TRAINING_ROWS: usize = 8192;
const MAX_TRAINING_BYTES: usize = 256 << 20;
const MAX_TRAINING_BLOCKS: usize = 128;
const MAX_TRAINING_IO_BYTES: u64 = 32 << 30;
const TRAINING_READS: usize = 8;
/// A lane does not spill before its regions hold about this many bytes each, or the lane
/// its share of the buffer.
const MIN_SPILL_BYTES_PER_REGION: usize = 1 << 20;
/// Target resident bytes per region per scatter lane when sizing scatter parallelism, so
/// spilled files are not tiny on small-memory nodes.
const TARGET_SPILL_BYTES_PER_REGION: usize = 4 << 20;
const MAX_SPILL_FILE_BYTES: usize = 64 << 20;
const RESTORE_READS: usize = 8;

/// Whether this node can rewrite the rows of the full pass in one round: they fit in
/// memory (even on a cluster), or on a single node when spilling is allowed.
pub fn fits_vector_global(
    ctx: &Arc<dyn TableContext>,
    blocks: &[VectorReclusterBlock],
) -> Result<bool> {
    let nodes = ctx.get_cluster().nodes.len();
    let bytes: u64 = blocks
        .iter()
        .filter(|block| block.level >= 0)
        .map(|block| block.bytes)
        .sum();
    let memory = node_budget(ctx)? / 8 * 5;
    let can_spill = can_vector_global_spill(ctx)?;
    let fits = bytes <= memory as u64 || (nodes <= 1 && can_spill);
    info!(
        event = "recluster.vector_global",
        fits,
        nodes,
        bytes,
        memory,
        can_spill;
        "Recluster checked whether one round can rewrite the vector full pass"
    );
    Ok(fits)
}

fn can_vector_global_spill(ctx: &Arc<dyn TableContext>) -> Result<bool> {
    let settings = ctx.get_settings();
    Ok(ctx.get_enable_sort_spill()
        && (settings.get_force_sort_data_spill()?
            || settings.get_query_out_of_memory_behavior()?.is_spilling()))
}

/// Bounds scan threads and concurrent I/O requests for a table-wide vector recluster so
/// in-flight source blocks stay within 1/8 of the node budget, alongside the 5/8 row buffer.
pub(super) fn vector_global_read_parallelism(
    ctx: &Arc<dyn TableContext>,
    task: &NodeTaskPlan,
    max_threads: usize,
    max_io_requests: usize,
) -> Result<(usize, usize)> {
    let read_budget = node_budget(ctx)? / 8;
    let in_flight = (read_budget / max_source_block_bytes(task)).max(1);
    Ok((
        max_threads.min(in_flight).max(1),
        max_io_requests.min(in_flight).max(1),
    ))
}

fn max_source_block_bytes(task: &NodeTaskPlan) -> usize {
    let avg_bytes = task.total_bytes / task.parts.len().max(1);
    let bytes_per_row = task.total_bytes / task.total_rows.max(1);
    let mut max_bytes = avg_bytes;
    for part in &task.parts.partitions {
        let Ok(part) = FuseBlockPartInfo::from_part(part) else {
            continue;
        };
        let compressed: usize = part
            .columns_meta
            .values()
            .map(|meta| meta.offset_length().1 as usize)
            .fold(0usize, usize::saturating_add);
        let est_uncompressed = part.nums_rows.saturating_mul(bytes_per_row);
        max_bytes = max_bytes.max(compressed).max(est_uncompressed);
    }
    max_bytes.max(1)
}

fn node_budget(ctx: &Arc<dyn TableContext>) -> Result<usize> {
    let ratio = ctx.get_settings().get_sort_spilling_memory_ratio()?;
    current_node_memory_budget(ctx, ratio, 1)
}

/// Appends the stages that turn source rows into output blocks of about `target`,
/// with the evaluated cluster keys and the sort key of the vector.
#[allow(clippy::too_many_arguments)]
pub(super) fn add_vector_region_stages(
    ctx: &Arc<dyn TableContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    task: &NodeTaskPlan,
    num_input_columns: usize,
    stats_gen: &ClusterStatsGenerator,
    target: RegionSize,
    max_threads: usize,
    spiller: Spiller,
    memory_settings: MemorySettings,
) -> Result<()> {
    let operator = stats_gen
        .vector_operator()
        .filter(|operator| operator.info.key_index == 0)
        .ok_or_else(|| ErrorCode::Internal("Vector regions require a leading vector key"))?;
    let vector = &operator.info;
    let offset = operator.vector_column_input_offset;

    let budget = node_budget(ctx)?;
    // One block is assembled in memory, whatever the block size option asks for.
    let target = RegionSize::new(
        target.rows.max(1),
        target.bytes.min((budget / 8).max(1 << 20)).max(1),
    );
    let blocks = task
        .total_rows
        .div_ceil(target.rows)
        .max(task.total_bytes.div_ceil(target.bytes));
    let regions = blocks
        .saturating_mul(REGIONS_PER_BLOCK)
        .clamp(MIN_REGIONS, MAX_REGIONS);
    let max_block = RegionSize::new(
        target.rows.saturating_add(target.rows / 4),
        target.bytes.saturating_add(target.bytes / 4),
    );

    let table_schema = table.schema();
    let vector_col_id = table_schema
        .field_with_name(&vector.column_name)?
        .column_id();
    let trainer = RegionTrainer {
        reader: BlockReader::create(
            ctx.clone(),
            table.file_owner(),
            table.get_operator(),
            table_schema.clone(),
            Projection::Columns(vec![table_schema.index_of(&vector.column_name)?]),
            CachePolicy::READ_ONLY,
        )?,
        read_settings: ReadSettings::from_ctx(ctx)?,
        parts: task.parts.partitions.clone(),
        vector_col_id,
        read_budget: budget / 8,
        abort: ctx.clone().get_abort_checker(),
        dimension: vector.dimension,
        distance: vector.distance_type,
        regions,
    };
    let can_spill = can_vector_global_spill(ctx)?;
    // Keep at most 5/8 of the node budget in row buffers; the rest is for scan and output blocks.
    let buffer_limit = if can_spill {
        budget / 8 * 5
    } else {
        usize::MAX
    };
    let max_scatter_lanes = if can_spill {
        let min_lane_buffer = (regions + 1).saturating_mul(TARGET_SPILL_BYTES_PER_REGION);
        (buffer_limit / min_lane_buffer.max(1)).max(1)
    } else {
        usize::MAX
    };
    let scatter_lanes = pipeline.output_len().min(max_scatter_lanes).max(1);
    let shared = Arc::new(RegionShared {
        trainer,
        model: OnceCell::new(),
        buffered: AtomicUsize::new(0),
        can_spill,
        buffer_limit,
        lane_limit: (buffer_limit / scatter_lanes).max(1),
        memory_settings,
        max_block,
        total_rows: task.total_rows,
    });

    if scatter_lanes < pipeline.output_len() {
        pipeline.try_resize(scatter_lanes)?;
    }
    pipeline.add_transform(|input, output| {
        Ok(TransformVectorRegionTrain::create(
            input,
            output,
            shared.clone(),
        ))
    })?;
    pipeline.add_accumulating_transformer(|| TransformVectorRegionScatter {
        shared: shared.clone(),
        spiller: spiller.clone(),
        offset,
        regions: Vec::new(),
        bytes: 0,
    });
    pipeline.try_resize(1)?;
    pipeline.add_accumulating_transformer(|| TransformVectorRegionPlan {
        shared: shared.clone(),
        pieces: Vec::new(),
    });

    // The pieces, the block, its sorted copy and the index build overlap.
    let lanes = (budget / 8 * 3 / max_block.bytes.saturating_mul(4))
        .clamp(1, max_threads.max(1))
        .min(blocks.max(1));
    pipeline.try_resize(lanes)?;
    pipeline.add_block_meta_transformer(|| TransformVectorRegionConcat {
        spiller: spiller.clone(),
    });
    if !stats_gen.eval_operators.is_empty() {
        pipeline.add_transformer(|| {
            CompoundBlockOperator::new(
                stats_gen.eval_operators.clone(),
                stats_gen.func_ctx.clone(),
                num_input_columns,
            )
        });
    }
    let sort_descs: Arc<[_]> = stats_gen.sort_descs().into();
    pipeline.add_transformer(|| TransformVectorBlockLayout {
        dimension: vector.dimension,
        distance: vector.distance_type,
        offset,
        key_offset: operator.vector_cluster_id_offset,
        sort_descs: sort_descs.clone(),
    });
    Ok(())
}

struct RegionShared {
    trainer: RegionTrainer,
    model: OnceCell<Result<VectorRegionModel>>,
    /// Bytes of the rows all lanes hold in memory.
    buffered: AtomicUsize,
    can_spill: bool,
    buffer_limit: usize,
    /// The share of a lane in `buffer_limit`. Some lane reaches it when all exceed the limit.
    lane_limit: usize,
    memory_settings: MemorySettings,
    max_block: RegionSize,
    total_rows: usize,
}

impl RegionShared {
    async fn ensure_model(&self) -> Result<()> {
        match self.model.get_or_init(|| self.trainer.train()).await {
            Ok(_) => Ok(()),
            Err(error) => Err(error.clone()),
        }
    }

    fn model(&self) -> Result<&VectorRegionModel> {
        match self.model.get() {
            Some(Ok(model)) => Ok(model),
            Some(Err(error)) => Err(error.clone()),
            None => Err(ErrorCode::Internal("Vector region model is not trained")),
        }
    }

    fn needs_spill(&self) -> bool {
        self.can_spill
            && (self.buffered.load(Ordering::Relaxed) > self.buffer_limit
                || self.memory_settings.check_spill())
    }
}

struct RegionTrainer {
    reader: Arc<BlockReader>,
    read_settings: ReadSettings,
    parts: Vec<PartInfoPtr>,
    vector_col_id: ColumnId,
    read_budget: usize,
    abort: AbortChecker,
    dimension: usize,
    distance: VectorDistanceType,
    regions: usize,
}

struct CancelOnDrop {
    cancelled: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }
}

/// Runs `work` on a dedicated OS thread, signalling cancellation immediately if the
/// caller's future is dropped without blocking the caller's runtime.
async fn run_cancellable_on_thread<T, F>(name: &str, work: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce(Arc<AtomicBool>, Arc<Notify>) -> Result<T> + Send + 'static,
{
    let cancelled = Arc::new(AtomicBool::new(false));
    let notify = Arc::new(Notify::new());
    let _cancel = CancelOnDrop {
        cancelled: cancelled.clone(),
        notify: notify.clone(),
    };
    let (tx, rx) = oneshot::channel();
    let _worker = Thread::named_spawn(Some(name.to_owned()), move || {
        let _ = tx.send(work(cancelled, notify));
    });
    rx.await
        .map_err(|_| ErrorCode::Internal("Vector region training thread exited unexpectedly"))?
}

impl RegionTrainer {
    /// Trains on rows spread over the whole table, weighted by block row count so small
    /// newly-inserted blocks do not bias the regions, with in-flight and total I/O bounded.
    async fn train(&self) -> Result<VectorRegionModel> {
        let (dimension, distance, regions) = (self.dimension, self.distance, self.regions);
        let training_rows = regions
            .saturating_mul(TRAINING_ROWS_PER_REGION)
            .max(MIN_TRAINING_ROWS)
            .min(MAX_TRAINING_BYTES / dimension.saturating_mul(size_of::<f32>()).max(1))
            .max(1);
        let part_stats: Vec<(usize, u64)> = self
            .parts
            .iter()
            .map(|part| {
                let part = FuseBlockPartInfo::from_part(part)?;
                let col_bytes = part
                    .columns_meta
                    .get(&self.vector_col_id)
                    .map_or(0, |meta| meta.offset_length().1);
                Ok((part.nums_rows, col_bytes))
            })
            .collect::<Result<Vec<_>>>()?;
        let selected = select_training_samples(
            &part_stats,
            training_rows,
            MAX_TRAINING_BLOCKS,
            MAX_TRAINING_IO_BYTES,
        );
        let max_col_bytes = selected
            .iter()
            .map(|&(idx, _)| part_stats[idx].1)
            .max()
            .map_or(0, |bytes| usize::try_from(bytes).unwrap_or(usize::MAX));
        let training_reads = (self.read_budget / max_col_bytes.max(1)).clamp(1, TRAINING_READS);
        let parts: Vec<(PartInfoPtr, usize)> = selected
            .into_iter()
            .map(|(idx, rows)| (self.parts[idx].clone(), rows))
            .collect();
        let (reader, read_settings) = (self.reader.clone(), self.read_settings);
        let abort = self.abort.clone();

        run_cancellable_on_thread("vector-region-train", move |cancelled, notify| {
            let check_cancelled = || -> Result<()> {
                if cancelled.load(Ordering::Acquire) {
                    return Err(ErrorCode::AbortedQuery(
                        "Vector region training was cancelled",
                    ));
                }
                abort.try_check_aborting()
            };
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|error| {
                    ErrorCode::Internal(format!(
                        "Failed to build vector region training runtime: {error}"
                    ))
                })?;
            let samples = runtime.block_on(async {
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                check_cancelled()?;
                let mut samples = Vec::with_capacity(training_rows.saturating_mul(dimension));
                let mut columns = stream::iter(0..parts.len())
                    .map(|i| {
                        let (part, rows) = parts[i].clone();
                        read_vectors(reader.clone(), read_settings, part, rows)
                    })
                    .buffered(training_reads);
                loop {
                    let next = tokio::select! {
                        biased;
                        _ = &mut notified => {
                            return Err(ErrorCode::AbortedQuery(
                                "Vector region training was cancelled",
                            ));
                        }
                        next = columns.next() => next,
                    };
                    let Some(column) = next else {
                        break;
                    };
                    check_cancelled()?;
                    for_each_vector_row(&column?, dimension, |row| {
                        if let Some(row) = row {
                            samples.extend(row.iter().map(|value| value.0));
                        }
                        true
                    })?;
                }
                Ok::<_, ErrorCode>(samples)
            })?;
            drop(runtime);
            let rows = samples.len() / dimension;
            let model = VectorRegionModel::train_with_abort(
                samples,
                dimension,
                distance,
                regions,
                check_cancelled,
            )?;
            info!(
                "Vector region model trained: rows={rows}, regions={}, sampled_blocks={}, concurrency={training_reads}",
                model.region_count(),
                parts.len()
            );
            Ok(model)
        })
        .await
    }
}

/// Selects `(part_idx, rows_to_sample)` weighted by each part's row count so small
/// newly-inserted blocks do not dominate the training sample, while capping both the
/// number of blocks read and the total vector-column bytes read.
fn select_training_samples(
    part_stats: &[(usize, u64)],
    training_rows: usize,
    max_blocks: usize,
    max_io_bytes: u64,
) -> Vec<(usize, usize)> {
    let non_empty: Vec<(usize, usize, u64)> = part_stats
        .iter()
        .enumerate()
        .filter_map(|(idx, &(rows, bytes))| (rows > 0).then_some((idx, rows, bytes)))
        .collect();
    let total_rows: u128 = non_empty.iter().map(|&(_, rows, _)| rows as u128).sum();
    if total_rows == 0 || training_rows == 0 || max_blocks == 0 {
        return Vec::new();
    }
    let total_io: u64 = non_empty
        .iter()
        .map(|&(_, _, bytes)| bytes)
        .fold(0u64, u64::saturating_add);
    let avg_io = (total_io / non_empty.len() as u64).max(1);
    let io_blocks = usize::try_from((max_io_bytes / avg_io).max(1)).unwrap_or(usize::MAX);
    let slots = non_empty.len().min(max_blocks).min(io_blocks).max(1);

    let mut counts = vec![0usize; non_empty.len()];
    let mut pos = 0usize;
    let mut cum_end = non_empty[0].1 as u128;
    let mut prev_drawn: u128 = 0;
    for slot in 0..slots {
        let target = ((2 * slot as u128 + 1) * total_rows) / (2 * slots as u128);
        while pos + 1 < non_empty.len() && cum_end <= target {
            pos += 1;
            cum_end += non_empty[pos].1 as u128;
        }
        let drawn = (slot as u128 + 1) * training_rows as u128 / slots as u128;
        counts[pos] += (drawn - prev_drawn) as usize;
        prev_drawn = drawn;
    }
    non_empty
        .into_iter()
        .zip(counts)
        .filter_map(|((idx, _, _), want)| (want > 0).then_some((idx, want)))
        .collect()
}

/// The vectors of up to `rows` rows spread evenly over `part`.
async fn read_vectors(
    reader: Arc<BlockReader>,
    settings: ReadSettings,
    part: PartInfoPtr,
    rows: usize,
) -> Result<Column> {
    let part = FuseBlockPartInfo::from_part(&part)?;
    let selection = (rows < part.nums_rows).then(|| {
        let mut samples = (0..rows)
            .map(|i| (2 * i + 1) * part.nums_rows / (2 * rows))
            .peekable();
        let bitmap =
            Bitmap::from_iter((0..part.nums_rows).map(|row| samples.next_if_eq(&row).is_some()));
        RowSelection::from(&bitmap)
    });
    let raw = reader
        .read_files_by_merge_io(&settings, &part.data_files(), &None)
        .await?;
    let block = reader.deserialize_part(part, raw.columns_chunks()?, selection.as_ref(), None)?;
    Ok(block.get_by_offset(0).to_column())
}

#[derive(Clone, Debug)]
enum PieceData {
    Memory(DataBlock),
    Spilled(SpilledBlock),
}

#[derive(Debug)]
struct RegionPiece {
    region: usize,
    rows: usize,
    bytes: usize,
    data: PieceData,
}

/// Rows of a lane, the pieces of a region next to each other.
#[derive(Debug)]
struct RegionPieces {
    pieces: Vec<RegionPiece>,
}

/// The rows of one output block.
#[derive(Debug)]
struct BlockPieces {
    pieces: Vec<(PieceData, Range<usize>)>,
}

local_block_meta_serde!(RegionPieces);
local_block_meta_serde!(BlockPieces);

#[typetag::serde(name = "vector_region_pieces")]
impl BlockMetaInfo for RegionPieces {}

#[typetag::serde(name = "vector_block_pieces")]
impl BlockMetaInfo for BlockPieces {}

/// Trains the shared region model once on startup, then forwards blocks synchronously.
struct TransformVectorRegionTrain {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    shared: Arc<RegionShared>,
    trained: bool,
}

impl TransformVectorRegionTrain {
    fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        shared: Arc<RegionShared>,
    ) -> ProcessorPtr {
        ProcessorPtr::create(Box::new(Self {
            input,
            output,
            shared,
            trained: false,
        }))
    }
}

#[async_trait::async_trait]
impl Processor for TransformVectorRegionTrain {
    fn name(&self) -> String {
        "TransformVectorRegionTrain".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            return Ok(Event::Finished);
        }
        if !self.trained {
            return Ok(Event::Async);
        }
        if !self.output.can_push() {
            self.input.set_not_need_data();
            return Ok(Event::NeedConsume);
        }
        if self.input.has_data() {
            self.output.push_data(self.input.pull_data().unwrap());
            return Ok(Event::NeedConsume);
        }
        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        self.shared.ensure_model().await?;
        self.trained = true;
        Ok(())
    }
}

struct TransformVectorRegionScatter {
    shared: Arc<RegionShared>,
    spiller: Spiller,
    offset: usize,
    /// Buffered blocks and byte size of each region.
    regions: Vec<(Vec<DataBlock>, usize)>,
    bytes: usize,
}

impl TransformVectorRegionScatter {
    /// Takes the largest regions, until the lane keeps at most `keep` bytes.
    fn take(&mut self, keep: usize, spill: bool) -> Result<DataBlock> {
        let mut order: Vec<_> = (0..self.regions.len()).collect();
        order.sort_by_key(|region| std::cmp::Reverse(self.regions[*region].1));
        let mut pieces = Vec::new();
        for region in order {
            if self.bytes <= keep {
                break;
            }
            let (blocks, bytes) = std::mem::take(&mut self.regions[region]);
            self.bytes -= bytes;
            self.emit_region(region, blocks, spill, &mut pieces)?;
        }
        Ok(DataBlock::empty_with_meta(Box::new(RegionPieces {
            pieces,
        })))
    }

    /// Packs a region's buffered batches into chunks of at most [`MAX_SPILL_FILE_BYTES`],
    /// spilling each chunk or coalescing it in memory.
    fn emit_region(
        &self,
        region: usize,
        blocks: Vec<DataBlock>,
        spill: bool,
        pieces: &mut Vec<RegionPiece>,
    ) -> Result<()> {
        let mut blocks = blocks.into_iter().peekable();
        while let Some(first) = blocks.next() {
            let (mut rows, mut bytes) = (first.num_rows(), first.memory_size());
            let mut chunk = vec![first];
            while let Some(block) = blocks
                .next_if(|block| bytes.saturating_add(block.memory_size()) <= MAX_SPILL_FILE_BYTES)
            {
                rows += block.num_rows();
                bytes += block.memory_size();
                chunk.push(block);
            }
            let (data, piece_bytes) = if spill {
                let block = DataBlock::concat(&chunk)?;
                drop(chunk);
                let spilled = self
                    .spiller
                    .write([Ok(block)])?
                    .pop()
                    .ok_or_else(|| ErrorCode::Internal("Spilled an empty vector region"))?;
                self.shared.buffered.fetch_sub(bytes, Ordering::Relaxed);
                (PieceData::Spilled(spilled), bytes)
            } else {
                let block = if chunk.len() == 1 {
                    chunk.pop().unwrap()
                } else {
                    DataBlock::concat(&chunk)?
                };
                let new_bytes = block.memory_size();
                if new_bytes >= bytes {
                    self.shared
                        .buffered
                        .fetch_add(new_bytes - bytes, Ordering::Relaxed);
                } else {
                    self.shared
                        .buffered
                        .fetch_sub(bytes - new_bytes, Ordering::Relaxed);
                }
                (PieceData::Memory(block), new_bytes)
            };
            pieces.push(RegionPiece {
                region,
                rows,
                bytes: piece_bytes,
                data,
            });
        }
        Ok(())
    }
}

impl AccumulatingTransform for TransformVectorRegionScatter {
    const NAME: &'static str = "TransformVectorRegionScatter";

    fn transform(&mut self, data: DataBlock) -> Result<Vec<DataBlock>> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let model = self.shared.model()?;
        let buckets = model.region_count() + 1;
        self.regions.resize_with(buckets, Default::default);
        let regions = model.assign(&data.get_by_offset(self.offset).to_column())?;
        for (piece, (blocks, bytes)) in data
            .scatter(&regions, buckets)?
            .into_iter()
            .zip(&mut self.regions)
        {
            if !piece.is_empty() {
                let size = piece.memory_size();
                *bytes += size;
                self.bytes += size;
                self.shared.buffered.fetch_add(size, Ordering::Relaxed);
                blocks.push(piece);
            }
        }
        let min_spill = self
            .shared
            .memory_settings
            .spill_unit_size
            .max(buckets * MIN_SPILL_BYTES_PER_REGION)
            .min(self.shared.lane_limit);
        if self.bytes >= min_spill && self.shared.needs_spill() {
            return Ok(vec![self.take(self.bytes / 2, true)?]);
        }
        Ok(Vec::new())
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if !output || self.bytes == 0 {
            self.regions.clear();
            return Ok(Vec::new());
        }
        let spill = self.shared.needs_spill();
        Ok(vec![self.take(0, spill)?])
    }
}

struct TransformVectorRegionPlan {
    shared: Arc<RegionShared>,
    pieces: Vec<RegionPiece>,
}

impl AccumulatingTransform for TransformVectorRegionPlan {
    const NAME: &'static str = "TransformVectorRegionPlan";

    fn transform(&mut self, mut data: DataBlock) -> Result<Vec<DataBlock>> {
        let RegionPieces { pieces } = data
            .take_meta()
            .and_then(RegionPieces::downcast_from)
            .ok_or_else(|| ErrorCode::Internal("Vector region plan got an unexpected block"))?;
        self.pieces.extend(pieces);
        Ok(Vec::new())
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        let pieces = std::mem::take(&mut self.pieces);
        if !output {
            return Ok(Vec::new());
        }
        let rows: usize = pieces.iter().map(|piece| piece.rows).sum();
        if rows != self.shared.total_rows {
            return Err(ErrorCode::Internal(format!(
                "Vector regions have {rows} rows, but the source blocks {}",
                self.shared.total_rows
            )));
        }
        let spilled: usize = pieces
            .iter()
            .filter(|piece| matches!(piece.data, PieceData::Spilled(_)))
            .map(|piece| piece.bytes)
            .sum();
        let model = self.shared.model()?;
        let blocks = plan_blocks(model, pieces, self.shared.max_block);
        info!(
            "Vector regions planned: rows={rows}, regions={}, spilled_bytes={spilled}, blocks={}, max_block={:?}",
            model.region_count(),
            blocks.len(),
            self.shared.max_block
        );
        Ok(blocks
            .into_iter()
            .map(|block| DataBlock::empty_with_meta(Box::new(block)))
            .collect())
    }
}

/// Merges near regions into blocks of at most `max`. A larger region is cut into even blocks.
fn plan_blocks(
    model: &VectorRegionModel,
    pieces: Vec<RegionPiece>,
    max: RegionSize,
) -> Vec<BlockPieces> {
    let buckets = model.region_count() + 1;
    let mut sizes = vec![RegionSize::default(); buckets];
    let mut by_region: Vec<Vec<RegionPiece>> = (0..buckets).map(|_| Vec::new()).collect();
    for piece in pieces {
        sizes[piece.region].rows += piece.rows;
        sizes[piece.region].bytes += piece.bytes;
        by_region[piece.region].push(piece);
    }

    let mut blocks = Vec::new();
    for group in model.merge(&sizes, max) {
        let total = group
            .iter()
            .fold(RegionSize::default(), |total, &region| RegionSize {
                rows: total.rows + sizes[region].rows,
                bytes: total.bytes + sizes[region].bytes,
            });
        let count = total
            .rows
            .div_ceil(max.rows)
            .max(total.bytes.div_ceil(max.bytes))
            .clamp(1, total.rows.max(1));
        let block_rows = total.rows.div_ceil(count).max(1);
        let mut block = Vec::new();
        let mut room = block_rows;
        for piece in group
            .into_iter()
            .flat_map(|region| std::mem::take(&mut by_region[region]))
        {
            let mut start = 0;
            while start < piece.rows {
                let end = piece.rows.min(start + room);
                block.push((piece.data.clone(), start..end));
                room -= end - start;
                start = end;
                if room == 0 {
                    blocks.push(BlockPieces {
                        pieces: std::mem::take(&mut block),
                    });
                    room = block_rows;
                }
            }
        }
        if !block.is_empty() {
            blocks.push(BlockPieces { pieces: block });
        }
    }
    blocks
}

struct TransformVectorRegionConcat {
    spiller: Spiller,
}

impl BlockMetaTransform<BlockPieces> for TransformVectorRegionConcat {
    const UNKNOWN_MODE: UnknownMode = UnknownMode::Error;
    const NAME: &'static str = "TransformVectorRegionConcat";

    fn transform(&mut self, mut meta: BlockPieces) -> Result<Vec<DataBlock>> {
        // Prefetch a bounded batch, then decode on the processor thread in piece order.
        for batch in meta.pieces.chunks_mut(RESTORE_READS) {
            let mut reads = Vec::with_capacity(batch.len());
            for (piece, _) in batch {
                if let PieceData::Spilled(spilled) = piece {
                    let reader = self.spiller.read(vec![spilled.clone()])?;
                    reads.push((piece, reader));
                }
            }
            for (piece, mut reader) in reads {
                let block = reader
                    .read()?
                    .ok_or_else(|| ErrorCode::Internal("Restored an empty vector region"))?;
                *piece = PieceData::Memory(block);
            }
        }
        Ok(vec![concat_pieces(meta.pieces)?])
    }
}

fn concat_pieces(pieces: Vec<(PieceData, Range<usize>)>) -> Result<DataBlock> {
    let mut blocks = Vec::with_capacity(pieces.len());
    for (data, range) in pieces {
        let PieceData::Memory(block) = data else {
            return Err(ErrorCode::Internal("Vector region piece is not restored"));
        };
        if range.end > block.num_rows() {
            return Err(ErrorCode::Internal("Vector region piece lost rows"));
        }
        blocks.push(block.slice(range));
    }
    DataBlock::concat(&blocks)
}

/// Sorts the rows of a block by a layout model of its own, so that near vectors share the
/// pages of the block, and appends the sort key that the serializer drops.
struct TransformVectorBlockLayout {
    dimension: usize,
    distance: VectorDistanceType,
    offset: usize,
    key_offset: usize,
    sort_descs: Arc<[SortColumnDescription]>,
}

impl Transform for TransformVectorBlockLayout {
    const NAME: &'static str = "TransformVectorBlockLayout";

    fn transform(&mut self, mut data: DataBlock) -> Result<DataBlock> {
        if data.num_columns() != self.key_offset {
            return Err(ErrorCode::Internal(
                "Vector layout key offset does not match the block",
            ));
        }
        let column = data.get_by_offset(self.offset).to_column();
        let training_rows = layout_training_rows(self.dimension);
        let step = data.num_rows().div_ceil(training_rows).max(1);
        let mut samples = Vec::with_capacity(data.num_rows().div_ceil(step) * self.dimension);
        sample_layout_points(
            &column,
            self.dimension,
            self.distance,
            step,
            training_rows,
            &mut samples,
        )?;
        let model = VectorLayoutModel::train(
            samples,
            self.dimension,
            self.distance,
            data.num_rows().div_ceil(VECTOR_REFINE_PAGE_ROWS),
        )?;
        data.add_column(UInt64Type::from_data(model.layout_keys(&column)?));
        DataBlock::sort(&data, &self.sort_descs, None)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::Int32Type;

    use super::*;

    fn piece(region: usize, ids: Range<i32>) -> RegionPiece {
        let rows = ids.len();
        let block =
            DataBlock::new_from_columns(vec![Int32Type::from_data(ids.collect::<Vec<_>>())]);
        RegionPiece {
            region,
            rows,
            bytes: rows * 10,
            data: PieceData::Memory(block),
        }
    }

    fn ids(blocks: Vec<BlockPieces>) -> Result<Vec<Vec<i32>>> {
        let mut out = blocks
            .into_iter()
            .map(|block| {
                let col = concat_pieces(block.pieces)?.get_by_offset(0).to_column();
                let mut rows: Vec<_> = Int32Type::try_downcast_column(&col)
                    .unwrap()
                    .iter()
                    .copied()
                    .collect();
                rows.sort_unstable();
                Ok(rows)
            })
            .collect::<Result<Vec<_>>>()?;
        out.sort();
        Ok(out)
    }

    #[test]
    fn blocks_gather_a_region_from_all_lanes_and_cut_large_ones() -> Result<()> {
        let model = VectorRegionModel::train(
            [0.0, 0.0, 1000.0, 0.0].repeat(4),
            2,
            VectorDistanceType::L2,
            8,
        )?;
        let pieces = || {
            vec![
                piece(0, 0..3),
                piece(1, 10..14),
                piece(0, 3..6),
                piece(1, 14..16),
                piece(2, 20..21),
            ]
        };
        let ranges = |rs: &[Range<i32>]| {
            rs.iter()
                .map(|r| r.clone().collect::<Vec<_>>())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            ids(plan_blocks(&model, pieces(), RegionSize::new(100, 1000)))?,
            ranges(&[0..6, 10..16, 20..21])
        );
        for max in [RegionSize::new(4, 1000), RegionSize::new(100, 40)] {
            assert_eq!(
                ids(plan_blocks(&model, pieces(), max))?,
                ranges(&[0..3, 3..6, 10..13, 13..16, 20..21])
            );
        }
        Ok(())
    }

    #[test]
    fn training_samples_weight_by_rows_and_respect_io_cap() {
        let run = |stats: &[(usize, u64)], rows, max_blocks, max_io| {
            let sel = select_training_samples(stats, rows, max_blocks, max_io);
            let total: usize = sel.iter().map(|&(_, r)| r).sum();
            let large: usize = sel.iter().filter(|&&(i, _)| i < 10).map(|&(_, r)| r).sum();
            (sel.len(), total, large)
        };
        let mut stats = vec![(90_000, 100 << 20); 10];
        stats.extend(vec![(1_000, 1 << 20); 100]);
        assert_eq!(run(&stats, 10_000, 128, 32 << 30), (21, 10_000, 9_000));

        let mut many = vec![(90_000, 100 << 20); 10];
        many.extend(vec![(500, 1 << 20); 200]);
        assert_eq!(run(&many, 10_000, 100, 32 << 30), (20, 10_000, 9_000));

        let huge = vec![(400_000, 1 << 30); 128];
        let (blocks, total, _) = run(&huge, 16_000, 128, 32 << 30);
        assert_eq!((blocks, total), (32, 16_000));
    }

    #[tokio::test]
    async fn cancellable_thread_drop_is_non_blocking_and_notifies_worker() {
        let (started_tx, started_rx) = oneshot::channel();
        let (exited_tx, exited_rx) = oneshot::channel();
        let future =
            run_cancellable_on_thread("vector-region-train-test", move |cancelled, notify| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let notified = notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    let _ = started_tx.send(());
                    if !cancelled.load(Ordering::Acquire) {
                        notified.await;
                    }
                    assert!(cancelled.load(Ordering::Acquire));
                    let _ = exited_tx.send(());
                    Err::<(), _>(ErrorCode::AbortedQuery("cancelled"))
                })
            });
        let mut future = Box::pin(future);
        assert!(futures::poll!(future.as_mut()).is_pending());
        started_rx.await.unwrap();
        drop(future);
        tokio::time::timeout(std::time::Duration::from_secs(5), exited_rx)
            .await
            .expect("worker did not observe cancellation")
            .unwrap();
    }
}
