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

//! Streaming lineage-gather pipeline source with strict IO/CPU runtime separation.
//!
//! - `LineageIoProcessor` (`Event::Async`-only source) owns S3 reads and lightweight Parquet
//!   page-header cutting (`StreamCut`) on `GlobalIORuntime`, automatically aborting in-flight
//!   reads when dropped by the pipeline executor.
//! - `N` `LineageWorker` processors run all CPU work (key decoding, lineage planning, page
//!   decoding, and output block gathering) on `QueryWorkerPool` (`PipeWkr-*`) via `Event::Sync`.

use std::any::Any;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::spawn;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::AbortChecker;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockIndex;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::DataType;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::Rows;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::VariableRowConverter;
use databend_common_sql::evaluator::BlockOperator;
use databend_storages_common_io::ReadSettings;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream::FuturesUnordered;
use opendal::Buffer;
use opendal::Operator;
use parking_lot::Mutex;
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::metadata::ParquetMetaDataReader;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::cutter::DecodeWork;
use super::cutter::LeafStart;
use super::cutter::LeafStarts;
use super::cutter::MAX_WINDOW;
use super::cutter::MIN_WINDOW;
use super::cutter::StreamCut;
use super::plan::LineagePlan;
use super::plan::RECLUSTER_LINEAGE_FALLBACK;
use super::plan::RunInput;
use super::plan::TaskInput;
use super::plan::plan_lineage;
use crate::FuseBlockPartInfo;
use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::operations::TransformTtlFilter;
use crate::operations::recluster::base::ReclusterIndexInput;
use crate::operations::recluster::base::ReclusterIndexLineage;
use crate::operations::recluster::base::ReclusterIndexMergeState;
use crate::operations::recluster::base::ReclusterIndexRowRange;
use crate::statistics::ClusterStatsGenerator;

const WAIT_SLICE: Duration = Duration::from_millis(100);

/// Optional `[lo, hi)` encoded cluster-key interval assigned to this node by Virtual Key-Range
/// partitioning (`None` bound = open `-inf` / `+inf`).
pub type LineageKeyRange = (Option<Vec<u8>>, Option<Vec<u8>>);

/// Table fields the cluster keys depend on, or `None` if key operators reshape blocks.
pub fn lineage_key_fields(stats: &ClusterStatsGenerator, num_fields: usize) -> Option<Vec<usize>> {
    let mut fields: BTreeSet<usize> = stats
        .sort_descs()
        .iter()
        .filter(|d| d.offset < num_fields)
        .map(|d| d.offset)
        .collect();
    for op in &stats.eval_operators {
        match op {
            BlockOperator::Map {
                exprs,
                projections: None,
            } => {
                for expr in exprs {
                    fields.extend(expr.column_refs().into_keys().filter(|i| *i < num_fields));
                }
            }
            _ => return None,
        }
    }
    Some(fields.into_iter().collect())
}

/// Builds a key-first streaming lineage-gather pipeline fanned out to `num_serializers` serializers.
#[allow(clippy::too_many_arguments)]
pub fn build_recluster_lineage_pipeline(
    ctx: Arc<dyn TableContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    parts: &Partitions,
    total_bytes: usize,
    total_compressed: usize,
    stats: &ClusterStatsGenerator,
    mut key_fields: Vec<usize>,
    thresholds: BlockThresholds,
    enable_fixed_rows: bool,
    max_threads: usize,
    max_io_requests: usize,
    num_serializers: usize,
    memory_budget: usize,
    index_merge: Option<Arc<ReclusterIndexMergeState>>,
    ttl: Option<TransformTtlFilter>,
    key_range: Option<LineageKeyRange>,
) -> Result<()> {
    if let Some(ttl) = &ttl {
        key_fields.extend(ttl.fields());
        key_fields.sort_unstable();
        key_fields.dedup();
    }
    let schema = table.schema();
    let num_fields = schema.fields().len();
    let mk_reader = |proj: Projection| {
        BlockReader::create(
            ctx.clone(),
            table.file_owner(),
            table.get_operator(),
            schema.clone(),
            proj,
            CachePolicy::READ_ONLY,
        )
    };
    let reader = mk_reader(Projection::Columns((0..num_fields).collect()))?;
    let key_reader = mk_reader(Projection::Columns(key_fields.clone()))?;
    let read_settings = ReadSettings::from_ctx(&ctx)?;
    let input = Arc::new(TaskInput::try_create_from_parts(
        parts,
        total_bytes,
        total_compressed,
        &reader,
        num_fields,
        key_fields,
    )?);
    let workers = max_threads.max(1);
    let serializers = num_serializers.clamp(1, workers);
    let io_limit = max_io_requests.max(1);
    let var_keys = key_range
        .as_ref()
        .filter(|(lo, hi)| lo.is_some() || hi.is_some())
        .map(|_| {
            SortKeyDescription::new(
                stats.sort_descs().into(),
                DataSchemaRefExt::create(stats.out_fields.clone()),
                false,
            )
        })
        .transpose()?;
    let spec = Arc::new(OutputSpec {
        keys: SortKeyDescription::new(
            stats.sort_descs().into(),
            DataSchemaRefExt::create(stats.out_fields.clone()),
            enable_fixed_rows,
        )?,
        var_keys,
        key_range,
        enable_fixed_rows,
        thresholds,
        operators: CompoundBlockOperator::compact_map(stats.eval_operators.clone(), num_fields),
        func_ctx: stats.func_ctx.clone(),
        data_types: schema
            .fields()
            .iter()
            .map(|f| DataType::from(f.data_type()))
            .collect(),
        window: (serializers + 2).min(workers + 1),
    });
    let hub = LineageHub::create(
        input,
        reader,
        key_reader,
        read_settings,
        spec,
        index_merge.map(IndexMerge::new),
        ttl,
        table.get_operator(),
        ctx.clone().get_abort_checker(),
        ctx.get_scan_progress(),
        io_limit,
        memory_budget,
    );
    let mut items = Vec::with_capacity(workers + 1);
    let io_out = OutputPort::create();
    items.push(PipeItem::create(
        ProcessorPtr::create(Box::new(LineageIoProcessor::new(
            hub.clone(),
            io_out.clone(),
        ))),
        vec![],
        vec![io_out],
    ));
    for _ in 0..workers {
        let out = OutputPort::create();
        items.push(PipeItem::create(
            ProcessorPtr::create(Box::new(LineageWorker::new(hub.clone(), out.clone()))),
            vec![],
            vec![out],
        ));
    }
    pipeline.add_pipe(Pipe::create(0, workers + 1, items));
    pipeline.try_resize(serializers)
}

struct AbortSet<T>(FuturesUnordered<JoinHandle<T>>);
impl<T> Default for AbortSet<T> {
    fn default() -> Self {
        Self(FuturesUnordered::new())
    }
}
impl<T> Drop for AbortSet<T> {
    fn drop(&mut self) {
        for h in self.0.iter() {
            h.abort();
        }
    }
}

fn joined<T>(r: std::result::Result<Result<T>, tokio::task::JoinError>) -> Result<T> {
    r.map_err(|e| ErrorCode::Internal(format!("recluster task failed: {e}")))?
}

struct OutputSpec {
    keys: SortKeyDescription,
    var_keys: Option<SortKeyDescription>,
    key_range: Option<LineageKeyRange>,
    enable_fixed_rows: bool,
    thresholds: BlockThresholds,
    operators: Vec<BlockOperator>,
    func_ctx: FunctionContext,
    data_types: Vec<DataType>,
    window: usize,
}

impl OutputSpec {
    fn complete_block(&self, block: DataBlock) -> Result<DataBlock> {
        self.operators
            .iter()
            .try_fold(block, |b, op| op.execute(&self.func_ctx, b))
    }
}

#[derive(Clone)]
struct Slot {
    start: usize,
    end: usize,
    offset: usize,
    column: Column,
    default: bool,
    bytes: usize,
}

impl Slot {
    fn new(start: usize, column: Column, default: bool) -> Self {
        let bytes = if default {
            0
        } else {
            column.memory_size(false)
        };
        Self {
            start,
            end: start + column.len(),
            offset: start,
            column,
            default,
            bytes,
        }
    }
}

fn alive_slot(start: usize, column: Column, alive: Option<&Bitmap>) -> Option<Slot> {
    let Some(alive) = alive else {
        return Some(Slot::new(start, column, false));
    };
    let len = column.len();
    let alive = alive.clone().sliced(start, len);
    match alive.true_count() {
        0 => None,
        rows if rows == len => Some(Slot::new(start, column, false)),
        _ => {
            let column = column.filter(&alive);
            let bytes = column.memory_size(false);
            Some(Slot {
                start,
                end: start + len - alive.iter().rev().position(|bit| bit)?,
                offset: 0,
                column,
                default: false,
                bytes,
            })
        }
    }
}

enum Decoded {
    Rows(Column, usize),
    Alive { start: usize, slot: Option<Slot> },
}

impl Decoded {
    fn rows(column: Column) -> Self {
        let bytes = column.memory_size(false);
        Self::Rows(column, bytes)
    }

    fn bytes(&self) -> usize {
        match self {
            Self::Rows(_, b) => *b,
            Self::Alive { slot, .. } => slot.as_ref().map_or(0, |s| s.bytes),
        }
    }
}

enum GatherField {
    Const(Scalar),
    Slots(Vec<Slot>, Vec<(u32, u32)>),
}

struct FieldState {
    rows: usize,
    kept: usize,
    slots: VecDeque<Slot>,
    pending: BTreeMap<u32, (usize, Decoded)>,
    next_seq: u32,
    last_seq: Option<u32>,
}

impl FieldState {
    fn append(&mut self, mut slot: Slot) {
        slot.offset = self.kept;
        self.kept += slot.column.len();
        self.slots.push_back(slot);
    }

    fn insert_pending(&mut self, seq: u32, rows: usize, decoded: Decoded, total_bytes: &mut usize) {
        *total_bytes = total_bytes.saturating_add(decoded.bytes());
        if let Some((_, old)) = self.pending.insert(seq, (rows, decoded)) {
            *total_bytes = total_bytes.saturating_sub(old.bytes());
        }
    }

    fn drain_ready(
        &mut self,
        run_rows: usize,
        filter: bool,
        total_bytes: &mut usize,
    ) -> std::result::Result<Option<Column>, String> {
        while let Some((rows, decoded)) = self.pending.remove(&self.next_seq) {
            let d_bytes = decoded.bytes();
            let start = self.rows;
            if rows > run_rows - start {
                *total_bytes = total_bytes.saturating_sub(d_bytes);
                return Err(format!("decoded {} of {run_rows} rows", start + rows));
            }
            let slot = match decoded {
                Decoded::Alive { start: at, slot } if at == start => slot,
                Decoded::Alive { start: at, .. } => {
                    *total_bytes = total_bytes.saturating_sub(d_bytes);
                    return Err(format!("pages decoded from row {at} follow row {start}"));
                }
                Decoded::Rows(col, _) if filter => {
                    *total_bytes = total_bytes.saturating_sub(d_bytes);
                    return Ok(Some(col));
                }
                Decoded::Rows(col, bytes) => Some(Slot {
                    start,
                    end: start + col.len(),
                    offset: start,
                    column: col,
                    default: false,
                    bytes,
                }),
            };
            if let Some(slot) = slot.filter(|s| s.end > s.start) {
                self.append(slot);
            } else {
                *total_bytes = total_bytes.saturating_sub(d_bytes);
            }
            self.rows += rows;
            self.next_seq += 1;
        }
        if self.last_seq.is_some_and(|last| self.next_seq > last) && self.rows != run_rows {
            return Err(format!("decoded {} of {run_rows} rows", self.rows));
        }
        Ok(None)
    }

    fn release(&mut self, free: usize) -> usize {
        let mut freed = 0usize;
        while self
            .slots
            .front()
            .is_some_and(|s| !s.default && s.end <= free)
        {
            if let Some(s) = self.slots.pop_front() {
                freed = freed.saturating_add(s.bytes);
            }
        }
        freed
    }

    fn empty() -> Self {
        Self {
            rows: 0,
            kept: 0,
            slots: VecDeque::new(),
            pending: BTreeMap::new(),
            next_seq: 0,
            last_seq: None,
        }
    }

    fn loaded(rows: usize, slot: Option<Slot>) -> Self {
        Self {
            rows,
            kept: slot.as_ref().map_or(0, |s| s.column.len()),
            slots: slot.into_iter().collect(),
            pending: BTreeMap::new(),
            next_seq: 1,
            last_seq: Some(0),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OutputState {
    Waiting,
    Queued,
    Gathering,
    Ready,
    Consumed,
}

struct KeyPhaseState {
    key_reads: VecDeque<(usize, PartInfoPtr, BlockReadResult)>,
    key_blocks: Vec<Option<DataBlock>>,
    key_cols: Vec<Vec<(usize, Column)>>,
    alive: Vec<Option<Bitmap>>,
    partition_filtered_rows: u64,
    decoded_runs: usize,
}

struct StreamState {
    plan: Arc<LineagePlan>,
    fields: Vec<Vec<FieldState>>,
    ready_rows: Vec<usize>,
    pending: Vec<usize>,
    outputs: Vec<OutputState>,
    output_bytes: Vec<usize>,
    lo: usize,
    gathered_lo: usize,
    hi: usize,
    retained_outputs: usize,
    fetched: usize,
    decoded_bytes: usize,
    held_bytes: usize,
    peak_decoded_bytes: usize,
    peak_held_bytes: usize,
    budget_holds: u64,
    gathered_rows: usize,
    total_rows: usize,
    decode_queue: BTreeMap<(usize, usize, usize, u32), DecodeWork>,
    decodes_in_flight: usize,
    gather_queue: BTreeSet<usize>,
    gathers_in_flight: usize,
}

impl StreamState {
    #[inline]
    fn live_bytes(&self) -> usize {
        self.fetched
            .saturating_add(self.decoded_bytes)
            .saturating_add(self.held_bytes)
    }

    fn queue_if_ready(&mut self, output: usize) {
        if output < self.hi
            && self.pending[output] == 0
            && self.outputs[output] == OutputState::Waiting
        {
            self.outputs[output] = OutputState::Queued;
            self.gather_queue.insert(output);
        }
    }

    fn can_gather(&self, window: usize, memory_budget: usize) -> bool {
        if self.retained_outputs >= window {
            return false;
        }
        let Some(&first_ready) = self.gather_queue.first() else {
            return false;
        };
        first_ready == self.lo
            || (self.held_bytes < memory_budget
                && (first_ready <= self.gathered_lo || self.live_bytes() < memory_budget))
    }

    fn max_allowed_read_priority(&self, memory_budget: usize) -> Option<usize> {
        if self.live_bytes() < memory_budget {
            Some(usize::MAX)
        } else if self.lo == self.gathered_lo || self.held_bytes < memory_budget {
            Some(self.gathered_lo)
        } else {
            None
        }
    }

    fn workers_idle(&self, window: usize, memory_budget: usize) -> bool {
        self.decodes_in_flight == 0
            && self.decode_queue.is_empty()
            && self.gathers_in_flight == 0
            && !self.can_gather(window, memory_budget)
    }

    fn lagging_fields(&self, target_hi: usize) -> Vec<(usize, usize)> {
        self.fields
            .iter()
            .enumerate()
            .flat_map(|(r, fs)| {
                let needed = self.plan.bounds[r].at(target_hi) as usize;
                fs.iter()
                    .enumerate()
                    .filter(move |(_, f)| f.rows < needed)
                    .map(move |(f, _)| (r, f))
            })
            .collect()
    }
}

enum HubPhase {
    KeyPhase(KeyPhaseState),
    Streaming(StreamState),
    Finished,
}

struct HubInner {
    cancelled: bool,
    error: Option<ErrorCode>,
    phase: HubPhase,
}

struct IndexMerge {
    state: Arc<ReclusterIndexMergeState>,
    merged_names: Vec<String>,
    outputs: OnceLock<ReclusterIndexLineage>,
}

impl IndexMerge {
    fn new(state: Arc<ReclusterIndexMergeState>) -> Self {
        Self {
            merged_names: state.inputs.merged_names(),
            state,
            outputs: OnceLock::new(),
        }
    }

    fn output_input(&self, output: usize, output_row: u64) -> Result<ReclusterIndexInput> {
        let outputs = self
            .outputs
            .get()
            .ok_or_else(|| ErrorCode::Internal("recluster index lineage is not published"))?;
        Ok(ReclusterIndexInput {
            rows: outputs[output].clone(),
            output_row,
            merged_names: self.merged_names.clone(),
            compact: None,
        })
    }
}

enum CpuTask {
    KeyDecode {
        run_idx: usize,
        part: PartInfoPtr,
        raw: BlockReadResult,
    },
    PageDecode {
        work: DecodeWork,
        alive: Option<Bitmap>,
    },
    GatherOutput {
        output: usize,
        plan: Arc<LineagePlan>,
        fields: Vec<GatherField>,
    },
}

enum PopResult {
    Work(CpuTask),
    Wait,
    Finished,
}

struct LineageHub {
    input: Arc<TaskInput>,
    reader: Arc<BlockReader>,
    key_reader: Arc<BlockReader>,
    read_settings: ReadSettings,
    spec: Arc<OutputSpec>,
    index_merge: Option<IndexMerge>,
    ttl: Option<TransformTtlFilter>,
    operator: Operator,
    abort: AbortChecker,
    scan_progress: Arc<Progress>,
    io_limit: usize,
    raw_budget: usize,
    memory_budget: usize,
    started_at: Instant,
    inner: Mutex<HubInner>,
    io_wake: Notify,
    cpu_wake: Notify,
}

impl LineageHub {
    #[allow(clippy::too_many_arguments)]
    fn create(
        input: Arc<TaskInput>,
        reader: Arc<BlockReader>,
        key_reader: Arc<BlockReader>,
        read_settings: ReadSettings,
        spec: Arc<OutputSpec>,
        index_merge: Option<IndexMerge>,
        ttl: Option<TransformTtlFilter>,
        operator: Operator,
        abort: AbortChecker,
        scan_progress: Arc<Progress>,
        io_limit: usize,
        memory_budget: usize,
    ) -> Arc<Self> {
        let num_runs = input.runs.len();
        let phase = if num_runs == 0 {
            HubPhase::Finished
        } else {
            HubPhase::KeyPhase(KeyPhaseState {
                key_reads: VecDeque::new(),
                key_blocks: (0..num_runs).map(|_| None).collect(),
                key_cols: (0..num_runs).map(|_| Vec::new()).collect(),
                alive: (0..num_runs).map(|_| None).collect(),
                partition_filtered_rows: 0,
                decoded_runs: 0,
            })
        };
        let effective_mem_budget = if memory_budget > 0 {
            memory_budget
        } else {
            usize::MAX / 4
        };
        Arc::new(Self {
            input,
            reader,
            key_reader,
            read_settings,
            spec,
            index_merge,
            ttl,
            operator,
            abort,
            scan_progress,
            io_limit,
            raw_budget: (io_limit * MAX_WINDOW).max(256 << 20),
            memory_budget: effective_mem_budget,
            started_at: Instant::now(),
            inner: Mutex::new(HubInner {
                cancelled: false,
                error: None,
                phase,
            }),
            io_wake: Notify::new(),
            cpu_wake: Notify::new(),
        })
    }

    fn wake(&self, io: bool, cpu: bool) {
        if io {
            self.io_wake.notify_waiters();
        }
        if cpu {
            self.cpu_wake.notify_waiters();
        }
    }

    fn fail(&self, err: ErrorCode) {
        {
            let mut g = self.inner.lock();
            if g.error.is_none() {
                g.error = Some(err);
            }
        }
        self.wake(true, true);
    }

    fn cancel(&self) {
        self.inner.lock().cancelled = true;
        self.wake(true, true);
    }

    fn is_stopped(&self) -> bool {
        let g = self.inner.lock();
        g.cancelled || g.error.is_some() || matches!(g.phase, HubPhase::Finished)
    }

    fn misaligned(&self, run: usize, field: usize, detail: String) -> ErrorCode {
        let file = self.input.runs[run].fields[field]
            .first()
            .map(|l| self.input.runs[run].files[l.file].as_str())
            .unwrap_or_default();
        ErrorCode::Internal(format!(
            "{RECLUSTER_LINEAGE_FALLBACK}: recluster lineage stream cannot decode field {field} of block {file} page by page: {detail}"
        ))
    }

    async fn run_io(&self) -> Result<()> {
        self.run_key_reads().await?;
        let Some(plan) = self.wait_for_plan().await? else {
            return Ok(());
        };
        let starts = self.leaf_starts(&plan).await?;
        self.run_data_reads(plan, &starts).await
    }

    /// The pages the reads of the wide leaves start at: those of the first row this node needs.
    async fn leaf_starts(&self, plan: &LineagePlan) -> Result<LeafStarts> {
        let runs = self.input.runs.iter().zip(&plan.first_needed_row);
        let reads = runs
            .enumerate()
            .filter(|(_, (run, first))| **first > 0 && **first < run.rows)
            .map(|(idx, (run, first))| self.run_starts(idx, run, *first));
        let starts: Vec<_> = futures_util::stream::iter(reads.collect::<Vec<_>>())
            .buffer_unordered(self.io_limit)
            .try_collect()
            .await?;
        Ok(starts.into_iter().flatten().collect())
    }

    /// Empty when the file has no offset index, as those written by older versions.
    async fn run_starts(
        &self,
        run_idx: usize,
        run: &RunInput,
        first_needed: usize,
    ) -> Result<Vec<((usize, usize), LeafStart)>> {
        let mut starts = Vec::new();
        for (file_idx, path) in run.files.iter().enumerate() {
            let wide: Vec<_> = run
                .fields
                .iter()
                .enumerate()
                .filter(|(f, l)| !self.input.key_fields.contains(f) && l.len() == 1)
                .map(|(f, l)| (f, &l[0]))
                .filter(|(_, l)| l.file == file_idx && !l.repeated && l.len > MIN_WINDOW as u64)
                .collect();
            if wide.is_empty() {
                continue;
            }
            let size = self.operator.stat(path).await?.content_length();
            let tail_start = size.saturating_sub(MIN_WINDOW as u64);
            let tail = self
                .operator
                .read_with(path)
                .range(tail_start..size)
                .await?;
            let mut reader =
                ParquetMetaDataReader::new().with_offset_index_policy(PageIndexPolicy::Optional);
            match reader.try_parse_sized(&tail.to_bytes(), size) {
                Ok(()) => {}
                Err(parquet::errors::ParquetError::NeedMoreData(needed))
                    if needed <= MAX_WINDOW =>
                {
                    let more_start = size.saturating_sub(needed as u64);
                    let more = self
                        .operator
                        .read_with(path)
                        .range(more_start..size)
                        .await?;
                    if reader.try_parse_sized(&more.to_bytes(), size).is_err() {
                        continue;
                    }
                }
                Err(_) => continue,
            }
            let Ok(meta) = reader.finish() else {
                continue;
            };
            let Some(index) = meta.offset_index().and_then(|i| i.first()) else {
                continue;
            };
            let Some(rg) = meta.row_groups().first() else {
                continue;
            };
            let columns = rg.columns();
            for (field, leaf) in wide {
                let Some(col) = columns.iter().position(|c| c.byte_range().0 == leaf.offset) else {
                    continue;
                };
                let Some(col_idx) = index.get(col) else {
                    continue;
                };
                let pages = col_idx.page_locations();
                let page = pages.partition_point(|p| {
                    usize::try_from(p.first_row_index).is_ok_and(|r| r <= first_needed)
                });
                let (Some(first), Some(page)) = (pages.first(), pages.get(page.saturating_sub(1)))
                else {
                    continue;
                };
                let (Ok(first_off), Ok(page_off), Ok(page_row)) = (
                    u64::try_from(first.offset),
                    u64::try_from(page.offset),
                    usize::try_from(page.first_row_index),
                ) else {
                    continue;
                };
                let chunk_end = leaf.offset.saturating_add(leaf.len);
                if first_off < leaf.offset
                    || first_off - leaf.offset > MAX_WINDOW as u64
                    || page_off <= first_off
                    || page_off - first_off <= MIN_WINDOW as u64
                    || page_off >= chunk_end
                    || page_row == 0
                    || page_row > first_needed
                {
                    continue;
                }
                let dictionary = match leaf.offset..first_off {
                    range if range.is_empty() => Buffer::new(),
                    range => self.operator.read_with(path).range(range).await?,
                };
                starts.push(((run_idx, field), LeafStart {
                    row: page_row,
                    offset: page_off,
                    dictionary,
                }));
            }
        }
        Ok(starts)
    }

    async fn run_key_reads(&self) -> Result<()> {
        let num_runs = self.input.runs.len();
        let mut in_flight: AbortSet<Result<(usize, PartInfoPtr, BlockReadResult)>> =
            AbortSet::default();
        let mut next_run = 0usize;

        loop {
            let notified = self.io_wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let decoded_runs = {
                let g = self.inner.lock();
                if g.cancelled || g.error.is_some() {
                    return Ok(());
                }
                match &g.phase {
                    HubPhase::KeyPhase(kp) => kp.decoded_runs,
                    HubPhase::Streaming(_) | HubPhase::Finished => return Ok(()),
                }
            };
            self.abort.try_check_aborting()?;

            while next_run.saturating_sub(decoded_runs) < self.io_limit && next_run < num_runs {
                let run_idx = next_run;
                next_run += 1;
                let part = self.input.runs[run_idx].part.clone();
                let kr = self.key_reader.clone();
                let rs = self.read_settings;
                in_flight.0.push(spawn(async move {
                    let info = FuseBlockPartInfo::from_part(&part)?;
                    let data = kr
                        .read_files_by_merge_io(&rs, &info.data_files(), &None)
                        .await?;
                    Ok((run_idx, part, data))
                }));
            }
            if next_run == num_runs && in_flight.0.is_empty() {
                return Ok(());
            }

            let item = tokio::select! {
                Some(res) = in_flight.0.next(), if !in_flight.0.is_empty() => Some(res),
                _ = &mut notified => None,
                _ = tokio::time::sleep(WAIT_SLICE) => None,
            };
            if let Some(res) = item {
                let (run_idx, part, raw) = joined(res)?;
                let mut g = self.inner.lock();
                if g.cancelled || g.error.is_some() {
                    return Ok(());
                }
                if let HubPhase::KeyPhase(kp) = &mut g.phase {
                    kp.key_reads.push_back((run_idx, part, raw));
                    drop(g);
                    self.cpu_wake.notify_waiters();
                }
            }
        }
    }

    async fn wait_for_plan(&self) -> Result<Option<Arc<LineagePlan>>> {
        loop {
            let notified = self.io_wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let g = self.inner.lock();
                if g.cancelled || g.error.is_some() || matches!(g.phase, HubPhase::Finished) {
                    return Ok(None);
                }
                if let HubPhase::Streaming(st) = &g.phase {
                    return Ok(Some(st.plan.clone()));
                }
            }
            self.abort.try_check_aborting()?;
            let _ = tokio::time::timeout(WAIT_SLICE, notified).await;
        }
    }

    fn publish_decode_works(&self, works: &mut Vec<DecodeWork>) {
        let mut g = self.inner.lock();
        if g.cancelled || g.error.is_some() {
            works.clear();
            return;
        }
        if let HubPhase::Streaming(st) = &mut g.phase {
            for w in works.drain(..) {
                st.fetched += w.bytes;
                st.decode_queue
                    .insert((w.priority, w.run, w.field, w.seq), w);
            }
            drop(g);
            self.cpu_wake.notify_waiters();
        }
    }

    async fn run_data_reads(&self, plan: Arc<LineagePlan>, starts: &LeafStarts) -> Result<()> {
        let mut cut = StreamCut::new(&self.input, &plan.bounds, &plan.first_needed_row, starts)?;
        if !cut.works.is_empty() {
            self.publish_decode_works(&mut cut.works);
        }
        let mut in_flight: AbortSet<Result<(usize, usize, Buffer)>> = AbortSet::default();
        let (mut read_count, mut read_bytes) = (0u64, 0u64);

        loop {
            let notified = self.io_wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let (hi, fetched, max_read_prio, lagging_if_quiescent) = {
                let mut g = self.inner.lock();
                if g.cancelled || g.error.is_some() || matches!(g.phase, HubPhase::Finished) {
                    return Ok(());
                }
                let HubPhase::Streaming(st) = &mut g.phase else {
                    return Ok(());
                };
                let workers_idle = st.workers_idle(self.spec.window, self.memory_budget);
                if in_flight.0.is_empty() && workers_idle && st.lo == st.outputs.len() {
                    if st.gathered_rows != st.total_rows {
                        return Err(ErrorCode::Internal(format!(
                            "recluster lineage stream gathered {} of {} rows",
                            st.gathered_rows, st.total_rows
                        )));
                    }
                    log::info!(
                        event = "recluster.lineage_stream_finished",
                        runs = self.input.runs.len(),
                        reads = read_count,
                        read_bytes = read_bytes,
                        peak_decoded_bytes = st.peak_decoded_bytes,
                        peak_held_bytes = st.peak_held_bytes,
                        budget_holds = st.budget_holds,
                        elapsed :? = self.started_at.elapsed();
                        "Recluster lineage stream finished"
                    );
                    g.phase = HubPhase::Finished;
                    drop(g);
                    self.cpu_wake.notify_waiters();
                    return Ok(());
                }
                let max_prio = st.max_allowed_read_priority(self.memory_budget);
                let check_hi = match max_prio {
                    Some(usize::MAX) => st.hi,
                    Some(p) => (p + 1).min(st.hi),
                    None => st.lo,
                };
                let has_waiting_output =
                    st.lo < check_hi && st.outputs[st.lo..check_hi].contains(&OutputState::Waiting);
                let lagging = (in_flight.0.is_empty() && workers_idle && has_waiting_output)
                    .then(|| st.lagging_fields(check_hi));
                (st.hi, st.fetched, max_prio, lagging)
            };
            self.abort.try_check_aborting()?;

            if hi > cut.hi {
                cut.hi = hi;
                for u in std::mem::take(&mut cut.parked) {
                    if cut.units[u].parked {
                        cut.push_candidate(u, &self.input, &plan.bounds);
                    }
                }
            }

            let mut spawned = false;
            let mut held_by_budget = false;
            let mut deferred = Vec::new();
            while in_flight.0.len() < self.io_limit {
                let Some(Reverse((_, _, _, unit, epoch))) = cut.candidates.pop() else {
                    break;
                };
                if epoch != cut.units[unit].epoch || cut.units[unit].parked {
                    continue;
                }
                let Some(w) = cut.window(unit, &self.input, &plan.bounds) else {
                    continue;
                };
                if !w.eligible {
                    cut.units[unit].parked = true;
                    cut.parked.push(unit);
                    continue;
                }
                let ru = &mut cut.units[unit];
                let over_mem = max_read_prio.is_none_or(|max_p| w.priority > max_p);
                if !ru.once && (fetched > self.raw_budget || over_mem) {
                    deferred.push((w.priority, unit));
                    held_by_budget |= over_mem;
                    continue;
                }
                ru.fetched = w.range.end;
                ru.once = false;
                let range = ru.offset + w.range.start as u64..ru.offset + w.range.end as u64;
                let loc = self.input.runs[ru.run].files[ru.file].clone();
                read_count += 1;
                read_bytes += range.end - range.start;
                let op = self.operator.clone();
                in_flight.0.push(spawn(async move {
                    Ok((unit, w.range.start, op.read_with(&loc).range(range).await?))
                }));
                cut.push_candidate(unit, &self.input, &plan.bounds);
                spawned = true;
            }
            for (prio, unit) in deferred {
                let ru = &cut.units[unit];
                cut.candidates
                    .push(Reverse((!ru.once, prio, ru.run, unit, ru.epoch)));
            }
            if held_by_budget {
                let mut g = self.inner.lock();
                if let HubPhase::Streaming(st) = &mut g.phase {
                    st.budget_holds += 1;
                }
            }

            if !spawned && let Some(lagging) = lagging_if_quiescent {
                cut.flush_or_unblock(&lagging, &self.input, &plan.bounds)?;
                if !cut.works.is_empty() {
                    self.publish_decode_works(&mut cut.works);
                }
                continue;
            }

            let mut first = None;
            tokio::select! {
                Some(res) = in_flight.0.next(), if !in_flight.0.is_empty() => first = Some(res),
                _ = &mut notified, if in_flight.0.len() < self.io_limit => {}
                _ = tokio::time::sleep(WAIT_SLICE) => {}
            }

            if let Some(res) = first {
                let (unit, start, buf) = joined(res)?;
                cut.add_bytes(unit, start, buf, &self.input, &plan.bounds)?;
                while let Some(res) =
                    futures_util::FutureExt::now_or_never(in_flight.0.next()).flatten()
                {
                    // Every read may be done by now: let other tasks of the runtime run.
                    tokio::task::yield_now().await;
                    let (unit, start, buf) = joined(res)?;
                    cut.add_bytes(unit, start, buf, &self.input, &plan.bounds)?;
                }
                if !cut.works.is_empty() {
                    self.publish_decode_works(&mut cut.works);
                }
            }
        }
    }

    fn try_pop_work(&self) -> Result<PopResult> {
        self.abort.try_check_aborting()?;
        let mut g = self.inner.lock();
        if let Some(err) = &g.error {
            return Err(err.clone());
        }
        if g.cancelled {
            return Ok(PopResult::Finished);
        }
        match &mut g.phase {
            HubPhase::Finished => Ok(PopResult::Finished),
            HubPhase::KeyPhase(kp) => Ok(match kp.key_reads.pop_front() {
                Some((run_idx, part, raw)) => {
                    PopResult::Work(CpuTask::KeyDecode { run_idx, part, raw })
                }
                None => PopResult::Wait,
            }),
            HubPhase::Streaming(st) => {
                if st.can_gather(self.spec.window, self.memory_budget)
                    && let Some(output) = st.gather_queue.pop_first()
                {
                    let fields = build_gather_fields(st, &self.reader, &self.spec, output);
                    let plan = st.plan.clone();
                    st.outputs[output] = OutputState::Gathering;
                    st.gathers_in_flight += 1;
                    st.retained_outputs += 1;
                    return Ok(PopResult::Work(CpuTask::GatherOutput {
                        output,
                        plan,
                        fields,
                    }));
                }
                if let Some((_, w)) = st.decode_queue.pop_first() {
                    st.decodes_in_flight += 1;
                    let alive = st.plan.alive[w.run].clone();
                    return Ok(PopResult::Work(CpuTask::PageDecode { work: w, alive }));
                }
                Ok(PopResult::Wait)
            }
        }
    }

    fn execute_cpu_task(&self, task: CpuTask) -> Result<Option<(usize, DataBlock)>> {
        let res = match task {
            CpuTask::KeyDecode { run_idx, part, raw } => self.exec_key_decode(run_idx, part, raw),
            CpuTask::PageDecode { work, alive } => self.exec_page_decode(work, alive),
            CpuTask::GatherOutput {
                output,
                plan,
                fields,
            } => self.exec_gather_output(output, plan, fields),
        };
        if let Err(err) = &res {
            self.fail(err.clone());
        }
        res
    }

    fn exec_key_decode(
        &self,
        run_idx: usize,
        part: PartInfoPtr,
        raw: BlockReadResult,
    ) -> Result<Option<(usize, DataBlock)>> {
        let run = &self.input.runs[run_idx];
        let kblk = self.key_reader.deserialize_chunks_with_part_info(
            part,
            raw.columns_chunks()?,
            &FuseStorageFormat::Parquet,
        )?;
        drop(raw);
        if kblk.num_rows() != run.rows {
            return Err(ErrorCode::Internal(format!(
                "recluster key block of run {run_idx} has {} of {} rows",
                kblk.num_rows(),
                run.rows
            )));
        }
        let cols: Vec<_> = self
            .input
            .key_fields
            .iter()
            .enumerate()
            .filter(|(_, f)| !run.fields[**f].is_empty())
            .map(|(i, &f)| (f, kblk.get_by_offset(i).to_column()))
            .collect();
        let entries = self
            .spec
            .data_types
            .iter()
            .enumerate()
            .map(|(f, dt)| match cols.iter().find(|(kf, _)| *kf == f) {
                Some((_, c)) => c.clone().into(),
                None if self.input.key_fields.contains(&f) => BlockEntry::new_const_column(
                    dt.clone(),
                    self.reader.default_value(f).clone(),
                    run.rows,
                ),
                None => BlockEntry::new_const_column(DataType::Null, Scalar::Null, run.rows),
            })
            .collect();
        let block = self
            .spec
            .complete_block(DataBlock::new(entries, run.rows))?;
        let range_alive = match (&self.spec.key_range, &self.spec.var_keys) {
            (Some((lo, hi)), Some(var_keys)) if lo.is_some() || hi.is_some() => {
                let enc = VariableRowConverter::new(var_keys.clone())?.convert(&block)?;
                if (1..enc.len()).any(|r| enc.row(r - 1) > enc.row(r)) {
                    return Err(ErrorCode::Internal(format!(
                        "{RECLUSTER_LINEAGE_FALLBACK}: recluster input run is not ordered"
                    )));
                }
                let mut kept = 0usize;
                let bm = Bitmap::from_iter((0..enc.len()).map(|r| {
                    let k = enc.row(r);
                    let ok =
                        lo.as_deref().is_none_or(|l| k >= l) && hi.as_deref().is_none_or(|h| k < h);
                    if ok {
                        kept += 1;
                    }
                    ok
                }));
                if kept == enc.len() { None } else { Some(bm) }
            }
            _ => None,
        };
        let ttl_alive = match &self.ttl {
            Some(ttl) => ttl.alive_rows_in_mask(&block, range_alive.as_ref())?,
            None => None,
        };
        let part_filtered = range_alive
            .as_ref()
            .map_or(0u64, |b| b.len().saturating_sub(b.true_count()) as u64);
        let alive = match (ttl_alive, range_alive) {
            (Some(a), Some(b)) => Some(&a & &b),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };

        let plan_inputs = {
            let mut g = self.inner.lock();
            if g.cancelled || g.error.is_some() {
                return Ok(None);
            }
            if let HubPhase::KeyPhase(kp) = &mut g.phase {
                kp.key_blocks[run_idx] = Some(block);
                kp.key_cols[run_idx] = cols;
                kp.alive[run_idx] = alive;
                kp.partition_filtered_rows += part_filtered;
                kp.decoded_runs += 1;
                if kp.decoded_runs == self.input.runs.len() {
                    let blocks = kp
                        .key_blocks
                        .iter_mut()
                        .map(|b| {
                            b.take()
                                .ok_or_else(|| ErrorCode::Internal("recluster key block missing"))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    Some((
                        blocks,
                        std::mem::take(&mut kp.key_cols),
                        std::mem::take(&mut kp.alive),
                        kp.partition_filtered_rows,
                    ))
                } else {
                    None
                }
            } else {
                None
            }
        };

        if let Some((key_blocks, key_cols, alive, part_filtered)) = plan_inputs {
            return self.exec_plan_lineage(key_blocks, key_cols, alive, part_filtered);
        }
        self.io_wake.notify_waiters();
        Ok(None)
    }

    fn exec_plan_lineage(
        &self,
        key_blocks: Vec<DataBlock>,
        mut key_cols: Vec<Vec<(usize, Column)>>,
        alive: Vec<Option<Bitmap>>,
        partition_filtered_rows: u64,
    ) -> Result<Option<(usize, DataBlock)>> {
        let row_bytes: Vec<f64> = self
            .input
            .runs
            .iter()
            .map(|r| r.bytes as f64 / r.rows as f64)
            .collect();
        let mut plan = plan_lineage(
            self.spec.keys.clone(),
            self.spec.enable_fixed_rows,
            &key_blocks,
            alive,
            &row_bytes,
            &self.spec.thresholds,
        )?;
        drop(key_blocks);
        let outputs = plan.ranges.len();
        let plan_rows = plan.lineage.len();
        // Note: `self.ttl.alive_rows_in_mask(&block, range_alive.as_ref())` in `decode_key_run`
        // already recorded `ttl_expired` (owned expired rows only) into `ttl.deleted_rows()`.
        let ttl_expired = plan.filtered_rows().saturating_sub(partition_filtered_rows);
        if outputs == 0 {
            if let Some(merge) = &self.index_merge {
                if plan.filtered_rows() == 0 {
                    return Err(ErrorCode::Internal(
                        "recluster lineage produced no outputs for index merge",
                    ));
                }
                merge
                    .state
                    .abort_with_partition_filtered(partition_filtered_rows);
            }
            self.inner.lock().phase = HubPhase::Finished;
            self.wake(true, true);
            return Ok(None);
        }

        if let Some(merge) = &self.index_merge {
            let rows = source_rows_from_plan(&self.input, &plan);
            merge.state.set_lineage_with_partition_filtered(
                rows.clone(),
                ttl_expired,
                partition_filtered_rows,
            );
            let _ = merge.outputs.set(rows);
        }
        plan.number_alive_rows();
        let plan = Arc::new(plan);

        let num_runs = self.input.runs.len();
        let mut fields = Vec::with_capacity(num_runs);
        let mut default_slots: Vec<Option<Slot>> = vec![None; self.spec.data_types.len()];
        let mut initial_decoded_bytes = 0usize;
        for (run_idx, run) in self.input.runs.iter().enumerate() {
            let mut rf: Vec<_> = run
                .fields
                .iter()
                .enumerate()
                .map(|(f, leaves)| {
                    if leaves.is_empty() {
                        let slot = default_slots[f]
                            .get_or_insert_with(|| {
                                let col = ColumnBuilder::repeat(
                                    &self.reader.default_value(f).as_ref(),
                                    1,
                                    &self.spec.data_types[f],
                                )
                                .build();
                                Slot::new(0, col, true)
                            })
                            .clone();
                        FieldState::loaded(run.rows, Some(slot))
                    } else {
                        FieldState::empty()
                    }
                })
                .collect();
            for (f, col) in std::mem::take(&mut key_cols[run_idx]) {
                let rows = col.len();
                let slot = alive_slot(0, col, plan.alive[run_idx].as_ref());
                initial_decoded_bytes =
                    initial_decoded_bytes.saturating_add(slot.as_ref().map_or(0, |s| s.bytes));
                rf[f] = FieldState::loaded(rows, slot);
            }
            fields.push(rf);
        }

        let (mut ready_rows, mut pending) = (vec![0usize; num_runs], vec![0usize; outputs]);
        for run in 0..num_runs {
            let ready = fields[run]
                .iter()
                .map(|f| f.rows)
                .min()
                .unwrap_or(self.input.runs[run].rows);
            ready_rows[run] = ready;
            for &(o, _) in plan.bounds[run].spans_after(ready) {
                pending[o as usize] += 1;
            }
        }

        let hi = self.spec.window.clamp(1, outputs);
        let mut st = StreamState {
            plan,
            fields,
            ready_rows,
            pending,
            outputs: vec![OutputState::Waiting; outputs],
            output_bytes: vec![0; outputs],
            lo: 0,
            gathered_lo: 0,
            hi,
            retained_outputs: 0,
            fetched: 0,
            decoded_bytes: initial_decoded_bytes,
            held_bytes: 0,
            peak_decoded_bytes: initial_decoded_bytes,
            peak_held_bytes: 0,
            budget_holds: 0,
            gathered_rows: 0,
            total_rows: plan_rows,
            decode_queue: BTreeMap::new(),
            decodes_in_flight: 0,
            gather_queue: BTreeSet::new(),
            gathers_in_flight: 0,
        };
        for o in 0..hi {
            st.queue_if_ready(o);
        }
        {
            let mut g = self.inner.lock();
            if g.cancelled || g.error.is_some() {
                return Ok(None);
            }
            g.phase = HubPhase::Streaming(st);
        }
        self.wake(true, true);
        Ok(None)
    }

    fn exec_page_decode(
        &self,
        w: DecodeWork,
        alive: Option<Bitmap>,
    ) -> Result<Option<(usize, DataBlock)>> {
        let run_rows = self.input.runs[w.run].rows;
        let (decoded_rows, decoded) = if w.chunks.is_empty() {
            // Fast path: 100%-dead leading pages (`< first_needed_row`) skip CPU decompression.
            let skipped = w.rows.unwrap_or(0);
            let start = w.start.unwrap_or(0);
            (skipped, Decoded::Alive { start, slot: None })
        } else {
            let column = self
                .reader
                .decode_field_pages(w.field, w.max_rows, &w.chunks)
                .map_err(|e| self.misaligned(w.run, w.field, e.message()))?;
            let decoded_rows = column.len();
            if let Some(expected) = w.rows.filter(|&r| r != decoded_rows) {
                return Err(self.misaligned(
                    w.run,
                    w.field,
                    format!("decoded {decoded_rows} rows from pages of {expected} rows"),
                ));
            }
            let decoded = match (w.start, &alive) {
                (Some(start), Some(alive)) if start + decoded_rows <= alive.len() => {
                    Decoded::Alive {
                        start,
                        slot: alive_slot(start, column, Some(alive)),
                    }
                }
                _ => Decoded::rows(column),
            };
            (decoded_rows, decoded)
        };

        let mut batch = (w.seq, decoded_rows, decoded);
        let mut first = true;
        loop {
            let (filter, wake_io, wake_cpu) = {
                let mut g = self.inner.lock();
                if g.cancelled || g.error.is_some() {
                    return Ok(None);
                }
                let HubPhase::Streaming(st) = &mut g.phase else {
                    return Ok(None);
                };
                let fs = &mut st.fields[w.run][w.field];
                if first {
                    st.fetched = st.fetched.saturating_sub(w.bytes);
                    if w.last {
                        fs.last_seq = Some(w.seq);
                    }
                    first = false;
                }
                let (seq, rows, decoded) = batch;
                fs.insert_pending(seq, rows, decoded, &mut st.decoded_bytes);
                let filter = fs
                    .drain_ready(run_rows, alive.is_some(), &mut st.decoded_bytes)
                    .map_err(|detail| self.misaligned(w.run, w.field, detail))?
                    .map(|col| (fs.next_seq, fs.rows, col));
                st.peak_decoded_bytes = st.peak_decoded_bytes.max(st.decoded_bytes);
                if filter.is_none() {
                    st.decodes_in_flight = st.decodes_in_flight.saturating_sub(1);
                }
                let ready = st.fields[w.run]
                    .iter()
                    .map(|f| f.rows)
                    .min()
                    .unwrap_or(run_rows);
                let old = st.ready_rows[w.run];
                if ready > old {
                    st.ready_rows[w.run] = ready;
                    let plan = st.plan.clone();
                    for &(o, _) in plan.bounds[w.run].spans_between(old, ready) {
                        let o = o as usize;
                        st.pending[o] -= 1;
                        st.queue_if_ready(o);
                    }
                }
                (
                    filter,
                    (st.fetched <= self.raw_budget
                        && st.max_allowed_read_priority(self.memory_budget).is_some())
                        || st.workers_idle(self.spec.window, self.memory_budget),
                    st.can_gather(self.spec.window, self.memory_budget),
                )
            };
            self.wake(wake_io, wake_cpu);
            let Some((seq, start, column)) = filter else {
                return Ok(None);
            };
            let rows = column.len();
            let slot = alive_slot(start, column, alive.as_ref());
            batch = (seq, rows, Decoded::Alive { start, slot });
        }
    }

    fn exec_gather_output(
        &self,
        output: usize,
        plan: Arc<LineagePlan>,
        fields: Vec<GatherField>,
    ) -> Result<Option<(usize, DataBlock)>> {
        let mut block = gather_output(&plan, &self.spec, output, fields)?;
        let block_bytes = block.memory_size();
        self.scan_progress.incr(&ProgressValues {
            rows: block.num_rows(),
            bytes: block_bytes,
        });
        if let Some(merge) = &self.index_merge {
            let input = merge.output_input(output, plan.ranges[output].start as u64)?;
            block = block.add_meta(Some(Box::new(input)))?;
        }

        let (wake_io, wake_cpu) = {
            let mut g = self.inner.lock();
            if let HubPhase::Streaming(st) = &mut g.phase {
                st.gathers_in_flight = st.gathers_in_flight.saturating_sub(1);
                if st.outputs[output] != OutputState::Consumed {
                    st.outputs[output] = OutputState::Ready;
                    st.output_bytes[output] = block_bytes;
                    st.held_bytes = st.held_bytes.saturating_add(block_bytes);
                    st.peak_held_bytes = st.peak_held_bytes.max(st.held_bytes);
                }
                st.gathered_rows += st.plan.ranges[output].len();
                let old_gathered_lo = st.gathered_lo;
                let outputs = st.outputs.len();
                while st.gathered_lo < outputs
                    && matches!(
                        st.outputs[st.gathered_lo],
                        OutputState::Ready | OutputState::Consumed
                    )
                {
                    st.gathered_lo += 1;
                }
                let free_upto = st.gathered_lo;
                for (run, run_fields) in st.fields.iter_mut().enumerate() {
                    let free = st.plan.bounds[run].at(free_upto) as usize;
                    for f in run_fields {
                        st.decoded_bytes = st.decoded_bytes.saturating_sub(f.release(free));
                    }
                }
                (
                    st.gathered_lo > old_gathered_lo
                        || st.live_bytes() < self.memory_budget
                        || st.workers_idle(self.spec.window, self.memory_budget),
                    st.can_gather(self.spec.window, self.memory_budget)
                        || !st.decode_queue.is_empty(),
                )
            } else {
                (false, false)
            }
        };
        self.wake(wake_io, wake_cpu);
        Ok(Some((output, block)))
    }

    fn on_output_consumed(&self, output: usize) {
        let (wake_io, wake_cpu) = {
            let mut g = self.inner.lock();
            if let HubPhase::Streaming(st) = &mut g.phase {
                if st.outputs[output] == OutputState::Consumed {
                    return;
                }
                st.outputs[output] = OutputState::Consumed;
                let freed = std::mem::replace(&mut st.output_bytes[output], 0);
                st.held_bytes = st.held_bytes.saturating_sub(freed);
                st.retained_outputs = st.retained_outputs.saturating_sub(1);
                let outputs = st.outputs.len();
                while st.lo < outputs && st.outputs[st.lo] == OutputState::Consumed {
                    st.lo += 1;
                }
                st.gathered_lo = st.gathered_lo.max(st.lo);
                let old_hi = st.hi;
                st.hi = (st.lo + self.spec.window).min(outputs).max(old_hi);
                for o in old_hi..st.hi {
                    st.queue_if_ready(o);
                }
                (
                    st.hi > old_hi
                        || st.lo == outputs
                        || st.max_allowed_read_priority(self.memory_budget).is_some()
                        || st.workers_idle(self.spec.window, self.memory_budget),
                    st.can_gather(self.spec.window, self.memory_budget),
                )
            } else {
                (false, false)
            }
        };
        self.wake(wake_io, wake_cpu);
    }
}

struct LineageIoProcessor {
    hub: Arc<LineageHub>,
    output: Arc<OutputPort>,
    started: bool,
    done: bool,
}

impl LineageIoProcessor {
    fn new(hub: Arc<LineageHub>, output: Arc<OutputPort>) -> Self {
        Self {
            hub,
            output,
            started: false,
            done: false,
        }
    }
}

impl Drop for LineageIoProcessor {
    fn drop(&mut self) {
        if !self.done {
            self.hub.cancel();
        }
    }
}

#[async_trait::async_trait]
impl Processor for LineageIoProcessor {
    fn name(&self) -> String {
        "ReclusterLineageIo".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.hub.cancel();
            self.done = true;
            return Ok(Event::Finished);
        }
        if self.done || self.hub.is_stopped() {
            self.done = true;
            self.output.finish();
            return Ok(Event::Finished);
        }
        if !self.started {
            if !self.output.can_push() {
                return Ok(Event::NeedConsume);
            }
            self.started = true;
            if let Some(merge) = &self.hub.index_merge {
                merge.state.start();
            }
        }
        Ok(Event::Async)
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        let res = self.hub.run_io().await;
        self.done = true;
        if let Err(err) = &res {
            self.hub.fail(err.clone());
        }
        res
    }
}

enum WorkerState {
    Idle,
    Work(CpuTask),
    Output { output: usize, block: DataBlock },
    Wait,
    Finished,
}

struct LineageWorker {
    hub: Arc<LineageHub>,
    output: Arc<OutputPort>,
    state: WorkerState,
    unconsumed_output: Option<usize>,
}

impl LineageWorker {
    fn new(hub: Arc<LineageHub>, output: Arc<OutputPort>) -> Self {
        Self {
            hub,
            output,
            state: WorkerState::Idle,
            unconsumed_output: None,
        }
    }
}

impl Drop for LineageWorker {
    fn drop(&mut self) {
        if let Some(output) = self.unconsumed_output.take() {
            self.hub.on_output_consumed(output);
        }
    }
}

#[async_trait::async_trait]
impl Processor for LineageWorker {
    fn name(&self) -> String {
        "ReclusterLineageWorker".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if (self.output.can_push() || self.output.is_finished())
            && let Some(prev) = self.unconsumed_output.take()
        {
            self.hub.on_output_consumed(prev);
        }
        if self.output.is_finished() {
            self.hub.cancel();
            return Ok(Event::Finished);
        }
        match &self.state {
            WorkerState::Work(_) => return Ok(Event::Sync),
            WorkerState::Wait => return Ok(Event::Async),
            WorkerState::Finished => {
                self.output.finish();
                return Ok(Event::Finished);
            }
            WorkerState::Output { .. } => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                let WorkerState::Output { output, block } =
                    std::mem::replace(&mut self.state, WorkerState::Idle)
                else {
                    unreachable!()
                };
                self.output.push_data(Ok(block));
                self.unconsumed_output = Some(output);
                return Ok(Event::NeedConsume);
            }
            WorkerState::Idle => {}
        }
        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }
        match self.hub.try_pop_work()? {
            PopResult::Work(task) => {
                self.state = WorkerState::Work(task);
                Ok(Event::Sync)
            }
            PopResult::Wait => {
                self.state = WorkerState::Wait;
                Ok(Event::Async)
            }
            PopResult::Finished => {
                self.state = WorkerState::Finished;
                self.output.finish();
                Ok(Event::Finished)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        let WorkerState::Work(task) = std::mem::replace(&mut self.state, WorkerState::Idle) else {
            return Err(ErrorCode::Internal(
                "recluster lineage worker has no synchronous work",
            ));
        };
        if let Some((output, block)) = self.hub.execute_cpu_task(task)? {
            self.state = WorkerState::Output { output, block };
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        if !matches!(self.state, WorkerState::Wait) {
            return Err(ErrorCode::Internal(
                "recluster lineage worker has no async wait",
            ));
        }
        loop {
            let notified = self.hub.cpu_wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.hub.try_pop_work()? {
                PopResult::Work(task) => {
                    self.state = WorkerState::Work(task);
                    return Ok(());
                }
                PopResult::Finished => {
                    self.state = WorkerState::Finished;
                    return Ok(());
                }
                PopResult::Wait => {}
            }
            let _ = tokio::time::timeout(WAIT_SLICE, notified).await;
            self.hub.abort.try_check_aborting()?;
        }
    }
}

fn source_rows_from_plan(input: &TaskInput, plan: &LineagePlan) -> ReclusterIndexLineage {
    let mut outputs = Vec::with_capacity(plan.ranges.len());
    for range in &plan.ranges {
        let mut rows: Vec<ReclusterIndexRowRange> = Vec::new();
        for &(run, row) in &plan.lineage[range.clone()] {
            let source = input.runs[run as usize].part_idx;
            match rows.last_mut() {
                Some(last) if last.source == source && last.rows.end == row => {
                    last.rows.end = row + 1;
                }
                _ => rows.push(ReclusterIndexRowRange {
                    source,
                    rows: row..row + 1,
                }),
            }
        }
        outputs.push(Arc::new(rows));
    }
    Arc::new(outputs)
}

fn build_gather_fields(
    st: &StreamState,
    reader: &BlockReader,
    spec: &OutputSpec,
    output: usize,
) -> Vec<GatherField> {
    let runs = st.fields.len();
    (0..spec.data_types.len())
        .map(|field| {
            let (mut slots, mut ranges, mut all_default) =
                (Vec::new(), vec![(0u32, 0u32); runs], true);
            for (run, r) in ranges.iter_mut().enumerate() {
                let (start, end) = st.plan.bounds[run].range(output);
                if start == end {
                    continue;
                }
                r.0 = slots.len() as u32;
                for slot in &st.fields[run][field].slots {
                    if slot.default {
                        slots.push(slot.clone());
                        break;
                    }
                    if slot.start >= end {
                        break;
                    }
                    if slot.end > start {
                        all_default = false;
                        slots.push(slot.clone());
                    }
                }
                r.1 = slots.len() as u32;
            }
            if all_default {
                GatherField::Const(reader.default_value(field).clone())
            } else {
                GatherField::Slots(slots, ranges)
            }
        })
        .collect()
}

fn gather_output(
    plan: &LineagePlan,
    spec: &OutputSpec,
    output: usize,
    fields: Vec<GatherField>,
) -> Result<DataBlock> {
    let lineage = &plan.lineage[plan.ranges[output].clone()];
    let rows = lineage.len();
    let entries = fields
        .into_iter()
        .enumerate()
        .map(|(field, src)| {
            Ok(match src {
                GatherField::Const(sc) => {
                    BlockEntry::new_const_column(spec.data_types[field].clone(), sc, rows)
                }
                GatherField::Slots(slots, ranges) => {
                    gather_column(lineage, &slots, &ranges)?.into()
                }
            })
        })
        .collect::<Result<Vec<_>>>()?;
    spec.complete_block(DataBlock::new(entries, rows))
}

fn gather_column(lineage: &[BlockIndex], slots: &[Slot], ranges: &[(u32, u32)]) -> Result<Column> {
    let missing = |row: usize, run: usize| {
        ErrorCode::Internal(format!("recluster gather misses row {row} of run {run}"))
    };
    let mut cursor: Vec<u32> = ranges.iter().map(|r| r.0).collect();
    let mut indices = Vec::with_capacity(lineage.len());
    for &(run, row) in lineage {
        let (run, row) = (run as usize, row as usize);
        let mut idx = cursor[run] as usize;
        loop {
            let Some(slot) = slots.get(idx).filter(|_| idx < ranges[run].1 as usize) else {
                return Err(missing(row, run));
            };
            if slot.default {
                indices.push((idx as u32, 0));
                break;
            }
            let Some(pos) = row.checked_sub(slot.offset) else {
                return Err(missing(row, run));
            };
            if pos < slot.column.len() {
                indices.push((idx as u32, pos as u32));
                break;
            }
            idx += 1;
        }
        cursor[run] = idx as u32;
    }
    let columns: Vec<_> = slots.iter().map(|s| s.column.clone()).collect();
    Ok(Column::take_column_indices(&columns, &indices))
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int32Type;

    use super::*;

    #[test]
    fn test_gather_column_across_slots_and_skipped_rows() -> Result<()> {
        let slots = vec![
            Slot::new(2, Int32Type::from_data(vec![20, 30]), false),
            Slot::new(4, Int32Type::from_data(vec![40]), false),
            Slot::new(0, Int32Type::from_data(vec![-1]), true),
        ];
        let ranges = [(0, 2), (2, 3)];
        let col = gather_column(&[(0, 2), (1, 7), (0, 3), (0, 4), (1, 8)], &slots, &ranges)?;
        assert_eq!(col, Int32Type::from_data(vec![20, -1, 30, 40, -1]));

        let alive = Bitmap::from_iter([true, false, false, true, false, true, false, false]);
        let first = alive_slot(
            0,
            Int32Type::from_data(vec![0, 10, 20, 30, 40, 50]),
            Some(&alive),
        )
        .unwrap();
        assert_eq!(first.end, 6);
        assert_eq!(first.column, Int32Type::from_data(vec![0, 30, 50]));
        assert!(alive_slot(6, Int32Type::from_data(vec![60, 70]), Some(&alive)).is_none());

        let mut field = FieldState::empty();
        let mut total_bytes = 0usize;
        // Simulated zero-chunk skip of 4 leading dead rows followed by 2 alive rows.
        field.insert_pending(
            0,
            4,
            Decoded::Alive {
                start: 0,
                slot: None,
            },
            &mut total_bytes,
        );
        field.insert_pending(
            1,
            2,
            Decoded::Alive {
                start: 4,
                slot: Some(Slot::new(4, Int32Type::from_data(vec![400, 500]), false)),
            },
            &mut total_bytes,
        );
        assert!(
            field
                .drain_ready(6, true, &mut total_bytes)
                .unwrap()
                .is_none()
        );
        assert_eq!((field.rows, field.kept, field.slots[0].offset), (6, 2, 0));
        assert_eq!(
            gather_column(&[(0, 0), (0, 1)], &[field.slots[0].clone()], &[(0, 1)])?,
            Int32Type::from_data(vec![400, 500])
        );
        Ok(())
    }
}
