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
use databend_common_catalog::table_context::TableContextQueryState;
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
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::FuseStorageFormat;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::BlockReadResult;
use databend_common_storages_fuse::io::BlockReader;
use databend_common_storages_fuse::operations::ReclusterIndexInput;
use databend_common_storages_fuse::operations::ReclusterIndexLineage;
use databend_common_storages_fuse::operations::ReclusterIndexMergeState;
use databend_common_storages_fuse::operations::ReclusterIndexRowRange;
use databend_common_storages_fuse::operations::TransformTtlFilter;
use databend_common_storages_fuse::statistics::ClusterStatsGenerator;
use databend_storages_common_io::ReadSettings;
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use opendal::Buffer;
use opendal::Operator;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::cutter::DecodeWork;
use super::cutter::MAX_WINDOW;
use super::cutter::StreamCut;
use super::plan::LineagePlan;
use super::plan::RECLUSTER_LINEAGE_FALLBACK;
use super::plan::TaskInput;
use super::plan::plan_lineage;
use crate::sessions::QueryContext;
use crate::sessions::TableContextProgress;

const WAIT_SLICE: Duration = Duration::from_millis(100);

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
/// With `ttl`, the key phase also reads the TTL columns, and the output and the index merge
/// leave out the expired rows.
#[allow(clippy::too_many_arguments)]
pub fn build_recluster_lineage_pipeline(
    ctx: Arc<QueryContext>,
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
    let tctx: Arc<dyn TableContext> = ctx.clone();
    let read_settings = ReadSettings::from_ctx(&tctx)?;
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
    let spec = Arc::new(OutputSpec {
        keys: SortKeyDescription::new(
            stats.sort_descs().into(),
            DataSchemaRefExt::create(stats.out_fields.clone()),
            enable_fixed_rows,
        )?,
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
    /// Physical span, excluding expired trailing rows that no output will request.
    start: usize,
    end: usize,
    /// First row in the filtered run.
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

/// The slot of `column`, the rows of a run from `start`, keeping only the rows `alive`
/// marks; `None` if all of them expired. The caller checks that the rows are in the run.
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

/// The decoded rows of one decode work.
enum Decoded {
    Rows(Column, usize),
    /// Already kept to the unexpired rows from `start`; `None` if all of them expired.
    Alive {
        start: usize,
        slot: Option<Slot>,
    },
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
    // Called in sequence order, even when decode jobs finish out of order.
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

    /// Publish consecutive batches. While a batch is filtered outside the lock,
    /// leave next_seq at its empty entry so later batches cannot pass it.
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
    /// Survival masks for decoded runs. `None` means all rows survive.
    alive: Vec<Option<Bitmap>>,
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

    /// Returns true if the lowest-numbered ready output can be gathered now.
    ///
    /// Deadlock-freedom invariant: `output == self.lo` is ALWAYS allowed whenever
    /// `retained_outputs < window` (and since `hi <= lo + window`, `outputs[lo] == Queued`
    /// implies `retained_outputs <= window - 1 < window`). When `held_bytes < memory_budget`,
    /// `output <= gathered_lo` is also allowed so gathering `gathered_lo` frees `fs.slots`;
    /// speculative gathers `> gathered_lo` require `live_bytes() < memory_budget`.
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

    /// Highest output priority whose S3 page reads may proceed right now, or `None` when
    /// `outputs[lo]` is already gathered (`lo < gathered_lo`) and unconsumed output blocks
    /// alone already exceed `memory_budget`.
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
                let needed = self.plan.bounds[r][target_hi] as usize;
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

/// Bridge from the lineage stream to the parallel index merge worker.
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
        /// The unexpired rows of the work's run, read when the work was taken.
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

/// Shared coordinator between `LineageIoProcessor` (`GlobalIORuntime`) and
/// `LineageWorker` CPU processors (`QueryWorkerPool` `PipeWkr-*`).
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
        self.run_data_reads(plan).await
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

            // Bound total un-decoded key reads (in-flight S3 reads + queued raw key_reads
            // + active KeyDecodes) by `io_limit` so slow CPU decoding cannot retain unbounded
            // raw MergeIO buffers.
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

    async fn run_data_reads(&self, plan: Arc<LineagePlan>) -> Result<()> {
        let mut cut = StreamCut::new(&self.input, &plan.bounds);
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
                None => BlockEntry::new_const_column(
                    dt.clone(),
                    self.reader.default_value(f).clone(),
                    run.rows,
                ),
            })
            .collect();
        let block = self
            .spec
            .complete_block(DataBlock::new(entries, run.rows))?;
        // Keep the expired rows: the merge checks whole runs, and the fields are gathered
        // by row number in the run.
        let alive = match &self.ttl {
            Some(ttl) => ttl.alive_rows(&block)?,
            None => None,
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
                    ))
                } else {
                    None
                }
            } else {
                None
            }
        };

        if let Some((key_blocks, key_cols, alive)) = plan_inputs {
            return self.exec_plan_lineage(key_blocks, key_cols, alive);
        }
        self.io_wake.notify_waiters();
        Ok(None)
    }

    fn exec_plan_lineage(
        &self,
        key_blocks: Vec<DataBlock>,
        mut key_cols: Vec<Vec<(usize, Column)>>,
        alive: Vec<Option<Bitmap>>,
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
        let outputs = plan.ranges.len();
        let plan_rows = plan.lineage.len();
        if outputs == 0 {
            if let Some(merge) = &self.index_merge {
                // Only a TTL leaves no output: every row expired.
                if plan.expired_rows() == 0 {
                    return Err(ErrorCode::Internal(
                        "recluster lineage produced no outputs for index merge",
                    ));
                }
                merge.state.abort();
            }
            self.inner.lock().phase = HubPhase::Finished;
            self.wake(true, true);
            return Ok(None);
        }

        if let Some(merge) = &self.index_merge {
            // Publish physical row numbers before renumbering the surviving rows.
            let rows = source_rows_from_plan(&self.input, &plan);
            merge.state.set_lineage(rows.clone(), plan.expired_rows());
            let _ = merge.outputs.set(rows);
        }
        plan.number_alive_rows();
        let plan = Arc::new(plan);

        let num_runs = self.input.runs.len();
        let mut fields = Vec::with_capacity(num_runs);
        let mut initial_decoded_bytes = 0usize;
        for (run_idx, run) in self.input.runs.iter().enumerate() {
            let mut rf: Vec<_> = run
                .fields
                .iter()
                .enumerate()
                .map(|(f, leaves)| {
                    if leaves.is_empty() {
                        let col = ColumnBuilder::repeat(
                            &self.reader.default_value(f).as_ref(),
                            1,
                            &self.spec.data_types[f],
                        )
                        .build();
                        FieldState::loaded(run.rows, Some(Slot::new(0, col, true)))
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
            let bounds = &plan.bounds[run];
            for o in 0..outputs {
                if bounds[o] < bounds[o + 1] && (bounds[o + 1] as usize) > ready {
                    pending[o] += 1;
                }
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
        let column = self
            .reader
            .decode_field_pages(w.field, w.max_rows, &w.chunks)
            .map_err(|e| self.misaligned(w.run, w.field, e.message()))?;
        let run_rows = self.input.runs[w.run].rows;
        let decoded_rows = column.len();
        if let Some(expected) = w.rows.filter(|&r| r != decoded_rows) {
            return Err(self.misaligned(
                w.run,
                w.field,
                format!("decoded {decoded_rows} rows from pages of {expected} rows"),
            ));
        }
        // Drop the expired rows here, outside the lock, when the first row is known.
        let decoded = match (w.start, &alive) {
            (Some(start), Some(alive)) if start + decoded_rows <= alive.len() => Decoded::Alive {
                start,
                slot: alive_slot(start, column, Some(alive)),
            },
            _ => Decoded::rows(column),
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
                    let first = st.plan.bounds[w.run].partition_point(|&b| (b as usize) <= old);
                    let end = st.plan.bounds[w.run].partition_point(|&b| (b as usize) <= ready);
                    for o in first.saturating_sub(1)..end.saturating_sub(1) {
                        if st.plan.bounds[w.run][o] < st.plan.bounds[w.run][o + 1] {
                            st.pending[o] -= 1;
                            st.queue_if_ready(o);
                        }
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
                    let free = st.plan.bounds[run][free_upto] as usize;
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

/// Pure async S3 I/O source processor in the lineage pipe: owns all in-flight reads and
/// aborts them automatically when dropped by the pipeline executor.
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
        // Start once the pipeline pulls this task so queued node tasks do not prefetch early.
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

/// Coalesces per-output `(run, row)` lineage into consecutive ranges per original part index.
/// The rows must still be numbered as stored, so expired rows split the ranges.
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
                let (start, end) = (
                    st.plan.bounds[run][output] as usize,
                    st.plan.bounds[run][output + 1] as usize,
                );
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
    use databend_common_catalog::table_context::CheckAbort;
    use databend_common_expression::DataField;
    use databend_common_expression::FromData;
    use databend_common_expression::SortColumnDescription;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberColumn;
    use databend_common_expression::types::NumberDataType;
    use databend_common_pipeline::core::InputPort;
    use databend_common_pipeline::core::port::connect;
    use databend_common_storages_fuse::io::TableFileOwner;
    use databend_storages_common_table_meta::meta::Compression;
    use opendal::services::Memory;

    use super::super::plan::RunInput;
    use super::*;
    use crate::test_kits::TestFixture;

    fn connected_ports() -> (
        Arc<OutputPort>,
        Arc<InputPort>,
        Arc<OutputPort>,
        Arc<InputPort>,
    ) {
        let (io_out, io_down) = (OutputPort::create(), InputPort::create());
        let (w_out, w_down) = (OutputPort::create(), InputPort::create());
        unsafe {
            connect(&io_down, &io_out);
            connect(&w_down, &w_out);
        }
        (io_out, io_down, w_out, w_down)
    }

    #[test]
    fn test_gather_column_across_slots() -> Result<()> {
        let slots = vec![
            Slot::new(2, Int32Type::from_data(vec![20, 30]), false),
            Slot::new(4, Int32Type::from_data(vec![40]), false),
            Slot::new(0, Int32Type::from_data(vec![-1]), true),
        ];
        let ranges = [(0, 2), (2, 3)];
        let col = gather_column(&[(0, 2), (1, 7), (0, 3), (0, 4), (1, 8)], &slots, &ranges)?;
        assert_eq!(col, Int32Type::from_data(vec![20, -1, 30, 40, -1]));
        for (row, msg) in [(1, "misses row 1"), (5, "misses row 5")] {
            assert!(
                gather_column(&[(0, row)], &slots, &ranges)
                    .unwrap_err()
                    .message()
                    .contains(msg)
            );
        }
        Ok(())
    }

    #[test]
    fn test_filter_pending_batch_blocks_later_rows() {
        let mut field = FieldState::empty();
        let mut total_bytes = 0usize;
        let page = || Decoded::rows(Int32Type::from_data(vec![42]));
        field.insert_pending(0, 1, page(), &mut total_bytes);
        assert!(
            field
                .drain_ready(2, true, &mut total_bytes)
                .unwrap()
                .is_some()
        );
        assert_eq!(total_bytes, 0);
        // Another worker finishes while batch 0 is being filtered.
        field.insert_pending(1, 1, page(), &mut total_bytes);
        assert!(
            field
                .drain_ready(2, true, &mut total_bytes)
                .unwrap()
                .is_none()
        );
        assert_eq!((field.next_seq, field.rows), (0, 0));

        let expired = Decoded::Alive {
            start: 0,
            slot: None,
        };
        field.insert_pending(0, 1, expired, &mut total_bytes);
        let col = field
            .drain_ready(2, true, &mut total_bytes)
            .unwrap()
            .unwrap();
        let slot = Some(Slot::new(1, col, false));
        let expected_bytes = slot.as_ref().unwrap().bytes;
        field.insert_pending(1, 1, Decoded::Alive { start: 1, slot }, &mut total_bytes);
        assert!(
            field
                .drain_ready(2, true, &mut total_bytes)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            (field.next_seq, field.rows, field.kept, total_bytes),
            (2, 2, 1, expected_bytes)
        );
        total_bytes = total_bytes.saturating_sub(field.release(2));
        assert_eq!(total_bytes, 0);
        field.insert_pending(2, 1, page(), &mut total_bytes);
        assert!(field.drain_ready(2, true, &mut total_bytes).is_err());
    }

    #[test]
    fn test_gather_column_skips_expired_rows() -> Result<()> {
        // Run 0 decodes rows 0..6 and 6..8; only rows 0, 3 and 5 are alive.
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
        // A single slot including the expired tail must also release at row 6.
        let whole = alive_slot(
            0,
            Int32Type::from_data((0..8).collect::<Vec<_>>()),
            Some(&alive),
        );
        let mut field = FieldState::loaded(8, whole);
        field.release(5);
        assert_eq!(field.slots.len(), 1);
        field.release(6);
        assert!(field.slots.is_empty());

        // Offsets survive eviction, skipped pages and a following unfiltered page.
        field.append(Slot::new(8, Int32Type::from_data(vec![80, 90]), false));
        assert_eq!(field.slots[0].offset, 3);
        field.release(9);
        assert_eq!(field.slots.len(), 1);
        field.release(10);
        assert!(field.slots.is_empty());

        // Run 1 has no expired rows.
        let slots = vec![
            first,
            Slot::new(0, Int32Type::from_data(vec![100, 101]), false),
        ];
        let ranges = [(0, 1), (1, 2)];
        let lineage = [(0, 0), (1, 0), (0, 1), (0, 2), (1, 1)];
        // Later outputs may gather first from the same slot.
        let tail = gather_column(&lineage[3..], &slots, &ranges)?;
        let head = gather_column(&lineage[..3], &slots, &ranges)?;
        assert_eq!(tail, Int32Type::from_data(vec![50, 101]));
        assert_eq!(head, Int32Type::from_data(vec![0, 100, 30]));
        assert!(gather_column(&[(0, 3)], &slots, &ranges).is_err());
        Ok(())
    }

    async fn create_test_hub(num_runs: usize) -> Result<(TestFixture, Arc<LineageHub>)> {
        struct NeverAbort;
        impl CheckAbort for NeverAbort {
            fn try_check_aborting(&self) -> Result<()> {
                Ok(())
            }
        }
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let tctx: Arc<dyn TableContext> = ctx.clone();
        let operator = Operator::new(Memory::default())?.finish();
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "k",
            TableDataType::Number(NumberDataType::Int32),
        )]));
        let owner = Arc::new(TableFileOwner::new("test.t".to_string(), false));
        let mk = || {
            BlockReader::create(
                tctx.clone(),
                owner.clone(),
                operator.clone(),
                schema.clone(),
                Projection::Columns(vec![0]),
                CachePolicy::READ_ONLY,
            )
        };
        let data_schema = DataSchemaRefExt::create(vec![DataField::new(
            "k",
            DataType::Number(NumberDataType::Int32),
        )]);
        let spec = Arc::new(OutputSpec {
            keys: SortKeyDescription::new(
                Arc::from(vec![SortColumnDescription {
                    offset: 0,
                    asc: true,
                    nulls_first: false,
                }]),
                data_schema,
                false,
            )?,
            enable_fixed_rows: false,
            thresholds: BlockThresholds::default(),
            operators: vec![],
            func_ctx: FunctionContext::default(),
            data_types: vec![DataType::Number(NumberDataType::Int32)],
            window: 2,
        });
        let dummy_part: PartInfoPtr = FuseBlockPartInfo::create(
            "1/2/_b/0.parquet".to_string(),
            None,
            0,
            10,
            std::collections::HashMap::new(),
            None,
            Compression::None,
            None,
            None,
            None,
            vec![],
        );
        let runs = (0..num_runs)
            .map(|idx| RunInput {
                part: dummy_part.clone(),
                part_idx: idx as u32,
                files: vec!["1/2/_b/0.parquet".to_string()],
                rows: 10,
                fields: vec![vec![]],
                bytes: 40,
            })
            .collect();
        Ok((
            fixture,
            LineageHub::create(
                Arc::new(TaskInput {
                    runs,
                    key_fields: vec![0],
                }),
                mk()?,
                mk()?,
                ReadSettings::default(),
                spec,
                None,
                None,
                operator,
                Arc::new(NeverAbort),
                ctx.get_scan_progress(),
                4,
                0,
            ),
        ))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_lineage_empty_runs_finish_immediately() -> Result<()> {
        let (_fixture, hub) = create_test_hub(0).await?;
        let (io_out, io_down, w_out, w_down) = connected_ports();
        io_down.set_need_data();
        w_down.set_need_data();
        let mut io_proc = LineageIoProcessor::new(hub.clone(), io_out);
        let mut worker = LineageWorker::new(hub, w_out);
        assert!(matches!(io_proc.event()?, Event::Finished));
        assert!(io_down.is_finished());
        assert!(matches!(worker.event()?, Event::Finished));
        assert!(w_down.is_finished());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_lineage_io_processor_drop_cancels_hub_and_wakes_workers() -> Result<()> {
        let (_fixture, hub) = create_test_hub(1).await?;
        let (io_out, io_down, w_out, w_down) = connected_ports();
        let mut io_proc = LineageIoProcessor::new(hub.clone(), io_out);
        assert!(matches!(io_proc.event()?, Event::NeedConsume));
        io_down.set_need_data();
        assert!(matches!(io_proc.event()?, Event::Async));

        w_down.set_need_data();
        let mut worker = LineageWorker::new(hub.clone(), w_out);
        assert!(matches!(worker.event()?, Event::Async));
        let worker_task = spawn(async move {
            worker.async_process().await?;
            worker.event()
        });
        tokio::task::yield_now().await;

        drop(io_proc);
        assert!(hub.is_stopped());
        let ev = tokio::time::timeout(Duration::from_secs(1), worker_task)
            .await
            .expect("waiting LineageWorker must wake immediately when LineageIoProcessor drops")
            .unwrap()?;
        assert!(matches!(ev, Event::Finished));
        assert!(w_down.is_finished());
        assert_eq!(Arc::strong_count(&hub), 1);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_lineage_worker_early_output_finish_cancels_io_processor() -> Result<()> {
        let (_fixture, hub) = create_test_hub(1).await?;
        let (io_out, io_down, w_out, w_down) = connected_ports();
        io_down.set_need_data();
        let mut io_proc = LineageIoProcessor::new(hub.clone(), io_out);
        let mut worker = LineageWorker::new(hub.clone(), w_out);

        w_down.finish();
        assert!(matches!(worker.event()?, Event::Finished));
        assert!(hub.is_stopped());
        assert!(matches!(io_proc.event()?, Event::Finished));
        assert!(io_down.is_finished());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_key_reads_stay_bounded_by_io_limit_until_key_decode_completes() -> Result<()> {
        use databend_common_storages_fuse::io::WriteSettings;
        use databend_common_storages_fuse::io::serialize_block;

        struct NeverAbort;
        impl CheckAbort for NeverAbort {
            fn try_check_aborting(&self) -> Result<()> {
                Ok(())
            }
        }

        let _fixture = TestFixture::setup().await?;
        let ctx = _fixture.new_query_ctx().await?;
        let tctx: Arc<dyn TableContext> = ctx.clone();
        let operator = Operator::new(Memory::default())?.finish();
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "k",
            TableDataType::Number(NumberDataType::Int32),
        )]));
        let num_runs = 5usize;
        let io_limit = 2usize;
        let mut runs = Vec::with_capacity(num_runs);
        for idx in 0..num_runs {
            let path = format!("1/2/_b/{idx}.parquet");
            let base = (idx as i32) * 10;
            let block = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![
                base,
                base + 1,
                base + 2,
                base + 3,
            ])]);
            let (col_metas, bytes) = serialize_block(&WriteSettings::default(), &schema, block)?;
            operator.write(&path, bytes).await?;
            let part = FuseBlockPartInfo::create(
                path.clone(),
                None,
                0,
                4,
                col_metas,
                None,
                Compression::Zstd,
                None,
                None,
                None,
                vec![],
            );
            runs.push(RunInput {
                part,
                part_idx: idx as u32,
                files: vec![path],
                rows: 4,
                fields: vec![vec![]],
                bytes: 16,
            });
        }

        let owner = Arc::new(TableFileOwner::new("test.t".to_string(), false));
        let mk = || {
            BlockReader::create(
                tctx.clone(),
                owner.clone(),
                operator.clone(),
                schema.clone(),
                Projection::Columns(vec![0]),
                CachePolicy::READ_ONLY,
            )
        };
        let data_schema = DataSchemaRefExt::create(vec![DataField::new(
            "k",
            DataType::Number(NumberDataType::Int32),
        )]);
        let spec = Arc::new(OutputSpec {
            keys: SortKeyDescription::new(
                Arc::from(vec![SortColumnDescription {
                    offset: 0,
                    asc: true,
                    nulls_first: false,
                }]),
                data_schema,
                false,
            )?,
            enable_fixed_rows: false,
            thresholds: BlockThresholds::default(),
            operators: vec![],
            func_ctx: FunctionContext::default(),
            data_types: vec![DataType::Number(NumberDataType::Int32)],
            window: 2,
        });
        let hub = LineageHub::create(
            Arc::new(TaskInput {
                runs,
                key_fields: vec![0],
            }),
            mk()?,
            mk()?,
            ReadSettings::default(),
            spec,
            None,
            None,
            operator,
            Arc::new(NeverAbort),
            ctx.get_scan_progress(),
            io_limit,
            0,
        );

        let hub_io = hub.clone();
        let io_task = databend_common_base::runtime::GlobalIORuntime::instance()
            .spawn(async move { hub_io.run_key_reads().await });

        // Wait until the first `io_limit` reads complete and queue up without any worker decoding.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let queued = {
                    let g = hub.inner.lock();
                    match &g.phase {
                        HubPhase::KeyPhase(kp) => kp.key_reads.len(),
                        _ => 0,
                    }
                };
                if queued == io_limit {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("initial key reads did not reach io_limit");

        // Give run_key_reads extra time to verify it does NOT read beyond io_limit while
        // KeyDecode has not completed.
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(
            !io_task.is_finished(),
            "run_key_reads must wait for KeyDecode completion instead of finishing early"
        );
        {
            let g = hub.inner.lock();
            let HubPhase::KeyPhase(kp) = &g.phase else {
                panic!("expected KeyPhase");
            };
            assert_eq!(kp.key_reads.len(), io_limit);
            assert_eq!(kp.decoded_runs, 0);
        }

        // Decode all 5 runs via LineageWorker; run_key_reads must refill and finish cleanly.
        let (_, _, w_out, w_down) = connected_ports();
        w_down.set_need_data();
        let mut worker = LineageWorker::new(hub.clone(), w_out);
        for _ in 0..num_runs {
            loop {
                match worker.event()? {
                    Event::Sync => {
                        worker.process()?;
                        break;
                    }
                    Event::Async => worker.async_process().await?,
                    other => panic!("unexpected worker event during key phase: {other:?}"),
                }
            }
        }
        tokio::time::timeout(Duration::from_secs(10), io_task)
            .await
            .expect("run_key_reads did not complete after all key decodes finished")
            .unwrap()?;
        assert!(matches!(hub.inner.lock().phase, HubPhase::Streaming(_)));
        Ok(())
    }

    struct NeverAbort;
    impl CheckAbort for NeverAbort {
        fn try_check_aborting(&self) -> Result<()> {
            Ok(())
        }
    }

    struct LineageStreamHarness {
        _fixture: TestFixture,
        hub: Arc<LineageHub>,
        io_task: JoinHandle<Result<()>>,
        workers: Vec<LineageWorker>,
        downs: Vec<Arc<InputPort>>,
    }

    impl LineageStreamHarness {
        #[allow(clippy::too_many_arguments)]
        async fn setup(
            full_schema: Arc<TableSchema>,
            operator: Operator,
            parts: Vec<PartInfoPtr>,
            total_bytes: usize,
            total_compressed: usize,
            rows_per_output: usize,
            window: usize,
            num_workers: usize,
            io_limit: usize,
            memory_budget: usize,
        ) -> Result<Self> {
            let fixture = TestFixture::setup().await?;
            let ctx = fixture.new_query_ctx().await?;
            let tctx: Arc<dyn TableContext> = ctx.clone();
            let num_fields = full_schema.fields().len();
            let owner = Arc::new(TableFileOwner::new("test.lineage".to_string(), false));
            let reader = BlockReader::create(
                tctx.clone(),
                owner.clone(),
                operator.clone(),
                full_schema.clone(),
                Projection::Columns((0..num_fields).collect()),
                CachePolicy::READ_ONLY,
            )?;
            let key_reader = BlockReader::create(
                tctx,
                owner,
                operator.clone(),
                full_schema.clone(),
                Projection::Columns(vec![0]),
                CachePolicy::READ_ONLY,
            )?;
            let input = Arc::new(TaskInput::try_create_from_parts(
                &Partitions::create(
                    databend_common_catalog::plan::PartitionsShuffleKind::Seq,
                    parts,
                ),
                total_bytes,
                total_compressed,
                &reader,
                num_fields,
                vec![0],
            )?);
            let spec = Arc::new(OutputSpec {
                keys: SortKeyDescription::new(
                    Arc::from(vec![SortColumnDescription {
                        offset: 0,
                        asc: true,
                        nulls_first: false,
                    }]),
                    DataSchemaRefExt::create(vec![DataField::new(
                        "k",
                        DataType::Number(NumberDataType::Int32),
                    )]),
                    false,
                )?,
                enable_fixed_rows: false,
                thresholds: BlockThresholds {
                    max_rows_per_block: rows_per_output,
                    min_rows_per_block: rows_per_output,
                    ..BlockThresholds::default()
                },
                operators: vec![],
                func_ctx: FunctionContext::default(),
                data_types: full_schema
                    .fields()
                    .iter()
                    .map(|f| DataType::from(f.data_type()))
                    .collect(),
                window,
            });
            let hub = LineageHub::create(
                input,
                reader,
                key_reader,
                ReadSettings::default(),
                spec,
                None,
                None,
                operator,
                Arc::new(NeverAbort),
                ctx.get_scan_progress(),
                io_limit,
                memory_budget,
            );
            let hub_io = hub.clone();
            let io_task = databend_common_base::runtime::GlobalIORuntime::instance()
                .spawn(async move { hub_io.run_io().await });
            let mut workers = Vec::with_capacity(num_workers);
            let mut downs = Vec::with_capacity(num_workers);
            for _ in 0..num_workers {
                let (out, down) = (OutputPort::create(), InputPort::create());
                unsafe {
                    connect(&down, &out);
                }
                down.set_need_data();
                workers.push(LineageWorker::new(hub.clone(), out));
                downs.push(down);
            }
            Ok(Self {
                _fixture: fixture,
                hub,
                io_task,
                workers,
                downs,
            })
        }

        fn drive_workers(&mut self) -> Result<()> {
            loop {
                let mut progressed = false;
                for w in &mut self.workers {
                    if matches!(w.state, WorkerState::Wait) {
                        w.state = WorkerState::Idle;
                    }
                    match w.event()? {
                        Event::Sync => {
                            w.process()?;
                            let _ = w.event()?;
                            progressed = true;
                        }
                        Event::Async => w.state = WorkerState::Idle,
                        Event::NeedConsume | Event::Finished | Event::NeedData => {}
                    }
                }
                if !progressed {
                    return Ok(());
                }
            }
        }

        async fn pull_next_block(&mut self) -> Result<DataBlock> {
            let idx = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    self.drive_workers()?;
                    if let Some(i) = self.downs.iter().position(|d| d.has_data()) {
                        return Ok::<usize, ErrorCode>(i);
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("timed out waiting for ready output block")?;
            let block = self.downs[idx].pull_data().unwrap()?;
            self.downs[idx].set_need_data();
            let _ = self.workers[idx].event()?;
            Ok(block)
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_gathered_outputs_stay_bounded_by_window_independent_of_worker_count() -> Result<()>
    {
        use databend_common_storages_fuse::io::WriteSettings;
        use databend_common_storages_fuse::io::serialize_block;

        let operator = Operator::new(Memory::default())?.finish();
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "k",
            TableDataType::Number(NumberDataType::Int32),
        )]));
        let (num_runs, window, num_workers) = (8usize, 3usize, 16usize);
        let (mut parts, mut total_compressed, mut expected_keys) = (Vec::new(), 0usize, Vec::new());
        for idx in 0..num_runs {
            let path = format!("1/2/_b/w{idx}.parquet");
            let base = (idx as i32) * 10;
            let vals = vec![base, base + 1, base + 2, base + 3];
            expected_keys.extend_from_slice(&vals);
            let (col_metas, bytes) = serialize_block(
                &WriteSettings::default(),
                &schema,
                DataBlock::new_from_columns(vec![Int32Type::from_data(vals)]),
            )?;
            total_compressed += bytes.len();
            let flen = bytes.len() as u64;
            operator.write(&path, bytes).await?;
            parts.push(FuseBlockPartInfo::create(
                path,
                None,
                flen,
                4,
                col_metas,
                None,
                Compression::Zstd,
                None,
                None,
                None,
                vec![],
            ));
        }

        let mut env = LineageStreamHarness::setup(
            schema,
            operator,
            parts,
            num_runs * 16,
            total_compressed,
            4,
            window,
            num_workers,
            4,
            0,
        )
        .await?;

        tokio::time::timeout(Duration::from_secs(10), async {
            while !matches!(env.hub.inner.lock().phase, HubPhase::Streaming(_)) {
                env.drive_workers()?;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok::<_, ErrorCode>(())
        })
        .await
        .expect("key phase timed out")?;

        env.drive_workers()?;
        tokio::time::sleep(Duration::from_millis(80)).await;
        env.drive_workers()?;
        assert!(!env.io_task.is_finished());
        assert_eq!(env.downs.iter().filter(|d| d.has_data()).count(), window);
        {
            let g = env.hub.inner.lock();
            let HubPhase::Streaming(st) = &g.phase else {
                panic!("expected Streaming phase");
            };
            assert_eq!(st.outputs.len(), num_runs);
            assert_eq!(st.retained_outputs, window);
            assert_eq!((st.lo, st.hi, st.gathered_lo), (0, window, window));
        }

        let mut received_keys = Vec::with_capacity(expected_keys.len());
        while received_keys.len() < expected_keys.len() {
            let block = env.pull_next_block().await?;
            let Column::Number(NumberColumn::Int32(buf)) = block.get_by_offset(0).to_column()
            else {
                panic!("expected Int32 column");
            };
            received_keys.extend(buf.iter().copied());
            env.drive_workers()?;
            let g = env.hub.inner.lock();
            if let HubPhase::Streaming(st) = &g.phase {
                assert!(st.retained_outputs <= window);
            }
        }

        tokio::time::timeout(Duration::from_secs(10), env.io_task)
            .await
            .expect("run_io did not finish")
            .unwrap()?;
        assert!(matches!(env.hub.inner.lock().phase, HubPhase::Finished));
        for (w, d) in env.workers.iter_mut().zip(env.downs.iter()) {
            if matches!(w.state, WorkerState::Wait) {
                w.state = WorkerState::Idle;
            }
            assert!(matches!(w.event()?, Event::Finished));
            assert!(d.is_finished());
        }
        received_keys.sort_unstable();
        assert_eq!(received_keys, expected_keys);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_lineage_byte_budget_bounds_speculative_reads_and_gathers_without_deadlock()
    -> Result<()> {
        use databend_common_expression::types::StringType;
        use databend_common_storages_fuse::io::WriteSettings;
        use databend_common_storages_fuse::io::serialize_block;

        let operator = Operator::new(Memory::default())?.finish();
        let schema = Arc::new(TableSchema::new(vec![
            TableField::new("k", TableDataType::Number(NumberDataType::Int32)),
            TableField::new("payload", TableDataType::String),
        ]));
        let (num_runs, window, num_workers) = (6usize, 4usize, 8usize);
        let (mut parts, mut total_compressed, mut expected_keys) = (Vec::new(), 0usize, Vec::new());
        for idx in 0..num_runs {
            let path = format!("1/2/_b/b{idx}.parquet");
            let base = (idx as i32) * 10;
            let vals = vec![base, base + 1, base + 2, base + 3];
            let strs: Vec<String> = vals
                .iter()
                .map(|v| format!("payload-{v:04}-{}", "x".repeat(256)))
                .collect();
            expected_keys.extend_from_slice(&vals);
            let (col_metas, bytes) = serialize_block(
                &WriteSettings::default(),
                &schema,
                DataBlock::new_from_columns(vec![
                    Int32Type::from_data(vals),
                    StringType::from_data(strs),
                ]),
            )?;
            total_compressed += bytes.len();
            let flen = bytes.len() as u64;
            operator.write(&path, bytes).await?;
            parts.push(FuseBlockPartInfo::create(
                path,
                None,
                flen,
                4,
                col_metas,
                None,
                Compression::Zstd,
                None,
                None,
                None,
                vec![],
            ));
        }

        // 1-byte `memory_budget` forces `retained_outputs == 1 < window = 4`, yet `lo` always
        // progresses without deadlock across all 6 outputs.
        let mut env = LineageStreamHarness::setup(
            schema,
            operator,
            parts,
            num_runs * 1200,
            total_compressed,
            4,
            window,
            num_workers,
            4,
            1,
        )
        .await?;

        tokio::time::timeout(Duration::from_secs(10), async {
            while !env.downs.iter().any(|d| d.has_data()) {
                env.drive_workers()?;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok::<_, ErrorCode>(())
        })
        .await
        .expect("output 0 did not become ready under 1-byte budget")?;

        tokio::time::sleep(Duration::from_millis(80)).await;
        env.drive_workers()?;
        assert_eq!(env.downs.iter().filter(|d| d.has_data()).count(), 1);
        {
            let g = env.hub.inner.lock();
            let HubPhase::Streaming(st) = &g.phase else {
                panic!("expected Streaming phase");
            };
            assert_eq!(st.retained_outputs, 1);
            assert!(st.held_bytes > 0 && st.budget_holds > 0);
        }

        let mut received_keys = Vec::with_capacity(expected_keys.len());
        while received_keys.len() < expected_keys.len() {
            let block = env.pull_next_block().await?;
            assert_eq!(block.num_columns(), 2);
            let Column::Number(NumberColumn::Int32(buf)) = block.get_by_offset(0).to_column()
            else {
                panic!("expected Int32 column");
            };
            received_keys.extend(buf.iter().copied());
        }

        tokio::time::timeout(Duration::from_secs(10), env.io_task)
            .await
            .expect("run_io did not finish under 1-byte budget")
            .unwrap()?;
        assert!(matches!(env.hub.inner.lock().phase, HubPhase::Finished));
        assert_eq!(received_keys, expected_keys);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_lineage_multi_page_and_default_column_byte_accounting_drains_to_zero()
    -> Result<()> {
        use databend_common_expression::types::StringType;
        use databend_common_storages_fuse::io::WriteSettings;
        use databend_common_storages_fuse::io::serialize_block;

        let operator = Operator::new(Memory::default())?.finish();
        let old_schema = Arc::new(TableSchema::new(vec![
            TableField::new("k", TableDataType::Number(NumberDataType::Int32)),
            TableField::new("payload", TableDataType::String),
        ]));
        let full_schema = Arc::new(TableSchema::new(vec![
            TableField::new("k", TableDataType::Number(NumberDataType::Int32)),
            TableField::new("payload", TableDataType::String),
            TableField::new("extra", TableDataType::String),
        ]));
        let ws = WriteSettings {
            data_page_rows: Some(5),
            enable_parquet_dictionary: false,
            ..WriteSettings::default()
        };

        let (num_runs, rows_per_run) = (4usize, 24usize);
        let (mut parts, mut total_compressed, mut expected) = (Vec::new(), 0usize, Vec::new());
        for run in 0..num_runs {
            let path = format!("1/2/_b/mp{run}.parquet");
            let keys: Vec<i32> = (0..rows_per_run)
                .map(|r| (r * num_runs + run) as i32)
                .collect();
            let payloads: Vec<String> = keys
                .iter()
                .map(|k| format!("val-{k:04}-{}", "p".repeat(128)))
                .collect();
            let (col_metas, bytes) = if run % 2 == 0 {
                for (&k, p) in keys.iter().zip(&payloads) {
                    expected.push((k, p.clone(), String::new()));
                }
                serialize_block(
                    &ws,
                    &old_schema,
                    DataBlock::new_from_columns(vec![
                        Int32Type::from_data(keys),
                        StringType::from_data(payloads),
                    ]),
                )?
            } else {
                let extras: Vec<String> = keys.iter().map(|k| format!("ex-{k}")).collect();
                for ((&k, p), e) in keys.iter().zip(&payloads).zip(&extras) {
                    expected.push((k, p.clone(), e.clone()));
                }
                serialize_block(
                    &ws,
                    &full_schema,
                    DataBlock::new_from_columns(vec![
                        Int32Type::from_data(keys),
                        StringType::from_data(payloads),
                        StringType::from_data(extras),
                    ]),
                )?
            };
            total_compressed += bytes.len();
            let flen = bytes.len() as u64;
            operator.write(&path, bytes).await?;
            parts.push(FuseBlockPartInfo::create(
                path,
                None,
                flen,
                rows_per_run as u64,
                col_metas,
                None,
                Compression::Zstd,
                None,
                None,
                None,
                vec![],
            ));
        }
        expected.sort_by_key(|(k, _, _)| *k);

        let mut env = LineageStreamHarness::setup(
            full_schema,
            operator,
            parts,
            num_runs * rows_per_run * 160,
            total_compressed,
            12,
            3,
            4,
            2,
            4096,
        )
        .await?;

        let (mut actual, mut saw_decoded, mut saw_held) = (Vec::new(), false, false);
        while actual.len() < expected.len() {
            let block = env.pull_next_block().await?;
            {
                let g = env.hub.inner.lock();
                if let HubPhase::Streaming(st) = &g.phase {
                    saw_decoded |= st.peak_decoded_bytes > 0;
                    saw_held |= st.peak_held_bytes > 0;
                }
            }
            let Column::Number(NumberColumn::Int32(ks)) = block.get_by_offset(0).to_column() else {
                panic!("expected Int32 key column");
            };
            let (ps, es) = (
                block.get_by_offset(1).to_column(),
                block.get_by_offset(2).to_column(),
            );
            for r in 0..block.num_rows() {
                actual.push((
                    ks[r],
                    ps.index(r).unwrap().into_string().unwrap().to_string(),
                    es.index(r).unwrap().into_string().unwrap().to_string(),
                ));
            }
            if actual.len() == expected.len() {
                let g = env.hub.inner.lock();
                if let HubPhase::Streaming(st) = &g.phase {
                    assert_eq!((st.decoded_bytes, st.held_bytes), (0, 0));
                }
            }
        }

        tokio::time::timeout(Duration::from_secs(10), env.io_task)
            .await
            .expect("run_io did not finish")
            .unwrap()?;
        assert!(saw_decoded && saw_held);
        actual.sort_by_key(|(k, _, _)| *k);
        assert_eq!(actual, expected);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_forced_read_dispatches_past_budget_blocked_heap_head_without_duplicate_growth()
    -> Result<()> {
        use std::collections::HashMap;

        use databend_common_expression::types::StringType;
        use databend_common_storages_fuse::io::WriteSettings;
        use databend_common_storages_fuse::io::serialize_block;
        use databend_storages_common_table_meta::meta::ColumnMeta;
        use databend_storages_common_table_meta::table::TableCompression;

        // 1. Direct StreamCut scheduler reproduction:
        //    - run 0 contributes only to output 1 (`priority = 1`, non-forced, throttled under
        //      `max_read_prio = Some(0)`).
        //    - run 1 contributes rows 0..10 to output 0, but a partially fetched multi-window
        //      Parquet page (`fetched = 3 * 256 KiB` of `1 MiB` before `cursor` advances) causes
        //      `rows_before()` to estimate `priority = 2 > 1`.
        //    `flush_or_unblock` marks run 1 `once = true`; forced candidates must sort ahead of
        //    throttled speculative entries and never accumulate duplicate heap entries.
        let full_schema = Arc::new(TableSchema::new(vec![
            TableField::new("k", TableDataType::Number(NumberDataType::Int32)),
            TableField::new("p", TableDataType::String),
        ]));
        let mk_dummy_part = |name: &str, len: u64, rows: u64| {
            let mut cm = HashMap::new();
            cm.insert(
                0,
                ColumnMeta::Parquet(databend_storages_common_table_meta::meta::ColumnMetaV0 {
                    offset: 0,
                    len: 64,
                    num_values: rows,
                }),
            );
            cm.insert(
                1,
                ColumnMeta::Parquet(databend_storages_common_table_meta::meta::ColumnMetaV0 {
                    offset: 64,
                    len,
                    num_values: rows,
                }),
            );
            FuseBlockPartInfo::create(
                name.to_string(),
                None,
                64 + len,
                rows,
                cm,
                None,
                Compression::Zstd,
                None,
                None,
                None,
                vec![],
            )
        };
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let tctx: Arc<dyn TableContext> = ctx.clone();
        let operator = Operator::from_iter::<opendal::services::Memory>(vec![])?.finish();
        let reader = BlockReader::create(
            tctx,
            Arc::new(TableFileOwner::new("test.prio".to_string(), false)),
            operator.clone(),
            full_schema.clone(),
            Projection::Columns(vec![0, 1]),
            CachePolicy::READ_ONLY,
        )?;
        let dummy_parts = vec![
            mk_dummy_part("r0.parquet", 4 << 20, 100),
            mk_dummy_part("r1.parquet", 4 << 20, 100),
        ];
        let task_in = TaskInput::try_create_from_parts(
            &Partitions::create(
                databend_common_catalog::plan::PartitionsShuffleKind::Seq,
                dummy_parts,
            ),
            8 << 20,
            8 << 20,
            &reader,
            2,
            vec![0],
        )?;
        let bounds = vec![vec![0, 0, 100, 100], vec![0, 10, 50, 100]];
        let mut cut = StreamCut::new(&task_in, &bounds);
        cut.hi = 3;
        cut.units[1].fetched = 3 << 20;
        cut.push_candidate(1, &task_in, &bounds);
        assert_eq!(cut.window(0, &task_in, &bounds).unwrap().priority, 1);
        assert_eq!(cut.window(1, &task_in, &bounds).unwrap().priority, 2);

        for _ in 0..20 {
            cut.flush_or_unblock(&[(1, 1)], &task_in, &bounds)?;
        }
        let mut live_popped = Vec::new();
        while let Some(Reverse((_, _, _, u, epoch))) = cut.candidates.pop() {
            if epoch == cut.units[u].epoch && !cut.units[u].parked {
                live_popped.push(u);
            }
        }
        // Forced unit 1 (estimated priority 2) pops AHEAD of throttled unit 0 (priority 1),
        // and 20 repeated `flush_or_unblock` calls left exactly 2 live candidates.
        assert_eq!(live_popped, vec![1, 0]);

        // 2. End-to-end `LineageHub::run_io` verification under `memory_budget = 1` byte:
        //    - run 0 keys `100..200` (1.6 MiB > MIN_WINDOW -> windowed, contributes only to
        //      output 1 -> `priority = 1`).
        //    - run 1 keys `0..300` (10.8 MiB > MAX_WINDOW single Parquet page -> first 8 MiB
        //      window leaves page incomplete and estimates `priority = 2 > 1` while output 0
        //      still needs rows `0..100`, requiring forced `once` reads past run 0).
        let ws = WriteSettings {
            storage_format: FuseStorageFormat::Parquet,
            table_compression: TableCompression::None,
            enable_parquet_dictionary: false,
            data_page_rows: Some(10_000),
            data_page_bytes: Some(12 << 20),
            ..Default::default()
        };
        let pseudo_payload = |seed: i32, kb: usize| -> String {
            let len = kb * 1024;
            let bytes: Vec<u8> = (0..len)
                .map(|i| b'a' + (((i.wrapping_mul(131)).wrapping_add(seed as usize)) % 26) as u8)
                .collect();
            String::from_utf8(bytes).unwrap()
        };
        let mut expected = Vec::new();
        let mut real_parts = Vec::new();
        let mut total_compressed = 0usize;
        for (run_idx, range, kb) in [(0, 100..200i32, 16usize), (1, 0..300i32, 36usize)] {
            let keys: Vec<i32> = range.collect();
            let payloads: Vec<String> = keys
                .iter()
                .map(|&k| pseudo_payload(k * 7 + run_idx, kb))
                .collect();
            for (&k, p) in keys.iter().zip(&payloads) {
                expected.push((k, p.clone()));
            }
            let (cm, bytes) = serialize_block(
                &ws,
                &full_schema,
                DataBlock::new_from_columns(vec![
                    Int32Type::from_data(keys.clone()),
                    StringType::from_data(payloads),
                ]),
            )?;
            assert!(cm[&1].offset_length().1 > (1 << 20));
            total_compressed += bytes.len();
            let flen = bytes.len() as u64;
            let path = format!("prio_inv/run_{run_idx}.parquet");
            operator.write(&path, bytes).await?;
            real_parts.push(FuseBlockPartInfo::create(
                path,
                None,
                flen,
                keys.len() as u64,
                cm,
                None,
                Compression::None,
                None,
                None,
                None,
                vec![],
            ));
        }
        expected.sort_by_key(|(k, _)| *k);

        let mut env = LineageStreamHarness::setup(
            full_schema,
            operator,
            real_parts,
            total_compressed,
            total_compressed,
            100,
            3,
            2,
            1,
            1,
        )
        .await?;

        let mut actual = Vec::with_capacity(expected.len());
        while actual.len() < expected.len() {
            let block = tokio::time::timeout(Duration::from_secs(10), env.pull_next_block())
                .await
                .expect("stream stalled under priority inversion")?;
            let Column::Number(NumberColumn::Int32(ks)) = block.get_by_offset(0).to_column() else {
                panic!("expected Int32 key column");
            };
            let ps = block.get_by_offset(1).to_column();
            for r in 0..block.num_rows() {
                actual.push((
                    ks[r],
                    ps.index(r).unwrap().into_string().unwrap().to_string(),
                ));
            }
        }
        tokio::time::timeout(Duration::from_secs(10), env.io_task)
            .await
            .expect("run_io did not finish")
            .unwrap()?;
        actual.sort_by_key(|(k, _)| *k);
        assert_eq!(actual.len(), expected.len());
        assert_eq!(actual, expected);
        Ok(())
    }
}
