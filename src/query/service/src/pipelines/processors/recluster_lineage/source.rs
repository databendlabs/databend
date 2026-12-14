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
//! Following the `LineagePartitioner + LineageWorker` pipeline pattern:
//! - `LineageIoProcessor` (an `Event::Async`-only source processor in the pipe) owns all
//!   async S3 reads on `GlobalIORuntime`, never pushes data blocks, and automatically
//!   aborts in-flight reads when dropped by the pipeline executor.
//! - `N` `LineageWorker` processors run all CPU work (cluster-key decoding, lineage
//!   planning, Parquet page cutting, page decoding, and output block gathering) on
//!   `QueryWorkerPool` (`PipeWkr-*`) via `Event::Sync`.

use std::any::Any;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::ops::Range;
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
#[allow(clippy::too_many_arguments)]
pub fn build_recluster_lineage_pipeline(
    ctx: Arc<QueryContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    parts: &Partitions,
    total_bytes: usize,
    total_compressed: usize,
    stats: &ClusterStatsGenerator,
    key_fields: Vec<usize>,
    thresholds: BlockThresholds,
    enable_fixed_rows: bool,
    max_threads: usize,
    max_io_requests: usize,
    num_serializers: usize,
    index_merge: Option<Arc<ReclusterIndexMergeState>>,
) -> Result<()> {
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
        table.get_operator(),
        ctx.clone().get_abort_checker(),
        ctx.get_scan_progress(),
        io_limit,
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
        let worker = LineageWorker::new(hub.clone(), out.clone());
        items.push(PipeItem::create(
            ProcessorPtr::create(Box::new(worker)),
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
    start: usize,
    column: Column,
    default: bool,
}

enum GatherField {
    Const(Scalar),
    Slots(Vec<Slot>, Vec<(u32, u32)>),
}

struct FieldState {
    rows: usize,
    slots: VecDeque<Slot>,
    pending: BTreeMap<u32, Column>,
    next_seq: u32,
    last_seq: Option<u32>,
}

impl FieldState {
    fn empty() -> Self {
        Self {
            rows: 0,
            slots: VecDeque::new(),
            pending: BTreeMap::new(),
            next_seq: 0,
            last_seq: None,
        }
    }

    fn loaded(rows: usize, column: Column, default: bool) -> Self {
        Self {
            rows,
            slots: VecDeque::from([Slot {
                start: 0,
                column,
                default,
            }]),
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
    Done,
}

struct ReadRequest {
    unit: usize,
    start: usize,
    loc: String,
    range: Range<u64>,
}

struct KeyPhaseState {
    key_reads: VecDeque<(usize, PartInfoPtr, BlockReadResult)>,
    key_blocks: Vec<Option<DataBlock>>,
    key_cols: Vec<Vec<(usize, Column)>>,
    decoded_runs: usize,
}

struct StreamState {
    plan: Arc<LineagePlan>,
    /// `None` only while one pipeline CPU worker is running `StreamCut::add_bytes`.
    cut: Option<StreamCut>,
    fields: Vec<Vec<FieldState>>,
    ready_rows: Vec<usize>,
    pending: Vec<usize>,
    outputs: Vec<OutputState>,
    lo: usize,
    hi: usize,
    fetched: usize,
    gathered_rows: usize,
    total_rows: usize,
    read_requests: VecDeque<ReadRequest>,
    reads_in_flight: usize,
    completed_reads: VecDeque<(usize, usize, Buffer)>,
    decode_queue: BTreeMap<(usize, usize, usize, u32), DecodeWork>,
    decodes_in_flight: usize,
    gather_queue: VecDeque<usize>,
    gathers_in_flight: usize,
    read_count: u64,
    read_bytes: u64,
}

impl StreamState {
    fn enqueue_cut_works(&mut self, works: &mut Vec<DecodeWork>) {
        for w in works.drain(..) {
            self.fetched += w.bytes;
            self.decode_queue
                .insert((w.priority, w.run, w.field, w.seq), w);
        }
    }

    fn queue_if_ready(&mut self, output: usize) {
        if output < self.hi
            && self.pending[output] == 0
            && self.outputs[output] == OutputState::Waiting
        {
            self.outputs[output] = OutputState::Queued;
            self.gather_queue.push_back(output);
        }
    }

    fn refill_read_requests(&mut self, input: &TaskInput, io_limit: usize, budget: usize) -> bool {
        let Some(cut) = self.cut.as_mut() else {
            return false;
        };
        if self.hi > cut.hi {
            cut.hi = self.hi;
            for u in std::mem::take(&mut cut.parked) {
                cut.push_candidate(u, input, &self.plan.bounds);
            }
        }
        let mut added = false;
        while self.reads_in_flight + self.read_requests.len() < io_limit {
            let Some(Reverse((_, _, unit))) = cut.candidates.pop() else {
                break;
            };
            let Some(w) = cut.window(unit, input, &self.plan.bounds) else {
                continue;
            };
            if !w.eligible {
                cut.parked.push(unit);
                continue;
            }
            let ru = &mut cut.units[unit];
            if !ru.once && self.fetched > budget {
                cut.candidates.push(Reverse((w.priority, ru.run, unit)));
                break;
            }
            ru.fetched = w.range.end;
            ru.once = false;
            let range = ru.offset + w.range.start as u64..ru.offset + w.range.end as u64;
            let loc = input.runs[ru.run].files[ru.file].clone();
            self.read_count += 1;
            self.read_bytes += range.end - range.start;
            self.read_requests.push_back(ReadRequest {
                unit,
                start: w.range.start,
                loc,
                range,
            });
            cut.push_candidate(unit, input, &self.plan.bounds);
            added = true;
        }
        added
    }

    fn is_quiescent(&self) -> bool {
        self.cut.is_some()
            && self.reads_in_flight == 0
            && self.read_requests.is_empty()
            && self.completed_reads.is_empty()
            && self.decodes_in_flight == 0
            && self.decode_queue.is_empty()
            && self.gathers_in_flight == 0
            && self.gather_queue.is_empty()
    }
}

enum HubPhase {
    KeyPhase(KeyPhaseState),
    Planning,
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
        })
    }
}

enum CpuTask {
    KeyDecode {
        run_idx: usize,
        part: PartInfoPtr,
        raw: BlockReadResult,
    },
    CutBytes {
        cut: StreamCut,
        batch: Vec<(usize, usize, Buffer)>,
        plan: Arc<LineagePlan>,
    },
    PageDecode(DecodeWork),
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

/// Shared coordinator between the pure-IO `LineageIoProcessor` (`GlobalIORuntime`) and
/// the parallel `LineageWorker` CPU processors (`QueryWorkerPool` `PipeWkr-*`).
struct LineageHub {
    input: Arc<TaskInput>,
    reader: Arc<BlockReader>,
    key_reader: Arc<BlockReader>,
    read_settings: ReadSettings,
    spec: Arc<OutputSpec>,
    index_merge: Option<IndexMerge>,
    operator: Operator,
    abort: AbortChecker,
    scan_progress: Arc<Progress>,
    io_limit: usize,
    budget: usize,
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
        operator: Operator,
        abort: AbortChecker,
        scan_progress: Arc<Progress>,
        io_limit: usize,
    ) -> Arc<Self> {
        let num_runs = input.runs.len();
        let phase = if num_runs == 0 {
            HubPhase::Finished
        } else {
            HubPhase::KeyPhase(KeyPhaseState {
                key_reads: VecDeque::new(),
                key_blocks: (0..num_runs).map(|_| None).collect(),
                key_cols: (0..num_runs).map(|_| Vec::new()).collect(),
                decoded_runs: 0,
            })
        };
        Arc::new(Self {
            input,
            reader,
            key_reader,
            read_settings,
            spec,
            index_merge,
            operator,
            abort,
            scan_progress,
            io_limit,
            budget: (io_limit * MAX_WINDOW).max(256 << 20),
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

    fn fail(&self, err: ErrorCode) {
        {
            let mut g = self.inner.lock();
            if g.error.is_none() {
                g.error = Some(err);
            }
        }
        self.io_wake.notify_waiters();
        self.cpu_wake.notify_waiters();
    }

    fn cancel(&self) {
        {
            let mut g = self.inner.lock();
            g.cancelled = true;
        }
        self.io_wake.notify_waiters();
        self.cpu_wake.notify_waiters();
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

    async fn run_phase1_key_reads(&self) -> Result<()> {
        let num_runs = self.input.runs.len();
        let mut in_flight: AbortSet<Result<(usize, PartInfoPtr, BlockReadResult)>> =
            AbortSet::default();
        let mut next_run = 0usize;

        loop {
            let notified = self.io_wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if self.is_stopped() {
                return Ok(());
            }
            self.abort.try_check_aborting()?;

            while in_flight.0.len() < self.io_limit && next_run < num_runs {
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

            if in_flight.0.is_empty() {
                return Ok(());
            }

            let item = tokio::select! {
                res = in_flight.0.next() => res,
                _ = &mut notified => None,
                _ = tokio::time::sleep(WAIT_SLICE) => None,
            };
            if let Some(res) = item {
                let (run_idx, part, raw) = joined(res)?;
                let wake = {
                    let mut g = self.inner.lock();
                    if g.cancelled || g.error.is_some() {
                        return Ok(());
                    }
                    if let HubPhase::KeyPhase(kp) = &mut g.phase {
                        kp.key_reads.push_back((run_idx, part, raw));
                        true
                    } else {
                        false
                    }
                };
                if wake {
                    self.cpu_wake.notify_waiters();
                }
            }
        }
    }

    async fn run_phase2_data_reads(&self) -> Result<()> {
        let mut in_flight: AbortSet<Result<(usize, usize, Buffer)>> = AbortSet::default();

        loop {
            let notified = self.io_wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let mut to_spawn = Vec::new();
            let done = {
                let mut g = self.inner.lock();
                if g.cancelled || g.error.is_some() || matches!(g.phase, HubPhase::Finished) {
                    true
                } else {
                    if let HubPhase::Streaming(st) = &mut g.phase {
                        let avail = self.io_limit.saturating_sub(in_flight.0.len());
                        for _ in 0..avail {
                            let Some(req) = st.read_requests.pop_front() else {
                                break;
                            };
                            st.reads_in_flight += 1;
                            to_spawn.push(req);
                        }
                    }
                    false
                }
            };
            if done {
                return Ok(());
            }
            self.abort.try_check_aborting()?;

            for req in to_spawn {
                let op = self.operator.clone();
                in_flight.0.push(spawn(async move {
                    Ok((
                        req.unit,
                        req.start,
                        op.read_with(&req.loc).range(req.range).await?,
                    ))
                }));
            }

            let mut first_done = None;
            tokio::select! {
                Some(res) = in_flight.0.next(), if !in_flight.0.is_empty() => {
                    first_done = Some(res);
                }
                _ = &mut notified, if in_flight.0.len() < self.io_limit => {}
                _ = tokio::time::sleep(WAIT_SLICE) => {}
            }

            if let Some(res) = first_done {
                let mut completed = vec![joined(res)?];
                while let Some(res) =
                    futures_util::FutureExt::now_or_never(in_flight.0.next()).flatten()
                {
                    completed.push(joined(res)?);
                }
                let wake = {
                    let mut g = self.inner.lock();
                    if g.cancelled || g.error.is_some() {
                        return Ok(());
                    }
                    if let HubPhase::Streaming(st) = &mut g.phase {
                        st.reads_in_flight = st.reads_in_flight.saturating_sub(completed.len());
                        st.completed_reads.extend(completed);
                        true
                    } else {
                        false
                    }
                };
                if wake {
                    self.cpu_wake.notify_waiters();
                }
            }
        }
    }

    /// Pop the next ready synchronous CPU task for a `LineageWorker`, or signal wait/finish.
    fn try_pop_work(self: &Arc<Self>) -> Result<PopResult> {
        self.abort.try_check_aborting()?;

        let mut wake_io = false;
        let mut wake_cpu = false;
        let result = {
            let mut g = self.inner.lock();
            loop {
                if let Some(err) = &g.error {
                    return Err(err.clone());
                }
                if g.cancelled {
                    break Ok(PopResult::Finished);
                }
                match &mut g.phase {
                    HubPhase::Finished => break Ok(PopResult::Finished),
                    HubPhase::Planning => break Ok(PopResult::Wait),
                    HubPhase::KeyPhase(kp) => {
                        if let Some((run_idx, part, raw)) = kp.key_reads.pop_front() {
                            break Ok(PopResult::Work(CpuTask::KeyDecode { run_idx, part, raw }));
                        }
                        break Ok(PopResult::Wait);
                    }
                    HubPhase::Streaming(st) => {
                        if st.refill_read_requests(&self.input, self.io_limit, self.budget) {
                            wake_io = true;
                        }
                        if let Some(output) = st.gather_queue.pop_front() {
                            let fields = build_gather_fields(st, &self.reader, &self.spec, output);
                            let plan = st.plan.clone();
                            st.gathers_in_flight += 1;
                            break Ok(PopResult::Work(CpuTask::GatherOutput {
                                output,
                                plan,
                                fields,
                            }));
                        }
                        if !st.completed_reads.is_empty() && st.cut.is_some() {
                            let cut = st.cut.take().unwrap();
                            let batch: Vec<_> = st.completed_reads.drain(..).collect();
                            let plan = st.plan.clone();
                            break Ok(PopResult::Work(CpuTask::CutBytes { cut, batch, plan }));
                        }
                        if let Some((_, w)) = st.decode_queue.pop_first() {
                            st.decodes_in_flight += 1;
                            break Ok(PopResult::Work(CpuTask::PageDecode(w)));
                        }
                        if st.is_quiescent() {
                            if st.lo == st.outputs.len() {
                                if st.gathered_rows != st.total_rows {
                                    let err = ErrorCode::Internal(format!(
                                        "recluster lineage stream gathered {} of {} rows",
                                        st.gathered_rows, st.total_rows
                                    ));
                                    g.error = Some(err.clone());
                                    break Err(err);
                                }
                                log::info!(
                                    event = "recluster.lineage_stream_finished",
                                    runs = self.input.runs.len(),
                                    reads = st.read_count,
                                    read_bytes = st.read_bytes,
                                    elapsed :? = self.started_at.elapsed();
                                    "Recluster lineage stream finished"
                                );
                                g.phase = HubPhase::Finished;
                                wake_io = true;
                                wake_cpu = true;
                                break Ok(PopResult::Finished);
                            }
                            let lagging: Vec<_> = st
                                .fields
                                .iter()
                                .enumerate()
                                .flat_map(|(r, fs)| {
                                    let needed = st.plan.bounds[r][st.hi] as usize;
                                    fs.iter()
                                        .enumerate()
                                        .filter(move |(_, f)| f.rows < needed)
                                        .map(move |(f, _)| (r, f))
                                })
                                .collect();
                            let mut works = Vec::new();
                            {
                                let cut = st.cut.as_mut().unwrap();
                                cut.flush_or_unblock(&lagging, &self.input, &st.plan.bounds)?;
                                std::mem::swap(&mut works, &mut cut.works);
                            }
                            st.enqueue_cut_works(&mut works);
                            if st.refill_read_requests(&self.input, self.io_limit, self.budget) {
                                wake_io = true;
                            }
                            wake_cpu = true;
                            continue;
                        }
                        break Ok(PopResult::Wait);
                    }
                }
            }
        };

        if wake_io {
            self.io_wake.notify_waiters();
        }
        if wake_cpu {
            self.cpu_wake.notify_waiters();
        }
        if let Err(err) = &result {
            self.fail(err.clone());
        }
        result
    }

    /// Execute one CPU task synchronously on the calling `QueryWorkerPool` (`PipeWkr-*`) thread.
    fn execute_cpu_task(&self, task: CpuTask) -> Result<Option<DataBlock>> {
        let res = match task {
            CpuTask::KeyDecode { run_idx, part, raw } => self.exec_key_decode(run_idx, part, raw),
            CpuTask::CutBytes { cut, batch, plan } => self.exec_cut_bytes(cut, batch, plan),
            CpuTask::PageDecode(work) => self.exec_page_decode(work),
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
    ) -> Result<Option<DataBlock>> {
        let run = &self.input.runs[run_idx];
        let kblk = self.key_reader.deserialize_chunks_with_part_info(
            part,
            raw.columns_chunks()?,
            &FuseStorageFormat::Parquet,
        )?;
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

        let plan_inputs = {
            let mut g = self.inner.lock();
            if g.cancelled || g.error.is_some() {
                return Ok(None);
            }
            if let HubPhase::KeyPhase(kp) = &mut g.phase {
                kp.key_blocks[run_idx] = Some(block);
                kp.key_cols[run_idx] = cols;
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
                    let cols = std::mem::take(&mut kp.key_cols);
                    g.phase = HubPhase::Planning;
                    Some((blocks, cols))
                } else {
                    None
                }
            } else {
                None
            }
        };

        // Immediately run `PlanLineage` on this same `PipeWkr-*` thread to avoid a handoff hop.
        if let Some((key_blocks, key_cols)) = plan_inputs {
            return self.exec_plan_lineage(key_blocks, key_cols);
        }
        Ok(None)
    }

    fn exec_plan_lineage(
        &self,
        key_blocks: Vec<DataBlock>,
        mut key_cols: Vec<Vec<(usize, Column)>>,
    ) -> Result<Option<DataBlock>> {
        let row_bytes: Vec<f64> = self
            .input
            .runs
            .iter()
            .map(|r| r.bytes as f64 / r.rows as f64)
            .collect();
        let plan = Arc::new(plan_lineage(
            self.spec.keys.clone(),
            self.spec.enable_fixed_rows,
            &key_blocks,
            &row_bytes,
            &self.spec.thresholds,
        )?);
        let outputs = plan.ranges.len();
        if outputs == 0 {
            if self.index_merge.is_some() {
                return Err(ErrorCode::Internal(
                    "recluster lineage produced no outputs for index merge",
                ));
            }
            {
                let mut g = self.inner.lock();
                g.phase = HubPhase::Finished;
            }
            self.io_wake.notify_waiters();
            self.cpu_wake.notify_waiters();
            return Ok(None);
        }

        // Coalesce lineage on this CPU worker before publishing to the index merge worker.
        if let Some(merge) = &self.index_merge {
            let rows = source_rows_from_plan(&self.input, &plan);
            merge.state.set_lineage(rows.clone());
            let _ = merge.outputs.set(rows);
        }

        let num_runs = self.input.runs.len();
        let mut fields = Vec::with_capacity(num_runs);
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
                        FieldState::loaded(run.rows, col, true)
                    } else {
                        FieldState::empty()
                    }
                })
                .collect();
            for (f, col) in std::mem::take(&mut key_cols[run_idx]) {
                rf[f] = FieldState::loaded(col.len(), col, false);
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
            cut: Some(StreamCut::new(&self.input, &plan.bounds)),
            plan,
            fields,
            ready_rows,
            pending,
            outputs: vec![OutputState::Waiting; outputs],
            lo: 0,
            hi,
            fetched: 0,
            gathered_rows: 0,
            total_rows: self.input.runs.iter().map(|r| r.rows).sum(),
            read_requests: VecDeque::new(),
            reads_in_flight: 0,
            completed_reads: VecDeque::new(),
            decode_queue: BTreeMap::new(),
            decodes_in_flight: 0,
            gather_queue: VecDeque::new(),
            gathers_in_flight: 0,
            read_count: 0,
            read_bytes: 0,
        };
        for o in 0..hi {
            st.queue_if_ready(o);
        }
        st.refill_read_requests(&self.input, self.io_limit, self.budget);

        {
            let mut g = self.inner.lock();
            if g.cancelled || g.error.is_some() {
                return Ok(None);
            }
            g.phase = HubPhase::Streaming(st);
        }
        self.io_wake.notify_waiters();
        self.cpu_wake.notify_waiters();
        Ok(None)
    }

    fn exec_cut_bytes(
        &self,
        mut cut: StreamCut,
        batch: Vec<(usize, usize, Buffer)>,
        plan: Arc<LineagePlan>,
    ) -> Result<Option<DataBlock>> {
        let mut cut_res = Ok(());
        for (unit, start, buf) in batch {
            if let Err(err) = cut.add_bytes(unit, start, buf, &self.input, &plan.bounds) {
                cut_res = Err(err);
                break;
            }
        }
        let mut works = std::mem::take(&mut cut.works);
        let (wake_io, wake_cpu) = {
            let mut g = self.inner.lock();
            if let HubPhase::Streaming(st) = &mut g.phase {
                st.cut = Some(cut);
                if cut_res.is_ok() {
                    st.enqueue_cut_works(&mut works);
                    let added_io = st.refill_read_requests(&self.input, self.io_limit, self.budget);
                    let has_cpu = !st.decode_queue.is_empty()
                        || !st.completed_reads.is_empty()
                        || !st.gather_queue.is_empty()
                        || st.is_quiescent();
                    (added_io, has_cpu)
                } else {
                    (false, false)
                }
            } else {
                (false, false)
            }
        };
        cut_res?;
        if wake_io {
            self.io_wake.notify_waiters();
        }
        if wake_cpu {
            self.cpu_wake.notify_waiters();
        }
        Ok(None)
    }

    fn exec_page_decode(&self, w: DecodeWork) -> Result<Option<DataBlock>> {
        let err_file = self.input.runs[w.run].fields[w.field]
            .first()
            .map(|l| self.input.runs[w.run].files[l.file].as_str())
            .unwrap_or_default();
        let decode_res = self
            .reader
            .decode_field_pages(w.field, w.max_rows, &w.chunks)
            .map_err(|e| {
                ErrorCode::Internal(format!(
                    "{RECLUSTER_LINEAGE_FALLBACK}: recluster lineage stream cannot decode field {} of block {err_file} page by page: {}",
                    w.field,
                    e.message()
                ))
            });

        let column = match decode_res {
            Ok(col) => col,
            Err(err) => {
                let mut g = self.inner.lock();
                if let HubPhase::Streaming(st) = &mut g.phase {
                    st.decodes_in_flight = st.decodes_in_flight.saturating_sub(1);
                }
                return Err(err);
            }
        };

        let run_rows = self.input.runs[w.run].rows;
        if let Some(expected) = w.rows.filter(|&r| r != column.len()) {
            let mut g = self.inner.lock();
            if let HubPhase::Streaming(st) = &mut g.phase {
                st.decodes_in_flight = st.decodes_in_flight.saturating_sub(1);
            }
            return Err(self.misaligned(
                w.run,
                w.field,
                format!(
                    "decoded {} rows from pages of {expected} rows",
                    column.len()
                ),
            ));
        }

        let (wake_io, wake_cpu, align_err) = {
            let mut g = self.inner.lock();
            if g.cancelled || g.error.is_some() {
                if let HubPhase::Streaming(st) = &mut g.phase {
                    st.decodes_in_flight = st.decodes_in_flight.saturating_sub(1);
                }
                return Ok(None);
            }
            if let HubPhase::Streaming(st) = &mut g.phase {
                st.decodes_in_flight = st.decodes_in_flight.saturating_sub(1);
                st.fetched = st.fetched.saturating_sub(w.bytes);
                let fs = &mut st.fields[w.run][w.field];
                fs.pending.insert(w.seq, column);
                if w.last {
                    fs.last_seq = Some(w.seq);
                }
                while let Some(col) = fs.pending.remove(&fs.next_seq) {
                    let start = fs.rows;
                    fs.rows += col.len();
                    if col.len() > 0 {
                        fs.slots.push_back(Slot {
                            start,
                            column: col,
                            default: false,
                        });
                    }
                    fs.next_seq += 1;
                }
                let (decoded, complete) = (fs.rows, fs.last_seq.is_some_and(|l| fs.next_seq > l));
                if decoded > run_rows || (complete && decoded != run_rows) {
                    (
                        false,
                        false,
                        Some(self.misaligned(
                            w.run,
                            w.field,
                            format!("decoded {decoded} of {run_rows} rows"),
                        )),
                    )
                } else {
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
                    let added_io = st.refill_read_requests(&self.input, self.io_limit, self.budget);
                    let has_cpu = !st.gather_queue.is_empty() || st.is_quiescent();
                    (added_io, has_cpu, None)
                }
            } else {
                (false, false, None)
            }
        };

        if let Some(err) = align_err {
            return Err(err);
        }
        if wake_io {
            self.io_wake.notify_waiters();
        }
        if wake_cpu {
            self.cpu_wake.notify_waiters();
        }
        Ok(None)
    }

    fn exec_gather_output(
        &self,
        output: usize,
        plan: Arc<LineagePlan>,
        fields: Vec<GatherField>,
    ) -> Result<Option<DataBlock>> {
        let block_res = gather_output(&plan, &self.spec, output, fields);
        let mut block = match block_res {
            Ok(b) => b,
            Err(err) => {
                let mut g = self.inner.lock();
                if let HubPhase::Streaming(st) = &mut g.phase {
                    st.gathers_in_flight = st.gathers_in_flight.saturating_sub(1);
                }
                return Err(err);
            }
        };

        self.scan_progress.incr(&ProgressValues {
            rows: block.num_rows(),
            bytes: block.memory_size(),
        });

        let output_row = plan.ranges[output].start as u64;
        if let Some(merge) = &self.index_merge {
            let input = merge.output_input(output, output_row)?;
            block = block.add_meta(Some(Box::new(input)))?;
        }

        let (wake_io, wake_cpu) = {
            let mut g = self.inner.lock();
            if let HubPhase::Streaming(st) = &mut g.phase {
                st.gathers_in_flight = st.gathers_in_flight.saturating_sub(1);
                st.outputs[output] = OutputState::Done;
                st.gathered_rows += st.plan.ranges[output].len();
                let outputs = st.outputs.len();
                while st.lo < outputs && st.outputs[st.lo] == OutputState::Done {
                    st.lo += 1;
                }
                let lo = st.lo;
                for (run, run_fields) in st.fields.iter_mut().enumerate() {
                    let free = st.plan.bounds[run][lo] as usize;
                    for f in run_fields {
                        while f
                            .slots
                            .front()
                            .is_some_and(|sl| !sl.default && sl.start + sl.column.len() <= free)
                        {
                            f.slots.pop_front();
                        }
                    }
                }
                let old_hi = st.hi;
                st.hi = (lo + self.spec.window).min(outputs).max(old_hi);
                for o in old_hi..st.hi {
                    st.queue_if_ready(o);
                }
                let added_io = st.refill_read_requests(&self.input, self.io_limit, self.budget);
                let has_cpu = !st.gather_queue.is_empty() || st.is_quiescent();
                (added_io, has_cpu)
            } else {
                (false, false)
            }
        };

        if wake_io {
            self.io_wake.notify_waiters();
        }
        if wake_cpu {
            self.cpu_wake.notify_waiters();
        }
        Ok(Some(block))
    }
}

enum IoPhase {
    Keys,
    Data,
    Done,
}

/// Pure async S3 I/O source processor in the lineage pipe: owns all in-flight object-storage
/// reads, never pushes data blocks, and aborts all reads automatically when dropped by the
/// pipeline executor.
struct LineageIoProcessor {
    hub: Arc<LineageHub>,
    output: Arc<OutputPort>,
    started: bool,
    phase: IoPhase,
}

impl LineageIoProcessor {
    fn new(hub: Arc<LineageHub>, output: Arc<OutputPort>) -> Self {
        Self {
            hub,
            output,
            started: false,
            phase: IoPhase::Keys,
        }
    }
}

impl Drop for LineageIoProcessor {
    fn drop(&mut self) {
        if !matches!(self.phase, IoPhase::Done) {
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
            self.phase = IoPhase::Done;
            return Ok(Event::Finished);
        }
        if matches!(self.phase, IoPhase::Done) || self.hub.is_stopped() {
            self.phase = IoPhase::Done;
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
        let res = match self.phase {
            IoPhase::Keys => {
                let r = self.hub.run_phase1_key_reads().await;
                if r.is_ok() {
                    self.phase = if self.hub.is_stopped() {
                        IoPhase::Done
                    } else {
                        IoPhase::Data
                    };
                }
                r
            }
            IoPhase::Data => {
                let r = self.hub.run_phase2_data_reads().await;
                if r.is_ok() {
                    self.phase = IoPhase::Done;
                }
                r
            }
            IoPhase::Done => Ok(()),
        };
        if let Err(err) = &res {
            self.hub.fail(err.clone());
            self.phase = IoPhase::Done;
        }
        res
    }
}

enum WorkerState {
    Idle,
    Work(CpuTask),
    Output(DataBlock),
    Wait,
    Finished,
}

struct LineageWorker {
    hub: Arc<LineageHub>,
    output: Arc<OutputPort>,
    state: WorkerState,
}

impl LineageWorker {
    fn new(hub: Arc<LineageHub>, output: Arc<OutputPort>) -> Self {
        Self {
            hub,
            output,
            state: WorkerState::Idle,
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
            WorkerState::Output(_) => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                let WorkerState::Output(block) =
                    std::mem::replace(&mut self.state, WorkerState::Idle)
                else {
                    unreachable!()
                };
                self.output.push_data(Ok(block));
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
        if let Some(block) = self.hub.execute_cpu_task(task)? {
            self.state = WorkerState::Output(block);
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
                    if slot.start + slot.column.len() > start {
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
    let mut cursor: Vec<u32> = ranges.iter().map(|r| r.0).collect();
    let mut indices = Vec::with_capacity(lineage.len());
    for &(run, row) in lineage {
        let (run, row) = (run as usize, row as usize);
        let mut idx = cursor[run] as usize;
        loop {
            let Some(slot) = slots.get(idx).filter(|_| idx < ranges[run].1 as usize) else {
                return Err(ErrorCode::Internal(format!(
                    "recluster gather misses row {row} of run {run}"
                )));
            };
            if slot.default {
                indices.push((idx as u32, 0));
                break;
            }
            if row < slot.start {
                return Err(ErrorCode::Internal(format!(
                    "recluster gather misses row {row} of run {run}"
                )));
            }
            if row < slot.start + slot.column.len() {
                indices.push((idx as u32, (row - slot.start) as u32));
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
    fn test_gather_column_across_slots() -> Result<()> {
        let slots = vec![
            Slot {
                start: 2,
                column: Int32Type::from_data(vec![20, 30]),
                default: false,
            },
            Slot {
                start: 4,
                column: Int32Type::from_data(vec![40]),
                default: false,
            },
            Slot {
                start: 0,
                column: Int32Type::from_data(vec![-1]),
                default: true,
            },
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
}
