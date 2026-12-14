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

//! Single-owner lock-free streaming lineage-gather source processor.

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
use databend_common_base::runtime::spawn_blocking;
use databend_common_catalog::cache_policy::CachePolicy;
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
use databend_common_storages_fuse::io::BlockReader;
use databend_common_storages_fuse::operations::ReclusterIndexInput;
use databend_common_storages_fuse::operations::ReclusterIndexLineage;
use databend_common_storages_fuse::operations::ReclusterIndexMergeState;
use databend_common_storages_fuse::operations::ReclusterIndexRowRange;
use databend_common_storages_fuse::statistics::ClusterStatsGenerator;
use databend_storages_common_io::ReadSettings;
use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use opendal::Buffer;
use opendal::Operator;
use tokio::sync::Semaphore;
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

/// Builds a key-first streaming lineage-gather source fanned out to `num_serializers` serializers.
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
    let out = OutputPort::create();
    let source = LineageSource {
        output: out.clone(),
        finished: input.runs.is_empty(),
        input,
        reader,
        key_reader: Some(key_reader),
        read_settings,
        spec,
        index_merge: index_merge.map(IndexMerge::new),
        operator: table.get_operator(),
        abort: ctx.clone().get_abort_checker(),
        scan_progress: ctx.get_scan_progress(),
        workers,
        io_limit,
        budget: (io_limit * MAX_WINDOW).max(256 << 20),
        started: Instant::now(),
        state: None,
        ready_blocks: VecDeque::new(),
    };
    pipeline.add_pipe(Pipe::create(0, 1, vec![PipeItem::create(
        ProcessorPtr::create(Box::new(source)),
        vec![],
        vec![out],
    )]));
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

type DecodedItem = (usize, usize, u32, bool, Option<usize>, usize, Column);
type KeyRunResult = (usize, DataBlock, Vec<(usize, Column)>);

struct StreamState {
    plan: Arc<LineagePlan>,
    cut: StreamCut,
    fields: Vec<Vec<FieldState>>,
    ready_rows: Vec<usize>,
    pending: Vec<usize>,
    outputs: Vec<OutputState>,
    lo: usize,
    hi: usize,
    fetched: usize,
    gathered_rows: usize,
    total_rows: usize,
    decode_queue: BTreeMap<(usize, usize, usize, u32), DecodeWork>,
    gather_queue: VecDeque<usize>,
    reads: AbortSet<Result<(usize, usize, Buffer)>>,
    decodes: AbortSet<Result<DecodedItem>>,
    gathers: AbortSet<Result<(usize, DataBlock)>>,
    read_count: u64,
    read_bytes: u64,
}

impl StreamState {
    fn enqueue_cut_works(&mut self) {
        for w in self.cut.works.drain(..) {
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

struct LineageSource {
    output: Arc<OutputPort>,
    input: Arc<TaskInput>,
    reader: Arc<BlockReader>,
    key_reader: Option<Arc<BlockReader>>,
    read_settings: ReadSettings,
    spec: Arc<OutputSpec>,
    index_merge: Option<IndexMerge>,
    operator: Operator,
    abort: AbortChecker,
    scan_progress: Arc<Progress>,
    workers: usize,
    io_limit: usize,
    budget: usize,
    started: Instant,
    state: Option<StreamState>,
    ready_blocks: VecDeque<DataBlock>,
    finished: bool,
}

impl LineageSource {
    /// Phase 1: reads and decodes cluster keys via `BlockReader`, merges them into the output
    /// lineage, and installs decoded key columns so Phase 2 never re-reads them.
    async fn init_state(&mut self) -> Result<()> {
        if let Some(merge) = &self.index_merge {
            merge.state.start();
        }
        let key_reader = self
            .key_reader
            .take()
            .ok_or_else(|| ErrorCode::Internal("recluster key reader already consumed"))?;
        let num_runs = self.input.runs.len();
        let cpu_sem = Arc::new(Semaphore::new(self.workers));
        let mut in_flight: AbortSet<Result<KeyRunResult>> = AbortSet::default();
        let (mut next_run, mut key_blocks, mut key_cols) = (
            0usize,
            (0..num_runs).map(|_| None).collect::<Vec<_>>(),
            (0..num_runs).map(|_| Vec::new()).collect::<Vec<_>>(),
        );
        loop {
            while in_flight.0.len() < self.io_limit && next_run < num_runs {
                let run_idx = next_run;
                next_run += 1;
                let (input, kr, reader, rs, spec, sem) = (
                    self.input.clone(),
                    key_reader.clone(),
                    self.reader.clone(),
                    self.read_settings,
                    self.spec.clone(),
                    cpu_sem.clone(),
                );
                in_flight.0.push(spawn(async move {
                    let part = input.runs[run_idx].part.clone();
                    let data = {
                        let info = FuseBlockPartInfo::from_part(&part)?;
                        kr.read_files_by_merge_io(&rs, &info.data_files(), &None)
                            .await?
                    };
                    let _permit = sem
                        .acquire_owned()
                        .await
                        .map_err(|_| ErrorCode::Internal("recluster key semaphore closed"))?;
                    joined(
                        spawn_blocking(move || {
                            let run = &input.runs[run_idx];
                            let kblk = kr.deserialize_chunks_with_part_info(
                                part,
                                data.columns_chunks()?,
                                &FuseStorageFormat::Parquet,
                            )?;
                            if kblk.num_rows() != run.rows {
                                return Err(ErrorCode::Internal(format!(
                                    "recluster key block of run {run_idx} has {} of {} rows",
                                    kblk.num_rows(),
                                    run.rows
                                )));
                            }
                            let cols: Vec<_> = input
                                .key_fields
                                .iter()
                                .enumerate()
                                .filter(|(_, f)| !run.fields[**f].is_empty())
                                .map(|(i, &f)| (f, kblk.get_by_offset(i).to_column()))
                                .collect();
                            let entries = spec
                                .data_types
                                .iter()
                                .enumerate()
                                .map(|(f, dt)| match cols.iter().find(|(kf, _)| *kf == f) {
                                    Some((_, c)) => c.clone().into(),
                                    None => BlockEntry::new_const_column(
                                        dt.clone(),
                                        reader.default_value(f).clone(),
                                        run.rows,
                                    ),
                                })
                                .collect();
                            Ok((
                                run_idx,
                                spec.complete_block(DataBlock::new(entries, run.rows))?,
                                cols,
                            ))
                        })
                        .await,
                    )
                }));
            }
            if in_flight.0.is_empty() {
                break;
            }
            let item = tokio::select! {
                res = in_flight.0.next() => res,
                _ = tokio::time::sleep(WAIT_SLICE) => None,
            };
            if let Some(res) = item {
                let (run_idx, block, cols) = joined(res)?;
                key_blocks[run_idx] = Some(block);
                key_cols[run_idx] = cols;
            }
            self.abort.try_check_aborting()?;
        }

        let blocks: Vec<_> = key_blocks
            .into_iter()
            .map(|b| b.ok_or_else(|| ErrorCode::Internal("recluster key block missing")))
            .collect::<Result<_>>()?;
        let row_bytes: Vec<f64> = self
            .input
            .runs
            .iter()
            .map(|r| r.bytes as f64 / r.rows as f64)
            .collect();
        let (keys, fixed, thresholds) = (
            self.spec.keys.clone(),
            self.spec.enable_fixed_rows,
            self.spec.thresholds,
        );
        let plan = Arc::new(joined(
            spawn_blocking(move || plan_lineage(keys, fixed, &blocks, &row_bytes, &thresholds))
                .await,
        )?);
        let outputs = plan.ranges.len();
        if outputs == 0 {
            if self.index_merge.is_some() {
                return Err(ErrorCode::Internal(
                    "recluster lineage produced no outputs for index merge",
                ));
            }
            self.finished = true;
            return Ok(());
        }
        // Publish lineage as soon as keys merge so the index worker runs while data columns stream.
        if let Some(merge) = &self.index_merge {
            let rows = source_rows_from_plan(&self.input, &plan);
            merge.state.set_lineage(rows.clone());
            let _ = merge.outputs.set(rows);
        }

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
            cut: StreamCut::new(&self.input, &plan.bounds),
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
            decode_queue: BTreeMap::new(),
            gather_queue: VecDeque::new(),
            reads: AbortSet::default(),
            decodes: AbortSet::default(),
            gathers: AbortSet::default(),
            read_count: 0,
            read_bytes: 0,
        };
        for o in 0..hi {
            st.queue_if_ready(o);
        }
        self.state = Some(st);
        Ok(())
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

    async fn pump(&mut self) -> Result<()> {
        if self.state.is_none() {
            self.init_state().await?;
        }
        while self.ready_blocks.is_empty() && !self.finished {
            let st = self.state.as_mut().unwrap();
            if st.hi > st.cut.hi {
                st.cut.hi = st.hi;
                for u in std::mem::take(&mut st.cut.parked) {
                    st.cut.push_candidate(u, &self.input, &st.plan.bounds);
                }
            }
            while st.reads.0.len() < self.io_limit {
                let Some(Reverse((_, _, unit))) = st.cut.candidates.pop() else {
                    break;
                };
                let Some(w) = st.cut.window(unit, &self.input, &st.plan.bounds) else {
                    continue;
                };
                if !w.eligible {
                    st.cut.parked.push(unit);
                    continue;
                }
                let ru = &mut st.cut.units[unit];
                if !ru.once && st.fetched > self.budget {
                    st.cut.candidates.push(Reverse((w.priority, ru.run, unit)));
                    break;
                }
                ru.fetched = w.range.end;
                ru.once = false;
                let range = ru.offset + w.range.start as u64..ru.offset + w.range.end as u64;
                let loc = self.input.runs[ru.run].files[ru.file].clone();
                let op = self.operator.clone();
                st.read_count += 1;
                st.read_bytes += range.end - range.start;
                let start = w.range.start;
                st.reads.0.push(spawn(async move {
                    Ok((unit, start, op.read_with(&loc).range(range).await?))
                }));
                st.cut.push_candidate(unit, &self.input, &st.plan.bounds);
            }

            while st.gathers.0.len() + st.decodes.0.len() < self.workers {
                if let Some(output) = st.gather_queue.pop_front() {
                    let fields = build_gather_fields(st, &self.reader, &self.spec, output);
                    let (plan, spec) = (st.plan.clone(), self.spec.clone());
                    st.gathers.0.push(spawn_blocking(move || {
                        Ok((output, gather_output(&plan, &spec, output, fields)?))
                    }));
                } else if let Some((_, w)) = st.decode_queue.pop_first() {
                    let reader = self.reader.clone();
                    let err_file = self.input.runs[w.run].fields[w.field]
                        .first()
                        .map(|l| self.input.runs[w.run].files[l.file].clone())
                        .unwrap_or_default();
                    st.decodes.0.push(spawn_blocking(move || {
                        let col = reader
                            .decode_field_pages(w.field, w.max_rows, &w.chunks)
                            .map_err(|e| {
                                ErrorCode::Internal(format!(
                                    "{RECLUSTER_LINEAGE_FALLBACK}: recluster lineage stream cannot decode field {} of block {err_file} page by page: {}",
                                    w.field,
                                    e.message()
                                ))
                            })?;
                        Ok((w.run, w.field, w.seq, w.last, w.rows, w.bytes, col))
                    }));
                } else {
                    break;
                }
            }

            if st.reads.0.is_empty()
                && st.decodes.0.is_empty()
                && st.gathers.0.is_empty()
                && st.gather_queue.is_empty()
                && st.decode_queue.is_empty()
            {
                if st.lo == st.outputs.len() {
                    if st.gathered_rows != st.total_rows {
                        return Err(ErrorCode::Internal(format!(
                            "recluster lineage stream gathered {} of {} rows",
                            st.gathered_rows, st.total_rows
                        )));
                    }
                    log::info!(
                        event = "recluster.lineage_stream_finished",
                        runs = self.input.runs.len(),
                        reads = st.read_count,
                        read_bytes = st.read_bytes,
                        elapsed :? = self.started.elapsed();
                        "Recluster lineage stream finished"
                    );
                    self.finished = true;
                    break;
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
                st.cut
                    .flush_or_unblock(&lagging, &self.input, &st.plan.bounds)?;
                st.enqueue_cut_works();
                continue;
            }

            let mut first_read = None;
            let mut first_decode = None;
            let mut first_gather = None;
            tokio::select! {
                Some(r) = st.gathers.0.next(), if !st.gathers.0.is_empty() => first_gather = Some(r),
                Some(r) = st.decodes.0.next(), if !st.decodes.0.is_empty() => first_decode = Some(r),
                Some(r) = st.reads.0.next(), if !st.reads.0.is_empty() => first_read = Some(r),
                _ = tokio::time::sleep(WAIT_SLICE) => {}
            }
            if let Some(r) = first_read {
                self.on_read_done(joined(r)?)?;
            }
            if let Some(r) = first_decode {
                self.on_decode_done(joined(r)?)?;
            }
            if let Some(r) = first_gather {
                self.on_gather_done(joined(r)?)?;
            }
            while let Some(r) = self
                .state
                .as_mut()
                .unwrap()
                .reads
                .0
                .next()
                .now_or_never()
                .flatten()
            {
                self.on_read_done(joined(r)?)?;
            }
            while let Some(r) = self
                .state
                .as_mut()
                .unwrap()
                .decodes
                .0
                .next()
                .now_or_never()
                .flatten()
            {
                self.on_decode_done(joined(r)?)?;
            }
            while let Some(r) = self
                .state
                .as_mut()
                .unwrap()
                .gathers
                .0
                .next()
                .now_or_never()
                .flatten()
            {
                self.on_gather_done(joined(r)?)?;
            }
            self.abort.try_check_aborting()?;
        }
        Ok(())
    }

    fn on_read_done(&mut self, (unit, start, buf): (usize, usize, Buffer)) -> Result<()> {
        let st = self.state.as_mut().unwrap();
        st.cut
            .add_bytes(unit, start, buf, &self.input, &st.plan.bounds)?;
        st.enqueue_cut_works();
        Ok(())
    }

    fn on_decode_done(
        &mut self,
        (run, field, seq, last, rows, bytes, column): DecodedItem,
    ) -> Result<()> {
        let run_rows = self.input.runs[run].rows;
        if let Some(expected) = rows.filter(|&r| r != column.len()) {
            return Err(self.misaligned(
                run,
                field,
                format!(
                    "decoded {} rows from pages of {expected} rows",
                    column.len()
                ),
            ));
        }
        let st = self.state.as_mut().unwrap();
        st.fetched = st.fetched.saturating_sub(bytes);
        let fs = &mut st.fields[run][field];
        fs.pending.insert(seq, column);
        if last {
            fs.last_seq = Some(seq);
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
            return Err(self.misaligned(
                run,
                field,
                format!("decoded {decoded} of {run_rows} rows"),
            ));
        }
        let ready = st.fields[run]
            .iter()
            .map(|f| f.rows)
            .min()
            .unwrap_or(run_rows);
        let old = st.ready_rows[run];
        if ready > old {
            st.ready_rows[run] = ready;
            let first = st.plan.bounds[run].partition_point(|&b| (b as usize) <= old);
            let end = st.plan.bounds[run].partition_point(|&b| (b as usize) <= ready);
            for o in first.saturating_sub(1)..end.saturating_sub(1) {
                if st.plan.bounds[run][o] < st.plan.bounds[run][o + 1] {
                    st.pending[o] -= 1;
                    st.queue_if_ready(o);
                }
            }
        }
        Ok(())
    }

    fn on_gather_done(&mut self, (output, mut block): (usize, DataBlock)) -> Result<()> {
        self.scan_progress.incr(&ProgressValues {
            rows: block.num_rows(),
            bytes: block.memory_size(),
        });
        let st = self.state.as_mut().unwrap();
        let output_row = st.plan.ranges[output].start as u64;
        st.outputs[output] = OutputState::Done;
        st.gathered_rows += st.plan.ranges[output].len();
        let outputs = st.outputs.len();
        while st.lo < outputs && st.outputs[st.lo] == OutputState::Done {
            st.lo += 1;
        }
        let lo = st.lo;
        for (run, fields) in st.fields.iter_mut().enumerate() {
            let free = st.plan.bounds[run][lo] as usize;
            for f in fields {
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
        if let Some(merge) = &self.index_merge {
            let input = merge.output_input(output, output_row)?;
            block = block.add_meta(Some(Box::new(input)))?;
        }
        self.ready_blocks.push_back(block);
        Ok(())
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

#[async_trait::async_trait]
impl Processor for LineageSource {
    fn name(&self) -> String {
        "ReclusterLineageSource".to_string()
    }
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            return Ok(Event::Finished);
        }
        if !self.ready_blocks.is_empty() {
            if !self.output.can_push() {
                return Ok(Event::NeedConsume);
            }
            self.output
                .push_data(Ok(self.ready_blocks.pop_front().unwrap()));
            if !self.ready_blocks.is_empty() {
                return Ok(Event::NeedConsume);
            }
        }
        if self.finished {
            self.output.finish();
            return Ok(Event::Finished);
        }
        Ok(if self.output.can_push() {
            Event::Async
        } else {
            Event::NeedConsume
        })
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        self.pump().await
    }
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
