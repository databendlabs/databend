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

//! The component the partitioner and the workers of a task share: the work queues, the decoded
//! pages, the readiness of the outputs and the window of outputs in flight. Its methods do the
//! bookkeeping that follows a decode or a gather, under one lock held briefly; decoding and
//! gathering run outside it.

use std::cmp::Ordering as CmpOrdering;
use std::collections::BTreeMap;
use std::collections::BinaryHeap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use databend_common_catalog::table_context::AbortChecker;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_storages_fuse::io::BlockReader;
use databend_common_storages_fuse::operations::ReclusterIndexInput;
use databend_common_storages_fuse::operations::ReclusterIndexMergeState;
use databend_common_storages_fuse::operations::ReclusterIndexRowRange;
use databend_storages_common_index::RowMapping;
use databend_storages_common_table_meta::meta::Compression;
use opendal::Buffer;
use parking_lot::Mutex;
use tokio::sync::Notify;

use super::input::TaskInput;
use super::plan::LineagePlan;
use super::plan::plan_lineage;

/// How long a waiting processor sleeps before it checks whether the query is aborted.
pub(super) const WAIT_SLICE: Duration = Duration::from_millis(100);

/// The bytes of one leaf a decode reads, with the codec of its file.
pub(super) type LeafBytes = (ColumnId, Buffer, Compression);

/// Decodes the key fields of one run, whole.
pub(super) struct KeyWork {
    pub(super) run: usize,
    /// The chunks of every key field the run stores; none for a field it does not store.
    pub(super) fields: Vec<(usize, Vec<LeafBytes>)>,
}

/// Decodes whole pages of one field of one run, from a row boundary on.
pub(super) struct DecodeWork {
    /// The first output the rows of the pages go to: earlier outputs are served first.
    pub(super) priority: usize,
    pub(super) run: usize,
    pub(super) field: usize,
    /// The order of the pages in the field of the run.
    pub(super) seq: u32,
    /// Per leaf: the dictionary page if any, then the data pages.
    pub(super) chunks: Vec<LeafBytes>,
    /// The rows of the pages, if their headers tell them.
    pub(super) rows: Option<usize>,
    /// At least the rows of the pages.
    pub(super) max_rows: usize,
    /// Fetched bytes the work holds, released once it is decoded.
    pub(super) bytes: usize,
    /// Whether these are the last pages of the field of the run.
    pub(super) last: bool,
}

impl DecodeWork {
    fn key(&self) -> (usize, usize, usize, u32) {
        (self.priority, self.run, self.field, self.seq)
    }
}

/// A [`DecodeWork`] ordered so that a max-heap pops the earliest priority first.
struct Queued(DecodeWork);

impl PartialEq for Queued {
    fn eq(&self, other: &Self) -> bool {
        self.0.key() == other.0.key()
    }
}

impl Eq for Queued {}

impl PartialOrd for Queued {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for Queued {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other.0.key().cmp(&self.0.key())
    }
}

/// Decoded rows of one field of one run, from row `start` of the run on.
#[derive(Clone)]
pub(super) struct Slot {
    pub(super) start: usize,
    pub(super) column: Column,
    /// A one-row column holding the default value, standing for every row of the run.
    pub(super) default: bool,
}

/// What a gather reads for one field.
pub(super) enum GatherField {
    /// Every run of the output reads the field as this default value.
    Const(Scalar),
    /// The slots of the runs the output reads, in run order and in row order within a run,
    /// and for every run the range of its slots.
    Slots(Vec<Slot>, Vec<(u32, u32)>),
}

/// Copies the rows of one output block out of the decoded slots.
pub(super) struct GatherWork {
    pub(super) output: usize,
    pub(super) fields: Vec<GatherField>,
}

pub(super) enum Work {
    Key(KeyWork),
    Decode(DecodeWork),
    Gather(GatherWork),
}

/// Decoded rows of one field of one run.
struct FieldState {
    /// The rows from the start of the run decoded without a gap.
    rows: usize,
    slots: VecDeque<Slot>,
    /// Decoded pages that wait for an earlier sequence number.
    pending: BTreeMap<u32, Column>,
    next_seq: u32,
    last_seq: Option<u32>,
}

impl FieldState {
    fn complete(&self) -> bool {
        self.last_seq.is_some_and(|last| self.next_seq > last)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OutputState {
    Waiting,
    Queued,
    Gathering,
    Done,
}

struct State {
    /// Why the stream stopped before every output was gathered.
    failed: Option<String>,
    /// The rows of the outputs gathered.
    gathered_rows: usize,
    planned: bool,
    done: bool,
    key_queue: VecDeque<KeyWork>,
    key_blocks: Vec<Option<DataBlock>>,
    keys_left: usize,
    decode: BinaryHeap<Queued>,
    gather: VecDeque<usize>,
    /// Works taken and not committed yet.
    running: usize,
    /// `[run][field]`.
    fields: Vec<Vec<FieldState>>,
    /// Per run: the rows decoded in every field.
    ready_rows: Vec<usize>,
    /// Per output: the runs it needs rows of that are not decoded yet.
    pending: Vec<usize>,
    outputs: Vec<OutputState>,
    /// The outputs in flight are `lo..hi`: every output before `lo` is gathered, and the
    /// pages of rows from output `hi` on are not read.
    lo: usize,
    hi: usize,
    /// Bytes of the decodes queued or running.
    fetched: usize,
    first_ready: Option<Duration>,
    /// Per output: when its rows were all decoded.
    ready_at: Vec<Option<Duration>>,
}

/// Where the stream stands, see [`LineageStream::progress`].
pub(super) struct StreamProgress {
    pub(super) outputs: usize,
    pub(super) done: usize,
    pub(super) gathering: usize,
    /// Outputs whose rows are all decoded, waiting for a worker.
    pub(super) ready: usize,
    pub(super) waiting: usize,
    /// Bytes of the decoded slots in memory.
    pub(super) decoded_bytes: usize,
    /// Decodes done that wait for an earlier one of their field.
    pub(super) decodes_out_of_order: usize,
    /// The earliest output not ready, the runs it waits for, and `(field, runs)` for the
    /// fields those runs have not decoded, most runs first.
    pub(super) blocked_output: Option<usize>,
    pub(super) blocked_runs: usize,
    pub(super) blocked_fields: Vec<(usize, usize)>,
}

/// What the partitioner needs to know to read.
pub(super) struct IoView {
    pub(super) failed: Option<String>,
    pub(super) gathered_rows: usize,
    pub(super) planned: bool,
    pub(super) done: bool,
    pub(super) hi: usize,
    pub(super) queued_decodes: usize,
    pub(super) running: usize,
    pub(super) fetched: usize,
    /// No work is queued or running.
    pub(super) idle: bool,
}

#[derive(Default)]
pub(super) struct StreamMetrics {
    pub(super) key_nanos: AtomicU64,
    pub(super) plan_nanos: AtomicU64,
    pub(super) decode_nanos: AtomicU64,
    pub(super) decode_works: AtomicU64,
    pub(super) gather_nanos: AtomicU64,
    pub(super) wait_nanos: AtomicU64,
    pub(super) reads: AtomicU64,
    pub(super) read_bytes: AtomicU64,
    pub(super) peak_slot_bytes: AtomicU64,
    /// Time gathered blocks waited for their serializer to take them.
    pub(super) push_wait_nanos: AtomicU64,
    /// Workers waiting for work, and workers holding a block their serializer cannot take yet.
    pub(super) workers_waiting: AtomicU64,
    pub(super) workers_holding: AtomicU64,
    /// Bytes of the gathered blocks workers hold until their serializer takes them, and the
    /// most of them at once.
    pub(super) held_bytes: AtomicU64,
    pub(super) peak_held_bytes: AtomicU64,
    /// Per field: the decodes, their time and the bytes they read.
    pub(super) field_decodes: Vec<AtomicU64>,
    pub(super) field_decode_nanos: Vec<AtomicU64>,
    pub(super) field_decode_bytes: Vec<AtomicU64>,
}

impl StreamMetrics {
    pub(super) fn add(counter: &AtomicU64, value: u64) {
        counter.fetch_add(value, Ordering::Relaxed);
    }

    pub(super) fn add_elapsed(counter: &AtomicU64, start: Instant) {
        Self::add(counter, start.elapsed().as_nanos() as u64);
    }

    pub(super) fn get(counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }

    pub(super) fn sub(counter: &AtomicU64, value: u64) {
        counter.fetch_sub(value, Ordering::Relaxed);
    }

    fn with_fields(fields: usize) -> Self {
        let counters = || (0..fields).map(|_| AtomicU64::new(0)).collect::<Vec<_>>();
        Self {
            field_decodes: counters(),
            field_decode_nanos: counters(),
            field_decode_bytes: counters(),
            ..Default::default()
        }
    }
}

/// How the output blocks are completed after they are gathered.
pub(super) struct OutputSpec {
    pub(super) keys: SortKeyDescription,
    pub(super) enable_fixed_rows: bool,
    pub(super) thresholds: BlockThresholds,
    /// Evaluate the extra cluster key columns after the fields.
    pub(super) operators: Vec<BlockOperator>,
    pub(super) func_ctx: FunctionContext,
    pub(super) data_types: Vec<DataType>,
    pub(super) field_names: Vec<String>,
    /// Outputs in flight at once.
    pub(super) window: usize,
}

/// The index merge of the task, which reads the source indexes while the stream writes the
/// output blocks.
pub(super) struct IndexMerge {
    pub(super) state: Arc<ReclusterIndexMergeState>,
    /// Indexes the serializers leave to the merge.
    pub(super) merged_names: Vec<String>,
    /// The lineage as the merge takes it, once the plan is built.
    mapping: OnceLock<Arc<RowMapping>>,
}

impl IndexMerge {
    pub(super) fn new(state: Arc<ReclusterIndexMergeState>) -> Self {
        Self {
            merged_names: state.inputs.merged_names(),
            state,
            mapping: OnceLock::new(),
        }
    }

    /// What the serializer of `output` needs to leave the merged indexes out and to report
    /// where the block's rows come from.
    pub(super) fn output_input(
        &self,
        output: usize,
        output_row: u64,
    ) -> Result<ReclusterIndexInput> {
        let mapping = self
            .mapping
            .get()
            .ok_or_else(|| ErrorCode::Internal("recluster index lineage is not published"))?;
        Ok(ReclusterIndexInput {
            rows: mapping.output_lineage(output).to_vec(),
            output_row,
            merged_names: self.merged_names.clone(),
        })
    }
}

pub(super) struct LineageStream {
    pub(super) input: Arc<TaskInput>,
    pub(super) reader: Arc<BlockReader>,
    pub(super) spec: OutputSpec,
    pub(super) index_merge: Option<IndexMerge>,
    plan: OnceLock<Arc<LineagePlan>>,
    state: Mutex<State>,
    /// Wakes the workers waiting for work.
    work: Notify,
    /// Wakes the partitioner: a plan, freed bytes, a raised read position, the end.
    events: Notify,
    abort: AbortChecker,
    pub(super) started: Instant,
    pub(super) metrics: StreamMetrics,
}

pub(super) fn stream_failed(reason: &str) -> ErrorCode {
    ErrorCode::Internal(format!("recluster lineage stream failed: {reason}"))
}

impl LineageStream {
    pub(super) fn try_create(
        input: Arc<TaskInput>,
        reader: Arc<BlockReader>,
        spec: OutputSpec,
        index_merge: Option<Arc<ReclusterIndexMergeState>>,
        abort: AbortChecker,
    ) -> Result<Arc<Self>> {
        let mut fields = Vec::with_capacity(input.runs.len());
        for run in &input.runs {
            let mut run_fields = Vec::with_capacity(run.fields.len());
            for (field, leaves) in run.fields.iter().enumerate() {
                let mut state = FieldState {
                    rows: 0,
                    slots: VecDeque::new(),
                    pending: BTreeMap::new(),
                    next_seq: 0,
                    last_seq: None,
                };
                if leaves.is_empty() {
                    let data_type = &spec.data_types[field];
                    let scalar = reader.default_value(field);
                    let column = ColumnBuilder::repeat(&scalar.as_ref(), 1, data_type).build();
                    state.rows = run.rows;
                    state.slots.push_back(Slot {
                        start: 0,
                        column,
                        default: true,
                    });
                    state.next_seq = 1;
                    state.last_seq = Some(0);
                }
                run_fields.push(state);
            }
            fields.push(run_fields);
        }
        let runs = input.runs.len();
        let fields_len = spec.data_types.len();
        Ok(Arc::new(Self {
            state: Mutex::new(State {
                failed: None,
                gathered_rows: 0,
                planned: false,
                done: false,
                key_queue: VecDeque::new(),
                key_blocks: (0..runs).map(|_| None).collect(),
                keys_left: runs,
                decode: BinaryHeap::new(),
                gather: VecDeque::new(),
                running: 0,
                fields,
                ready_rows: vec![0; runs],
                pending: vec![],
                outputs: vec![],
                lo: 0,
                hi: 0,
                fetched: 0,
                first_ready: None,
                ready_at: vec![],
            }),
            input,
            reader,
            spec,
            index_merge: index_merge.map(IndexMerge::new),
            plan: OnceLock::new(),
            work: Notify::new(),
            events: Notify::new(),
            abort,
            started: Instant::now(),
            metrics: StreamMetrics::with_fields(fields_len),
        }))
    }

    pub(super) fn plan(&self) -> Option<&Arc<LineagePlan>> {
        self.plan.get()
    }

    pub(super) fn check_aborting(&self) -> Result<()> {
        self.abort.try_check_aborting()
    }

    /// Stops the stream: every processor waiting is woken and finds no more work.
    pub(super) fn fail(&self, reason: &str) {
        self.state
            .lock()
            .failed
            .get_or_insert_with(|| reason.to_string());
        self.work.notify_waiters();
        self.events.notify_one();
    }

    pub(super) fn events(&self) -> &Notify {
        &self.events
    }

    pub(super) fn io_view(&self) -> IoView {
        let state = self.state.lock();
        IoView {
            failed: state.failed.clone(),
            gathered_rows: state.gathered_rows,
            planned: state.planned,
            done: state.done,
            hi: state.hi,
            queued_decodes: state.decode.len(),
            running: state.running,
            fetched: state.fetched,
            idle: state.key_queue.is_empty()
                && state.decode.is_empty()
                && state.gather.is_empty()
                && state.running == 0,
        }
    }

    pub(super) fn first_ready(&self) -> Option<Duration> {
        self.state.lock().first_ready
    }

    pub(super) fn push_key(&self, work: KeyWork) {
        self.state.lock().key_queue.push_back(work);
        self.work.notify_waiters();
    }

    pub(super) fn push_decode(&self, works: Vec<DecodeWork>) {
        if works.is_empty() {
            return;
        }
        let mut state = self.state.lock();
        // Only bytes a worker can decode count: bytes of a page that has not all arrived, or
        // of pages kept for a larger decode, are freed by more reads, not by fewer.
        state.fetched += works.iter().map(|work| work.bytes).sum::<usize>();
        state.decode.extend(works.into_iter().map(Queued));
        drop(state);
        self.work.notify_waiters();
    }

    /// Bytes of the decoded slots now.
    pub(super) fn decoded_bytes(&self) -> usize {
        let state = self.state.lock();
        state
            .fields
            .iter()
            .flatten()
            .flat_map(|field| field.slots.iter())
            .filter(|slot| !slot.default)
            .map(|slot| slot.column.memory_size(false))
            .sum()
    }

    /// Where the stream stands, for the progress log.
    pub(super) fn progress(&self) -> StreamProgress {
        let state = self.state.lock();
        let count = |wanted: OutputState| state.outputs.iter().filter(|s| **s == wanted).count();
        let mut progress = StreamProgress {
            outputs: state.outputs.len(),
            done: count(OutputState::Done),
            gathering: count(OutputState::Gathering),
            ready: count(OutputState::Queued),
            waiting: count(OutputState::Waiting),
            decoded_bytes: state
                .fields
                .iter()
                .flatten()
                .flat_map(|field| field.slots.iter())
                .filter(|slot| !slot.default)
                .map(|slot| slot.column.memory_size(false))
                .sum(),
            decodes_out_of_order: state
                .fields
                .iter()
                .flatten()
                .map(|field| field.pending.len())
                .sum(),
            blocked_output: None,
            blocked_runs: 0,
            blocked_fields: vec![],
        };
        let (Some(plan), Some(output)) = (
            self.plan(),
            state
                .outputs
                .iter()
                .position(|s| *s == OutputState::Waiting),
        ) else {
            return progress;
        };
        // The earliest output not ready: the runs it waits for, and per field, how many of
        // them have not decoded its rows.
        let mut fields = vec![0usize; self.spec.data_types.len()];
        for (run, run_fields) in state.fields.iter().enumerate() {
            let (start, end) = (plan.bounds[run][output], plan.bounds[run][output + 1]);
            if start == end || state.ready_rows[run] >= end as usize {
                continue;
            }
            progress.blocked_runs += 1;
            for (field, field_state) in run_fields.iter().enumerate() {
                if field_state.rows < end as usize {
                    fields[field] += 1;
                }
            }
        }
        progress.blocked_output = Some(output);
        progress.blocked_fields = fields
            .into_iter()
            .enumerate()
            .filter(|(_, runs)| *runs > 0)
            .collect();
        progress
            .blocked_fields
            .sort_by_key(|(_, runs)| std::cmp::Reverse(*runs));
        progress
    }

    /// The fields of runs that have not decoded the rows the outputs in flight need.
    pub(super) fn lagging_fields(&self) -> Vec<(usize, usize)> {
        let Some(plan) = self.plan() else {
            return vec![];
        };
        let state = self.state.lock();
        let mut lagging = Vec::new();
        for (run, fields) in state.fields.iter().enumerate() {
            let needed = plan.bounds[run][state.hi] as usize;
            for (field, field_state) in fields.iter().enumerate() {
                if field_state.rows < needed {
                    lagging.push((run, field));
                }
            }
        }
        lagging
    }

    /// Waits for work; `None` once every output is gathered. A stream that failed is an error
    /// for every processor, so that outputs gathered so far never pass for the whole task.
    pub(super) async fn next_work(&self) -> Result<Option<Work>> {
        loop {
            let notified = self.work.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock();
                if let Some(reason) = &state.failed {
                    return Err(stream_failed(reason));
                }
                if state.done {
                    return Ok(None);
                }
                if let Some(work) = self.pop(&mut state) {
                    return Ok(Some(work));
                }
            }
            let start = Instant::now();
            StreamMetrics::add(&self.metrics.workers_waiting, 1);
            let _ = tokio::time::timeout(WAIT_SLICE, notified).await;
            StreamMetrics::sub(&self.metrics.workers_waiting, 1);
            StreamMetrics::add_elapsed(&self.metrics.wait_nanos, start);
            self.check_aborting()?;
        }
    }

    /// Gathers first, so that outputs finish and free their rows sooner, then keys, then the
    /// pages of the earliest output.
    fn pop(&self, state: &mut State) -> Option<Work> {
        let work = if let Some(output) = state.gather.pop_front() {
            state.outputs[output] = OutputState::Gathering;
            Work::Gather(self.gather_work(state, output))
        } else if let Some(work) = state.key_queue.pop_front() {
            Work::Key(work)
        } else {
            Work::Decode(state.decode.pop()?.0)
        };
        state.running += 1;
        Some(work)
    }

    fn gather_work(&self, state: &State, output: usize) -> GatherWork {
        let plan = self.plan().expect("gather before the plan");
        let runs = self.input.runs.len();
        let mut fields = Vec::with_capacity(self.spec.data_types.len());
        for (field, _) in self.spec.data_types.iter().enumerate() {
            let mut slots = Vec::new();
            let mut ranges = vec![(0u32, 0u32); runs];
            let mut all_default = true;
            for (run, run_slots) in ranges.iter_mut().enumerate() {
                let (start, end) = (
                    plan.bounds[run][output] as usize,
                    plan.bounds[run][output + 1] as usize,
                );
                if start == end {
                    continue;
                }
                run_slots.0 = slots.len() as u32;
                for slot in &state.fields[run][field].slots {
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
                run_slots.1 = slots.len() as u32;
            }
            fields.push(match all_default {
                true => GatherField::Const(self.reader.default_value(field).clone()),
                false => GatherField::Slots(slots, ranges),
            });
        }
        GatherWork { output, fields }
    }

    /// Decodes the key fields of a run into a block of the table fields, the others constant,
    /// with the extra cluster key columns evaluated: what the key merge sorts.
    pub(super) fn decode_keys(&self, work: &KeyWork) -> Result<(DataBlock, Vec<(usize, Column)>)> {
        let rows = self.input.runs[work.run].rows;
        let mut columns = Vec::with_capacity(work.fields.len());
        for (field, chunks) in &work.fields {
            if chunks.is_empty() {
                continue;
            }
            let column = self.reader.decode_field_pages(*field, rows, chunks)?;
            if column.len() != rows {
                return Err(ErrorCode::Internal(format!(
                    "recluster key column of run {} has {} of {} rows",
                    work.run,
                    column.len(),
                    rows
                )));
            }
            columns.push((*field, column));
        }
        let mut entries = Vec::with_capacity(self.spec.data_types.len());
        for (field, data_type) in self.spec.data_types.iter().enumerate() {
            match columns.iter().find(|(key_field, _)| *key_field == field) {
                Some((_, column)) => entries.push(column.clone().into()),
                None => entries.push(BlockEntry::new_const_column(
                    data_type.clone(),
                    self.reader.default_value(field).clone(),
                    rows,
                )),
            }
        }
        let block = self.complete_block(DataBlock::new(entries, rows))?;
        Ok((block, columns))
    }

    /// Adds the extra cluster key columns to a block of the table fields.
    pub(super) fn complete_block(&self, block: DataBlock) -> Result<DataBlock> {
        self.spec
            .operators
            .iter()
            .try_fold(block, |block, op| op.execute(&self.spec.func_ctx, block))
    }

    /// Stores the decoded key fields of a run. `true` for the last run: its worker then plans.
    pub(super) fn commit_key(
        &self,
        run: usize,
        block: DataBlock,
        columns: Vec<(usize, Column)>,
    ) -> Result<bool> {
        let mut state = self.state.lock();
        state.running -= 1;
        state.key_blocks[run] = Some(block);
        for (field, column) in columns {
            let field_state = &mut state.fields[run][field];
            field_state.rows = column.len();
            field_state.slots.push_back(Slot {
                start: 0,
                column,
                default: false,
            });
            field_state.next_seq = 1;
            field_state.last_seq = Some(0);
        }
        state.keys_left -= 1;
        Ok(state.keys_left == 0)
    }

    /// Merges the keys of every run and cuts the outputs, then opens the window of outputs.
    pub(super) fn build_plan(&self) -> Result<()> {
        let start = Instant::now();
        let blocks = {
            let mut state = self.state.lock();
            std::mem::take(&mut state.key_blocks)
        };
        let blocks = blocks
            .into_iter()
            .map(|block| block.ok_or_else(|| ErrorCode::Internal("recluster key block missing")))
            .collect::<Result<Vec<_>>>()?;
        let row_bytes = self
            .input
            .runs
            .iter()
            .map(|run| run.bytes as f64 / run.rows as f64)
            .collect::<Vec<_>>();
        let plan = plan_lineage(
            self.spec.keys.clone(),
            self.spec.enable_fixed_rows,
            &blocks,
            &row_bytes,
            &self.spec.thresholds,
        )?;
        drop(blocks);
        let outputs = plan.ranges.len();
        let plan = self.plan.get_or_init(|| Arc::new(plan)).clone();
        // The lineage is all the index merge waits for: publish it before the first output
        // is read, so that the merge runs while the outputs are read and written.
        if let Some(merge) = &self.index_merge {
            let mapping = merge.state.set_lineage(self.source_rows(&plan))?;
            let _ = merge.mapping.set(mapping);
        }

        let mut state = self.state.lock();
        state.outputs = vec![OutputState::Waiting; outputs];
        state.hi = self.spec.window.clamp(1, outputs.max(1)).min(outputs);
        state.pending = vec![0; outputs];
        state.ready_at = vec![None; outputs];
        for run in 0..self.input.runs.len() {
            let ready = state.fields[run]
                .iter()
                .map(|field| field.rows)
                .min()
                .unwrap_or(self.input.runs[run].rows);
            state.ready_rows[run] = ready;
            let bounds = &plan.bounds[run];
            for output in 0..outputs {
                if bounds[output] < bounds[output + 1] && (bounds[output + 1] as usize) > ready {
                    state.pending[output] += 1;
                }
            }
        }
        for output in 0..state.hi {
            self.queue_if_ready(&mut state, output);
        }
        state.planned = true;
        state.done = outputs == 0;
        drop(state);
        StreamMetrics::add_elapsed(&self.metrics.plan_nanos, start);
        log::info!(
            event = "recluster.lineage_planned",
            runs = self.input.runs.len(),
            rows = plan.lineage.len(),
            outputs,
            window = self.spec.window,
            key_elapsed :? = self.started.elapsed();
            "Recluster lineage planned"
        );
        self.work.notify_waiters();
        self.events.notify_one();
        Ok(())
    }

    /// Where the rows of every output come from, as consecutive rows of the task's parts.
    fn source_rows(&self, plan: &LineagePlan) -> Vec<Vec<ReclusterIndexRowRange>> {
        let mut outputs = Vec::with_capacity(plan.ranges.len());
        for range in &plan.ranges {
            let mut rows: Vec<ReclusterIndexRowRange> = Vec::new();
            for (run, row) in &plan.lineage[range.clone()] {
                let source = self.input.runs[*run as usize].part;
                match rows.last_mut() {
                    Some(last) if last.source == source && last.rows.end == *row => {
                        last.rows.end = row + 1;
                    }
                    _ => rows.push(ReclusterIndexRowRange {
                        source,
                        rows: *row..row + 1,
                    }),
                }
            }
            outputs.push(rows);
        }
        outputs
    }

    fn queue_if_ready(&self, state: &mut State, output: usize) {
        if output < state.hi
            && state.pending[output] == 0
            && state.outputs[output] == OutputState::Waiting
        {
            state.outputs[output] = OutputState::Queued;
            state.gather.push_back(output);
            let now = self.started.elapsed();
            state.first_ready.get_or_insert(now);
            state.ready_at[output] = Some(now);
        }
    }

    /// Stores decoded pages, and queues the outputs whose rows are now all decoded.
    pub(super) fn commit_decoded(
        &self,
        run: usize,
        field: usize,
        seq: u32,
        last: bool,
        rows: Option<usize>,
        bytes: usize,
        column: Column,
    ) -> Result<()> {
        let run_rows = self.input.runs[run].rows;
        let mut state = self.state.lock();
        state.running -= 1;
        state.fetched = state.fetched.saturating_sub(bytes);
        if let Some(rows) = rows.filter(|rows| *rows != column.len()) {
            return Err(self.misaligned(
                run,
                field,
                format!("decoded {} rows from pages of {rows} rows", column.len()),
            ));
        }
        let field_state = &mut state.fields[run][field];
        field_state.pending.insert(seq, column);
        if last {
            field_state.last_seq = Some(seq);
        }
        while let Some(column) = field_state.pending.remove(&field_state.next_seq) {
            let start = field_state.rows;
            field_state.rows += column.len();
            if column.len() > 0 {
                field_state.slots.push_back(Slot {
                    start,
                    column,
                    default: false,
                });
            }
            field_state.next_seq += 1;
        }
        let (decoded, complete) = (field_state.rows, field_state.complete());
        if decoded > run_rows || (complete && decoded != run_rows) {
            return Err(self.misaligned(
                run,
                field,
                format!("decoded {decoded} of {run_rows} rows"),
            ));
        }
        let ready = state.fields[run]
            .iter()
            .map(|field| field.rows)
            .min()
            .unwrap_or(run_rows);
        let old = state.ready_rows[run];
        if ready > old {
            state.ready_rows[run] = ready;
            let plan = self.plan().expect("decode before the plan").clone();
            let bounds = &plan.bounds[run];
            // Outputs `j` with `old < bounds[j + 1] <= ready`.
            let first = bounds.partition_point(|bound| (*bound as usize) <= old);
            let end = bounds.partition_point(|bound| (*bound as usize) <= ready);
            for output in first.saturating_sub(1)..end.saturating_sub(1) {
                if bounds[output] < bounds[output + 1] {
                    state.pending[output] -= 1;
                    self.queue_if_ready(&mut state, output);
                }
            }
        }
        drop(state);
        self.work.notify_waiters();
        self.events.notify_one();
        Ok(())
    }

    pub(super) fn misaligned(&self, run: usize, field: usize, detail: String) -> ErrorCode {
        let leaves = &self.input.runs[run].fields[field];
        let file = leaves
            .first()
            .map(|leaf| self.input.runs[run].files[leaf.file].as_str())
            .unwrap_or_default();
        ErrorCode::Internal(format!(
            "recluster lineage stream cannot decode field {field} of block {file} page by page: {detail}; the pages may not start at rows, disable enable_recluster_lineage_gather for this table"
        ))
    }

    /// Samples the bytes of the decoded slots, once per output gathered.
    fn track_slot_bytes(&self, state: &State) {
        let bytes = state
            .fields
            .iter()
            .flatten()
            .flat_map(|field| field.slots.iter())
            .filter(|slot| !slot.default)
            .map(|slot| slot.column.memory_size(false))
            .sum::<usize>() as u64;
        self.metrics
            .peak_slot_bytes
            .fetch_max(bytes, Ordering::Relaxed);
    }

    /// Marks an output gathered, moves the window and frees the rows no output reads anymore.
    pub(super) fn commit_gathered(&self, output: usize) -> Option<Duration> {
        let plan = self.plan().expect("gather before the plan").clone();
        let mut state = self.state.lock();
        state.running -= 1;
        state.outputs[output] = OutputState::Done;
        let ready_at = state.ready_at[output];
        state.gathered_rows += plan.ranges[output].len();
        let outputs = state.outputs.len();
        while state.lo < outputs && state.outputs[state.lo] == OutputState::Done {
            state.lo += 1;
        }
        let lo = state.lo;
        self.track_slot_bytes(&state);
        for (run, fields) in state.fields.iter_mut().enumerate() {
            let free = plan.bounds[run][lo] as usize;
            for field in fields {
                while field
                    .slots
                    .front()
                    .is_some_and(|slot| !slot.default && slot.start + slot.column.len() <= free)
                {
                    field.slots.pop_front();
                }
            }
        }
        let old_hi = state.hi;
        state.hi = (lo + self.spec.window).min(outputs).max(old_hi);
        for output in old_hi..state.hi {
            self.queue_if_ready(&mut state, output);
        }
        state.done = lo == outputs;
        drop(state);
        self.work.notify_waiters();
        self.events.notify_one();
        ready_at
    }
}
