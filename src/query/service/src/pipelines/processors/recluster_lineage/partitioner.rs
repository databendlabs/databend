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

//! The partitioner of a task does its IO and cuts the bytes read into page decodes. It first
//! reads the key fields of every run for the key merge; once a worker planned the outputs, it
//! reads the other fields in windows, by the output that needs them first, and cuts the bytes
//! that arrived into whole pages.

use std::any::Any;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BinaryHeap;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use databend_common_base::runtime::MemorySnapshot;
use databend_common_base::runtime::spawn;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_storages_fuse::io::DATA_PAGE;
use databend_common_storages_fuse::io::DATA_PAGE_V2;
use databend_common_storages_fuse::io::DICTIONARY_PAGE;
use databend_common_storages_fuse::io::PageCut;
use databend_common_storages_fuse::io::PageHeader;
use databend_common_storages_fuse::io::cut_page;
use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use opendal::Buffer;
use opendal::Operator;
use tokio::task::JoinHandle;

use super::input::TaskInput;
use super::stream::DecodeWork;
use super::stream::IoView;
use super::stream::KeyWork;
use super::stream::LeafBytes;
use super::stream::LineageStream;
use super::stream::StreamMetrics;
use super::stream::WAIT_SLICE;
use super::stream::stream_failed;

/// The largest read. Large enough to amortize the round trip of a request to object storage.
const MAX_WINDOW: usize = 8 << 20;
/// The smallest read of a large chunk, and the largest chunk read with its neighbors.
const MIN_WINDOW: usize = 1 << 20;
/// The decoded bytes of the pages of one decode.
const DECODE_BYTES: usize = 4 << 20;
/// A decode reads at least this many times the bytes of the dictionary it decodes again.
const DICTIONARY_FACTOR: usize = 4;
/// How often a running stream logs its progress.
const PROGRESS_INTERVAL: Duration = Duration::from_secs(10);

enum ReadTag {
    Key(usize),
    Unit(usize, usize),
}

type ReadResult = Result<(ReadTag, Buffer)>;

/// Reads in flight, aborted when the partitioner is dropped.
struct ReadTasks {
    inner: FuturesUnordered<JoinHandle<ReadResult>>,
}

impl Drop for ReadTasks {
    fn drop(&mut self) {
        for task in self.inner.iter() {
            task.abort();
        }
    }
}

fn joined(result: std::result::Result<ReadResult, tokio::task::JoinError>) -> ReadResult {
    result.map_err(|error| ErrorCode::Internal(format!("recluster read task failed: {error}")))?
}

/// One read of the key phase: adjacent key chunks of one run.
struct KeyRead {
    run: usize,
    file: usize,
    range: Range<u64>,
    /// `(index in KeyRun::chunks, offset in the read, length)`.
    members: Vec<(usize, u64, u64)>,
}

struct KeyRun {
    pending: usize,
    /// `(field, leaf)` with the chunk once read.
    chunks: Vec<(usize, LeafBytes)>,
}

struct KeyReads {
    reads: Vec<KeyRead>,
    next: usize,
    runs: Vec<KeyRun>,
}

impl KeyReads {
    fn new(input: &TaskInput) -> (Self, Vec<KeyWork>) {
        let mut reads = Vec::new();
        let mut runs = Vec::with_capacity(input.runs.len());
        let mut ready = Vec::new();
        for (run_index, run) in input.runs.iter().enumerate() {
            let mut chunks = Vec::new();
            let mut leaves = Vec::new();
            for &field in &input.key_fields {
                for leaf in &run.fields[field] {
                    leaves.push((leaf.file, leaf.offset, leaf.len, chunks.len()));
                    chunks.push((field, (leaf.column_id, Buffer::new(), leaf.compression)));
                }
            }
            leaves.sort_unstable();
            let first = reads.len();
            for (file, offset, len, member) in leaves {
                let joins = reads.len() > first
                    && reads.last().is_some_and(|read: &KeyRead| {
                        read.file == file && read.range.end == offset
                    });
                match reads.last_mut() {
                    Some(read) if joins => {
                        read.members
                            .push((member, read.range.end - read.range.start, len));
                        read.range.end += len;
                    }
                    _ => reads.push(KeyRead {
                        run: run_index,
                        file,
                        range: offset..offset + len,
                        members: vec![(member, 0, len)],
                    }),
                }
            }
            let pending = reads.len() - first;
            let key_run = KeyRun { pending, chunks };
            if pending == 0 {
                ready.push(key_run.work(run_index, &input.key_fields));
            }
            runs.push(key_run);
        }
        (
            Self {
                reads,
                next: 0,
                runs,
            },
            ready,
        )
    }
}

impl KeyRun {
    fn work(&self, run: usize, key_fields: &[usize]) -> KeyWork {
        let fields = key_fields
            .iter()
            .map(|field| {
                let chunks = self
                    .chunks
                    .iter()
                    .filter(|(chunk_field, _)| chunk_field == field)
                    .map(|(_, chunk)| chunk.clone())
                    .collect();
                (*field, chunks)
            })
            .collect();
        KeyWork { run, fields }
    }
}

/// A page cut from the bytes of a leaf chunk.
struct CutPage {
    bytes: Vec<Bytes>,
    len: usize,
    uncompressed: usize,
    rows: Option<usize>,
    values: usize,
    /// Offset in the leaf chunk.
    offset: usize,
}

struct DictionaryPage {
    bytes: Vec<Bytes>,
    len: usize,
    uncompressed: usize,
    released: bool,
}

/// The bytes of one leaf chunk of one run, cut into pages as they arrive.
struct LeafCut {
    leaf: LeafBytes,
    repeated: bool,
    len: usize,
    unit: usize,
    /// Offset of the chunk in its read unit.
    unit_offset: usize,
    /// Bytes that arrived and are not cut yet, by offset in the chunk.
    arrived: BTreeMap<usize, Bytes>,
    /// Every byte before it arrived.
    contiguous: usize,
    /// The start of the next page.
    cursor: usize,
    dictionary: Option<DictionaryPage>,
    pages: VecDeque<CutPage>,
    /// The rows of the pages cut, while their headers tell them.
    rows_cut: Option<usize>,
}

impl LeafCut {
    fn done(&self) -> bool {
        self.cursor == self.len
    }

    /// The arrived bytes from the cursor on.
    fn uncut(&self) -> Vec<Bytes> {
        let mut parts = Vec::new();
        if let Some((start, bytes)) = self.arrived.range(..=self.cursor).next_back() {
            if start + bytes.len() > self.cursor {
                parts.push(bytes.slice(self.cursor - start..));
            }
        }
        for (start, bytes) in self.arrived.range(self.cursor + 1..) {
            if *start >= self.contiguous {
                break;
            }
            parts.push(bytes.clone());
        }
        parts
    }

    fn add(&mut self, offset: usize, bytes: Bytes) {
        if !bytes.is_empty() {
            self.arrived.insert(offset, bytes);
        }
        while let Some(bytes) = self.arrived.get(&self.contiguous) {
            self.contiguous += bytes.len();
        }
    }

    /// Cuts the whole pages that arrived. `true` if it cut one.
    fn cut(&mut self) -> Result<bool> {
        let mut cut = false;
        while self.cursor < self.contiguous {
            let parts = self.uncut();
            match cut_page(&parts) {
                PageCut::Page { header, len } => {
                    let bytes = prefix(&parts, len);
                    let offset = self.cursor;
                    self.cursor += len;
                    while let Some(entry) = self.arrived.first_entry() {
                        if entry.key() + entry.get().len() > self.cursor {
                            break;
                        }
                        entry.remove();
                    }
                    self.add_page(header, bytes, len, offset)?;
                    cut = true;
                }
                PageCut::Incomplete if self.contiguous < self.len => break,
                PageCut::Incomplete | PageCut::Invalid => {
                    return Err(ErrorCode::Internal(format!(
                        "recluster cannot read a page header at offset {} of a column chunk of {} bytes",
                        self.cursor, self.len
                    )));
                }
            }
        }
        Ok(cut)
    }

    fn add_page(
        &mut self,
        header: PageHeader,
        bytes: Vec<Bytes>,
        len: usize,
        offset: usize,
    ) -> Result<()> {
        match header.page_type {
            DICTIONARY_PAGE if offset == 0 => {
                self.dictionary = Some(DictionaryPage {
                    bytes,
                    len,
                    uncompressed: header.uncompressed_size,
                    released: false,
                });
            }
            DATA_PAGE | DATA_PAGE_V2 => {
                let rows_of_values = (!self.repeated).then_some(header.num_values).flatten();
                let rows = match header.page_type {
                    DATA_PAGE_V2 => header.num_rows.or(rows_of_values),
                    _ => rows_of_values,
                };
                self.rows_cut = self.rows_cut.zip(rows).map(|(cut, rows)| cut + rows);
                self.pages.push_back(CutPage {
                    bytes,
                    len,
                    uncompressed: header.uncompressed_size,
                    rows,
                    values: header.num_values.unwrap_or(0),
                    offset,
                });
            }
            page_type => {
                return Err(ErrorCode::Internal(format!(
                    "recluster cannot decode page type {page_type} at offset {offset}"
                )));
            }
        }
        Ok(())
    }

    fn dictionary_uncompressed(&self) -> usize {
        self.dictionary.as_ref().map_or(0, |page| page.uncompressed)
    }

    /// The estimated rows before `offset` in the chunk of a run of `run_rows` rows.
    fn rows_before(&self, offset: usize, run_rows: usize) -> usize {
        let rows = match self.rows_cut {
            Some(rows) if self.cursor > 0 => {
                rows + (offset.saturating_sub(self.cursor) as u128 * run_rows as u128
                    / self.len.max(1) as u128) as usize
            }
            _ => (offset as u128 * run_rows as u128 / self.len.max(1) as u128) as usize,
        };
        rows.min(run_rows)
    }

    /// The estimated offset of row `row` in the chunk.
    fn offset_of(&self, row: usize, run_rows: usize) -> usize {
        (row as u128 * self.len as u128).div_ceil(run_rows.max(1) as u128) as usize
    }
}

/// The first `len` bytes of `parts`.
fn prefix(parts: &[Bytes], mut len: usize) -> Vec<Bytes> {
    let mut bytes = Vec::new();
    for part in parts {
        if len == 0 {
            break;
        }
        let take = part.len().min(len);
        bytes.push(part.slice(..take));
        len -= take;
    }
    bytes
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CutMode {
    /// One leaf: decodes split at any page.
    Pages,
    /// Several leaves whose pages tell their rows: decodes split at rows where a page starts in
    /// every leaf.
    Aligned,
    /// Several leaves, some pages of which do not tell their rows: one decode, once all arrived.
    Whole,
}

/// The pages of one field of one run.
struct FieldCut {
    run: usize,
    field: usize,
    leaves: Vec<LeafCut>,
    mode: CutMode,
    next_seq: u32,
    /// The rows of the pages handed to decodes, while known.
    rows: Option<usize>,
    /// Bytes of dictionaries decoded again by the decodes after the first.
    dictionary_again: usize,
}

/// One read: a large leaf chunk read in windows, or adjacent small chunks read at once.
struct ReadUnit {
    run: usize,
    file: usize,
    offset: u64,
    len: usize,
    /// `(field cut, leaf)`.
    members: Vec<(usize, usize)>,
    windowed: bool,
    fetched: usize,
    /// Read every window, whatever the outputs need.
    always: bool,
    /// Read the next window, whatever the outputs need.
    once: bool,
}

struct Window {
    priority: usize,
    range: Range<usize>,
    eligible: bool,
}

/// The first output that takes row `row` of a run or a later one.
fn output_of(bounds: &[u32], row: usize) -> usize {
    let outputs = bounds.len() - 1;
    bounds
        .partition_point(|bound| (*bound as usize) <= row)
        .saturating_sub(1)
        .min(outputs.saturating_sub(1))
}

struct StreamCut {
    fields: Vec<FieldCut>,
    /// `[run][field]`: the field cut, if the field is read in the stream.
    index: Vec<Vec<Option<usize>>>,
    units: Vec<ReadUnit>,
    candidates: BinaryHeap<Reverse<(usize, usize, usize)>>,
    /// Units that wait for the window of outputs to move.
    parked: Vec<usize>,
    hi: usize,
    works: Vec<DecodeWork>,
}

impl StreamCut {
    fn new(input: &TaskInput, bounds: &[Vec<u32>]) -> Self {
        let mut cut = StreamCut {
            fields: Vec::new(),
            index: Vec::with_capacity(input.runs.len()),
            units: Vec::new(),
            candidates: BinaryHeap::new(),
            parked: Vec::new(),
            hi: 0,
            works: Vec::new(),
        };
        for (run_index, run) in input.runs.iter().enumerate() {
            let mut index = vec![None; run.fields.len()];
            let mut chunks = Vec::new();
            for (field, leaves) in run.fields.iter().enumerate() {
                if leaves.is_empty() || input.key_fields.contains(&field) {
                    continue;
                }
                index[field] = Some(cut.fields.len());
                let field_cut = cut.fields.len();
                for (leaf_index, leaf) in leaves.iter().enumerate() {
                    chunks.push((leaf.file, leaf.offset, leaf.len, field_cut, leaf_index));
                }
                cut.fields.push(FieldCut {
                    run: run_index,
                    field,
                    leaves: leaves
                        .iter()
                        .map(|leaf| LeafCut {
                            leaf: (leaf.column_id, Buffer::new(), leaf.compression),
                            repeated: leaf.repeated,
                            len: leaf.len as usize,
                            unit: 0,
                            unit_offset: 0,
                            arrived: BTreeMap::new(),
                            contiguous: 0,
                            cursor: 0,
                            dictionary: None,
                            pages: VecDeque::new(),
                            rows_cut: Some(0),
                        })
                        .collect(),
                    mode: match leaves.len() {
                        1 => CutMode::Pages,
                        _ => CutMode::Aligned,
                    },
                    next_seq: 0,
                    rows: Some(0),
                    dictionary_again: 0,
                });
            }
            cut.index.push(index);
            chunks.sort_unstable();
            for (file, offset, len, field_cut, leaf) in chunks {
                let len = len as usize;
                let small = len <= MIN_WINDOW;
                let joins = small
                    && cut.units.last().is_some_and(|unit| {
                        !unit.windowed
                            && unit.run == run_index
                            && unit.file == file
                            && unit.offset + unit.len as u64 == offset
                            && unit.len + len <= MAX_WINDOW
                    });
                if !joins {
                    cut.units.push(ReadUnit {
                        run: run_index,
                        file,
                        offset,
                        len: 0,
                        members: Vec::new(),
                        windowed: !small,
                        fetched: 0,
                        always: false,
                        once: false,
                    });
                }
                let unit_index = cut.units.len() - 1;
                let unit = &mut cut.units[unit_index];
                let leaf_cut = &mut cut.fields[field_cut].leaves[leaf];
                leaf_cut.unit = unit_index;
                leaf_cut.unit_offset = unit.len;
                unit.len += len;
                unit.members.push((field_cut, leaf));
            }
        }
        for unit in 0..cut.units.len() {
            cut.push_candidate(unit, input, bounds);
        }
        cut
    }

    fn push_candidate(&mut self, unit: usize, input: &TaskInput, bounds: &[Vec<u32>]) {
        if let Some(window) = self.window(unit, input, bounds) {
            let run = self.units[unit].run;
            self.candidates.push(Reverse((window.priority, run, unit)));
        }
    }

    /// The next read of a unit, sized to reach the end of the output it serves first.
    fn window(&self, unit: usize, input: &TaskInput, bounds: &[Vec<u32>]) -> Option<Window> {
        let unit = &self.units[unit];
        if unit.fetched >= unit.len {
            return None;
        }
        let bounds = &bounds[unit.run];
        let run_rows = input.runs[unit.run].rows;
        let forced = unit.always || unit.once;
        if !unit.windowed {
            let priority = output_of(bounds, 0);
            return Some(Window {
                priority,
                range: unit.fetched..unit.len,
                eligible: forced || bounds[self.hi] > 0,
            });
        }
        let (field_cut, leaf) = unit.members[0];
        let leaf = &self.fields[field_cut].leaves[leaf];
        let start_row = leaf.rows_before(unit.fetched, run_rows);
        let priority = output_of(bounds, start_row);
        let target = leaf.offset_of(bounds[priority + 1] as usize, run_rows);
        let end = target
            .clamp(unit.fetched + MIN_WINDOW, unit.fetched + MAX_WINDOW)
            .min(unit.len);
        Some(Window {
            priority,
            range: unit.fetched..end,
            eligible: forced || start_row < bounds[self.hi] as usize,
        })
    }

    /// Hands the bytes of a read to the leaves of its unit and cuts their pages.
    fn add_bytes(
        &mut self,
        unit: usize,
        start: usize,
        buffer: Buffer,
        input: &TaskInput,
        bounds: &[Vec<u32>],
    ) -> Result<()> {
        let end = start + buffer.len();
        let members = self.units[unit].members.clone();
        for (field_cut, leaf) in members {
            let leaf_cut = &mut self.fields[field_cut].leaves[leaf];
            let leaf_start = leaf_cut.unit_offset;
            let leaf_end = leaf_start + leaf_cut.len;
            let (from, to) = (start.max(leaf_start), end.min(leaf_end));
            if from >= to {
                continue;
            }
            let mut offset = from - leaf_start;
            for bytes in buffer.slice(from - start..to - start) {
                let len = bytes.len();
                leaf_cut.add(offset, bytes);
                offset += len;
            }
            if leaf_cut.cut()? {
                self.form(field_cut, false, input, bounds);
            }
        }
        Ok(())
    }

    /// Hands the pages cut of a field to decodes. With `force`, also the pages that do not fill
    /// a decode yet.
    fn form(&mut self, field_cut: usize, force: bool, input: &TaskInput, bounds: &[Vec<u32>]) {
        let fc = &mut self.fields[field_cut];
        let run_rows = input.runs[fc.run].rows;
        let bounds = &bounds[fc.run];
        if fc.mode == CutMode::Aligned
            && fc
                .leaves
                .iter()
                .any(|leaf| leaf.pages.iter().any(|page| page.rows.is_none()))
        {
            fc.mode = CutMode::Whole;
            for leaf in &fc.leaves {
                let unit = &mut self.units[leaf.unit];
                unit.always = true;
                if unit.fetched < unit.len {
                    let row =
                        leaf.rows_before(unit.fetched.saturating_sub(leaf.unit_offset), run_rows);
                    self.candidates
                        .push(Reverse((output_of(bounds, row), unit.run, leaf.unit)));
                }
            }
        }
        let target = fc
            .leaves
            .iter()
            .map(LeafCut::dictionary_uncompressed)
            .max()
            .unwrap_or(0)
            .saturating_mul(DICTIONARY_FACTOR)
            .max(DECODE_BYTES);
        match fc.mode {
            CutMode::Pages => loop {
                let leaf = &fc.leaves[0];
                if leaf.pages.is_empty() {
                    break;
                }
                let mut size = 0;
                let mut count = 0;
                while count < leaf.pages.len() && size < target {
                    size += leaf.pages[count].uncompressed;
                    count += 1;
                }
                if size < target && !leaf.done() && !force {
                    break;
                }
                let work = fc.emit(&[count], run_rows, bounds);
                self.works.push(work);
            },
            CutMode::Aligned => {
                while let Some(counts) = fc.aligned_split(target, force) {
                    let work = fc.emit(&counts, run_rows, bounds);
                    self.works.push(work);
                }
            }
            CutMode::Whole => {
                if fc.leaves.iter().all(LeafCut::done)
                    && fc.leaves.iter().any(|leaf| !leaf.pages.is_empty())
                {
                    let counts = fc
                        .leaves
                        .iter()
                        .map(|leaf| leaf.pages.len())
                        .collect::<Vec<_>>();
                    let work = fc.emit(&counts, run_rows, bounds);
                    self.works.push(work);
                }
            }
        }
    }
}

impl FieldCut {
    /// The pages of every leaf up to the first row past `target` bytes where a page starts in
    /// every leaf: the end of the chunks once all are cut, or the last such row with `force`.
    fn aligned_split(&self, target: usize, force: bool) -> Option<Vec<usize>> {
        let ends = self
            .leaves
            .iter()
            .map(|leaf| {
                let mut rows = 0;
                leaf.pages
                    .iter()
                    .map(|page| {
                        rows += page.rows.unwrap_or(0);
                        rows
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        if ends.iter().any(Vec::is_empty) {
            return None;
        }
        let done = self.leaves.iter().all(LeafCut::done);
        let mut chosen = None;
        for &row in &ends[0] {
            let counts = ends
                .iter()
                .map(|leaf_ends| leaf_ends.binary_search(&row).ok().map(|index| index + 1))
                .collect::<Option<Vec<_>>>();
            let Some(counts) = counts else {
                continue;
            };
            let size = self
                .leaves
                .iter()
                .zip(&counts)
                .map(|(leaf, count)| {
                    leaf.pages
                        .iter()
                        .take(*count)
                        .map(|page| page.uncompressed)
                        .sum::<usize>()
                })
                .sum::<usize>();
            let all = self
                .leaves
                .iter()
                .zip(&counts)
                .all(|(leaf, count)| *count == leaf.pages.len());
            chosen = Some(counts);
            if size >= target || (all && done) {
                return chosen;
            }
        }
        chosen.filter(|_| force)
    }

    /// A decode of the first `counts[leaf]` pages of every leaf.
    fn emit(&mut self, counts: &[usize], run_rows: usize, bounds: &[u32]) -> DecodeWork {
        let first_offset = self.leaves[0].pages.front().map_or(0, |page| page.offset);
        let start_row = match self.rows {
            Some(rows) => rows,
            None => self.leaves[0].rows_before(first_offset, run_rows),
        };
        let mut chunks = Vec::with_capacity(self.leaves.len());
        let mut bytes = 0;
        let mut rows = None;
        let mut values = 0;
        for (index, (leaf, count)) in self.leaves.iter_mut().zip(counts).enumerate() {
            let mut parts = Vec::new();
            if let Some(dictionary) = &mut leaf.dictionary {
                parts.extend(dictionary.bytes.iter().cloned());
                match dictionary.released {
                    true => self.dictionary_again += dictionary.uncompressed,
                    false => {
                        bytes += dictionary.len;
                        dictionary.released = true;
                    }
                }
            }
            let mut leaf_rows = Some(0);
            for page in leaf.pages.drain(..count) {
                bytes += page.len;
                leaf_rows = leaf_rows.zip(page.rows).map(|(sum, rows)| sum + rows);
                if index == 0 {
                    values += page.values;
                }
                parts.extend(page.bytes);
            }
            if index == 0 {
                rows = leaf_rows;
            }
            let (column_id, _, compression) = leaf.leaf;
            chunks.push((column_id, Buffer::from(parts), compression));
        }
        // A whole field read at once holds the rest of the rows, whatever its pages tell.
        if self.mode == CutMode::Whole {
            rows = self.rows.map(|before| run_rows - before);
        }
        let last = self
            .leaves
            .iter()
            .all(|leaf| leaf.done() && leaf.pages.is_empty());
        let work = DecodeWork {
            priority: output_of(bounds, start_row),
            run: self.run,
            field: self.field,
            seq: self.next_seq,
            chunks,
            rows,
            max_rows: rows.unwrap_or(values.max(1)),
            bytes,
            last,
        };
        self.next_seq += 1;
        self.rows = self.rows.zip(rows).map(|(before, rows)| before + rows);
        work
    }
}

enum Phase {
    Keys,
    Plan,
    Stream,
    Done,
}

pub(super) struct LineagePartitioner {
    output: Arc<OutputPort>,
    stream: Arc<LineageStream>,
    operator: Operator,
    io_limit: usize,
    /// Bytes read that may wait for a decode before the partitioner reads no more.
    budget: usize,
    last_progress: Instant,
    reads: ReadTasks,
    phase: Phase,
    keys: KeyReads,
    cut: Option<StreamCut>,
    started: bool,
    cut_nanos: u64,
    /// Rounds in which the budget of bytes waiting for a decode held a read back.
    budget_holds: u64,
    peak_reads_in_flight: usize,
    /// Times nothing was read, queued or decoding while outputs waited.
    idle_rounds: u64,
}

impl LineagePartitioner {
    pub(super) fn create(
        output: Arc<OutputPort>,
        stream: Arc<LineageStream>,
        operator: Operator,
        io_limit: usize,
    ) -> Box<dyn Processor> {
        let (keys, ready) = KeyReads::new(&stream.input);
        for work in ready {
            stream.push_key(work);
        }
        let io_limit = io_limit.max(1);
        Box::new(Self {
            output,
            stream,
            operator,
            io_limit,
            budget: (io_limit * MAX_WINDOW).max(256 << 20),
            last_progress: Instant::now(),
            reads: ReadTasks {
                inner: FuturesUnordered::new(),
            },
            phase: Phase::Keys,
            keys,
            cut: None,
            started: false,
            cut_nanos: 0,
            budget_holds: 0,
            peak_reads_in_flight: 0,
            idle_rounds: 0,
        })
    }

    fn spawn_read(&mut self, run: usize, file: usize, range: Range<u64>, tag: ReadTag) {
        let location = self.stream.input.runs[run].files[file].clone();
        let operator = self.operator.clone();
        StreamMetrics::add(&self.stream.metrics.reads, 1);
        StreamMetrics::add(&self.stream.metrics.read_bytes, range.end - range.start);
        self.reads.inner.push(spawn(async move {
            let buffer = operator.read_with(&location).range(range).await?;
            Ok((tag, buffer))
        }));
    }

    /// Waits for a read to complete, or for `WAIT_SLICE`, then handles every read completed.
    async fn wait_reads(&mut self, wake_on_events: bool) -> Result<()> {
        let first = {
            let events = self.stream.events().notified();
            tokio::pin!(events);
            tokio::select! {
                result = self.reads.inner.next(), if !self.reads.inner.is_empty() => result,
                _ = &mut events, if wake_on_events => None,
                _ = tokio::time::sleep(WAIT_SLICE) => None,
            }
        };
        let mut next = first;
        while let Some(result) = next {
            self.on_read(joined(result)?)?;
            next = self.reads.inner.next().now_or_never().flatten();
        }
        self.stream.check_aborting()
    }

    fn on_read(&mut self, (tag, buffer): (ReadTag, Buffer)) -> Result<()> {
        match tag {
            ReadTag::Key(index) => {
                let read = &self.keys.reads[index];
                let key_run = &mut self.keys.runs[read.run];
                for (member, offset, len) in &read.members {
                    key_run.chunks[*member].1.1 =
                        buffer.slice(*offset as usize..(*offset + *len) as usize);
                }
                key_run.pending -= 1;
                if key_run.pending == 0 {
                    let work = key_run.work(read.run, &self.stream.input.key_fields);
                    // The chunks are handed over; the read does not need them anymore.
                    key_run.chunks.clear();
                    self.stream.push_key(work);
                }
            }
            ReadTag::Unit(unit, start) => {
                let started = Instant::now();
                let stream = self.stream.clone();
                let plan = stream.plan().expect("stream read before the plan");
                let cut = self.cut.as_mut().expect("stream read before the plan");
                cut.add_bytes(unit, start, buffer, &stream.input, &plan.bounds)?;
                self.cut_nanos += started.elapsed().as_nanos() as u64;
            }
        }
        Ok(())
    }

    async fn key_round(&mut self) -> Result<()> {
        while self.reads.inner.len() < self.io_limit && self.keys.next < self.keys.reads.len() {
            let index = self.keys.next;
            self.keys.next += 1;
            let read = &self.keys.reads[index];
            let (run, file, range) = (read.run, read.file, read.range.clone());
            self.spawn_read(run, file, range, ReadTag::Key(index));
        }
        if self.reads.inner.is_empty() {
            self.phase = Phase::Plan;
            return Ok(());
        }
        self.wait_reads(false).await
    }

    async fn plan_round(&mut self) -> Result<()> {
        let view = self.stream.io_view();
        if let Some(reason) = &view.failed {
            return Err(stream_failed(reason));
        }
        let Some(plan) = self.stream.plan().filter(|_| view.planned).cloned() else {
            return self.wait_reads(true).await;
        };
        let cut = StreamCut::new(&self.stream.input, &plan.bounds);
        log::info!(
            event = "recluster.lineage_stream_started",
            elapsed :? = self.stream.started.elapsed(),
            key_reads = self.keys.reads.len(),
            key_fields :? = self
                .stream
                .input
                .key_fields
                .iter()
                .map(|field| self.stream.spec.field_names[*field].as_str())
                .collect::<Vec<_>>(),
            stream_fields = cut.fields.len(),
            read_units = cut.units.len(),
            windowed_units = cut.units.iter().filter(|unit| unit.windowed).count(),
            stream_bytes = cut.units.iter().map(|unit| unit.len).sum::<usize>(),
            io_limit = self.io_limit,
            decode_budget = self.budget,
            memory_mib = MemorySnapshot::current().to_string();
            "Recluster lineage stream started"
        );
        self.cut = Some(cut);
        self.phase = Phase::Stream;
        Ok(())
    }

    async fn stream_round(&mut self) -> Result<()> {
        let view = self.stream.io_view();
        if let Some(reason) = &view.failed {
            return Err(stream_failed(reason));
        }
        if view.done {
            // Every source row must be in exactly one output before the task may commit.
            let rows = self
                .stream
                .input
                .runs
                .iter()
                .map(|run| run.rows)
                .sum::<usize>();
            if view.gathered_rows != rows {
                return Err(ErrorCode::Internal(format!(
                    "recluster lineage stream gathered {} of {rows} rows",
                    view.gathered_rows
                )));
            }
            self.log_finished();
            self.phase = Phase::Done;
            return Ok(());
        }
        self.issue_reads(&view);
        if self.last_progress.elapsed() >= PROGRESS_INTERVAL {
            self.last_progress = Instant::now();
            self.log_progress(&view);
        }
        if self.reads.inner.is_empty() && view.idle {
            self.on_idle()?;
        } else {
            self.wait_reads(true).await?;
        }
        if let Some(cut) = self.cut.as_mut() {
            self.stream.push_decode(std::mem::take(&mut cut.works));
        }
        Ok(())
    }

    /// Reads windows in the order of the outputs they serve, within the reads in flight, the
    /// bytes not decoded and the outputs in flight.
    fn issue_reads(&mut self, view: &IoView) {
        let stream = self.stream.clone();
        let plan = stream.plan().expect("stream read before the plan");
        let input = &stream.input;
        let cut = self.cut.as_mut().expect("stream read before the plan");
        if view.hi > cut.hi {
            cut.hi = view.hi;
            for unit in std::mem::take(&mut cut.parked) {
                cut.push_candidate(unit, input, &plan.bounds);
            }
        }
        // Bytes waiting for a decode. The reads in flight are bounded by their number.
        let fetched = view.fetched;
        let mut issued = Vec::new();
        while self.reads.inner.len() + issued.len() < self.io_limit {
            let Some(Reverse((_, _, unit))) = cut.candidates.pop() else {
                break;
            };
            let Some(window) = cut.window(unit, input, &plan.bounds) else {
                continue;
            };
            if !window.eligible {
                cut.parked.push(unit);
                continue;
            }
            let read_unit = &mut cut.units[unit];
            let forced = read_unit.always || read_unit.once;
            // Decodes behind: the bytes read wait in memory, so read no more until the workers
            // catch up; a commit of theirs wakes the partitioner.
            if !forced && fetched > self.budget {
                cut.candidates
                    .push(Reverse((window.priority, read_unit.run, unit)));
                self.budget_holds += 1;
                break;
            }
            read_unit.fetched = window.range.end;
            read_unit.once = false;
            let offset = read_unit.offset;
            issued.push((
                read_unit.run,
                read_unit.file,
                offset + window.range.start as u64..offset + window.range.end as u64,
                ReadTag::Unit(unit, window.range.start),
            ));
            cut.push_candidate(unit, input, &plan.bounds);
        }
        for (run, file, range, tag) in issued {
            self.spawn_read(run, file, range, tag);
        }
        self.peak_reads_in_flight = self.peak_reads_in_flight.max(self.reads.inner.len());
    }

    /// Nothing is read, queued or decoding, and outputs still wait: hand the lagging fields the
    /// pages they hold back, or read their next window past the estimate.
    fn on_idle(&mut self) -> Result<()> {
        let stream = self.stream.clone();
        let plan = stream.plan().expect("stream idle before the plan");
        let input = &stream.input;
        self.idle_rounds += 1;
        let cut = self.cut.as_mut().expect("stream idle before the plan");
        let mut progress = false;
        for (run, field) in stream.lagging_fields() {
            let Some(field_cut) = cut.index[run][field] else {
                continue;
            };
            let before = cut.works.len();
            cut.form(field_cut, true, input, &plan.bounds);
            if cut.works.len() > before {
                progress = true;
                continue;
            }
            for leaf in 0..cut.fields[field_cut].leaves.len() {
                let unit = cut.fields[field_cut].leaves[leaf].unit;
                if cut.units[unit].fetched < cut.units[unit].len {
                    cut.units[unit].once = true;
                    cut.push_candidate(unit, input, &plan.bounds);
                    progress = true;
                }
            }
        }
        if !progress {
            return Err(ErrorCode::Internal(
                "recluster lineage stream stalled: outputs wait for rows no read or decode provides",
            ));
        }
        Ok(())
    }

    /// One line for a table field over every run: how its pages are split into decodes, the
    /// bytes read of its chunks, and the pages cut that wait for a decode.
    fn field_report(&self, field: usize) -> String {
        let Some(cut) = &self.cut else {
            return String::new();
        };
        let (mut pages, mut aligned, mut whole) = (0, 0, 0);
        let (mut read, mut total, mut uncut, mut held_pages, mut held_bytes) = (0, 0, 0, 0, 0);
        let mut decodes = 0u64;
        for field_cut in cut.fields.iter().filter(|cut| cut.field == field) {
            match field_cut.mode {
                CutMode::Pages => pages += 1,
                CutMode::Aligned => aligned += 1,
                CutMode::Whole => whole += 1,
            }
            decodes += field_cut.next_seq as u64;
            for leaf in &field_cut.leaves {
                let unit = &cut.units[leaf.unit];
                let issued = unit.fetched.saturating_sub(leaf.unit_offset).min(leaf.len);
                read += issued;
                total += leaf.len;
                uncut += leaf.arrived.values().map(Bytes::len).sum::<usize>();
                held_pages += leaf.pages.len();
                held_bytes += leaf.pages.iter().map(|page| page.len).sum::<usize>();
            }
        }
        format!(
            "{}: by_page={pages} by_aligned_rows={aligned} whole={whole} read_issued={read}/{total} \
             arrived_uncut={uncut} pages_held={held_pages} page_bytes_held={held_bytes} decodes_formed={decodes}",
            self.stream.spec.field_names[field]
        )
    }

    fn log_progress(&self, view: &IoView) {
        let stream = &self.stream;
        let metrics = &stream.metrics;
        let millis = |nanos: u64| nanos / 1_000_000;
        let progress = stream.progress();
        let (mut uncut, mut held_pages, mut held_bytes, mut unread) = (0, 0, 0, 0);
        let (mut candidates, mut parked) = (0, 0);
        if let Some(cut) = &self.cut {
            for leaf in cut.fields.iter().flat_map(|field| field.leaves.iter()) {
                uncut += leaf.arrived.values().map(Bytes::len).sum::<usize>();
                held_pages += leaf.pages.len();
                held_bytes += leaf.pages.iter().map(|page| page.len).sum::<usize>();
            }
            unread = cut
                .units
                .iter()
                .map(|unit| unit.len - unit.fetched)
                .sum::<usize>();
            candidates = cut.candidates.len();
            parked = cut.parked.len();
        }
        // The fields most runs of the earliest waiting output have not decoded.
        let blocked_fields = progress
            .blocked_fields
            .iter()
            .take(6)
            .map(|(field, runs)| format!("[lagging_runs={runs} {}]", self.field_report(*field)))
            .collect::<Vec<_>>();
        log::info!(
            event = "recluster.lineage_stream_progress",
            elapsed :? = stream.started.elapsed(),
            outputs = progress.outputs,
            outputs_done = progress.done,
            outputs_gathering = progress.gathering,
            outputs_ready = progress.ready,
            outputs_waiting = progress.waiting,
            window_end = view.hi,
            blocked_output :? = progress.blocked_output,
            blocked_runs = progress.blocked_runs,
            blocked_fields :? = blocked_fields,
            reads = StreamMetrics::get(&metrics.reads),
            read_bytes = StreamMetrics::get(&metrics.read_bytes),
            unread_bytes = unread,
            reads_in_flight = self.reads.inner.len(),
            peak_reads_in_flight = self.peak_reads_in_flight,
            read_candidates = candidates,
            reads_parked = parked,
            budget_holds = self.budget_holds,
            idle_rounds = self.idle_rounds,
            arrived_uncut_bytes = uncut,
            pages_held = held_pages,
            page_bytes_held = held_bytes,
            decode_bytes_waiting = view.fetched,
            decodes_queued = view.queued_decodes,
            decodes_out_of_order = progress.decodes_out_of_order,
            decodes = StreamMetrics::get(&metrics.decode_works),
            works_running = view.running,
            workers_waiting = StreamMetrics::get(&metrics.workers_waiting),
            workers_holding_block = StreamMetrics::get(&metrics.workers_holding),
            decoded_bytes = progress.decoded_bytes,
            held_bytes = StreamMetrics::get(&metrics.held_bytes),
            memory_mib = MemorySnapshot::current().to_string(),
            cut_ms = millis(self.cut_nanos),
            decode_ms = millis(StreamMetrics::get(&metrics.decode_nanos)),
            gather_ms = millis(StreamMetrics::get(&metrics.gather_nanos)),
            worker_wait_ms = millis(StreamMetrics::get(&metrics.wait_nanos)),
            push_wait_ms = millis(StreamMetrics::get(&metrics.push_wait_nanos));
            "Recluster lineage stream progress"
        );
    }

    fn log_finished(&self) {
        let metrics = &self.stream.metrics;
        let millis = |nanos: u64| nanos / 1_000_000;
        // The fields that took the most decode time.
        let mut by_time = (0..self.stream.spec.field_names.len())
            .map(|field| {
                (
                    StreamMetrics::get(&metrics.field_decode_nanos[field]),
                    field,
                )
            })
            .filter(|(nanos, _)| *nanos > 0)
            .collect::<Vec<_>>();
        by_time.sort_unstable_by_key(|(nanos, _)| Reverse(*nanos));
        let slowest_fields = by_time
            .iter()
            .take(8)
            .map(|(nanos, field)| {
                format!(
                    "[decode_ms={} decodes={} decode_bytes={} {}]",
                    millis(*nanos),
                    StreamMetrics::get(&metrics.field_decodes[*field]),
                    StreamMetrics::get(&metrics.field_decode_bytes[*field]),
                    self.field_report(*field)
                )
            })
            .collect::<Vec<_>>();
        let fields_in = |mode: CutMode| {
            self.cut.as_ref().map_or(0, |cut| {
                cut.fields.iter().filter(|field| field.mode == mode).count()
            })
        };
        log::info!(
            event = "recluster.lineage_stream_finished",
            runs = self.stream.input.runs.len(),
            elapsed :? = self.stream.started.elapsed(),
            first_output_ready :? = self.stream.first_ready(),
            reads = StreamMetrics::get(&metrics.reads),
            read_bytes = StreamMetrics::get(&metrics.read_bytes),
            peak_reads_in_flight = self.peak_reads_in_flight,
            budget_holds = self.budget_holds,
            idle_rounds = self.idle_rounds,
            push_wait_ms = millis(StreamMetrics::get(&metrics.push_wait_nanos)),
            slowest_fields :? = slowest_fields,
            key_decode_ms = millis(StreamMetrics::get(&metrics.key_nanos)),
            plan_ms = millis(StreamMetrics::get(&metrics.plan_nanos)),
            cut_ms = millis(self.cut_nanos),
            fields_by_page = fields_in(CutMode::Pages),
            fields_by_aligned_rows = fields_in(CutMode::Aligned),
            fields_whole = fields_in(CutMode::Whole),
            decodes = StreamMetrics::get(&metrics.decode_works),
            decode_ms = millis(StreamMetrics::get(&metrics.decode_nanos)),
            dictionary_decoded_again = self.cut.as_ref().map_or(0, |cut| {
                cut.fields.iter().map(|field| field.dictionary_again).sum::<usize>()
            }),
            gather_ms = millis(StreamMetrics::get(&metrics.gather_nanos)),
            worker_wait_ms = millis(StreamMetrics::get(&metrics.wait_nanos)),
            peak_decoded_bytes = StreamMetrics::get(&metrics.peak_slot_bytes),
            peak_held_bytes = StreamMetrics::get(&metrics.peak_held_bytes),
            memory_mib = MemorySnapshot::current().to_string();
            "Recluster lineage stream finished"
        );
    }
}

#[async_trait::async_trait]
impl Processor for LineagePartitioner {
    fn name(&self) -> String {
        "ReclusterLineagePartitioner".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.stream.fail("the pipeline finished early");
            return Ok(Event::Finished);
        }
        if matches!(self.phase, Phase::Done) {
            self.output.finish();
            return Ok(Event::Finished);
        }
        // Start once the pipeline pulls this task: a node batch may run its tasks in turn.
        if !self.started {
            if !self.output.can_push() {
                return Ok(Event::NeedConsume);
            }
            self.started = true;
        }
        Ok(Event::Async)
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        let result = match self.phase {
            Phase::Keys => self.key_round().await,
            Phase::Plan => self.plan_round().await,
            Phase::Stream => self.stream_round().await,
            Phase::Done => Ok(()),
        };
        if let Err(error) = &result {
            self.stream.fail(&error.message());
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::ArrayRef;
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use databend_storages_common_table_meta::meta::Compression;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Compression as ParquetCompression;
    use parquet::file::properties::WriterProperties;
    use parquet::file::properties::WriterVersion;
    use parquet::file::reader::FileReader;
    use parquet::file::serialized_reader::SerializedFileReader;

    use super::*;

    /// The column chunk of a one-column Parquet file of `rows` values, 100 rows a page.
    fn column_chunk(rows: i64, version: WriterVersion, dictionary: bool) -> Bytes {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int64,
            true,
        )]));
        let values = (0..rows)
            .map(|i| (i % 7 != 0).then_some(i % 50))
            .collect::<Int64Array>();
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(values) as ArrayRef]).unwrap();
        let props = WriterProperties::builder()
            .set_writer_version(version)
            .set_compression(ParquetCompression::LZ4_RAW)
            .set_dictionary_enabled(dictionary)
            .set_data_page_row_count_limit(100)
            .set_write_batch_size(100)
            .build();
        let mut file = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut file, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let file = Bytes::from(file);
        let reader = SerializedFileReader::new(file.clone()).unwrap();
        let (start, len) = reader.metadata().row_group(0).column(0).byte_range();
        file.slice(start as usize..(start + len) as usize)
    }

    fn leaf_cut(len: usize, repeated: bool) -> LeafCut {
        LeafCut {
            leaf: (0, Buffer::new(), Compression::Lz4Raw),
            repeated,
            len,
            unit: 0,
            unit_offset: 0,
            arrived: BTreeMap::new(),
            contiguous: 0,
            cursor: 0,
            dictionary: None,
            pages: VecDeque::new(),
            rows_cut: Some(0),
        }
    }

    #[test]
    fn test_leaf_cut_windows_out_of_order() -> Result<()> {
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for dictionary in [false, true] {
                let chunk = column_chunk(1000, version, dictionary);
                let mut leaf = leaf_cut(chunk.len(), false);
                // Windows of 13 bytes arrive last first: nothing is cut before the first one.
                let windows = (0..chunk.len()).step_by(13).collect::<Vec<_>>();
                for start in windows.iter().rev() {
                    let end = (start + 13).min(chunk.len());
                    leaf.add(*start, chunk.slice(*start..end));
                    let cut = leaf.cut()?;
                    assert_eq!(cut, *start == 0 && leaf.cursor > 0);
                }
                assert!(leaf.done());
                assert!(leaf.arrived.is_empty());
                assert_eq!(leaf.dictionary.is_some(), dictionary);
                assert_eq!(leaf.pages.len(), 10);
                assert!(leaf.pages.iter().all(|page| page.rows == Some(100)));
                assert_eq!(leaf.rows_cut, Some(1000));
                let mut bytes = leaf.dictionary.as_ref().map_or(0, |page| page.len);
                for page in &leaf.pages {
                    assert_eq!(page.offset, bytes);
                    assert_eq!(page.bytes.iter().map(Bytes::len).sum::<usize>(), page.len);
                    bytes += page.len;
                }
                assert_eq!(bytes, chunk.len());
            }
        }
        Ok(())
    }

    #[test]
    fn test_leaf_cut_rows_unknown_and_truncated() -> Result<()> {
        // The pages of a repeated leaf in V1 do not tell their rows.
        let chunk = column_chunk(300, WriterVersion::PARQUET_1_0, false);
        let mut leaf = leaf_cut(chunk.len(), true);
        leaf.add(0, chunk.clone());
        leaf.cut()?;
        assert!(leaf.pages.iter().all(|page| page.rows.is_none()));
        assert_eq!(leaf.rows_cut, None);

        // A chunk that ends inside a page cannot be cut.
        let mut leaf = leaf_cut(chunk.len() - 1, false);
        leaf.add(0, chunk.slice(..chunk.len() - 1));
        assert!(leaf.cut().is_err());
        Ok(())
    }

    fn page(rows: usize, uncompressed: usize) -> CutPage {
        CutPage {
            bytes: vec![],
            len: 1,
            uncompressed,
            rows: Some(rows),
            values: rows,
            offset: 0,
        }
    }

    fn field_cut(leaves: Vec<Vec<CutPage>>, done: bool) -> FieldCut {
        FieldCut {
            run: 0,
            field: 0,
            leaves: leaves
                .into_iter()
                .map(|pages| {
                    let mut leaf = leaf_cut(10, false);
                    leaf.cursor = if done { 10 } else { 0 };
                    leaf.pages = pages.into();
                    leaf
                })
                .collect(),
            mode: CutMode::Aligned,
            next_seq: 0,
            rows: Some(0),
            dictionary_again: 0,
        }
    }

    #[test]
    fn test_aligned_split() {
        // Pages start together at rows 100 and 300 of both leaves.
        let fc = field_cut(
            vec![vec![page(100, 1), page(100, 1), page(100, 1)], vec![
                page(100, 1),
                page(200, 1),
            ]],
            false,
        );
        assert_eq!(fc.aligned_split(1, false), Some(vec![1, 1]));
        assert_eq!(fc.aligned_split(4, false), Some(vec![3, 2]));
        // Below the target and not all cut: wait for more pages, unless forced.
        assert_eq!(fc.aligned_split(10, false), None);
        assert_eq!(fc.aligned_split(10, true), Some(vec![3, 2]));
        // Once every leaf is cut, the rest goes to one decode.
        let mut fc = field_cut(
            vec![vec![page(100, 1), page(100, 1)], vec![page(200, 1)]],
            true,
        );
        assert_eq!(fc.aligned_split(10, false), Some(vec![2, 1]));
        let work = fc.emit(&[2, 1], 200, &[0, 100, 200]);
        assert_eq!((work.rows, work.priority, work.last), (Some(200), 0, true));
        assert_eq!(fc.rows, Some(200));
    }

    #[test]
    fn test_output_of() {
        let bounds = [0, 10, 10, 30];
        assert_eq!(output_of(&bounds, 0), 0);
        assert_eq!(output_of(&bounds, 9), 0);
        // Output 1 takes no row of the run.
        assert_eq!(output_of(&bounds, 10), 2);
        assert_eq!(output_of(&bounds, 29), 2);
        assert_eq!(output_of(&bounds, 30), 2);
    }
}
