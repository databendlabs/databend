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

//! Self-contained parallel streaming inverted-index merge driver.
//!
//! Runs term-cost scan, window planning, span precomputation, column-parallel fast-field merge,
//! bounded in-flight window merge with non-blocking ordered slice delivery, and parallel bundle
//! upload — batching outputs automatically if live writer memory would exceed the budget.

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_base::runtime::ThreadTracker;
use opendal::Operator;
use tantivy::IndexSettings;
use tantivy::index::InvertedIndexReader;
use tantivy::postings::TermInfo;
use tantivy::schema::Field;
use tantivy::schema::Schema;

use super::fast_fields::merge_all_fast_fields;
use super::output::MergeInterruptCheck;
use super::output::OutputWriteContext;
use super::output::OutputWriter;
use super::plan::FieldCostTable;
use super::plan::SourceFieldSpans;
use super::plan::TERM_COST_CHECKPOINT_BYTES;
use super::plan::TERM_WINDOW_BYTES;
use super::plan::plan_field_windows;
use super::plan::scan_field_costs;
use super::plan::scan_source_field_spans;
use super::source::MergeSource;
use super::source::MergeSourceReader;
use super::source::open_merge_source;
use super::stats::WindowReadStats;
use super::window::OutputSlice;
use super::window::WindowMemoryLimits;
use super::window::merge_window;
use crate::RowMapping;
use crate::SourceRows;
use crate::inverted_index::bundle_builder::BundleSizes;
use crate::inverted_index::output_directory::INVERTED_INDEX_STREAM_THRESHOLD;

/// Upper-bound live-writer memory estimate across `estimated_outputs` simultaneous `OutputWriter`s.
///
/// Small/medium per-output bundles (`<= 16 MiB`) hold up to their full size in memory before
/// flushing; large per-output bundles (`> 16 MiB`) stream `.idx`/`.pos` out in `8 MiB` chunks while
/// retaining `.fast` + `.term` + active buffers (~25% of excess bytes, capped at `256 MiB`/output).
pub fn estimate_index_merge_writer_bytes(
    estimated_outputs: usize,
    total_index_bytes: u64,
) -> usize {
    if total_index_bytes == 0 {
        return 0;
    }
    let outputs = estimated_outputs.max(1);
    outputs.saturating_mul(per_output_writer_bytes(outputs, total_index_bytes))
}

#[inline]
fn per_output_writer_bytes(num_outputs: usize, total_index_bytes: u64) -> usize {
    let avg = usize::try_from(total_index_bytes)
        .unwrap_or(usize::MAX)
        .div_ceil(num_outputs.max(1));
    let base = 16 << 20;
    if avg <= base {
        avg.max(64 << 10)
    } else {
        (base + (avg - base) / 4).min(256 << 20)
    }
}

#[derive(Debug, Clone)]
pub struct MergeOutput {
    pub location: String,
    pub rows: Arc<Vec<SourceRows>>,
}

#[derive(Debug, Clone, Copy)]
pub struct MergeOptions {
    pub window_bytes: u64,
    pub stream_threshold: usize,
    pub threads: usize,
    pub max_live_writer_bytes: usize,
    /// Source rows that no output keeps, such as rows a TTL deleted. Every other source row
    /// must land in exactly one output.
    pub removed_rows: u64,
}

impl Default for MergeOptions {
    fn default() -> Self {
        Self {
            window_bytes: TERM_WINDOW_BYTES,
            stream_threshold: INVERTED_INDEX_STREAM_THRESHOLD,
            threads: 1,
            max_live_writer_bytes: usize::MAX,
            removed_rows: 0,
        }
    }
}

/// Opens `sources` and merges them into `outputs` via [`merge_sources_parallel`].
pub fn merge_in_process(
    operator: Operator,
    sources: &[MergeSource],
    outputs: Vec<MergeOutput>,
    schema: &Schema,
    settings: IndexSettings,
    options: MergeOptions,
    check_interrupt: MergeInterruptCheck,
) -> tantivy::Result<Vec<BundleSizes>> {
    check_interrupt()?;
    if sources.is_empty() || outputs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "index merge requires nonempty sources and outputs",
        )
        .into());
    }
    let mut readers = Vec::with_capacity(sources.len());
    for source in sources {
        check_interrupt()?;
        readers.push(open_merge_source(operator.clone(), source, Some(schema))?);
    }
    merge_sources_parallel(
        operator,
        readers,
        outputs,
        schema,
        settings,
        options,
        check_interrupt,
    )
}

/// Merges opened `sources` into `outputs` across up to `options.threads` worker threads.
pub fn merge_sources_parallel(
    operator: Operator,
    sources: Vec<MergeSourceReader>,
    outputs: Vec<MergeOutput>,
    schema: &Schema,
    settings: IndexSettings,
    options: MergeOptions,
    check_interrupt: MergeInterruptCheck,
) -> tantivy::Result<Vec<BundleSizes>> {
    merge_sources_parallel_with_limits(
        operator,
        sources,
        outputs,
        schema,
        settings,
        options,
        WindowMemoryLimits::DEFAULT,
        check_interrupt,
    )
}

#[allow(clippy::too_many_arguments)]
fn merge_sources_parallel_with_limits(
    operator: Operator,
    sources: Vec<MergeSourceReader>,
    outputs: Vec<MergeOutput>,
    schema: &Schema,
    settings: IndexSettings,
    options: MergeOptions,
    limits: WindowMemoryLimits,
    check_interrupt: MergeInterruptCheck,
) -> tantivy::Result<Vec<BundleSizes>> {
    check_interrupt()?;
    if sources.is_empty() || outputs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "index merge requires nonempty sources and outputs",
        )
        .into());
    }
    let merge_start = Instant::now();
    let read_stats = WindowReadStats::default();
    let (threads, num_sources, num_outputs) =
        (options.threads.max(1), sources.len(), outputs.len());
    let source_rows: Vec<u32> = sources.iter().map(|s| s.reader.max_doc()).collect();
    let (mut locations, mut lineage) = (
        Vec::with_capacity(num_outputs),
        Vec::with_capacity(num_outputs),
    );
    for out in outputs {
        locations.push(out.location);
        lineage.push(out.rows);
    }
    let mapping = Arc::new(RowMapping::build_with_removed(
        &source_rows,
        lineage,
        options.removed_rows,
    )?);

    // 1. Pre-open per-(field, source) inverted index readers, scan term costs, and cut windows.
    let t_costs = Instant::now();
    let fields: Vec<Field> = schema
        .fields()
        .filter(|(_, e)| e.is_indexed())
        .map(|(f, _)| f)
        .collect();
    let cp_bytes = TERM_COST_CHECKPOINT_BYTES
        .min(options.window_bytes / 64)
        .max(1);
    let field_readers: Vec<Vec<Arc<InvertedIndexReader>>> = fields
        .iter()
        .map(|&f| {
            sources
                .iter()
                .map(|s| s.reader.inverted_index(f))
                .collect::<tantivy::Result<Vec<_>>>()
        })
        .collect::<tantivy::Result<_>>()?;
    let tables = parallel_map(num_sources, threads, &check_interrupt, |s| {
        // A source whose rows were all removed, as by a TTL, has no term to merge.
        if mapping.kept_rows(s) == 0 {
            return Ok(BTreeMap::new());
        }
        fields
            .iter()
            .enumerate()
            .map(|(fi, &f)| Ok((f, scan_field_costs(&field_readers[fi][s], cp_bytes)?)))
            .collect::<tantivy::Result<BTreeMap<Field, FieldCostTable>>>()
    })?;
    let mut windows = Vec::new();
    let mut window_field_idx: Vec<usize> = Vec::new();
    let mut field_ranges: Vec<(Field, Range<usize>)> = Vec::with_capacity(fields.len());
    let target_windows = (threads * 4).max(16) as u64;
    let max_window_bytes = options.window_bytes.max(16 * 1024 * 1024);
    for (fi, &field) in fields.iter().enumerate() {
        let start = windows.len();
        let ft: Vec<FieldCostTable> = tables
            .iter()
            .map(|t| t.get(&field).cloned().unwrap_or_default())
            .collect();
        // For production window sizes (>= TERM_WINDOW_BYTES), scale window bytes to ~4 * threads
        // windows (up to 16 MiB) so high-fan-in waves (500+ sources) avoid re-decompressing the
        // same 4 KiB `.term` SSTable blocks across hundreds of tiny windows.
        let field_window_bytes = if options.window_bytes >= TERM_WINDOW_BYTES {
            let total_cost: u64 = ft
                .iter()
                .filter_map(|t| t.checkpoints.last().map(|c| c.cost))
                .sum();
            options
                .window_bytes
                .max(total_cost.div_ceil(target_windows))
                .min(max_window_bytes)
        } else {
            options.window_bytes
        };
        let planned = plan_field_windows(&ft, field_window_bytes, field, start as u32);
        window_field_idx.extend(std::iter::repeat_n(fi, planned.len()));
        windows.extend(planned);
        field_ranges.push((field, start..windows.len()));
    }
    let costs_ms = t_costs.elapsed().as_millis();

    // 2. Precompute per-source byte spans for every (field, source) in parallel.
    let t_spans = Instant::now();
    let flat_spans = parallel_map(
        field_ranges.len() * num_sources,
        threads,
        &check_interrupt,
        |job| {
            let (fi, si) = (job / num_sources, job % num_sources);
            // No span, so no window reads the postings of a source without kept rows.
            if mapping.kept_rows(si) == 0 {
                return Ok(SourceFieldSpans::default());
            }
            let (_, ref range) = field_ranges[fi];
            scan_source_field_spans(&field_readers[fi][si], &windows[range.clone()])
        },
    )?;
    let mut window_spans: Vec<Vec<Option<TermInfo>>> = Vec::with_capacity(windows.len());
    for (fi, (_, range)) in field_ranges.iter().enumerate() {
        for lw in 0..range.len() {
            window_spans.push(
                (0..num_sources)
                    .map(|si| flat_spans[fi * num_sources + si].span(lw))
                    .collect(),
            );
        }
    }
    let spans_ms = t_spans.elapsed().as_millis();

    // 3. Process outputs in memory-bounded batches (1 single batch for normal waves).
    // Fast fields are materialized per batch so peak output memory stays bounded by `batch_size`.
    let total_index_bytes: u64 = sources.iter().map(|s| s.directory.total_bytes()).sum();
    let per_out = per_output_writer_bytes(num_outputs, total_index_bytes);
    let batch_size = (options.max_live_writer_bytes / per_out.max(1)).clamp(1, num_outputs);

    let mut all_sizes = Vec::with_capacity(num_outputs);
    let (mut ff_ms, mut merge_ms, mut fin_ms, mut num_batches) = (0u128, 0u128, 0u128, 0usize);
    for batch_start in (0..num_outputs).step_by(batch_size) {
        num_batches += 1;
        if batch_start > 0 {
            sources.iter().for_each(|s| s.directory.reset_streams());
        }
        let batch_end = (batch_start + batch_size).min(num_outputs);
        let batch_len = batch_end - batch_start;

        let t_ff = Instant::now();
        let mut fast_fields: Vec<Option<tantivy::directory::OwnedBytes>> = merge_all_fast_fields(
            &sources,
            &mapping,
            batch_start..batch_end,
            threads,
            &check_interrupt,
        )?
        .into_iter()
        .map(Some)
        .collect();
        ff_ms += t_ff.elapsed().as_millis();

        let writers: Vec<Mutex<Option<OutputWriter>>> = (batch_start..batch_end)
            .enumerate()
            .map(|(local, o)| {
                Mutex::new(Some(OutputWriter::new(OutputWriteContext {
                    operator: operator.clone(),
                    location: std::mem::take(&mut locations[o]),
                    schema: schema.clone(),
                    settings: settings.clone(),
                    stream_threshold: options.stream_threshold,
                    sources: sources.clone(),
                    mapping: mapping.clone(),
                    output: o,
                    fast_fields: fast_fields[local].take().unwrap(),
                    direct_stripe_bytes: limits.direct_stripe_bytes,
                    check_interrupt: check_interrupt.clone(),
                })))
            })
            .collect();

        // 3a. Unified work-stealing pool: workers prioritize draining ready output writers in
        // parallel while claiming new term windows up to `max_inflight` ahead of `min_output_next`.
        let t_merge = Instant::now();
        let scheduler =
            MergeScheduler::new(windows.len(), batch_len, (threads + threads / 2).max(4));
        let first_err: Mutex<Option<tantivy::TantivyError>> = Mutex::new(None);
        let parent_name = std::thread::current().name().map(str::to_owned);
        let workers = threads.min(windows.len().max(batch_len).max(1));
        std::thread::scope(|scope| {
            let mut spawn_guard = AbortOnDrop {
                scheduler: &scheduler,
                armed: true,
            };
            for _ in 0..workers {
                let read_stats = &read_stats;
                let (
                    sources,
                    field_readers,
                    window_field_idx,
                    mapping,
                    windows,
                    window_spans,
                    writers,
                    scheduler,
                    check,
                    first_err,
                ) = (
                    &sources,
                    &field_readers,
                    &window_field_idx,
                    &mapping,
                    &windows,
                    &window_spans,
                    &writers,
                    &scheduler,
                    &check_interrupt,
                    &first_err,
                );
                spawn_scoped(scope, parent_name.as_deref(), move || {
                    let mut abort_guard = AbortOnDrop {
                        scheduler,
                        armed: true,
                    };
                    let mut decomp = match zstd::bulk::Decompressor::new() {
                        Ok(d) => d,
                        Err(err) => {
                            record_err(first_err, err.into());
                            scheduler.abort();
                            return;
                        }
                    };
                    while let Some(work) = scheduler.claim() {
                        let step = match work {
                            Work::MergeWindow(w) => (|| -> tantivy::Result<()> {
                                check()?;
                                let slices = merge_window(
                                    sources,
                                    &field_readers[window_field_idx[w]],
                                    mapping,
                                    &windows[w],
                                    &window_spans[w],
                                    batch_start..batch_end,
                                    &mut decomp,
                                    limits,
                                    read_stats,
                                    check.as_ref(),
                                )?;
                                scheduler.publish_window(w, slices);
                                Ok(())
                            })(),
                            Work::DrainOutput(local) => (|| -> tantivy::Result<()> {
                                let mut wg = writers[local].lock().unwrap();
                                let writer = wg
                                    .as_mut()
                                    .ok_or_else(|| io::Error::other("writer consumed"))?;
                                let mut drained = 0usize;
                                while drained < DRAIN_SLICE_QUOTA {
                                    let Some(slice) = scheduler.take_next_slice(local) else {
                                        break;
                                    };
                                    check()?;
                                    writer.push(slice)?;
                                    drained += 1;
                                }
                                drop(wg);
                                scheduler.finish_drain(local);
                                Ok(())
                            })(),
                        };
                        if let Err(err) = step {
                            record_err(first_err, err);
                            scheduler.abort();
                            break;
                        }
                    }
                    abort_guard.armed = false;
                });
            }
            spawn_guard.armed = false;
        });
        merge_ms += t_merge.elapsed().as_millis();
        if let Some(err) = first_err.into_inner().unwrap() {
            return Err(err);
        }
        scheduler.verify_all_drained(batch_start)?;

        // 3b. Finalize and upload output bundles in parallel (I/O-bound, bounded to <= 48 workers).
        let t_fin = Instant::now();
        let finish_workers = batch_len.min(threads.saturating_mul(3).min(48)).max(1);
        let batch_sizes = parallel_map(batch_len, finish_workers, &check_interrupt, |local| {
            writers[local]
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| io::Error::other("missing output writer"))?
                .finish()
        })?;
        fin_ms += t_fin.elapsed().as_millis();
        all_sizes.extend(batch_sizes);
    }
    log::info!(
        "inverted index merge finished: sources={num_sources}, outputs={num_outputs}, windows={}, batches={num_batches}, costs_ms={costs_ms}, spans_ms={spans_ms}, ff_ms={ff_ms}, merge_ms={merge_ms}, fin_ms={fin_ms}, total_ms={}, reads: {}",
        windows.len(),
        merge_start.elapsed().as_millis(),
        read_stats.summary(&sources)
    );
    Ok(all_sizes)
}

fn spawn_scoped<'scope, 'env, F>(
    scope: &'scope std::thread::Scope<'scope, 'env>,
    parent_name: Option<&str>,
    f: F,
) where
    F: FnOnce() + Send + 'scope,
{
    let mut b = std::thread::Builder::new();
    if let Some(name) = parent_name {
        b = b.name(name.to_owned());
    }
    let f = ThreadTracker::tracking_function(f);
    b.spawn_scoped(scope, move || {
        ThreadTracker::init();
        f();
    })
    .expect("spawn scoped merge worker");
}

fn record_err(slot: &Mutex<Option<tantivy::TantivyError>>, err: tantivy::TantivyError) {
    let mut g = slot.lock().unwrap();
    if g.is_none() {
        *g = Some(err);
    }
}

pub(super) fn parallel_map<T, F>(
    count: usize,
    threads: usize,
    check_interrupt: &MergeInterruptCheck,
    f: F,
) -> tantivy::Result<Vec<T>>
where
    T: Send,
    F: Fn(usize) -> tantivy::Result<T> + Sync,
{
    if count == 0 {
        return Ok(Vec::new());
    }
    let workers = threads.max(1).min(count);
    if workers == 1 {
        return (0..count)
            .map(|i| {
                check_interrupt()?;
                f(i)
            })
            .collect();
    }
    let next = AtomicUsize::new(0);
    let aborted = AtomicBool::new(false);
    let first_err: Mutex<Option<tantivy::TantivyError>> = Mutex::new(None);
    let results: Vec<Mutex<Option<T>>> = (0..count).map(|_| Mutex::new(None)).collect();
    let parent_name = std::thread::current().name().map(str::to_owned);
    std::thread::scope(|scope| {
        for _ in 0..workers {
            let (next, aborted, first_err, results, f) =
                (&next, &aborted, &first_err, &results, &f);
            spawn_scoped(scope, parent_name.as_deref(), move || {
                while !aborted.load(Ordering::Acquire) {
                    if let Err(err) = check_interrupt() {
                        aborted.store(true, Ordering::Release);
                        record_err(first_err, err.into());
                        break;
                    }
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= count {
                        break;
                    }
                    match f(i) {
                        Ok(val) => *results[i].lock().unwrap() = Some(val),
                        Err(err) => {
                            aborted.store(true, Ordering::Release);
                            record_err(first_err, err);
                            break;
                        }
                    }
                }
            });
        }
    });
    if let Some(err) = first_err.into_inner().unwrap() {
        return Err(err);
    }
    Ok(results
        .into_iter()
        .map(|s| s.into_inner().unwrap().expect("all jobs completed"))
        .collect())
}

const DRAIN_SLICE_QUOTA: usize = 4;

enum Work {
    DrainOutput(usize),
    MergeWindow(usize),
}

struct SchedState {
    num_windows: usize,
    next_window: usize,
    output_next: Vec<usize>,
    output_draining: Vec<bool>,
    output_pending: Vec<BTreeMap<usize, OutputSlice>>,
    ready_outputs: VecDeque<usize>,
    min_output_next: usize,
    aborted: bool,
}

/// Unified work-stealing scheduler coordinating term-window merges and per-output ordered slice
/// drains across one worker pool with strict in-flight window memory bounds.
struct MergeScheduler {
    max_inflight: usize,
    state: Mutex<SchedState>,
    cv: Condvar,
}

struct AbortOnDrop<'a> {
    scheduler: &'a MergeScheduler,
    armed: bool,
}

impl Drop for AbortOnDrop<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.scheduler.abort();
        }
    }
}

impl MergeScheduler {
    fn new(num_windows: usize, batch_len: usize, max_inflight: usize) -> Self {
        let min_output_next = if batch_len == 0 || num_windows == 0 {
            num_windows
        } else {
            0
        };
        Self {
            max_inflight: max_inflight.max(1),
            state: Mutex::new(SchedState {
                num_windows,
                next_window: 0,
                output_next: vec![0; batch_len],
                output_draining: vec![false; batch_len],
                output_pending: (0..batch_len).map(|_| BTreeMap::new()).collect(),
                ready_outputs: VecDeque::new(),
                min_output_next,
                aborted: false,
            }),
            cv: Condvar::new(),
        }
    }

    fn claim(&self) -> Option<Work> {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if s.aborted {
                return None;
            }
            if let Some(local) = s.ready_outputs.pop_front() {
                s.output_draining[local] = true;
                return Some(Work::DrainOutput(local));
            }
            if s.next_window < s.num_windows
                && s.next_window < s.min_output_next.saturating_add(self.max_inflight)
            {
                let w = s.next_window;
                s.next_window += 1;
                return Some(Work::MergeWindow(w));
            }
            if s.min_output_next >= s.num_windows
                && s.next_window >= s.num_windows
                && !s.output_draining.iter().any(|&d| d)
            {
                return None;
            }
            s = self.cv.wait(s).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn publish_window(&self, w: usize, slices: Vec<OutputSlice>) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if s.aborted {
            return;
        }
        for (local, slice) in slices.into_iter().enumerate() {
            let became_ready = !s.output_draining[local] && s.output_next[local] == w;
            s.output_pending[local].insert(w, slice);
            if became_ready {
                s.ready_outputs.push_back(local);
            }
        }
        self.cv.notify_all();
    }

    fn take_next_slice(&self, local: usize) -> Option<OutputSlice> {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if s.aborted {
            return None;
        }
        let next_w = s.output_next[local];
        let slice = s.output_pending[local].remove(&next_w)?;
        s.output_next[local] = next_w + 1;
        if s.min_output_next == next_w {
            let new_min = s.output_next.iter().copied().min().unwrap_or(s.num_windows);
            if new_min > s.min_output_next {
                s.min_output_next = new_min;
                self.cv.notify_all();
            }
        }
        Some(slice)
    }

    fn finish_drain(&self, local: usize) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.output_draining[local] = false;
        let next_w = s.output_next[local];
        if !s.aborted && s.output_pending[local].contains_key(&next_w) {
            s.ready_outputs.push_back(local);
        }
        self.cv.notify_all();
    }

    fn abort(&self) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.aborted = true;
        s.output_pending.iter_mut().for_each(BTreeMap::clear);
        s.ready_outputs.clear();
        self.cv.notify_all();
    }

    fn verify_all_drained(&self, batch_start: usize) -> tantivy::Result<()> {
        let s = self.state.lock().unwrap();
        for local in 0..s.output_next.len() {
            if !s.output_pending[local].is_empty() || s.output_next[local] != s.num_windows {
                return Err(io::Error::other(format!(
                    "output {} finalized with {} undelivered window slices ({}/{})",
                    batch_start + local,
                    s.output_pending[local].len(),
                    s.output_next[local],
                    s.num_windows,
                ))
                .into());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_base::runtime::GlobalIORuntime;
    use opendal::services::Memory;
    use tantivy::Directory;
    use tantivy::Index;
    use tantivy::SingleSegmentIndexWriter;
    use tantivy::directory::CompositeFile;
    use tantivy::directory::RamDirectory;
    use tantivy::index::SegmentComponent;
    use tantivy::schema::IndexRecordOption;
    use tantivy::schema::JsonObjectOptions;
    use tantivy::schema::OwnedValue;
    use tantivy::schema::TantivyDocument;
    use tantivy::schema::TextFieldIndexing;
    use tantivy::schema::TextOptions;

    use super::*;
    use crate::init_test_runtime;
    use crate::inverted_index::InvertedIndexBundleBuilder;
    use crate::inverted_index::InvertedIndexOutputDirectory;
    use crate::inverted_index::MergeSourceDirectory;
    use crate::inverted_index::merge::test_util::walk;

    fn make_schema(option: IndexRecordOption, json: bool) -> Schema {
        let indexing = TextFieldIndexing::default()
            .set_tokenizer("default")
            .set_index_option(option);
        let mut b = Schema::builder();
        b.add_text_field(
            "title",
            TextOptions::default().set_indexing_options(indexing.clone()),
        );
        b.add_text_field(
            "body",
            TextOptions::default().set_indexing_options(indexing.clone()),
        );
        if json {
            b.add_json_field(
                "meta",
                JsonObjectOptions::default()
                    .set_indexing_options(indexing)
                    .set_fast(Some("raw")),
            );
        }
        b.build()
    }

    fn settings() -> IndexSettings {
        IndexSettings {
            docstore_compress_dedicated_thread: false,
            ..Default::default()
        }
    }

    fn build<D: Directory>(dir: D, schema: &Schema, ids: &[u32]) -> Index {
        let idx = Index::create(dir, schema.clone(), settings()).unwrap();
        let mut w = SingleSegmentIndexWriter::new(idx, 16 * 1024 * 1024).unwrap();
        for &id in ids {
            let mut doc = TantivyDocument::new();
            doc.add_text(
                schema.get_field("title").unwrap(),
                format!("alpha row{} beta w{id}", id % 13),
            );
            doc.add_text(
                schema.get_field("body").unwrap(),
                format!(
                    "gamma gamma w{} delta {}",
                    id % 101,
                    if id % 7 == 0 { "seven" } else { "" }
                ),
            );
            if let Ok(meta) = schema.get_field("meta") {
                let mut j = serde_json::json!({"tag": format!("t{}", id % 5), "n": id, "flag": id % 2 == 0, "own": format!("v{id}")});
                if id < 50 {
                    j["early"] = serde_json::json!(format!("e{id}"));
                }
                doc.add_field_value(meta, &OwnedValue::from(j));
            }
            w.add_document(doc).unwrap();
        }
        w.finalize().unwrap()
    }

    fn write_src(
        op: &Operator,
        schema: &Schema,
        loc: &str,
        ids: &[u32],
        threshold: usize,
    ) -> MergeSource {
        let dir =
            InvertedIndexOutputDirectory::with_stream_threshold(op.clone(), loc.into(), threshold);
        let idx = build(dir.clone(), schema, ids);
        let ext = dir.external_files();
        let mut bundle = Vec::new();
        let sizes = InvertedIndexBundleBuilder::try_create(dir, idx, ext)
            .unwrap()
            .write_to(&mut bundle)
            .unwrap();
        let (o, p) = (op.clone(), loc.to_string());
        GlobalIORuntime::instance()
            .block_on(async move { Ok(o.write(&p, bundle).await?) })
            .unwrap();
        MergeSource {
            location: loc.into(),
            bundle_size: sizes.bundle,
            num_rows: ids.len() as u32,
        }
    }

    fn assert_matches(
        op: &Operator,
        loc: &str,
        size: u64,
        schema: &Schema,
        ids: &[u32],
        exact: bool,
    ) {
        let dir = MergeSourceDirectory::open(op.clone(), loc.into(), size).unwrap();
        let idx = dir.open_index().unwrap();
        let ref_idx = build(RamDirectory::default(), schema, ids);
        let ref_dir = ref_idx.directory().clone();
        assert_eq!(walk(&idx), walk(&ref_idx));
        let comp = |d: &dyn Directory, i: &Index, c: SegmentComponent| {
            d.atomic_read(
                &i.searchable_segment_metas()
                    .unwrap()
                    .remove(0)
                    .relative_path(c),
            )
            .unwrap()
        };
        for c in [
            SegmentComponent::Terms,
            SegmentComponent::Positions,
            SegmentComponent::FieldNorms,
            SegmentComponent::FastFields,
            SegmentComponent::Store,
        ] {
            assert_eq!(comp(&dir, &idx, c), comp(&ref_dir, &ref_idx, c));
        }
        let (m, e) = (
            comp(&dir, &idx, SegmentComponent::Postings),
            comp(&ref_dir, &ref_idx, SegmentComponent::Postings),
        );
        if exact {
            assert_eq!(m, e);
        } else {
            let strip = |i: &Index| -> Vec<u8> {
                let s = i
                    .directory()
                    .open_read(
                        &i.searchable_segment_metas()
                            .unwrap()
                            .remove(0)
                            .relative_path(SegmentComponent::Postings),
                    )
                    .unwrap();
                let c = CompositeFile::open(&s).unwrap();
                schema
                    .fields()
                    .filter(|(_, e)| e.is_indexed())
                    .flat_map(|(f, _)| {
                        let mut v = c
                            .open_read(f)
                            .unwrap()
                            .read_bytes()
                            .unwrap()
                            .as_slice()
                            .to_vec();
                        v[..8].fill(0);
                        v
                    })
                    .collect()
            };
            assert_eq!(strip(&idx), strip(&ref_idx));
        }
    }

    fn out(loc: &str, rows: Vec<(u32, Range<u32>)>) -> MergeOutput {
        MergeOutput {
            location: loc.into(),
            rows: Arc::new(
                rows.into_iter()
                    .map(|(source, rows)| SourceRows { source, rows })
                    .collect(),
            ),
        }
    }

    fn setup() -> Operator {
        init_test_runtime();
        Operator::new(Memory::default()).unwrap().finish()
    }

    #[test]
    fn test_parallel_merge_correctness_batches_siblings_and_options() {
        let op = setup();
        let s_full = make_schema(IndexRecordOption::WithFreqsAndPositions, true);
        let (a, b, c): (Vec<u32>, Vec<u32>, Vec<u32>) = (
            (0..500).collect(),
            (500..900).collect(),
            (900..1200).collect(),
        );
        let sources = vec![
            write_src(&op, &s_full, "s/a.index", &a, 2048),
            write_src(&op, &s_full, "s/b.index", &b, usize::MAX),
            write_src(&op, &s_full, "s/c.index", &c, 2048),
        ];

        // 1. Single output exact match across window sizes and thread counts.
        let all_ids: Vec<u32> = (0..1200).collect();
        for (wb, th) in [(u64::MAX, 1), (4096, 4), (1, 4)] {
            let sizes = merge_in_process(
                op.clone(),
                &sources,
                vec![out("o/all.index", vec![
                    (0, 0..500),
                    (1, 0..400),
                    (2, 0..300),
                ])],
                &s_full,
                settings(),
                MergeOptions {
                    window_bytes: wb,
                    threads: th,
                    ..Default::default()
                },
                Arc::new(|| Ok(())),
            )
            .unwrap();
            assert_matches(&op, "o/all.index", sizes[0].bundle, &s_full, &all_ids, true);
        }

        // 2. Interleaved split across outputs in both single-batch AND forced 1-output/batch mode.
        let outs = vec![
            out("o/0.index", vec![
                (0, 0..200),
                (1, 0..100),
                (2, 0..50),
                (0, 200..300),
            ]),
            out("o/1.index", vec![
                (1, 100..400),
                (0, 300..500),
                (2, 50..300),
            ]),
        ];
        let mut e0 = a[0..200].to_vec();
        e0.extend_from_slice(&b[0..100]);
        e0.extend_from_slice(&c[0..50]);
        e0.extend_from_slice(&a[200..300]);
        let mut e1 = b[100..400].to_vec();
        e1.extend_from_slice(&a[300..500]);
        e1.extend_from_slice(&c[50..300]);
        for max_mem in [usize::MAX, 1] {
            let sizes = merge_in_process(
                op.clone(),
                &sources,
                outs.clone(),
                &s_full,
                settings(),
                MergeOptions {
                    window_bytes: 2048,
                    threads: 4,
                    max_live_writer_bytes: max_mem,
                    ..Default::default()
                },
                Arc::new(|| Ok(())),
            )
            .unwrap();
            assert_matches(&op, "o/0.index", sizes[0].bundle, &s_full, &e0, false);
            assert_matches(&op, "o/1.index", sizes[1].bundle, &s_full, &e1, false);
        }

        // 3. Out-of-order source slices + sibling outputs + Basic/WithFreqs options.
        let sib = merge_in_process(
            op.clone(),
            &sources[..2],
            vec![out("o/sib.index", vec![
                (0, 300..500),
                (1, 0..400),
                (0, 0..100),
                (0, 100..300),
            ])],
            &s_full,
            settings(),
            MergeOptions {
                window_bytes: 1024,
                stream_threshold: 1024,
                threads: 4,
                ..Default::default()
            },
            Arc::new(|| Ok(())),
        )
        .unwrap();
        assert!(sib[0].siblings > 0);
        let mut e_sib = a[300..500].to_vec();
        e_sib.extend_from_slice(&b);
        e_sib.extend_from_slice(&a[0..300]);
        assert_matches(&op, "o/sib.index", sib[0].bundle, &s_full, &e_sib, true);

        for opt in [IndexRecordOption::Basic, IndexRecordOption::WithFreqs] {
            let s = make_schema(opt, true);
            let srcs = vec![
                write_src(&op, &s, "s/o0.index", &a, usize::MAX),
                write_src(&op, &s, "s/o1.index", &b, usize::MAX),
            ];
            let sz = merge_in_process(
                op.clone(),
                &srcs,
                vec![out("o/opt.index", vec![(0, 0..500), (1, 0..400)])],
                &s,
                settings(),
                MergeOptions {
                    window_bytes: 512,
                    threads: 2,
                    ..Default::default()
                },
                Arc::new(|| Ok(())),
            )
            .unwrap();
            let mut exp = a.clone();
            exp.extend_from_slice(&b);
            assert_matches(&op, "o/opt.index", sz[0].bundle, &s, &exp, true);
        }

        // DirectTerm streaming fallback for oversized positional/JSON terms: verify both
        // zero-copy sliced `raw = Some` and on-demand `raw = None`, multi-stripe emission,
        // and adaptive halving under skewed row distributions across multiple outputs.
        for (tag, limits) in [
            ("direct_raw_some", WindowMemoryLimits {
                decoded_limit: 256,
                raw_limit: 1 << 20,
                direct_stripe_bytes: 128,
            }),
            ("direct_raw_none", WindowMemoryLimits {
                decoded_limit: 256,
                raw_limit: 64,
                direct_stripe_bytes: 64,
            }),
        ] {
            let readers = vec![
                open_merge_source(op.clone(), &sources[0], Some(&s_full)).unwrap(),
                open_merge_source(op.clone(), &sources[1], Some(&s_full)).unwrap(),
                open_merge_source(op.clone(), &sources[2], Some(&s_full)).unwrap(),
            ];
            let outs = vec![
                out(&format!("o/{tag}_0.index"), vec![
                    (0, 0..150),
                    (1, 0..100),
                    (2, 0..100),
                    (0, 150..250),
                ]),
                out(&format!("o/{tag}_1.index"), vec![
                    (1, 100..250),
                    (0, 250..500),
                    (2, 100..300),
                    (1, 250..400),
                ]),
            ];
            let sz = merge_sources_parallel_with_limits(
                op.clone(),
                readers,
                outs,
                &s_full,
                settings(),
                MergeOptions {
                    window_bytes: 4096,
                    threads: 4,
                    ..Default::default()
                },
                limits,
                Arc::new(|| Ok(())),
            )
            .unwrap();
            let mut e0 = a[0..150].to_vec();
            e0.extend_from_slice(&b[0..100]);
            e0.extend_from_slice(&c[0..100]);
            e0.extend_from_slice(&a[150..250]);
            let mut e1 = b[100..250].to_vec();
            e1.extend_from_slice(&a[250..500]);
            e1.extend_from_slice(&c[100..300]);
            e1.extend_from_slice(&b[250..400]);
            assert_matches(
                &op,
                &format!("o/{tag}_0.index"),
                sz[0].bundle,
                &s_full,
                &e0,
                false,
            );
            assert_matches(
                &op,
                &format!("o/{tag}_1.index"),
                sz[1].bundle,
                &s_full,
                &e1,
                false,
            );
            // Single-output merge under the same tiny limits verifies exact postings header too.
            let readers_all = vec![
                open_merge_source(op.clone(), &sources[0], Some(&s_full)).unwrap(),
                open_merge_source(op.clone(), &sources[1], Some(&s_full)).unwrap(),
                open_merge_source(op.clone(), &sources[2], Some(&s_full)).unwrap(),
            ];
            let sz_all = merge_sources_parallel_with_limits(
                op.clone(),
                readers_all,
                vec![out(&format!("o/{tag}_all.index"), vec![
                    (0, 0..500),
                    (1, 0..400),
                    (2, 0..300),
                ])],
                &s_full,
                settings(),
                MergeOptions {
                    window_bytes: 4096,
                    threads: 4,
                    ..Default::default()
                },
                limits,
                Arc::new(|| Ok(())),
            )
            .unwrap();
            assert_matches(
                &op,
                &format!("o/{tag}_all.index"),
                sz_all[0].bundle,
                &s_full,
                &all_ids,
                true,
            );
        }
    }

    #[test]
    fn test_merge_leaves_out_removed_rows() {
        let op = setup();
        let s = make_schema(IndexRecordOption::WithFreqsAndPositions, true);
        let (a, b, c): (Vec<u32>, Vec<u32>, Vec<u32>) = (
            (0..300).collect(),
            (300..500).collect(),
            (500..700).collect(),
        );
        let sources = vec![
            write_src(&op, &s, "s/r0.index", &a, 2048),
            write_src(&op, &s, "s/r1.index", &b, usize::MAX),
            write_src(&op, &s, "s/r2.index", &c, 2048),
        ];
        // Source 0 loses its first 60 rows, which hold every `early` JSON key, and a middle
        // range; source 1 loses its last rows; source 2 loses every row.
        let outs = vec![
            out("o/r0.index", vec![(0, 60..100), (1, 0..150), (0, 120..200)]),
            out("o/r1.index", vec![(0, 200..300)]),
        ];
        let removed_rows = 60 + 20 + 50 + 200;
        let mut e0 = a[60..100].to_vec();
        e0.extend_from_slice(&b[0..150]);
        e0.extend_from_slice(&a[120..200]);
        let e1 = a[200..300].to_vec();
        // Each output matches an index built from its kept rows alone, in one batch and in
        // one batch per output.
        for max_mem in [usize::MAX, 1] {
            let sizes = merge_in_process(
                op.clone(),
                &sources,
                outs.clone(),
                &s,
                settings(),
                MergeOptions {
                    window_bytes: 2048,
                    threads: 4,
                    max_live_writer_bytes: max_mem,
                    removed_rows,
                    ..Default::default()
                },
                Arc::new(|| Ok(())),
            )
            .unwrap();
            assert_matches(&op, "o/r0.index", sizes[0].bundle, &s, &e0, false);
            assert_matches(&op, "o/r1.index", sizes[1].bundle, &s, &e1, false);
        }
    }

    #[test]
    fn test_cancel_invalid_inputs_and_writer_budget() {
        let op = setup();
        let s = make_schema(IndexRecordOption::WithFreqsAndPositions, false);
        let src = write_src(
            &op,
            &s,
            "s/c.index",
            &(0..2000u32).collect::<Vec<_>>(),
            usize::MAX,
        );

        // Interrupt mid-merge must fail cleanly and never publish a partial bundle.
        let checks = Arc::new(AtomicUsize::new(0));
        let c2 = checks.clone();
        let check: MergeInterruptCheck = Arc::new(move || {
            if c2.fetch_add(1, Ordering::Relaxed) >= 20 {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
            }
            Ok(())
        });
        let Err(tantivy::TantivyError::IoError(err)) = merge_in_process(
            op.clone(),
            std::slice::from_ref(&src),
            vec![out("o/cancel.index", vec![(0, 0..2000)])],
            &s,
            settings(),
            MergeOptions {
                window_bytes: 2048,
                threads: 4,
                ..Default::default()
            },
            check,
        ) else {
            panic!("expected IoError::Interrupted");
        };
        assert_eq!(err.kind(), io::ErrorKind::Interrupted);
        let exists = GlobalIORuntime::instance()
            .block_on(async { Ok(op.exists("o/cancel.index").await?) })
            .unwrap();
        assert!(!exists);

        // Invalid lineage & schema mismatch rejected.
        let small = write_src(
            &op,
            &s,
            "s/sm.index",
            &(0..10u32).collect::<Vec<_>>(),
            usize::MAX,
        );
        for bad in [
            vec![out("o/b.index", vec![(0, 0..5), (0, 3..10)])],
            vec![out("o/b.index", vec![(0, 0..5)])],
            vec![out("o/b.index", vec![(1, 0..5)])],
            vec![out("o/b.index", vec![(0, 0..11)])],
        ] {
            assert!(
                merge_in_process(
                    op.clone(),
                    std::slice::from_ref(&small),
                    bad,
                    &s,
                    settings(),
                    MergeOptions::default(),
                    Arc::new(|| Ok(()))
                )
                .is_err()
            );
        }
        assert!(
            merge_in_process(
                op.clone(),
                std::slice::from_ref(&small),
                vec![out("o/b.index", vec![(0, 0..10)])],
                &Schema::builder().build(),
                settings(),
                MergeOptions::default(),
                Arc::new(|| Ok(()))
            )
            .is_err()
        );

        // Writer and working-set budget estimator bounds across tiny, medium, and giant bundles.
        assert_eq!(estimate_index_merge_writer_bytes(4, 0), 0);
        assert_eq!(
            estimate_index_merge_writer_bytes(512, 8 << 30),
            512 * (16 << 20)
        );
        let medium_avg = (851usize << 20).div_ceil(34);
        assert_eq!(
            estimate_index_merge_writer_bytes(34, 851 << 20),
            34 * ((16 << 20) + (medium_avg - (16 << 20)) / 4)
        );
        assert_eq!(
            estimate_index_merge_writer_bytes(240, 2 << 20),
            240 * (64 << 10)
        );
        // Giant 680 MiB per-output bundles (.fast + .term > 16 MiB) must scale above 16 MiB/output
        // while capping at 256 MiB/output.
        let giant_writer = estimate_index_merge_writer_bytes(6, 4080 << 20);
        assert!(giant_writer > 6 * (150 << 20) && giant_writer <= 6 * (256 << 20));

        // Worker panic unwind must abort MergeScheduler and wake sibling waiters without hanging.
        let sched = Arc::new(MergeScheduler::new(10, 2, 2));
        let sched_bg = sched.clone();
        let res = databend_common_base::runtime::Thread::spawn(move || {
            std::thread::scope(|scope| {
                for _ in 0..3 {
                    let sched = &*sched_bg;
                    scope.spawn(move || {
                        let mut guard = AbortOnDrop {
                            scheduler: sched,
                            armed: true,
                        };
                        while let Some(work) = sched.claim() {
                            if let Work::MergeWindow(0) = work {
                                panic!("simulated OOM unwind");
                            }
                        }
                        guard.armed = false;
                    });
                }
            });
        })
        .join();
        assert!(res.is_err());
        assert!(sched.claim().is_none());

        // A panic while holding `MergeScheduler::state` poisons the mutex; `AbortOnDrop` must
        // recover the poisoned lock without double-panicking and wake sibling waiters cleanly.
        let poisoned = Arc::new(MergeScheduler::new(10, 2, 1));
        let poisoned_bg = poisoned.clone();
        let res2 = databend_common_base::runtime::Thread::spawn(move || {
            std::thread::scope(|scope| {
                for _ in 0..2 {
                    let sched = &*poisoned_bg;
                    scope.spawn(move || {
                        let mut guard = AbortOnDrop {
                            scheduler: sched,
                            armed: true,
                        };
                        while let Some(work) = sched.claim() {
                            if let Work::MergeWindow(0) = work {
                                let _state = sched.state.lock().unwrap();
                                panic!("simulated OOM while holding scheduler mutex");
                            }
                        }
                        guard.armed = false;
                    });
                }
            });
        })
        .join();
        assert!(res2.is_err());
        assert!(poisoned.claim().is_none());
    }
}
