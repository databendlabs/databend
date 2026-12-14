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
use std::io;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_base::runtime::ThreadTracker;
use opendal::Operator;
use tantivy::IndexSettings;
use tantivy::postings::TermInfo;
use tantivy::schema::Field;
use tantivy::schema::Schema;

use super::fast_fields::merge_all_fast_fields;
use super::output::MergeInterruptCheck;
use super::output::OutputWriteContext;
use super::output::OutputWriter;
use super::plan::FieldCostTable;
use super::plan::TERM_COST_CHECKPOINT_BYTES;
use super::plan::TERM_WINDOW_BYTES;
use super::plan::plan_field_windows;
use super::plan::scan_field_costs;
use super::plan::scan_source_field_spans;
use super::source::MergeSource;
use super::source::MergeSourceReader;
use super::source::open_merge_source;
use super::window::OutputSlice;
use super::window::merge_window;
use crate::RowMapping;
use crate::SourceRows;
use crate::inverted_index::bundle_builder::BundleSizes;
use crate::inverted_index::output_directory::INVERTED_INDEX_STREAM_THRESHOLD;

/// Upper-bound live-writer memory estimate across `estimated_outputs` simultaneous `OutputWriter`s.
pub fn estimate_index_merge_writer_bytes(
    estimated_outputs: usize,
    total_index_bytes: u64,
) -> usize {
    let outputs = estimated_outputs.max(1);
    outputs.saturating_mul(per_output_writer_bytes(outputs, total_index_bytes))
}

#[inline]
fn per_output_writer_bytes(num_outputs: usize, total_index_bytes: u64) -> usize {
    (total_index_bytes as usize)
        .div_ceil(num_outputs.max(1))
        .clamp(64 << 10, 16 << 20)
}

#[derive(Debug, Clone)]
pub struct MergeOutput {
    pub location: String,
    pub rows: Vec<SourceRows>,
}

#[derive(Debug, Clone, Copy)]
pub struct MergeOptions {
    pub window_bytes: u64,
    pub stream_threshold: usize,
    pub threads: usize,
    pub max_live_writer_bytes: usize,
}

impl Default for MergeOptions {
    fn default() -> Self {
        Self {
            window_bytes: TERM_WINDOW_BYTES,
            stream_threshold: INVERTED_INDEX_STREAM_THRESHOLD,
            threads: 1,
            max_live_writer_bytes: usize::MAX,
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
    check_interrupt()?;
    if sources.is_empty() || outputs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "index merge requires nonempty sources and outputs",
        )
        .into());
    }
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
    let mapping = Arc::new(RowMapping::build(&source_rows, lineage)?);

    // 1. Scan per-source term costs in parallel and cut global windows per indexed field.
    let fields: Vec<Field> = schema
        .fields()
        .filter(|(_, e)| e.is_indexed())
        .map(|(f, _)| f)
        .collect();
    let cp_bytes = TERM_COST_CHECKPOINT_BYTES
        .min(options.window_bytes / 64)
        .max(1);
    let tables = parallel_map(num_sources, threads, &check_interrupt, |s| {
        fields
            .iter()
            .map(|&f| {
                let inv = sources[s].reader.inverted_index(f)?;
                Ok((f, scan_field_costs(&inv, cp_bytes)?))
            })
            .collect::<tantivy::Result<BTreeMap<Field, FieldCostTable>>>()
    })?;
    let mut windows = Vec::new();
    let mut field_ranges: Vec<(Field, Range<usize>)> = Vec::with_capacity(fields.len());
    for &field in &fields {
        let start = windows.len();
        let ft: Vec<FieldCostTable> = tables
            .iter()
            .map(|t| t.get(&field).cloned().unwrap_or_default())
            .collect();
        windows.extend(plan_field_windows(
            &ft,
            options.window_bytes,
            field,
            start as u32,
        ));
        field_ranges.push((field, start..windows.len()));
    }

    // 2. Precompute per-source byte spans for every (field, source) in parallel.
    let flat_spans = parallel_map(
        field_ranges.len() * num_sources,
        threads,
        &check_interrupt,
        |job| {
            let (fi, si) = (job / num_sources, job % num_sources);
            let (field, ref range) = field_ranges[fi];
            let inv = sources[si].reader.inverted_index(field)?;
            scan_source_field_spans(&inv, &windows[range.clone()])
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

    // 3. Merge all fast fields in one LPT column-parallel pass.
    let mut fast_fields: Vec<Option<tantivy::directory::OwnedBytes>> =
        merge_all_fast_fields(&sources, &mapping, threads, &check_interrupt)?
            .into_iter()
            .map(Some)
            .collect();

    // 4. Process outputs in memory-bounded batches (1 single batch for normal waves).
    let total_index_bytes: u64 = sources.iter().map(|s| s.directory.total_bytes()).sum();
    let per_out = per_output_writer_bytes(num_outputs, total_index_bytes);
    let batch_size = (options.max_live_writer_bytes / per_out.max(1)).clamp(1, num_outputs);

    let mut all_sizes = Vec::with_capacity(num_outputs);
    for batch_start in (0..num_outputs).step_by(batch_size) {
        if batch_start > 0 {
            sources.iter().for_each(|s| s.directory.reset_streams());
        }
        let batch_end = (batch_start + batch_size).min(num_outputs);
        let batch_len = batch_end - batch_start;
        let slots: Vec<OutputSlot> = (batch_start..batch_end)
            .map(|o| {
                OutputSlot::new(OutputWriter::new(OutputWriteContext {
                    operator: operator.clone(),
                    location: std::mem::take(&mut locations[o]),
                    schema: schema.clone(),
                    settings: settings.clone(),
                    stream_threshold: options.stream_threshold,
                    sources: sources.clone(),
                    mapping: mapping.clone(),
                    output: o,
                    fast_fields: fast_fields[o].take().unwrap(),
                    check_interrupt: check_interrupt.clone(),
                }))
            })
            .collect();

        // 4a. Parallel window merge with bounded lead and non-blocking ordered delivery.
        let scheduler = WindowScheduler::new(windows.len(), (threads + threads / 2).max(2));
        let first_err: Mutex<Option<tantivy::TantivyError>> = Mutex::new(None);
        let parent_name = std::thread::current().name().map(str::to_owned);
        std::thread::scope(|scope| {
            for _ in 0..threads.min(windows.len().max(1)) {
                let (sources, mapping, windows, window_spans, slots, scheduler, check, first_err) = (
                    &sources,
                    &mapping,
                    &windows,
                    &window_spans,
                    &slots,
                    &scheduler,
                    &check_interrupt,
                    &first_err,
                );
                spawn_scoped(scope, parent_name.as_deref(), move || {
                    while let Some(w) = scheduler.claim() {
                        let step = (|| -> tantivy::Result<()> {
                            check()?;
                            let slices = merge_window(
                                sources,
                                mapping,
                                &windows[w],
                                &window_spans[w],
                                batch_start..batch_end,
                                check.as_ref(),
                            )?;
                            let mut opts: Vec<Option<OutputSlice>> =
                                slices.into_iter().map(Some).collect();
                            for step in 0..batch_len {
                                let local = (step + w) % batch_len;
                                slots[local].deliver(w, opts[local].take().unwrap())?;
                            }
                            Ok(())
                        })();
                        match step {
                            Ok(()) => scheduler.complete(w),
                            Err(err) => {
                                record_err(first_err, err);
                                scheduler.abort();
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

        // 4b. Finalize and upload output bundles in parallel.
        let batch_sizes = parallel_map(batch_len, threads, &check_interrupt, |local| {
            {
                let inbox = slots[local].inbox.lock().unwrap();
                if !inbox.pending.is_empty() || inbox.next_window != windows.len() {
                    return Err(io::Error::other(format!(
                        "output {} finalized with {} undelivered window slices ({}/{})",
                        batch_start + local,
                        inbox.pending.len(),
                        inbox.next_window,
                        windows.len(),
                    ))
                    .into());
                }
            }
            slots[local]
                .writer
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| io::Error::other("missing output writer"))?
                .finish()
        })?;
        all_sizes.extend(batch_sizes);
    }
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

struct WindowTracker {
    next_to_claim: usize,
    min_unfinished: usize,
    finished: Vec<bool>,
    aborted: bool,
}

struct WindowScheduler {
    max_inflight: usize,
    state: Mutex<WindowTracker>,
    cv: Condvar,
}

impl WindowScheduler {
    fn new(num_windows: usize, max_inflight: usize) -> Self {
        Self {
            max_inflight: max_inflight.max(1),
            state: Mutex::new(WindowTracker {
                next_to_claim: 0,
                min_unfinished: 0,
                finished: vec![false; num_windows],
                aborted: false,
            }),
            cv: Condvar::new(),
        }
    }

    fn claim(&self) -> Option<usize> {
        let mut s = self.state.lock().unwrap();
        loop {
            if s.aborted || s.next_to_claim >= s.finished.len() {
                return None;
            }
            if s.next_to_claim < s.min_unfinished + self.max_inflight {
                let w = s.next_to_claim;
                s.next_to_claim += 1;
                return Some(w);
            }
            s = self.cv.wait(s).unwrap();
        }
    }

    fn complete(&self, w: usize) {
        let mut s = self.state.lock().unwrap();
        s.finished[w] = true;
        while s.min_unfinished < s.finished.len() && s.finished[s.min_unfinished] {
            s.min_unfinished += 1;
        }
        self.cv.notify_all();
    }

    fn abort(&self) {
        self.state.lock().unwrap().aborted = true;
        self.cv.notify_all();
    }
}

struct OutputInbox {
    next_window: usize,
    pending: BTreeMap<usize, OutputSlice>,
    draining: bool,
}

struct OutputSlot {
    inbox: Mutex<OutputInbox>,
    writer: Mutex<Option<OutputWriter>>,
}

struct DrainGuard<'a> {
    inbox: &'a Mutex<OutputInbox>,
    armed: bool,
}

impl Drop for DrainGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.inbox.lock().unwrap().draining = false;
        }
    }
}

impl OutputSlot {
    fn new(writer: OutputWriter) -> Self {
        Self {
            inbox: Mutex::new(OutputInbox {
                next_window: 0,
                pending: BTreeMap::new(),
                draining: false,
            }),
            writer: Mutex::new(Some(writer)),
        }
    }

    /// Lock hierarchy: `writer` -> `inbox` only (never inverted).
    /// Releases `draining` atomically under the same `inbox` lock that observes the empty inbox.
    fn deliver(&self, window: usize, slice: OutputSlice) -> tantivy::Result<()> {
        let should_drain = {
            let mut inbox = self.inbox.lock().unwrap();
            inbox.pending.insert(window, slice);
            if !inbox.draining && inbox.pending.contains_key(&inbox.next_window) {
                inbox.draining = true;
                true
            } else {
                false
            }
        };
        if !should_drain {
            return Ok(());
        }
        let mut guard = DrainGuard {
            inbox: &self.inbox,
            armed: true,
        };
        let mut wg = self.writer.lock().unwrap();
        let writer = wg
            .as_mut()
            .ok_or_else(|| io::Error::other("writer consumed"))?;
        loop {
            let next = {
                let mut inbox = self.inbox.lock().unwrap();
                let next_w = inbox.next_window;
                if let Some(s) = inbox.pending.remove(&next_w) {
                    inbox.next_window += 1;
                    Some(s)
                } else {
                    inbox.draining = false;
                    guard.armed = false;
                    None
                }
            };
            let Some(s) = next else { break };
            writer.push(s)?;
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
            rows: rows
                .into_iter()
                .map(|(source, rows)| SourceRows { source, rows })
                .collect(),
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

        // Writer budget estimator bounds.
        assert_eq!(
            estimate_index_merge_writer_bytes(512, 8 << 30),
            512 * (16 << 20)
        );
        assert_eq!(
            estimate_index_merge_writer_bytes(34, 851 << 20),
            34 * (16 << 20)
        );
        assert_eq!(
            estimate_index_merge_writer_bytes(240, 2 << 20),
            240 * (64 << 10)
        );
    }
}
