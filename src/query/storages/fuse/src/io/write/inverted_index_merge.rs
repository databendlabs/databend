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

use std::collections::BTreeMap;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;
use std::time::Instant;

use databend_common_base::runtime::MemorySnapshot;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_generate_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_write_nums;
use databend_storages_common_index::FieldCostTable;
use databend_storages_common_index::INVERTED_INDEX_FILE_FORMAT_VERSION;
use databend_storages_common_index::MergeInterruptCheck;
use databend_storages_common_index::MergeSource;
use databend_storages_common_index::MergeSourceReader;
use databend_storages_common_index::OutputFastFields;
use databend_storages_common_index::OutputSlice;
use databend_storages_common_index::OutputWriteContext;
use databend_storages_common_index::OutputWriter;
use databend_storages_common_index::RowMapping;
use databend_storages_common_index::StreamHead;
use databend_storages_common_index::StreamingTotals;
use databend_storages_common_index::TermWindow;
use databend_storages_common_index::checkpoint_bytes_for;
use databend_storages_common_index::merge_window_with_stats;
use databend_storages_common_index::open_merge_source_with_tail;
use databend_storages_common_index::plan_index_windows;
use databend_storages_common_index::scan_source_costs;
use databend_storages_common_table_meta::meta::BlockMeta;
use opendal::Buffer;
use tantivy::IndexSettings;
use tantivy::schema::Field;
use tantivy::schema::Schema;

use super::block_index::BlockIndexMergeContext;
use super::block_index::BlockIndexMergeSource;
use super::block_index::BlockIndexMergeWriter;
use super::block_index::BlockIndexMerged;
use super::block_index::BlockIndexMerger;
use super::block_index::BlockIndexOpenedSource;
use super::block_index::BlockIndexSlice;
use super::block_index::WrittenInvertedIndex;
use super::inverted_index_writer::InvertedIndexBuilder;
use super::inverted_index_writer::create_index_schema;

/// The bundle of `builder`'s index in `input`, if it has a mergeable one.
pub(super) fn merge_source(
    builder: &InvertedIndexBuilder,
    input: &BlockIndexMergeSource<'_>,
) -> Option<MergeSource> {
    for meta in input.indexes {
        if meta.index_name == builder.name
            && meta.index_version == builder.version
            && meta.location.1 == INVERTED_INDEX_FILE_FORMAT_VERSION
            && meta.size > 0
        {
            return Some(MergeSource {
                location: meta.location.0.clone(),
                bundle_size: meta.size,
                num_rows: input.num_rows,
            });
        }
    }
    None
}

/// The bundles of `builder`'s index in every source, if each source has a mergeable one.
pub(super) fn merge_sources(
    builder: &InvertedIndexBuilder,
    inputs: &[BlockIndexMergeSource<'_>],
) -> Option<Vec<MergeSource>> {
    if inputs.is_empty() {
        return None;
    }
    let mut sources = Vec::with_capacity(inputs.len());
    for input in inputs {
        sources.push(merge_source(builder, input)?);
    }
    Some(sources)
}

/// One source of an inverted index merge whose postings and positions are not started: its
/// reader, and where the first chunk of every stream is that the tail did not hold.
struct OpeningSource {
    reader: MergeSourceReader,
    heads: Vec<StreamHead>,
}

/// One source of an inverted index merge: its reader, and the cost of its terms by field,
/// which the windows are cut from.
struct OpenedSource {
    reader: MergeSourceReader,
    costs: BTreeMap<Field, FieldCostTable>,
}

/// Merge of one inverted index: a partition is a [`TermWindow`], a slice an [`OutputSlice`].
pub(super) struct InvertedIndexMerger {
    name: String,
    version: String,
    schema: Schema,
    settings: IndexSettings,
    context: BlockIndexMergeContext,
    check_interrupt: MergeInterruptCheck,
    sources: Vec<MergeSourceReader>,
    windows: Vec<TermWindow>,
    created: Instant,
    /// The fast fields of the outputs, merged ahead of their writers.
    fast_fields: OnceLock<Arc<OutputFastFields>>,
    stats: WindowStats,
}

/// Where the time of reading the partitions went, summed over the threads that read them.
#[derive(Default)]
struct WindowStats {
    setup_nanos: AtomicU64,
    postings_nanos: AtomicU64,
    postings_open_nanos: AtomicU64,
    positions_nanos: AtomicU64,
    term_merge_nanos: AtomicU64,
    distribute_nanos: AtomicU64,
    total_nanos: AtomicU64,
    terms: AtomicU64,
    docs: AtomicU64,
    posting_lists: AtomicU64,
    postings_bytes: AtomicU64,
    positions_bytes: AtomicU64,
    positions_count: AtomicU64,
    sources_active: AtomicU64,
    pin_nanos: AtomicU64,
    pins: AtomicU64,
    pinned_bytes: AtomicU64,
    pin_hits: AtomicU64,
    pin_misses: AtomicU64,
}

impl WindowStats {
    fn add(counter: &AtomicU64, duration: Duration) {
        counter.fetch_add(duration.as_nanos() as u64, Ordering::Relaxed);
    }

    fn duration(counter: &AtomicU64) -> Duration {
        Duration::from_nanos(counter.load(Ordering::Relaxed))
    }
}

impl InvertedIndexMerger {
    /// Opens one source. `tail` is the range `merge_source_tail_range` names, fetched ahead.
    ///
    /// A window merger walks the sources one after another, and the first read of a source's
    /// postings or positions waits for storage. Starting every stream here, while the sources
    /// open side by side, keeps the first windows from fetching them one at a time.
    pub(super) fn open_source(
        builder: &InvertedIndexBuilder,
        input: &BlockIndexMergeSource<'_>,
        tail: Option<Buffer>,
        context: &BlockIndexMergeContext,
    ) -> Result<BlockIndexOpenedSource> {
        let Some(source) = merge_source(builder, input) else {
            return Err(ErrorCode::Internal(format!(
                "inverted index {} cannot be merged from this source",
                builder.name
            )));
        };
        context.abort_checker.try_check_aborting()?;
        let (schema, _) = create_index_schema(Arc::new(builder.schema.clone()), &builder.options)?;
        let tail = tail.map(|tail| tail.to_vec());
        let reader =
            open_merge_source_with_tail(context.operator.clone(), &source, Some(&schema), tail)
                .map_err(|error| {
                    ErrorCode::StorageOther(format!(
                        "open inverted index source {} failed: {error}",
                        source.location
                    ))
                })?;
        let heads = reader
            .directory
            .stream_heads()
            .map_err(|error| ErrorCode::StorageOther(error.to_string()))?;
        Ok(BlockIndexOpenedSource::new(OpeningSource { reader, heads }))
    }

    /// The first chunk of the streams of a source that are not started.
    pub(super) fn source_warmup(
        opening: &BlockIndexOpenedSource,
    ) -> Result<Vec<(String, Range<u64>)>> {
        let opening: &OpeningSource = opening.downcast_ref()?;
        let mut ranges = Vec::with_capacity(opening.heads.len());
        for head in &opening.heads {
            ranges.push((head.object.clone(), head.range.clone()));
        }
        Ok(ranges)
    }

    /// Starts the streams of a source with their first chunks and scans the cost of its
    /// terms.
    pub(super) fn finish_source(
        builder: &InvertedIndexBuilder,
        opening: BlockIndexOpenedSource,
        warmup: Vec<Buffer>,
        context: &BlockIndexMergeContext,
    ) -> Result<BlockIndexOpenedSource> {
        let OpeningSource { reader, heads } = opening.downcast()?;
        if warmup.len() != heads.len() {
            return Err(ErrorCode::Internal(format!(
                "inverted index {} source got {} of {} stream heads",
                builder.name,
                warmup.len(),
                heads.len()
            )));
        }
        for (head, bytes) in heads.iter().zip(warmup) {
            reader
                .directory
                .seed_stream(&head.path, bytes.to_vec())
                .map_err(|error| ErrorCode::StorageOther(error.to_string()))?;
        }
        context.abort_checker.try_check_aborting()?;
        let (schema, _) = create_index_schema(Arc::new(builder.schema.clone()), &builder.options)?;
        let checkpoint_bytes = checkpoint_bytes_for(context.partition_bytes);
        let costs = scan_source_costs(&reader, &schema, checkpoint_bytes)
            .map_err(|error| ErrorCode::StorageOther(error.to_string()))?;
        Ok(BlockIndexOpenedSource::new(OpenedSource { reader, costs }))
    }

    /// Cuts the term space of the opened sources, in source order, into windows.
    pub(super) fn try_create(
        builder: &InvertedIndexBuilder,
        opened: Vec<BlockIndexOpenedSource>,
        context: &BlockIndexMergeContext,
    ) -> Result<Arc<dyn BlockIndexMerger>> {
        if opened.is_empty() {
            return Err(ErrorCode::Internal(format!(
                "inverted index {} has no source to merge",
                builder.name
            )));
        }
        let (schema, _) = create_index_schema(Arc::new(builder.schema.clone()), &builder.options)?;
        let abort_checker = context.abort_checker.clone();
        let check_interrupt: MergeInterruptCheck = Arc::new(move || -> io::Result<()> {
            match abort_checker.try_check_aborting() {
                Ok(()) => Ok(()),
                Err(error) => Err(io::Error::other(error.to_string())),
            }
        });

        let start = Instant::now();
        let mut readers = Vec::with_capacity(opened.len());
        let mut tables = Vec::with_capacity(opened.len());
        for source in opened {
            let source: OpenedSource = source.downcast()?;
            readers.push(source.reader);
            tables.push(source.costs);
        }
        let windows = plan_index_windows(&schema, &tables, context.partition_bytes, 0, 0);
        let settings = readers[0].index.settings().clone();
        log::info!(
            "inverted index merge of {} cut {} partitions over {} sources in {:?}",
            builder.name,
            windows.len(),
            readers.len(),
            start.elapsed()
        );
        Ok(Arc::new(Self {
            name: builder.name.clone(),
            version: builder.version.clone(),
            schema,
            settings,
            context: context.clone(),
            check_interrupt,
            sources: readers,
            windows,
            created: Instant::now(),
            fast_fields: OnceLock::new(),
            stats: WindowStats::default(),
        }))
    }

    fn fast_fields(&self, mapping: &RowMapping) -> Arc<OutputFastFields> {
        self.fast_fields
            .get_or_init(|| Arc::new(OutputFastFields::new(mapping.num_outputs())))
            .clone()
    }
}

impl Drop for InvertedIndexMerger {
    /// The merger goes away with its last partition, so this is where the read counters of
    /// its source streams are complete.
    fn drop(&mut self) {
        let mut streams = StreamingTotals::default();
        for source in &self.sources {
            streams.merge(&source.directory.streaming_totals());
        }
        let stats = &self.stats;
        let total = WindowStats::duration(&stats.total_nanos);
        let setup = WindowStats::duration(&stats.setup_nanos);
        let postings = WindowStats::duration(&stats.postings_nanos);
        let postings_open = WindowStats::duration(&stats.postings_open_nanos);
        let positions = WindowStats::duration(&stats.positions_nanos);
        let term_merge = WindowStats::duration(&stats.term_merge_nanos);
        let distribute = WindowStats::duration(&stats.distribute_nanos);
        let count = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        log::info!(
            "inverted index merge of {} read its partitions in {:?}: sources={}, partitions={}, \
             terms={}, docs={}, read={total:?}, read_setup={setup:?}, read_postings={postings:?}, \
             read_distribute={distribute:?}, read_term_merge={:?}, \
             read_postings_open={postings_open:?}, read_positions={positions:?}, \
             read_postings_docs={:?}, read_term_advance={term_merge:?}, \
             posting_lists={}, postings_bytes={}, positions_bytes={}, positions={}, \
             window_sources_active={}, window_pin={:?}, window_pins={}, \
             window_pinned_bytes={}, window_pin_hits={}, window_pin_misses={}, \
             window_pin_behind_reads={}, \
             stream_fetches={}, stream_fetched_bytes={}, reads_behind_stream={}, \
             stream_resident_peak_bytes={}, stream_lock_wait={:?}, stream_fetch={:?}, \
             stream_fetch_wait={:?}, stream_behind={:?}, stream_spanning_reads={}, \
             memory_mib=[{}]",
            self.name,
            self.created.elapsed(),
            self.sources.len(),
            self.windows.len(),
            stats.terms.load(Ordering::Relaxed),
            stats.docs.load(Ordering::Relaxed),
            total.saturating_sub(setup + postings + distribute),
            postings.saturating_sub(postings_open + positions),
            count(&stats.posting_lists),
            count(&stats.postings_bytes),
            count(&stats.positions_bytes),
            count(&stats.positions_count),
            count(&stats.sources_active),
            WindowStats::duration(&stats.pin_nanos),
            count(&stats.pins),
            count(&stats.pinned_bytes),
            count(&stats.pin_hits),
            count(&stats.pin_misses),
            streams.pin_behind_reads,
            streams.fetches,
            streams.fetched_bytes,
            streams.behind_reads,
            streams.peak_resident,
            streams.lock_wait,
            streams.fetch_time,
            streams.fetch_wait,
            streams.behind_time,
            streams.spanning_reads,
            MemorySnapshot::current()
        );
    }
}

impl BlockIndexMerger for InvertedIndexMerger {
    fn num_partitions(&self) -> usize {
        self.windows.len()
    }

    fn partition(&self, mapping: &RowMapping, partition: usize) -> Result<Vec<BlockIndexSlice>> {
        let Some(window) = self.windows.get(partition) else {
            return Err(ErrorCode::Internal(format!(
                "inverted index {} has no partition {partition}",
                self.name
            )));
        };
        let (slices, window_stats) = merge_window_with_stats(
            &self.sources,
            mapping,
            window,
            self.check_interrupt.as_ref(),
        )
        .map_err(|error| {
            ErrorCode::StorageOther(format!(
                "read partition {partition} of inverted index {} failed: {error}",
                self.name
            ))
        })?;
        let stats = &self.stats;
        WindowStats::add(&stats.setup_nanos, window_stats.setup);
        WindowStats::add(&stats.postings_nanos, window_stats.postings);
        WindowStats::add(&stats.postings_open_nanos, window_stats.postings_open);
        WindowStats::add(&stats.positions_nanos, window_stats.positions);
        WindowStats::add(&stats.term_merge_nanos, window_stats.term_merge);
        WindowStats::add(&stats.pin_nanos, window_stats.pin);
        WindowStats::add(&stats.distribute_nanos, window_stats.distribute);
        WindowStats::add(&stats.total_nanos, window_stats.total);
        stats.terms.fetch_add(window_stats.terms, Ordering::Relaxed);
        stats.docs.fetch_add(window_stats.docs, Ordering::Relaxed);
        for (counter, value) in [
            (&stats.posting_lists, window_stats.posting_lists),
            (&stats.postings_bytes, window_stats.postings_bytes),
            (&stats.positions_bytes, window_stats.positions_bytes),
            (&stats.positions_count, window_stats.positions_count),
            (&stats.sources_active, window_stats.sources_active),
            (&stats.pins, window_stats.pins.pins),
            (&stats.pinned_bytes, window_stats.pins.pinned_bytes),
            (&stats.pin_hits, window_stats.pins.hits),
            (&stats.pin_misses, window_stats.pins.misses),
        ] {
            counter.fetch_add(value, Ordering::Relaxed);
        }
        let mut result = Vec::with_capacity(slices.len());
        for slice in slices {
            result.push(BlockIndexSlice::new(
                slice.output,
                slice.memory_size(),
                slice,
            ));
        }
        Ok(result)
    }

    fn prepares_outputs(&self) -> bool {
        true
    }

    fn prepare_output(&self, mapping: &RowMapping, output: usize) -> Result<()> {
        self.context.abort_checker.try_check_aborting()?;
        self.fast_fields(mapping)
            .prepare(&self.sources, mapping, output)
            .map_err(|error| {
                ErrorCode::StorageOther(format!(
                    "merge fast fields of output {output} of inverted index {} failed: {error}",
                    self.name
                ))
            })
    }

    fn merge_writer(
        &self,
        mapping: Arc<RowMapping>,
        output: usize,
    ) -> Result<Box<dyn BlockIndexMergeWriter>> {
        let location = self
            .context
            .locations
            .gen_inverted_index_v2_location(&self.version, self.context.table_meta_timestamps);
        let fast_fields = self.fast_fields(&mapping);
        let mut context = OutputWriteContext::new(
            self.context.operator.clone(),
            location.clone(),
            self.schema.clone(),
            self.settings.clone(),
            self.sources.clone(),
            mapping,
            output,
            self.check_interrupt.clone(),
        );
        context.fast_fields = Some(fast_fields);
        let writer = OutputWriter::new(context);
        Ok(Box::new(InvertedIndexMergeWriter {
            name: self.name.clone(),
            version: self.version.clone(),
            location,
            writer,
            started: Instant::now(),
        }))
    }
}

/// One output of one inverted index while its slices arrive.
struct InvertedIndexMergeWriter {
    name: String,
    version: String,
    location: String,
    writer: OutputWriter,
    started: Instant,
}

impl InvertedIndexMergeWriter {
    fn write_error(&self, error: impl std::fmt::Display) -> ErrorCode {
        ErrorCode::StorageOther(format!(
            "write merged inverted index {} to {} failed: {error}",
            self.name, self.location
        ))
    }
}

impl BlockIndexMergeWriter for InvertedIndexMergeWriter {
    fn append(&mut self, slice: BlockIndexSlice) -> Result<()> {
        let slice: OutputSlice = slice.downcast()?;
        self.writer.push(slice);
        if let Poll::Ready(Err(error)) = self.writer.poll() {
            return Err(self.write_error(error));
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<Box<dyn BlockIndexMerged>> {
        self.writer.close();
        match self.writer.poll() {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(error)) => return Err(self.write_error(error)),
            Poll::Pending => {
                return Err(ErrorCode::Internal(
                    "merged inverted index writer did not finish after close",
                ));
            }
        }
        let sizes = match self.writer.into_result() {
            Ok(sizes) => sizes,
            Err(error) => {
                return Err(ErrorCode::StorageOther(format!(
                    "write merged inverted index {} to {} failed: {error}",
                    self.name, self.location
                )));
            }
        };
        let Some(total_size) = sizes.bundle.checked_add(sizes.siblings) else {
            return Err(ErrorCode::Internal("inverted index total size overflow"));
        };
        let elapsed_ms = self.started.elapsed().as_millis() as u64;
        metrics_inc_block_inverted_index_generate_milliseconds(elapsed_ms);
        metrics_inc_block_inverted_index_write_milliseconds(elapsed_ms);
        metrics_inc_block_inverted_index_write_nums(1);
        metrics_inc_block_inverted_index_write_bytes(total_size);
        Ok(Box::new(WrittenInvertedIndex {
            index_name: self.name,
            index_version: self.version,
            location: (self.location, INVERTED_INDEX_FILE_FORMAT_VERSION),
            bundle_size: sizes.bundle,
            total_size,
        }))
    }
}

impl BlockIndexMerged for WrittenInvertedIndex {
    fn apply(self: Box<Self>, block: &mut BlockMeta) -> Result<()> {
        apply_written(block, *self)
    }
}

/// Records a merged inverted index in the output's block metadata.
fn apply_written(block: &mut BlockMeta, written: WrittenInvertedIndex) -> Result<()> {
    let metas = block.inverted_index_metas.get_or_insert_with(Vec::new);
    for meta in metas.iter() {
        if meta.index_name == written.index_name {
            return Err(ErrorCode::Internal("duplicate merged inverted index"));
        }
    }
    let current_size = block.inverted_index_size.unwrap_or(0);
    let Some(total_size) = current_size.checked_add(written.total_size) else {
        return Err(ErrorCode::Internal("inverted index size overflow"));
    };
    block.inverted_index_size = Some(total_size);
    metas.push(written.to_block_index_meta());
    metas.sort_unstable_by(|a, b| a.index_name.cmp(&b.index_name));
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use databend_common_expression::DataField;
    use databend_common_expression::DataSchema;
    use databend_common_expression::types::DataType;
    use databend_storages_common_table_meta::meta::BlockIndexMeta;

    use super::*;
    use crate::io::block_index::BlockIndexSpec;

    #[test]
    fn test_inverted_spec_merge_admission() -> Result<()> {
        let builder = InvertedIndexBuilder {
            name: "text_idx".into(),
            version: "v1".into(),
            schema: DataSchema::new(vec![DataField::new("content", DataType::String)]),
            options: BTreeMap::new(),
            user_dictionary: None,
        };
        let spec: Box<dyn BlockIndexSpec> = Box::new(builder.into_write_spec());
        assert_eq!(spec.index_name(), Some("text_idx"));
        assert!(!spec.can_merge(&[])?);
        let mut metas = vec![BlockIndexMeta {
            index_name: "text_idx".into(),
            index_version: "v1".into(),
            location: ("source.index".into(), INVERTED_INDEX_FILE_FORMAT_VERSION),
            size: 128,
        }];
        let can_merge = |metas: &[BlockIndexMeta]| {
            spec.can_merge(&[
                BlockIndexMergeSource {
                    num_rows: 10,
                    indexes: metas,
                },
                BlockIndexMergeSource {
                    num_rows: 20,
                    indexes: metas,
                },
            ])
        };
        assert!(can_merge(&metas)?);
        assert!(!can_merge(&[])?);
        metas[0].index_version = "old".into();
        assert!(!can_merge(&metas)?);
        metas[0].index_version = "v1".into();
        metas[0].location.1 = INVERTED_INDEX_FILE_FORMAT_VERSION + 1;
        assert!(!can_merge(&metas)?);
        metas[0].location.1 = INVERTED_INDEX_FILE_FORMAT_VERSION;
        metas[0].size = 0;
        assert!(!can_merge(&metas)?);
        Ok(())
    }
}
