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

//! Writing one output segment incrementally from ordered window slices via a hand-polled future.

use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::io::Write;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use databend_storages_common_io::BLOCKING_WRITE_MAX_CHUNKS;
use databend_storages_common_io::BlockingWrite;
use databend_storages_common_io::create_blocking_write;
use opendal::Operator;
use tantivy::Directory;
use tantivy::Index;
use tantivy::IndexMeta;
use tantivy::IndexSettings;
use tantivy::Segment;
use tantivy::columnar::RowAddr;
use tantivy::directory::OwnedBytes;
use tantivy::directory::TerminatingWrite;
use tantivy::fieldnorm::FieldNormReader;
use tantivy::fieldnorm::FieldNormReaders;
use tantivy::fieldnorm::FieldNormsSerializer;
use tantivy::index::SegmentComponent;
use tantivy::postings::FieldSerializer;
use tantivy::postings::InvertedIndexSerializer;
use tantivy::schema::Field;
use tantivy::schema::Schema;
use tantivy::schema::TantivyDocument;
use tantivy::store::StoreWriter;

use super::fast_postings::DirectPostingsDecoder;
use super::invalid;
use super::source::MergeSourceReader;
use super::window::DirectTermSource;
use super::window::DirectTermSpec;
use super::window::OutputSlice;
use super::window::SliceTermKind;
use super::window::get_varint;
use super::window::read_term_bytes;
use super::window::read_term_postings;
use crate::RowMapping;
use crate::inverted_index::bundle::META_JSON_PATH;
use crate::inverted_index::bundle_builder::BundleSizes;
use crate::inverted_index::bundle_builder::InvertedIndexBundleBuilder;
use crate::inverted_index::output_directory::InvertedIndexOutputDirectory;

pub type MergeInterruptCheck = Arc<dyn Fn() -> io::Result<()> + Send + Sync>;

pub(super) struct OutputWriteContext {
    pub operator: Operator,
    pub location: String,
    pub schema: Schema,
    pub settings: IndexSettings,
    pub stream_threshold: usize,
    pub sources: Vec<MergeSourceReader>,
    pub mapping: Arc<RowMapping>,
    pub output: usize,
    pub fast_fields: OwnedBytes,
    pub direct_stripe_bytes: usize,
    pub check_interrupt: MergeInterruptCheck,
}

#[derive(Default)]
struct SliceQueue {
    items: VecDeque<OutputSlice>,
    closed: bool,
}

struct NextSlice<'a>(&'a Mutex<SliceQueue>);

impl Future for NextSlice<'_> {
    type Output = Option<OutputSlice>;

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        let mut q = self.0.lock().unwrap();
        match q.items.pop_front() {
            Some(slice) => Poll::Ready(Some(slice)),
            None if q.closed => Poll::Ready(None),
            None => Poll::Pending,
        }
    }
}

/// Incrementally builds one output inverted index bundle from slices in window order.
pub(super) struct OutputWriter {
    queue: Arc<Mutex<SliceQueue>>,
    future: Pin<Box<dyn Future<Output = tantivy::Result<BundleSizes>> + Send>>,
    result: Option<tantivy::Result<BundleSizes>>,
}

impl OutputWriter {
    pub(super) fn new(context: OutputWriteContext) -> Self {
        let queue = Arc::new(Mutex::new(SliceQueue::default()));
        let future = Box::pin(write_output(context, queue.clone()));
        Self {
            queue,
            future,
            result: None,
        }
    }

    pub(super) fn push(&mut self, slice: OutputSlice) -> tantivy::Result<()> {
        if self.result.is_none() {
            self.queue.lock().unwrap().items.push_back(slice);
            let mut cx = Context::from_waker(Waker::noop());
            if let Poll::Ready(res) = self.future.as_mut().poll(&mut cx) {
                self.result = Some(res);
            }
        }
        match self.result.as_mut() {
            Some(slot @ Err(_)) => {
                std::mem::replace(slot, Err(io::Error::other("output writer failed").into()))
                    .map(|_| ())
            }
            _ => Ok(()),
        }
    }

    pub(super) fn finish(mut self) -> tantivy::Result<BundleSizes> {
        if let Some(res) = self.result.take() {
            return res;
        }
        self.queue.lock().unwrap().closed = true;
        let mut cx = Context::from_waker(Waker::noop());
        match self.future.as_mut().poll(&mut cx) {
            Poll::Ready(res) => res,
            Poll::Pending => Err(io::Error::other("output writer pending after close").into()),
        }
    }
}

async fn write_output(
    ctx: OutputWriteContext,
    queue: Arc<Mutex<SliceQueue>>,
) -> tantivy::Result<BundleSizes> {
    let OutputWriteContext {
        operator,
        location,
        schema,
        settings,
        stream_threshold,
        sources,
        mapping,
        output,
        fast_fields,
        direct_stripe_bytes,
        check_interrupt,
    } = ctx;
    check_interrupt()?;
    let directory = InvertedIndexOutputDirectory::with_stream_threshold(
        operator.clone(),
        location.clone(),
        stream_threshold,
    );
    let index = Index::create(directory.clone(), schema.clone(), settings.clone())?;
    let mut segment = index.new_segment();
    let num_rows = mapping.output_rows(output);
    let mut origins = Vec::with_capacity(num_rows as usize);
    for l in mapping.output_lineage(output) {
        for row in l.rows.clone() {
            origins.push(RowAddr {
                segment_ord: l.source,
                row_id: row,
            });
        }
    }
    write_fieldnorms(&mut segment, &schema, &sources, &origins, &check_interrupt)?;
    drop(origins);
    let fieldnorm_readers =
        FieldNormReaders::open(segment.open_read(SegmentComponent::FieldNorms)?)?;

    {
        let mut serializer = InvertedIndexSerializer::open(&mut segment)?;
        let (mut prev_field, mut carried, mut closed) = (None, None, false);
        while !closed {
            let first = match carried.take() {
                Some(s) => s,
                None => match NextSlice(&queue).await {
                    Some(s) => s,
                    None => break,
                },
            };
            check_interrupt()?;
            let field = first.field;
            if prev_field.is_some_and(|p| p >= field) {
                return Err(invalid("output slices out of field order").into());
            }
            prev_field = Some(field);
            let total_tokens = total_num_tokens(&sources, &mapping, output, field)?;
            let mut fs =
                serializer.new_field(field, total_tokens, fieldnorm_readers.get_field(field)?)?;
            write_slice(
                &mut fs,
                &first,
                &sources,
                &mapping,
                output,
                direct_stripe_bytes,
                &check_interrupt,
            )?;
            drop(first);
            loop {
                let Some(slice) = NextSlice(&queue).await else {
                    closed = true;
                    break;
                };
                if slice.field != field {
                    carried = Some(slice);
                    break;
                }
                check_interrupt()?;
                write_slice(
                    &mut fs,
                    &slice,
                    &sources,
                    &mapping,
                    output,
                    direct_stripe_bytes,
                    &check_interrupt,
                )?;
                drop(slice);
            }
            fs.close()?;
        }
        serializer.close()?;
    }

    check_interrupt()?;
    let mut write = segment.open_write(SegmentComponent::FastFields)?;
    write.write_all(fast_fields.as_slice())?;
    write.terminate()?;
    drop(fast_fields);

    check_interrupt()?;
    let empty = TantivyDocument::default();
    let mut store = StoreWriter::new(
        segment.open_write(SegmentComponent::Store)?,
        settings.docstore_compression,
        settings.docstore_blocksize,
        false,
    )?;
    for row in 0..num_rows {
        if row % 4096 == 0 {
            check_interrupt()?;
        }
        store.store(&empty, &schema)?;
    }
    store.close()?;

    let seg = segment.clone().with_max_doc(num_rows);
    let meta = IndexMeta {
        index_settings: index.settings().clone(),
        segments: vec![seg.meta().clone()],
        schema,
        opstamp: 0,
        payload: None,
    };
    index.directory().sync_directory()?;
    index
        .directory()
        .atomic_write(Path::new(META_JSON_PATH), &serde_json::to_vec(&meta)?)?;
    check_interrupt()?;

    let external_files = directory.external_files();
    let builder = InvertedIndexBundleBuilder::try_create(directory, index, external_files)?;
    let mut sink = create_blocking_write(operator, location, BLOCKING_WRITE_MAX_CHUNKS);
    let sizes = builder.write_to(&mut sink)?;
    sink.close().map_err(|e| io::Error::other(e.to_string()))?;
    Ok(sizes)
}

#[allow(clippy::too_many_arguments)]
fn write_slice(
    fs: &mut FieldSerializer<'_>,
    slice: &OutputSlice,
    sources: &[MergeSourceReader],
    mapping: &RowMapping,
    output: usize,
    direct_stripe_bytes: usize,
    check_interrupt: &MergeInterruptCheck,
) -> tantivy::Result<()> {
    let (mut written, mut pos_buf) = (0usize, Vec::new());
    for term in &slice.terms {
        match &term.kind {
            SliceTermKind::Buffered {
                data,
                doc_freq,
                record_freq,
                has_positions,
            } => {
                fs.new_term(slice.term_key(term), *doc_freq, *record_freq)?;
                let (mut cursor, mut dest_row) = (slice.slice_postings_data(data), 0u32);
                for _ in 0..*doc_freq {
                    written += 1;
                    if written & 4095 == 0 {
                        check_interrupt()?;
                    }
                    dest_row += get_varint(&mut cursor)?;
                    let tf = if *record_freq {
                        get_varint(&mut cursor)?
                    } else {
                        0
                    };
                    pos_buf.clear();
                    if *has_positions {
                        let count = get_varint(&mut cursor)? as usize;
                        pos_buf.reserve(count);
                        for _ in 0..count {
                            pos_buf.push(get_varint(&mut cursor)?);
                        }
                    }
                    fs.write_doc(dest_row, tf, &pos_buf);
                }
                fs.close_term()?;
            }
            SliceTermKind::Direct(spec) => {
                write_direct_term(
                    fs,
                    slice.field,
                    slice.term_key(term),
                    spec,
                    sources,
                    mapping,
                    output,
                    direct_stripe_bytes,
                    check_interrupt,
                )?;
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct DirectDoc {
    dest_row: u32,
    term_freq: u32,
    pos_start: usize,
    pos_end: usize,
}

/// Streams one oversized term directly into `fs` for a single `output` in memory-bounded
/// destination-row stripes (with adaptive halving under skewed row distributions).
#[allow(clippy::too_many_arguments)]
fn write_direct_term(
    fs: &mut FieldSerializer<'_>,
    field: Field,
    key: &[u8],
    spec: &DirectTermSpec,
    sources: &[MergeSourceReader],
    mapping: &RowMapping,
    output: usize,
    stripe_budget: usize,
    check_interrupt: &MergeInterruptCheck,
) -> tantivy::Result<()> {
    let active: Vec<&DirectTermSource> = spec
        .sources
        .iter()
        .filter(|ds| mapping.rows_in(ds.source, output) > 0)
        .collect();
    if active.is_empty() {
        return Ok(());
    }
    let output_u32 = output as u32;
    let stripe_budget = stripe_budget.max(64);
    let mut decoder = DirectPostingsDecoder::new();
    let mut visited = 0usize;

    // Pass 1: postings-only scan (zero position decoding) for exact `doc_freq` and row bounds.
    let (mut doc_freq, mut total_pos) = (0u32, 0u64);
    let (mut min_row, mut max_row) = (u32::MAX, 0u32);
    for ds in &active {
        let owned;
        let postings = match &ds.raw {
            Some((p, _)) => p.as_slice(),
            None => {
                owned = read_term_postings(&sources[ds.source], field, ds.term_info)?;
                owned.as_slice()
            }
        };
        decoder.decode_each(
            postings,
            &[],
            ds.term_info.doc_freq,
            spec.field_option,
            spec.record_freq,
            false,
            |doc, tf, _| {
                visited += 1;
                if visited & 4095 == 0 {
                    check_interrupt()?;
                }
                let (dest_ord, dest_row) = mapping.destination(ds.source, doc);
                if dest_ord == output_u32 {
                    doc_freq += 1;
                    if spec.has_positions {
                        total_pos = total_pos.saturating_add(u64::from(tf));
                    }
                    min_row = min_row.min(dest_row);
                    max_row = max_row.max(dest_row);
                }
                Ok(())
            },
        )?;
    }
    if doc_freq == 0 {
        return Ok(());
    }

    fs.new_term(key, doc_freq, spec.record_freq)?;

    let avg_pos = if spec.has_positions {
        total_pos.div_ceil(u64::from(doc_freq))
    } else {
        0
    };
    let avg_bytes =
        (std::mem::size_of::<DirectDoc>() as u64).saturating_add(avg_pos.saturating_mul(4));
    let target_docs = (stripe_budget as u64 / avg_bytes.max(1)).max(1);
    let row_span = u64::from(max_row - min_row) + 1;
    let mut stripe_len =
        (row_span.saturating_mul(target_docs) / u64::from(doc_freq)).clamp(1, row_span);
    let limit_row = u64::from(max_row) + 1;
    let mut stripe_start = u64::from(min_row);
    let mut pending: Vec<DirectDoc> = Vec::new();
    let mut pending_positions: Vec<u32> = Vec::new();

    while stripe_start < limit_row {
        let mut stripe_end = (stripe_start + stripe_len).min(limit_row);
        let mut sorted;
        let emitted_bytes;
        loop {
            pending.clear();
            pending_positions.clear();
            sorted = true;
            let (mut last_row, mut stripe_bytes, mut exceeded) = (0u32, 0usize, false);

            for ds in &active {
                let need_pos = spec.has_positions && ds.term_info.positions_len() > 0;
                let owned_pair;
                let (postings, positions) = match &ds.raw {
                    Some((p, pos)) => (p.as_slice(), pos.as_deref().unwrap_or(&[])),
                    None => {
                        owned_pair =
                            read_term_bytes(&sources[ds.source], field, ds.term_info, need_pos)?;
                        (
                            owned_pair.0.as_slice(),
                            owned_pair.1.as_deref().unwrap_or(&[]),
                        )
                    }
                };
                let dec_res = decoder.decode_each(
                    postings,
                    positions,
                    ds.term_info.doc_freq,
                    spec.field_option,
                    spec.record_freq,
                    spec.has_positions,
                    |doc, tf, pos_dec| {
                        visited += 1;
                        if visited & 4095 == 0 {
                            check_interrupt()?;
                        }
                        let (dest_ord, dest_row) = mapping.destination(ds.source, doc);
                        let row_u64 = u64::from(dest_row);
                        if dest_ord != output_u32 || row_u64 < stripe_start || row_u64 >= stripe_end
                        {
                            if spec.has_positions {
                                pos_dec.skip_next(tf as usize)?;
                            }
                            return Ok(());
                        }
                        let doc_bytes = std::mem::size_of::<DirectDoc>().saturating_add(
                            if spec.has_positions {
                                (tf as usize).saturating_mul(std::mem::size_of::<u32>())
                            } else {
                                0
                            },
                        );
                        if !pending.is_empty()
                            && stripe_bytes.saturating_add(doc_bytes)
                                > stripe_budget.saturating_mul(2)
                            && stripe_end - stripe_start > 1
                        {
                            exceeded = true;
                            return Err(io::Error::new(
                                io::ErrorKind::Interrupted,
                                "direct stripe overflow",
                            ));
                        }
                        stripe_bytes = stripe_bytes.saturating_add(doc_bytes);
                        if !pending.is_empty() && dest_row < last_row {
                            sorted = false;
                        }
                        last_row = dest_row;
                        let pos_start = pending_positions.len();
                        if spec.has_positions {
                            pos_dec.append_next(tf as usize, &mut pending_positions)?;
                        }
                        let pos_end = pending_positions.len();
                        pending.push(DirectDoc {
                            dest_row,
                            term_freq: tf,
                            pos_start,
                            pos_end,
                        });
                        Ok(())
                    },
                );
                if let Err(err) = dec_res {
                    if exceeded {
                        break;
                    }
                    return Err(err.into());
                }
            }
            if exceeded {
                stripe_len = ((stripe_end - stripe_start) / 2).max(1);
                stripe_end = stripe_start + stripe_len;
                continue;
            }
            emitted_bytes = stripe_bytes;
            break;
        }

        if !sorted {
            pending.sort_unstable_by_key(|d| d.dest_row);
        }
        for doc in &pending {
            let pos = if spec.has_positions {
                &pending_positions[doc.pos_start..doc.pos_end]
            } else {
                &[]
            };
            fs.write_doc(doc.dest_row, doc.term_freq, pos);
        }
        if pending.capacity() > 65_536 {
            pending.clear();
            pending.shrink_to(65_536);
        }
        if pending_positions.capacity() > 65_536 {
            pending_positions.clear();
            pending_positions.shrink_to(65_536);
        }
        if emitted_bytes < stripe_budget / 2 && stripe_len < row_span {
            stripe_len = stripe_len.saturating_mul(2).min(row_span);
        }
        stripe_start = stripe_end;
    }

    fs.close_term()?;
    Ok(())
}

fn write_fieldnorms(
    segment: &mut Segment,
    schema: &Schema,
    sources: &[MergeSourceReader],
    origins: &[RowAddr],
    check_interrupt: &MergeInterruptCheck,
) -> tantivy::Result<()> {
    let mut serializer =
        FieldNormsSerializer::from_write(segment.open_write(SegmentComponent::FieldNorms)?)?;
    let mut data = vec![0u8; origins.len()];
    for (field, entry) in schema.fields() {
        if !entry.is_indexed() || !entry.has_fieldnorms() {
            continue;
        }
        let readers: Vec<FieldNormReader> = sources
            .iter()
            .map(|s| {
                s.reader
                    .fieldnorms_readers()
                    .get_field(field)?
                    .ok_or_else(|| invalid(format!("source lacks fieldnorms for {field:?}")).into())
            })
            .collect::<tantivy::Result<_>>()?;
        for (dest_row, origin) in origins.iter().enumerate() {
            if dest_row % 4096 == 0 {
                check_interrupt()?;
            }
            data[dest_row] = readers[origin.segment_ord as usize].fieldnorm_id(origin.row_id);
        }
        serializer.serialize_field(field, &data)?;
    }
    serializer.close()?;
    Ok(())
}

fn total_num_tokens(
    sources: &[MergeSourceReader],
    mapping: &RowMapping,
    output: usize,
    field: Field,
) -> tantivy::Result<u64> {
    let mut total = 0u64;
    let mut partial: Vec<Option<FieldNormReader>> = vec![None; sources.len()];
    let mut has_partial = false;
    for (s, source) in sources.iter().enumerate() {
        let rows = mapping.rows_in(s, output);
        if rows == 0 {
            continue;
        }
        let src_total = source.reader.inverted_index(field)?.total_num_tokens();
        if mapping.fully_in(s, output) {
            total += src_total;
            continue;
        }
        match source.reader.fieldnorms_readers().get_field(field)? {
            Some(fn_reader) => {
                partial[s] = Some(fn_reader);
                has_partial = true;
            }
            None => {
                total += (src_total as f64 * (rows as f64 / mapping.source_rows(s) as f64)) as u64
            }
        }
    }
    if has_partial {
        for l in mapping.output_lineage(output) {
            if let Some(fn_reader) = &partial[l.source as usize] {
                for row in l.rows.clone() {
                    total += u64::from(FieldNormReader::id_to_fieldnorm(
                        fn_reader.fieldnorm_id(row),
                    ));
                }
            }
        }
    }
    Ok(total)
}
