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

use super::invalid;
use super::source::MergeSourceReader;
use super::window::OutputSlice;
use super::window::get_varint;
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
            write_slice(&mut fs, &first, &check_interrupt)?;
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
                write_slice(&mut fs, &slice, &check_interrupt)?;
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

fn write_slice(
    fs: &mut FieldSerializer<'_>,
    slice: &OutputSlice,
    check_interrupt: &MergeInterruptCheck,
) -> tantivy::Result<()> {
    let (mut written, mut pos_buf) = (0usize, Vec::new());
    for term in &slice.terms {
        fs.new_term(slice.term_key(term), term.doc_freq, term.record_freq)?;
        let (mut cursor, mut dest_row) = (slice.term_postings_data(term), 0u32);
        for _ in 0..term.doc_freq {
            written += 1;
            if written & 4095 == 0 {
                check_interrupt()?;
            }
            dest_row += get_varint(&mut cursor)?;
            let tf = if term.record_freq {
                get_varint(&mut cursor)?
            } else {
                0
            };
            pos_buf.clear();
            if term.has_positions {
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
