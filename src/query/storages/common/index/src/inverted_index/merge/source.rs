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

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::ops::Range;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use databend_storages_common_io::OperatorRangeReader;
use databend_storages_common_io::RangeReader;
use opendal::Operator;
use tantivy::Directory;
use tantivy::HasLen;
use tantivy::Index;
use tantivy::SegmentReader;
use tantivy::directory::CompositeFile;
use tantivy::directory::FileHandle;
use tantivy::directory::FileSlice;
use tantivy::directory::OwnedBytes;
use tantivy::directory::error::OpenReadError;
use tantivy::index::SegmentComponent;
use tantivy::schema::Field;
use tantivy::schema::FieldType;
use tantivy::schema::IndexRecordOption;
use tantivy::schema::Schema;
use tantivy::schema::Type;
use tantivy_common::json_path_writer::JSON_END_OF_PATH;

use super::invalid;
use super::stats::StreamReadCounts;
use super::streaming_file::STREAMING_CHUNK_SIZE;
use super::streaming_file::StreamingFileHandle;
use crate::inverted_index::bundle::InvertedIndexBundleFooter;
use crate::inverted_index::bundle::MANAGED_JSON_PATH;
use crate::inverted_index::bundle::META_JSON_PATH;
use crate::inverted_index::directory::FooterDirectory;
use crate::inverted_index::read_only_directory;

const STREAMED_EXTENSIONS: [&str; 2] = ["idx", "pos"];
pub const SOURCE_OPEN_TAIL_READ_SIZE: u64 = 4 * 1024 * 1024;
/// Marker included in source-schema mismatch errors so recluster can fall back to index rebuild
/// (e.g. after `ALTER TABLE ... RENAME COLUMN` preserved the index version on older bundles).
pub const INVERTED_INDEX_MERGE_SCHEMA_MISMATCH: &str = "RECLUSTER_INDEX_MERGE_SCHEMA_MISMATCH";

/// Bounds streaming ring-buffer chunk sizes across large source fan-ins (`2 kept chunks × up to
/// 2 streamed files` per source) to keep total ring memory `<= ~2 GiB` while preserving full
/// `4 MiB` chunks for waves up to `128` sources.
pub fn streaming_chunk_size(num_sources: usize) -> u64 {
    let budget: u64 = 2 * 1024 * 1024 * 1024;
    let per_stream = budget / (num_sources.max(1) as u64 * 4);
    let aligned = (per_stream / (256 * 1024)) * (256 * 1024);
    aligned.clamp(256 * 1024, STREAMING_CHUNK_SIZE)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamHead {
    pub path: PathBuf,
    pub object: String,
    pub range: Range<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeSource {
    pub location: String,
    pub bundle_size: u64,
    pub num_rows: u32,
}

#[derive(Clone)]
pub struct MergeSourceReader {
    pub directory: MergeSourceDirectory,
    pub index: Index,
    pub reader: SegmentReader,
    postings_composite: Option<Arc<CompositeFile>>,
    positions_composite: Option<Arc<CompositeFile>>,
}

impl MergeSourceReader {
    /// Opens the raw postings (skipping the 8-byte `total_num_tokens` prefix) and optional
    /// positions `FileSlice` for `field` so windows can read contiguous ranges directly without
    /// Tantivy `SegmentPostings` or thread-local pin maps.
    pub(super) fn field_slices(&self, field: Field) -> (Option<FileSlice>, Option<FileSlice>) {
        let postings = self
            .postings_composite
            .as_ref()
            .and_then(|c| c.open_read(field))
            .and_then(|s| (s.len() >= 8).then(|| s.slice_from(8)));
        let positions = self
            .positions_composite
            .as_ref()
            .and_then(|c| c.open_read(field));
        (postings, positions)
    }
}

pub fn merge_source_tail_range(bundle_size: u64) -> Range<u64> {
    bundle_size.saturating_sub(SOURCE_OPEN_TAIL_READ_SIZE)..bundle_size
}

pub fn open_merge_source(
    operator: Operator,
    source: &MergeSource,
    expected_schema: Option<&Schema>,
) -> tantivy::Result<MergeSourceReader> {
    open_merge_source_with_tail(operator, source, expected_schema, None, None)
}

pub fn open_merge_source_with_tail(
    operator: Operator,
    source: &MergeSource,
    expected_schema: Option<&Schema>,
    tail: Option<Vec<u8>>,
    chunk_size: Option<u64>,
) -> tantivy::Result<MergeSourceReader> {
    let directory = MergeSourceDirectory::open_with(
        operator,
        source.location.clone(),
        source.bundle_size,
        chunk_size.unwrap_or(STREAMING_CHUNK_SIZE),
        SOURCE_OPEN_TAIL_READ_SIZE,
        tail,
        true,
    )?;
    let index = directory.open_index()?;
    let searcher = index.reader()?.searcher();
    if searcher.segment_readers().len() != 1 {
        return Err(invalid(format!(
            "{} has {} segments, expected one",
            source.location,
            searcher.segment_readers().len()
        ))
        .into());
    }
    let reader = searcher.segment_reader(0).clone();
    if reader.has_deletes() {
        return Err(invalid("source index has deleted docs").into());
    }
    if reader.max_doc() != source.num_rows {
        return Err(invalid(format!(
            "{} has {} rows, expected {}",
            source.location,
            reader.max_doc(),
            source.num_rows
        ))
        .into());
    }
    let schema = index.schema();
    check_schema(&schema)?;
    if expected_schema.is_some_and(|expected| *expected != schema) {
        return Err(invalid(format!(
            "{INVERTED_INDEX_MERGE_SCHEMA_MISMATCH}: {} has a schema that differs from the current index definition",
            source.location
        ))
        .into());
    }

    let meta = index.searchable_segment_metas()?.remove(0);
    let dir = index.directory();
    let postings_composite = match dir.open_read(&meta.relative_path(SegmentComponent::Postings)) {
        Ok(file) => Some(Arc::new(CompositeFile::open(&file)?)),
        Err(OpenReadError::FileDoesNotExist(_)) => None,
        Err(err) => return Err(err.into()),
    };
    let positions_composite = match dir.open_read(&meta.relative_path(SegmentComponent::Positions))
    {
        Ok(file) => Some(Arc::new(CompositeFile::open(&file)?)),
        Err(OpenReadError::FileDoesNotExist(_)) => None,
        Err(err) => return Err(err.into()),
    };

    Ok(MergeSourceReader {
        directory,
        index,
        reader,
        postings_composite,
        positions_composite,
    })
}

pub fn check_schema(schema: &Schema) -> io::Result<()> {
    for (_, entry) in schema.fields() {
        if entry.is_stored() {
            return Err(invalid(format!("field {} is stored", entry.name())));
        }
        if entry.is_fast() && !matches!(entry.field_type(), FieldType::JsonObject(_)) {
            return Err(invalid(format!(
                "field {} is a non-JSON fast field",
                entry.name()
            )));
        }
        if !matches!(
            entry.field_type(),
            FieldType::Str(_) | FieldType::JsonObject(_)
        ) {
            return Err(invalid(format!(
                "field {} is neither text nor JSON",
                entry.name()
            )));
        }
    }
    Ok(())
}

#[derive(Clone)]
pub struct MergeSourceDirectory {
    inner: Arc<MergeSourceInner>,
}

struct MergeSourceInner {
    operator: Operator,
    location: String,
    footer: InvertedIndexBundleFooter,
    chunk_size: u64,
    handles: Mutex<HashMap<PathBuf, Arc<dyn FileHandle>>>,
    streams: Mutex<HashMap<PathBuf, Arc<StreamingFileHandle>>>,
}

impl fmt::Debug for MergeSourceDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MergeSourceDirectory")
            .field("location", &self.inner.location)
            .finish_non_exhaustive()
    }
}

impl MergeSourceDirectory {
    pub fn open(operator: Operator, location: String, bundle_size: u64) -> tantivy::Result<Self> {
        Self::open_with(
            operator,
            location,
            bundle_size,
            STREAMING_CHUNK_SIZE,
            SOURCE_OPEN_TAIL_READ_SIZE,
            None,
            false,
        )
    }

    fn open_with(
        operator: Operator,
        location: String,
        bundle_size: u64,
        chunk_size: u64,
        initial_tail: u64,
        fetched_tail: Option<Vec<u8>>,
        seed_streams: bool,
    ) -> tantivy::Result<Self> {
        let (footer, tail) = read_footer(
            &operator,
            &location,
            bundle_size,
            initial_tail,
            fetched_tail,
        )
        .map_err(|e| tantivy::TantivyError::IoError(Arc::new(e)))?;
        let handles = read_whole_files(&operator, &location, &footer, &tail)
            .map_err(|e| tantivy::TantivyError::IoError(Arc::new(e)))?;
        let directory = Self {
            inner: Arc::new(MergeSourceInner {
                operator,
                location,
                footer,
                chunk_size,
                handles: Mutex::new(handles),
                streams: Mutex::new(HashMap::new()),
            }),
        };
        if seed_streams {
            directory
                .seed_streams_from(&tail)
                .map_err(|e| tantivy::TantivyError::IoError(Arc::new(e)))?;
        }
        Ok(directory)
    }

    /// The reads of the streamed files of this source, for the merge logs.
    pub(super) fn stream_read_counts(&self) -> StreamReadCounts {
        let mut counts = StreamReadCounts::default();
        for stream in self.inner.streams.lock().unwrap().values() {
            counts += stream.read_counts();
        }
        counts
    }

    fn maybe_stream(&self, path: &Path) -> io::Result<Option<Arc<StreamingFileHandle>>> {
        self.get_file_handle(path)
            .map_err(|e| io::Error::other(e.to_string()))?;
        Ok(self.inner.streams.lock().unwrap().get(path).cloned())
    }

    fn stream(&self, path: &Path) -> io::Result<Arc<StreamingFileHandle>> {
        self.maybe_stream(path)?
            .ok_or_else(|| io::Error::other(format!("{} is not streamed", path.display())))
    }

    fn all_stream_heads(&self) -> io::Result<Vec<(Arc<StreamingFileHandle>, StreamHead)>> {
        let footer = &self.inner.footer;
        let mut heads = Vec::new();
        for path in footer
            .file_ranges
            .files
            .keys()
            .chain(footer.external_files.files.keys())
        {
            if !Self::is_streamed(path) {
                continue;
            }
            let Some((object, range)) = self.locate(path) else {
                continue;
            };
            let Some(stream) = self.maybe_stream(path)? else {
                continue;
            };
            let head = stream.head_range();
            if head.is_empty() {
                continue;
            }
            heads.push((stream, StreamHead {
                path: path.clone(),
                object,
                range: range.start + head.start..range.start + head.end,
            }));
        }
        Ok(heads)
    }

    fn seed_streams_from(&self, tail: &ObjectTail) -> io::Result<()> {
        for (stream, head) in self.all_stream_heads()? {
            if head.object == self.inner.location
                && let Some(bytes) = tail.slice(&head.range)
            {
                stream.seed(bytes.to_vec())?;
            }
        }
        Ok(())
    }

    pub fn stream_heads(&self) -> io::Result<Vec<StreamHead>> {
        Ok(self
            .all_stream_heads()?
            .into_iter()
            .filter_map(|(stream, head)| (!stream.is_started()).then_some(head))
            .collect())
    }

    pub fn seed_stream(&self, path: &Path, head: Vec<u8>) -> io::Result<()> {
        self.stream(path)?.seed(head)
    }

    pub(super) fn reset_streams(&self) {
        for stream in self.inner.streams.lock().unwrap().values() {
            stream.reset();
        }
    }

    pub fn total_bytes(&self) -> u64 {
        let footer = &self.inner.footer;
        let inline: u64 = footer
            .file_ranges
            .files
            .values()
            .map(|r| r.end.saturating_sub(r.start))
            .sum();
        let external: u64 = footer.external_files.files.values().map(|e| e.len).sum();
        inline.saturating_add(external)
    }

    pub fn open_index(&self) -> tantivy::Result<Index> {
        Index::open(FooterDirectory::new(
            self.clone(),
            self.inner.footer.clone(),
        ))
    }

    fn locate(&self, path: &Path) -> Option<(String, Range<u64>)> {
        let footer = &self.inner.footer;
        if let Some(range) = footer.file_ranges.get(path) {
            return Some((self.inner.location.clone(), range));
        }
        let external = footer.external_files.get(path)?;
        Some((
            format!("{}{}", self.inner.location, external.suffix),
            0..external.len,
        ))
    }

    fn is_streamed(path: &Path) -> bool {
        path.extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| STREAMED_EXTENSIONS.contains(&ext))
    }

    fn inline_file(&self, path: &Path) -> Option<OwnedBytes> {
        if path == Path::new(MANAGED_JSON_PATH) {
            return Some(OwnedBytes::new(self.inner.footer.managed_json.clone()));
        }
        if path == Path::new(META_JSON_PATH) {
            return Some(OwnedBytes::new(self.inner.footer.meta_json.clone()));
        }
        None
    }

    fn open_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let (object, range) = self
            .locate(path)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;
        let len = range.end - range.start;
        if Self::is_streamed(path) {
            let handle = Arc::new(StreamingFileHandle::new(
                self.inner.operator.clone(),
                object,
                path.to_path_buf(),
                range.start,
                len,
                self.inner.chunk_size,
            ));
            self.inner
                .streams
                .lock()
                .unwrap()
                .insert(path.to_path_buf(), handle.clone());
            return Ok(handle);
        }
        let bytes = read_range(&self.inner.operator, &object, range)
            .map_err(|e| OpenReadError::wrap_io_error(e, path.to_path_buf()))?;
        Ok(Arc::new(OwnedBytes::new(bytes)))
    }
}

struct ObjectTail {
    start: u64,
    bytes: Vec<u8>,
}

impl ObjectTail {
    fn slice(&self, range: &Range<u64>) -> Option<&[u8]> {
        if range.start < self.start || range.end > self.start + self.bytes.len() as u64 {
            return None;
        }
        let start = (range.start - self.start) as usize;
        Some(&self.bytes[start..start + (range.end - range.start) as usize])
    }
}

fn read_whole_files(
    operator: &Operator,
    location: &str,
    footer: &InvertedIndexBundleFooter,
    tail: &ObjectTail,
) -> io::Result<HashMap<PathBuf, Arc<dyn FileHandle>>> {
    let mut handles: HashMap<PathBuf, Arc<dyn FileHandle>> = HashMap::new();
    let mut missing: Vec<(&PathBuf, Range<u64>)> = Vec::new();
    let mut union: Option<Range<u64>> = None;
    for (path, range) in &footer.file_ranges.files {
        // Any inline file (including small `.idx`/`.pos` in bundles <= 4 MiB) already fully
        // fetched inside `tail` is retained directly in memory to avoid re-fetching from storage.
        if let Some(bytes) = tail.slice(range) {
            handles.insert(path.clone(), Arc::new(OwnedBytes::new(bytes.to_vec())));
            continue;
        }
        if MergeSourceDirectory::is_streamed(path) {
            continue;
        }
        union = Some(match union {
            None => range.clone(),
            Some(u) => u.start.min(range.start)..u.end.max(range.end),
        });
        missing.push((path, range.clone()));
    }
    if let Some(union) = union {
        let fetched = ObjectTail {
            start: union.start,
            bytes: read_range(operator, location, union)?,
        };
        for (path, range) in missing {
            let bytes = fetched.slice(&range).ok_or_else(|| {
                io::Error::other(format!("{} outside fetched range", path.display()))
            })?;
            handles.insert(path.clone(), Arc::new(OwnedBytes::new(bytes.to_vec())));
        }
    }
    Ok(handles)
}

impl Directory for MergeSourceDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        if let Some(bytes) = self.inline_file(path) {
            return Ok(Arc::new(bytes));
        }
        let mut handles = self.inner.handles.lock().unwrap();
        if let Some(handle) = handles.get(path) {
            return Ok(Arc::clone(handle));
        }
        let handle = self.open_handle(path)?;
        handles.insert(path.to_path_buf(), Arc::clone(&handle));
        Ok(handle)
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let handle = self.get_file_handle(path)?;
        handle
            .read_bytes(0..handle.len())
            .map(|b| b.as_slice().to_vec())
            .map_err(|e| OpenReadError::wrap_io_error(e, path.to_path_buf()))
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(self.inline_file(path).is_some() || self.inner.footer.file_len(path).is_some())
    }

    read_only_directory!();
}

/// Effective record option for a JSON field dictionary key (only `Type::Str` carries freqs/positions).
pub fn json_term_record_option(field_option: IndexRecordOption, key: &[u8]) -> IndexRecordOption {
    if !field_option.has_freq() {
        return field_option;
    }
    let Some(end_of_path) = key.iter().position(|&b| b == JSON_END_OF_PATH) else {
        return IndexRecordOption::Basic;
    };
    match key.get(end_of_path + 1).and_then(|&c| Type::from_code(c)) {
        Some(Type::Str) => field_option,
        _ => IndexRecordOption::Basic,
    }
}

fn read_range(operator: &Operator, object: &str, range: Range<u64>) -> io::Result<Vec<u8>> {
    if range.is_empty() {
        return Ok(Vec::new());
    }
    let mut reader = OperatorRangeReader::new(operator.clone(), object.to_string(), 1);
    let data = RangeReader::read(&mut reader, range.clone())
        .map_err(|e| io::Error::other(e.to_string()))?;
    if data.len() as u64 != range.end - range.start {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("{object} returned {} bytes for {range:?}", data.len()),
        ));
    }
    Ok(data.to_vec())
}

fn read_footer(
    operator: &Operator,
    location: &str,
    bundle_size: u64,
    initial_tail: u64,
    fetched_tail: Option<Vec<u8>>,
) -> io::Result<(InvertedIndexBundleFooter, ObjectTail)> {
    let tail_start = bundle_size.saturating_sub(initial_tail);
    let tail = match fetched_tail {
        Some(tail) if tail.len() as u64 == bundle_size - tail_start => tail,
        Some(tail) => {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "{location} tail has {} bytes, expected {}",
                    tail.len(),
                    bundle_size - tail_start
                ),
            ));
        }
        None => read_range(operator, location, tail_start..bundle_size)?,
    };
    let footer_start =
        InvertedIndexBundleFooter::footer_start_from_tail(&tail, bundle_size, tail_start)?;
    if footer_start >= tail_start {
        let footer =
            InvertedIndexBundleFooter::parse_footer_from_tail(&tail, bundle_size, tail_start)?;
        return Ok((footer, ObjectTail {
            start: tail_start,
            bytes: tail,
        }));
    }
    let tail = read_range(operator, location, footer_start..bundle_size)?;
    let footer =
        InvertedIndexBundleFooter::parse_footer_from_tail(&tail, bundle_size, footer_start)?;
    Ok((footer, ObjectTail {
        start: footer_start,
        bytes: tail,
    }))
}
