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

use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use databend_storages_common_io::OperatorRangeReader;
use databend_storages_common_io::RangeReader;
use opendal::Operator;
use tantivy::HasLen;
use tantivy::directory::FileHandle;
use tantivy::directory::OwnedBytes;

use super::window_pins;
use super::window_pins::PinnedRead;

/// Bytes fetched per step of the stream; the same size the sequential merge readers used.
pub const STREAMING_CHUNK_SIZE: u64 = 4 * 1024 * 1024;

/// Chunks in flight or arrived but unread, per stream.
const STREAMING_PREFETCH_DEPTH: usize = 2;

/// Fetched chunks kept behind the stream head. The windows in flight at once span a few hundred
/// kilobytes of one source, far less than a chunk, so two chunks serve every merger reading
/// the file; a read behind them is served on the side.
const STREAMING_KEPT_CHUNKS: usize = 2;

/// Read counters of one [`StreamingFileHandle`]; tests pin the access pattern with them.
#[derive(Debug, Default)]
pub struct StreamingReadStats {
    /// Chunks fetched from the stream.
    pub fetches: AtomicU64,
    /// Bytes fetched from the stream.
    pub fetched_bytes: AtomicU64,
    /// Reads behind the kept chunks, served by a one-off range request.
    pub behind_reads: AtomicU64,
    /// Largest number of bytes resident at once.
    pub peak_resident: AtomicU64,
    /// Time the reads waited for the lock of the file.
    pub lock_wait_nanos: AtomicU64,
    /// Time fetching chunks from the stream, outside the lock.
    pub fetch_nanos: AtomicU64,
    /// Time the reads waited for a chunk another read was fetching.
    pub fetch_wait_nanos: AtomicU64,
    /// Time of the reads behind the kept chunks.
    pub behind_nanos: AtomicU64,
    /// Reads spanning several chunks, copied; the others share the bytes of their chunk.
    pub spanning_reads: AtomicU64,
    /// Ranges pinned by term windows that were behind the kept chunks, each fetched by one
    /// request.
    pub pin_behind_reads: AtomicU64,
}

impl StreamingReadStats {
    pub fn fetches(&self) -> u64 {
        self.fetches.load(Ordering::Relaxed)
    }

    pub fn fetched_bytes(&self) -> u64 {
        self.fetched_bytes.load(Ordering::Relaxed)
    }

    pub fn behind_reads(&self) -> u64 {
        self.behind_reads.load(Ordering::Relaxed)
    }

    pub fn peak_resident(&self) -> u64 {
        self.peak_resident.load(Ordering::Relaxed)
    }

    pub fn lock_wait(&self) -> Duration {
        Duration::from_nanos(self.lock_wait_nanos.load(Ordering::Relaxed))
    }

    pub fn fetch_time(&self) -> Duration {
        Duration::from_nanos(self.fetch_nanos.load(Ordering::Relaxed))
    }

    pub fn fetch_wait(&self) -> Duration {
        Duration::from_nanos(self.fetch_wait_nanos.load(Ordering::Relaxed))
    }

    pub fn behind_time(&self) -> Duration {
        Duration::from_nanos(self.behind_nanos.load(Ordering::Relaxed))
    }

    pub fn spanning_reads(&self) -> u64 {
        self.spanning_reads.load(Ordering::Relaxed)
    }

    pub fn pin_behind_reads(&self) -> u64 {
        self.pin_behind_reads.load(Ordering::Relaxed)
    }

    fn add_time(counter: &AtomicU64, since: Instant) {
        counter.fetch_add(since.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }
}

struct Chunk {
    start: u64,
    data: OwnedBytes,
}

impl Chunk {
    fn end(&self) -> u64 {
        self.start + self.data.len() as u64
    }
}

struct Ring {
    reader: Option<OperatorRangeReader>,
    /// Logical offset the stream delivers next.
    stream_at: u64,
    chunks: VecDeque<Chunk>,
    /// Logical range hinted to the reader but not consumed yet.
    hinted: Option<Range<u64>>,
    resident: u64,
    /// A read is fetching the next chunk outside the lock, holding `reader`.
    fetching: bool,
}

/// Tantivy file handle over one logical file stored at `base..base + len` of an object, read
/// through one continuous stream and shared by the concurrent window mergers.
///
/// Term windows are processed in roughly increasing order, so their reads move forward through
/// the postings and positions files. The stream only ever advances: a read ahead of the head
/// fetches everything up to it, because the windows between the head and that read are in
/// flight and will ask for those bytes. The last [`STREAMING_KEPT_CHUNKS`] chunks stay resident;
/// a read behind them is served by a one-off range request and leaves the stream alone.
pub struct StreamingFileHandle {
    operator: Operator,
    object: String,
    path: PathBuf,
    base: u64,
    len: u64,
    chunk_size: u64,
    ring: Mutex<Ring>,
    /// Signalled when a fetch ends, for the reads waiting for its chunk.
    fetched: Condvar,
    stats: Arc<StreamingReadStats>,
}

impl fmt::Debug for StreamingFileHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter
            .debug_struct("StreamingFileHandle")
            .field("path", &self.path)
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl StreamingFileHandle {
    pub fn new(
        operator: Operator,
        object: String,
        path: PathBuf,
        base: u64,
        len: u64,
        chunk_size: u64,
    ) -> Self {
        Self {
            operator,
            object,
            path,
            base,
            len,
            chunk_size: chunk_size.max(1),
            ring: Mutex::new(Ring {
                reader: None,
                stream_at: 0,
                chunks: VecDeque::new(),
                hinted: None,
                resident: 0,
                fetching: false,
            }),
            fetched: Condvar::new(),
            stats: Arc::new(StreamingReadStats::default()),
        }
    }

    pub fn stats(&self) -> Arc<StreamingReadStats> {
        self.stats.clone()
    }

    /// The first chunk of the file, as the stream would fetch it.
    pub fn head_range(&self) -> Range<u64> {
        0..self.chunk_size.min(self.len)
    }

    /// Whether the file has been read, or seeded, already.
    pub fn is_started(&self) -> bool {
        let ring = self.ring.lock().unwrap();
        // A fetch in flight holds the reader.
        ring.fetching || ring.reader.is_some() || !ring.chunks.is_empty() || ring.stream_at != 0
    }

    /// Hands the file the bytes of [`Self::head_range`], fetched ahead, so that the first
    /// read does not wait for storage; the stream then opens behind them. A file that has
    /// already started keeps what it has.
    pub fn seed(&self, head: Vec<u8>) -> io::Result<()> {
        let range = self.head_range();
        if head.len() as u64 != range.end {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "{} head has {} bytes, expected {}",
                    self.path.display(),
                    head.len(),
                    range.end
                ),
            ));
        }
        let mut ring = self.lock();
        if range.is_empty()
            || ring.fetching
            || ring.reader.is_some()
            || !ring.chunks.is_empty()
            || ring.stream_at != 0
        {
            return Ok(());
        }
        self.stats
            .fetched_bytes
            .fetch_add(range.end, Ordering::Relaxed);
        ring.chunks.push_back(Chunk {
            start: 0,
            data: OwnedBytes::new(head),
        });
        ring.resident += range.end;
        ring.stream_at = range.end;
        self.stats
            .peak_resident
            .fetch_max(ring.resident, Ordering::Relaxed);
        Ok(())
    }

    fn physical(&self, logical: &Range<u64>) -> Range<u64> {
        self.base + logical.start..self.base + logical.end
    }

    fn open_stream(&self, ring: &mut Ring, at: u64) -> io::Result<()> {
        if let Some(hinted) = ring.hinted.take()
            && let Some(reader) = ring.reader.as_mut()
        {
            reader.discard(self.physical(&hinted));
        }
        ring.reader = Some(
            OperatorRangeReader::new_streaming(
                self.operator.clone(),
                self.object.clone(),
                self.physical(&(at..self.len)),
                STREAMING_PREFETCH_DEPTH,
            )
            .map_err(|error| io::Error::other(error.to_string()))?,
        );
        ring.stream_at = at;
        Ok(())
    }

    /// Takes the reader to fetch the next chunk of the stream outside the lock, marking the
    /// fetch in flight. Returns the reader and the logical range of the chunk.
    fn begin_fetch(&self, ring: &mut Ring) -> io::Result<(OperatorRangeReader, Range<u64>)> {
        let range = ring.stream_at..(ring.stream_at + self.chunk_size).min(self.len);
        if range.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "{} stream exhausted at {}",
                    self.path.display(),
                    range.start
                ),
            ));
        }
        if ring.reader.is_none() {
            self.open_stream(ring, range.start)?;
        }
        if let Some(hinted) = ring.hinted.take()
            && hinted != range
        {
            let reader = ring.reader.as_mut().expect("stream opened above");
            reader.discard(self.physical(&hinted));
        }
        let reader = ring.reader.take().expect("stream opened above");
        ring.fetching = true;
        Ok((reader, range))
    }

    /// Reads the chunk `range` of the stream; runs without the lock.
    fn read_chunk(
        &self,
        reader: &mut OperatorRangeReader,
        range: &Range<u64>,
    ) -> io::Result<Vec<u8>> {
        // Transport failures are retried below OpenDAL's reader; an error here is final.
        let data = RangeReader::read(reader, self.physical(range))
            .map_err(|error| io::Error::other(error.to_string()))?;
        if data.len() as u64 != range.end - range.start {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "{} returned {} bytes for {range:?}",
                    self.path.display(),
                    data.len()
                ),
            ));
        }
        // Detach from the backend buffer so residency tracks the bytes kept, not the
        // capacity the backend reserved.
        Ok(data.to_vec())
    }

    /// Hands the reader back, appends the fetched chunk and drops the oldest ones the read at
    /// `read_start` no longer needs, then wakes the reads waiting for the fetch.
    fn end_fetch(
        &self,
        ring: &mut Ring,
        reader: OperatorRangeReader,
        range: Range<u64>,
        fetched: io::Result<Vec<u8>>,
        read_start: u64,
    ) -> io::Result<()> {
        ring.reader = Some(reader);
        ring.fetching = false;
        self.fetched.notify_all();
        let data = fetched?;
        self.stats.fetches.fetch_add(1, Ordering::Relaxed);
        self.stats
            .fetched_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        ring.chunks.push_back(Chunk {
            start: range.start,
            data: OwnedBytes::new(data),
        });
        ring.resident += range.end - range.start;
        ring.stream_at = range.end;
        // Keep the chunks the current read spans even when it spans more than the quota.
        while ring.chunks.len() > STREAMING_KEPT_CHUNKS
            && ring
                .chunks
                .front()
                .is_some_and(|front| front.end() <= read_start)
        {
            let dropped = ring.chunks.pop_front().expect("front checked");
            ring.resident -= dropped.data.len() as u64;
        }
        self.stats
            .peak_resident
            .fetch_max(ring.resident, Ordering::Relaxed);

        let next = range.end..(range.end + self.chunk_size).min(self.len);
        if !next.is_empty() {
            let reader = ring.reader.as_mut().expect("stream open");
            if reader.prefetch(&[self.physical(&next)]) {
                ring.hinted = Some(next);
            }
        }
        Ok(())
    }

    /// Starts prefetching the next chunk non-blockingly once reads cross the midpoint of the
    /// last resident chunk (including a chunk seeded at open time, before a stream exists).
    fn maybe_prefetch_next(&self, ring: &mut Ring, read_end: u64) {
        if ring.fetching || ring.hinted.is_some() || ring.stream_at >= self.len {
            return;
        }
        let trigger = ring.stream_at.saturating_sub(self.chunk_size / 2);
        if read_end < trigger {
            return;
        }
        if ring.reader.is_none() && self.open_stream(ring, ring.stream_at).is_err() {
            return;
        }
        let next = ring.stream_at..(ring.stream_at + self.chunk_size).min(self.len);
        if !next.is_empty()
            && let Some(reader) = ring.reader.as_mut()
            && reader.prefetch(&[self.physical(&next)])
        {
            ring.hinted = Some(next);
        }
    }

    /// Locks the ring, counting the wait.
    fn lock(&self) -> MutexGuard<'_, Ring> {
        let since = Instant::now();
        let ring = self.ring.lock().unwrap();
        StreamingReadStats::add_time(&self.stats.lock_wait_nanos, since);
        ring
    }

    /// The bytes `start..end` of the kept chunks, which hold them: a share of one chunk, or a
    /// copy of the chunks a read spans.
    fn kept_bytes(&self, ring: &Ring, start: u64, end: u64) -> OwnedBytes {
        let first = ring
            .chunks
            .iter()
            .position(|chunk| chunk.end() > start)
            .expect("the kept chunks hold the read");
        let chunk = &ring.chunks[first];
        if end <= chunk.end() {
            return chunk
                .data
                .slice((start - chunk.start) as usize..(end - chunk.start) as usize);
        }
        self.stats.spanning_reads.fetch_add(1, Ordering::Relaxed);
        let mut bytes = Vec::with_capacity((end - start) as usize);
        for chunk in ring.chunks.iter().skip(first) {
            if chunk.start >= end {
                break;
            }
            let from = start.max(chunk.start) - chunk.start;
            let to = end.min(chunk.end()) - chunk.start;
            bytes.extend_from_slice(&chunk.data.as_slice()[from as usize..to as usize]);
        }
        debug_assert_eq!(bytes.len() as u64, end - start);
        OwnedBytes::new(bytes)
    }

    /// A read behind the kept chunks: one range request, the stream stays where it is.
    fn read_behind(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        self.stats.behind_reads.fetch_add(1, Ordering::Relaxed);
        let logical = range.start as u64..range.end as u64;
        let mut reader = OperatorRangeReader::new(self.operator.clone(), self.object.clone(), 1);
        let data = RangeReader::read(&mut reader, self.physical(&logical))
            .map_err(|error| io::Error::other(error.to_string()))?;
        if data.len() != range.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "{} returned {} bytes for {range:?}",
                    self.path.display(),
                    data.len()
                ),
            ));
        }
        Ok(OwnedBytes::new(data.to_vec()))
    }
}

impl HasLen for StreamingFileHandle {
    fn len(&self) -> usize {
        self.len as usize
    }
}

#[async_trait::async_trait]
impl FileHandle for StreamingFileHandle {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        let start = range.start as u64;
        let end = range.end as u64;
        if end > self.len || start > end {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("read {range:?} outside {} bytes", self.len),
            ));
        }
        if start == end {
            return Ok(OwnedBytes::empty());
        }

        // The term window merged on this thread may have pinned the range; see
        // `window_pins`.
        let handle = self as *const Self as usize;
        match window_pins::read(handle, &range) {
            PinnedRead::Hit(bytes) => Ok(bytes),
            PinnedRead::Capture => {
                let (bytes, behind) = self.read_stream(range.clone())?;
                if behind {
                    self.stats.pin_behind_reads.fetch_add(1, Ordering::Relaxed);
                }
                window_pins::pin(handle, range, &bytes);
                Ok(bytes)
            }
            PinnedRead::Miss | PinnedRead::Outside => {
                self.read_stream(range).map(|(bytes, _)| bytes)
            }
        }
    }
}

impl StreamingFileHandle {
    /// Reads `range` from the shared stream: from the kept chunks, by fetching ahead, or
    /// behind them by one range request, which the second value tells.
    fn read_stream(&self, range: Range<usize>) -> io::Result<(OwnedBytes, bool)> {
        let start = range.start as u64;
        let end = range.end as u64;
        let mut ring = self.lock();
        loop {
            let front_start = ring
                .chunks
                .front()
                .map_or(ring.stream_at, |chunk| chunk.start);
            if start < front_start {
                drop(ring);
                let since = Instant::now();
                let bytes = self.read_behind(range);
                StreamingReadStats::add_time(&self.stats.behind_nanos, since);
                return bytes.map(|bytes| (bytes, true));
            }
            if ring.chunks.back().map_or(ring.stream_at, Chunk::end) >= end {
                let bytes = self.kept_bytes(&ring, start, end);
                self.maybe_prefetch_next(&mut ring, end);
                return Ok((bytes, false));
            }
            // One read fetches at a time, outside the lock: the reads its chunks already
            // hold go on meanwhile, the ones past them wait for it.
            if ring.fetching {
                let since = Instant::now();
                ring = self.fetched.wait(ring).unwrap();
                StreamingReadStats::add_time(&self.stats.fetch_wait_nanos, since);
                continue;
            }
            let (mut reader, chunk) = self.begin_fetch(&mut ring)?;
            drop(ring);
            let since = Instant::now();
            let fetched = self.read_chunk(&mut reader, &chunk);
            StreamingReadStats::add_time(&self.stats.fetch_nanos, since);
            ring = self.lock();
            self.end_fetch(&mut ring, reader, chunk, fetched, start)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_base::runtime::GlobalIORuntime;
    use opendal::services::Memory;

    use super::*;
    use crate::init_test_runtime;

    fn pattern(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    fn handle(data: &[u8], base: usize, len: usize, chunk: u64) -> StreamingFileHandle {
        init_test_runtime();
        let operator = Operator::new(Memory::default()).unwrap().finish();
        let data = data.to_vec();
        let writer = operator.clone();
        GlobalIORuntime::instance()
            .block_on(async move { Ok(writer.write("object", data).await?) })
            .unwrap();
        StreamingFileHandle::new(
            operator,
            "object".to_string(),
            PathBuf::from("f.idx"),
            base as u64,
            len as u64,
            chunk,
        )
    }

    #[test]
    fn test_forward_reads_stream_in_chunks_and_keep_two() {
        let data = pattern(10_000);
        let handle = handle(&data, 100, 9_000, 1_000);
        let file = &data[100..9_100];
        for start in (0..9_000).step_by(700) {
            let end = (start + 700).min(9_000);
            assert_eq!(
                handle.read_bytes(start..end).unwrap().as_slice(),
                &file[start..end]
            );
            assert!(handle.ring.lock().unwrap().resident <= 2_000 + 700);
        }
        let stats = handle.stats();
        assert_eq!(stats.fetches(), 9);
        assert_eq!(stats.fetched_bytes(), 9_000);
        assert_eq!(stats.behind_reads(), 0);
        assert!(stats.peak_resident() <= 3_000);
        assert_eq!(handle.ring.lock().unwrap().chunks.len(), 2);
    }

    #[test]
    fn test_reads_ahead_span_and_behind_stay_correct() {
        let data = pattern(20_000);
        let handle = handle(&data, 0, 20_000, 1_024);
        // Spanning three chunks keeps all three until a later read moves on.
        assert_eq!(
            handle.read_bytes(900..2_100).unwrap().as_slice(),
            &data[900..2_100]
        );
        assert_eq!(handle.stats().fetches(), 3);
        assert_eq!(handle.ring.lock().unwrap().chunks.len(), 3);
        // Ahead of the head: the stream fetches the gap; only the last two chunks stay.
        assert_eq!(
            handle.read_bytes(6_000..6_010).unwrap().as_slice(),
            &data[6_000..6_010]
        );
        assert_eq!(handle.stats().fetches(), 6);
        assert_eq!(handle.ring.lock().unwrap().resident, 2 * 1_024);
        // Behind the kept chunks: a one-off request, the stream is untouched.
        assert_eq!(handle.read_bytes(10..20).unwrap().as_slice(), &data[10..20]);
        assert_eq!(handle.stats().behind_reads(), 1);
        assert_eq!(handle.stats().fetches(), 6);
        assert_eq!(
            handle.read_bytes(5_200..7_000).unwrap().as_slice(),
            &data[5_200..7_000]
        );
        assert_eq!(handle.stats().fetches(), 7);
        assert!(handle.read_bytes(19_990..20_001).is_err());
        assert!(handle.read_bytes(5..5).unwrap().is_empty());
    }

    #[test]
    fn test_reads_share_their_chunk_and_outlive_it() {
        let data = pattern(10_000);
        let handle = handle(&data, 0, 10_000, 1_000);
        // Within one chunk: a share of it, not a copy.
        let early = handle.read_bytes(100..400).unwrap();
        assert_eq!(handle.stats().spanning_reads(), 0);
        // Across chunks: a copy.
        assert_eq!(
            handle.read_bytes(900..1_100).unwrap().as_slice(),
            &data[900..1_100]
        );
        assert_eq!(handle.stats().spanning_reads(), 1);
        // Moving on drops the first chunk; the share read from it stays valid.
        assert_eq!(
            handle.read_bytes(5_000..5_010).unwrap().as_slice(),
            &data[5_000..5_010]
        );
        assert!(handle.ring.lock().unwrap().chunks.front().unwrap().start > 0);
        assert_eq!(early.as_slice(), &data[100..400]);
    }

    #[test]
    fn test_concurrent_reads_fetch_each_chunk_once() {
        let data = pattern(64_000);
        let handle = handle(&data, 0, 64_000, 1_000);
        // Readers moving forward together, each a few hundred bytes from the others, the way
        // the window mergers read a source.
        std::thread::scope(|scope| {
            for reader in 0..8usize {
                let handle = &handle;
                let data = &data;
                scope.spawn(move || {
                    let mut start = reader * 37;
                    while start < 63_000 {
                        let end = start + 90;
                        assert_eq!(
                            handle.read_bytes(start..end).unwrap().as_slice(),
                            &data[start..end]
                        );
                        start += 301;
                    }
                });
            }
        });
        let stats = handle.stats();
        // Every byte is fetched by the stream once, or read behind it on the side.
        assert_eq!(stats.fetches(), 64);
        assert_eq!(stats.fetched_bytes(), 64_000);
        let ring = handle.ring.lock().unwrap();
        assert!(!ring.fetching);
        assert!(ring.reader.is_some());
    }

    #[test]
    fn test_window_pins_behind_the_stream_take_one_request() {
        let data = pattern(10_000);
        let handle = handle(&data, 0, 10_000, 1_000);
        // Another window moved the stream on: the first chunks are gone.
        handle.read_bytes(8_000..8_100).unwrap();
        let pins = window_pins::WindowPinsGuard::install();
        let pinned = pins.capture(|| handle.read_bytes(100..900)).unwrap();
        assert_eq!(pinned.as_slice(), &data[100..900]);
        assert_eq!(handle.stats().behind_reads(), 1);
        assert_eq!(handle.stats().pin_behind_reads(), 1);
        // The reads of the window inside its pin go to neither the stream nor storage.
        for start in (100..900).step_by(80) {
            assert_eq!(
                handle.read_bytes(start..start + 80).unwrap().as_slice(),
                &data[start..start + 80]
            );
        }
        assert_eq!(handle.stats().behind_reads(), 1);
        let counts = pins.counts();
        assert_eq!((counts.pins, counts.hits, counts.misses), (1, 10, 0));
        // Outside the pin, the shared stream serves the read.
        assert_eq!(
            handle.read_bytes(8_050..8_090).unwrap().as_slice(),
            &data[8_050..8_090]
        );
        assert_eq!(pins.counts().misses, 1);
    }
}
