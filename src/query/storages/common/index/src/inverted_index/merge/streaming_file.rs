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
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_storages_common_io::OperatorRangeReader;
use databend_storages_common_io::RangeReader;
use opendal::Operator;
use tantivy::HasLen;
use tantivy::directory::FileHandle;
use tantivy::directory::OwnedBytes;

use super::stats::StreamReadCounts;

pub const STREAMING_CHUNK_SIZE: u64 = 4 * 1024 * 1024;
const STREAMING_PREFETCH_DEPTH: usize = 2;
const STREAMING_KEPT_CHUNKS: usize = 2;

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
    stream_at: u64,
    chunks: VecDeque<Chunk>,
    hinted: Option<Range<u64>>,
    resident: u64,
    fetching: bool,
    aborted: bool,
}

struct FetchGuard<'a> {
    handle: &'a StreamingFileHandle,
    armed: bool,
}

impl Drop for FetchGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut r = self.handle.ring.lock().unwrap_or_else(|e| e.into_inner());
            r.fetching = false;
            r.aborted = true;
            self.handle.fetched.notify_all();
        }
    }
}

/// Forward-streaming Tantivy `FileHandle` over `base..base + len` of an object.
/// Keeps the last 2 chunks resident, proactively prefetches the next chunk at 50% of the tail,
/// and serves behind reads via a side range request without disturbing the forward stream.
pub struct StreamingFileHandle {
    operator: Operator,
    object: String,
    path: PathBuf,
    base: u64,
    len: u64,
    chunk_size: u64,
    ring: Mutex<Ring>,
    fetched: Condvar,
    fetches: AtomicU64,
    fetch_bytes: AtomicU64,
    behind_reads: AtomicU64,
    behind_bytes: AtomicU64,
}

impl fmt::Debug for StreamingFileHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamingFileHandle")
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
                aborted: false,
            }),
            fetched: Condvar::new(),
            fetches: AtomicU64::new(0),
            fetch_bytes: AtomicU64::new(0),
            behind_reads: AtomicU64::new(0),
            behind_bytes: AtomicU64::new(0),
        }
    }

    /// The chunks this stream fetched and the ranges read behind it, for the merge logs.
    pub(super) fn read_counts(&self) -> StreamReadCounts {
        StreamReadCounts {
            fetches: self.fetches.load(Ordering::Relaxed),
            fetch_bytes: self.fetch_bytes.load(Ordering::Relaxed),
            behind_reads: self.behind_reads.load(Ordering::Relaxed),
            behind_bytes: self.behind_bytes.load(Ordering::Relaxed),
        }
    }

    pub fn head_range(&self) -> Range<u64> {
        0..self.chunk_size.min(self.len)
    }

    pub fn is_started(&self) -> bool {
        let r = self.ring.lock().unwrap();
        r.fetching || r.reader.is_some() || !r.chunks.is_empty() || r.stream_at != 0
    }

    pub(super) fn reset(&self) {
        let mut r = self.ring.lock().unwrap();
        if let Some(h) = r.hinted.take()
            && let Some(reader) = r.reader.as_mut()
        {
            reader.discard(self.physical(&h));
        }
        r.reader = None;
        r.stream_at = 0;
        r.chunks.clear();
        r.resident = 0;
        r.aborted = false;
    }

    pub fn seed(&self, head: Vec<u8>) -> io::Result<()> {
        let range = self.head_range();
        if head.len() as u64 != range.end {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "{} head {} != {}",
                    self.path.display(),
                    head.len(),
                    range.end
                ),
            ));
        }
        let mut r = self.ring.lock().unwrap();
        if range.is_empty()
            || r.fetching
            || r.reader.is_some()
            || !r.chunks.is_empty()
            || r.stream_at != 0
        {
            return Ok(());
        }
        r.chunks.push_back(Chunk {
            start: 0,
            data: OwnedBytes::new(head),
        });
        r.resident += range.end;
        r.stream_at = range.end;
        Ok(())
    }

    fn physical(&self, logical: &Range<u64>) -> Range<u64> {
        self.base + logical.start..self.base + logical.end
    }

    fn open_stream(&self, r: &mut Ring, at: u64) -> io::Result<()> {
        if let Some(h) = r.hinted.take()
            && let Some(reader) = r.reader.as_mut()
        {
            reader.discard(self.physical(&h));
        }
        r.reader = Some(
            OperatorRangeReader::new_streaming(
                self.operator.clone(),
                self.object.clone(),
                self.physical(&(at..self.len)),
                STREAMING_PREFETCH_DEPTH,
            )
            .map_err(|e| io::Error::other(e.to_string()))?,
        );
        r.stream_at = at;
        Ok(())
    }

    fn begin_fetch(&self, r: &mut Ring) -> io::Result<(OperatorRangeReader, Range<u64>)> {
        let range = r.stream_at..(r.stream_at + self.chunk_size).min(self.len);
        if range.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "stream exhausted",
            ));
        }
        if r.reader.is_none() {
            self.open_stream(r, range.start)?;
        }
        if let Some(h) = r.hinted.take()
            && h != range
        {
            r.reader.as_mut().unwrap().discard(self.physical(&h));
        }
        r.fetching = true;
        Ok((r.reader.take().unwrap(), range))
    }

    fn read_chunk(
        &self,
        reader: &mut OperatorRangeReader,
        range: &Range<u64>,
    ) -> io::Result<Vec<u8>> {
        let data = RangeReader::read(reader, self.physical(range))
            .map_err(|e| io::Error::other(e.to_string()))?;
        if data.len() as u64 != range.end - range.start {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "short streaming chunk",
            ));
        }
        Ok(data.to_vec())
    }

    fn end_fetch(
        &self,
        r: &mut Ring,
        range: Range<u64>,
        fetched: io::Result<Vec<u8>>,
        read_start: u64,
    ) -> io::Result<()> {
        let data = fetched?;
        self.fetches.fetch_add(1, Ordering::Relaxed);
        self.fetch_bytes
            .fetch_add(range.end - range.start, Ordering::Relaxed);
        r.chunks.push_back(Chunk {
            start: range.start,
            data: OwnedBytes::new(data),
        });
        r.resident += range.end - range.start;
        r.stream_at = range.end;
        while r.chunks.len() > STREAMING_KEPT_CHUNKS
            && r.chunks.front().is_some_and(|c| c.end() <= read_start)
        {
            r.resident -= r.chunks.pop_front().unwrap().data.len() as u64;
        }
        let next = range.end..(range.end + self.chunk_size).min(self.len);
        if !next.is_empty() && r.reader.as_mut().unwrap().prefetch(&[self.physical(&next)]) {
            r.hinted = Some(next);
        }
        Ok(())
    }

    fn maybe_prefetch_next(&self, r: &mut Ring, read_end: u64) {
        if r.fetching || r.hinted.is_some() || r.stream_at >= self.len {
            return;
        }
        if read_end < r.stream_at.saturating_sub(self.chunk_size / 2) {
            return;
        }
        if r.reader.is_none() && self.open_stream(r, r.stream_at).is_err() {
            return;
        }
        let next = r.stream_at..(r.stream_at + self.chunk_size).min(self.len);
        if !next.is_empty()
            && r.reader
                .as_mut()
                .is_some_and(|rd| rd.prefetch(&[self.physical(&next)]))
        {
            r.hinted = Some(next);
        }
    }

    fn kept_bytes(&self, r: &Ring, start: u64, end: u64) -> OwnedBytes {
        let first = r.chunks.iter().position(|c| c.end() > start).unwrap();
        let chunk = &r.chunks[first];
        if end <= chunk.end() {
            return chunk
                .data
                .slice((start - chunk.start) as usize..(end - chunk.start) as usize);
        }
        let mut bytes = Vec::with_capacity((end - start) as usize);
        for c in r.chunks.iter().skip(first) {
            if c.start >= end {
                break;
            }
            let (from, to) = (
                (start.max(c.start) - c.start) as usize,
                (end.min(c.end()) - c.start) as usize,
            );
            bytes.extend_from_slice(&c.data.as_slice()[from..to]);
        }
        OwnedBytes::new(bytes)
    }

    fn read_behind(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        self.behind_reads.fetch_add(1, Ordering::Relaxed);
        self.behind_bytes
            .fetch_add(range.len() as u64, Ordering::Relaxed);
        let mut reader = OperatorRangeReader::new(self.operator.clone(), self.object.clone(), 1);
        let data = RangeReader::read(
            &mut reader,
            self.physical(&(range.start as u64..range.end as u64)),
        )
        .map_err(|e| io::Error::other(e.to_string()))?;
        if data.len() != range.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "short behind read",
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
        let (start, end) = (range.start as u64, range.end as u64);
        if end > self.len || start > end {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "read outside file bounds",
            ));
        }
        if start == end {
            return Ok(OwnedBytes::empty());
        }
        let mut r = self.ring.lock().unwrap();
        loop {
            if r.aborted {
                return Err(io::Error::other(
                    "streaming reader aborted after fetch panic",
                ));
            }
            let front = r.chunks.front().map_or(r.stream_at, |c| c.start);
            if start < front {
                drop(r);
                return self.read_behind(range);
            }
            if r.chunks.back().map_or(r.stream_at, Chunk::end) >= end {
                let bytes = self.kept_bytes(&r, start, end);
                self.maybe_prefetch_next(&mut r, end);
                return Ok(bytes);
            }
            if r.fetching {
                r = self.fetched.wait(r).unwrap();
                continue;
            }
            let (mut reader, chunk) = self.begin_fetch(&mut r)?;
            let mut guard = FetchGuard {
                handle: self,
                armed: true,
            };
            drop(r);
            let fetched = self.read_chunk(&mut reader, &chunk);
            r = self.ring.lock().unwrap();
            r.reader = Some(reader);
            r.fetching = false;
            self.fetched.notify_all();
            guard.armed = false;
            self.end_fetch(&mut r, chunk, fetched, start)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_base::runtime::GlobalIORuntime;
    use opendal::services::Memory;

    use super::*;
    use crate::init_test_runtime;

    fn make_handle(data: &[u8], base: usize, len: usize, chunk: u64) -> StreamingFileHandle {
        init_test_runtime();
        let op = Operator::new(Memory::default()).unwrap().finish();
        let (w, owned) = (op.clone(), data.to_vec());
        GlobalIORuntime::instance()
            .block_on(async move { Ok(w.write("obj", owned).await?) })
            .unwrap();
        StreamingFileHandle::new(
            op,
            "obj".into(),
            PathBuf::from("f.idx"),
            base as u64,
            len as u64,
            chunk,
        )
    }

    #[test]
    fn test_forward_spanning_behind_and_concurrent_reads() {
        let data: Vec<u8> = (0..20_000).map(|i| (i % 251) as u8).collect();
        let h = make_handle(&data, 100, 19_000, 1_000);
        let file = &data[100..19_100];
        for start in (0..9_000).step_by(700) {
            let end = (start + 700).min(9_000);
            assert_eq!(
                h.read_bytes(start..end).unwrap().as_slice(),
                &file[start..end]
            );
            assert!(h.ring.lock().unwrap().resident <= 2_700);
        }
        assert_eq!(h.fetches.load(Ordering::Relaxed), 9);
        assert_eq!(h.behind_reads.load(Ordering::Relaxed), 0);
        assert_eq!(
            h.read_bytes(14_000..14_010).unwrap().as_slice(),
            &file[14_000..14_010]
        );
        assert_eq!(h.read_bytes(10..20).unwrap().as_slice(), &file[10..20]);
        assert_eq!(h.behind_reads.load(Ordering::Relaxed), 1);
        assert!(h.read_bytes(18_990..19_001).is_err());

        let data2: Vec<u8> = (0..32_000).map(|i| (i % 251) as u8).collect();
        let h2 = make_handle(&data2, 0, 32_000, 1_000);
        std::thread::scope(|scope| {
            for r in 0..8usize {
                let (h2, d2) = (&h2, &data2);
                scope.spawn(move || {
                    let mut s = r * 37;
                    while s < 31_000 {
                        assert_eq!(h2.read_bytes(s..s + 90).unwrap().as_slice(), &d2[s..s + 90]);
                        s += 301;
                    }
                });
            }
        });
        assert_eq!(h2.fetches.load(Ordering::Relaxed), 32);
    }

    #[test]
    fn test_fetch_unwind_releases_waiters() {
        use std::sync::Arc;
        use std::sync::Barrier;

        use databend_common_base::runtime::Thread;

        let data: Vec<u8> = (0..4_096).map(|i| (i % 251) as u8).collect();
        let h = Arc::new(make_handle(&data, 0, 4_096, 1_000));
        let entered_fetch = Arc::new(Barrier::new(2));
        let waiter_ready = Arc::new(Barrier::new(2));

        let (hf, ef, wr) = (h.clone(), entered_fetch.clone(), waiter_ready.clone());
        let fetcher = Thread::spawn(move || {
            let mut r = hf.ring.lock().unwrap();
            let (_reader, _chunk) = hf.begin_fetch(&mut r).unwrap();
            let _guard = FetchGuard {
                handle: &hf,
                armed: true,
            };
            drop(r);
            ef.wait();
            wr.wait();
            panic!("simulated OOM during streaming read_chunk");
        });

        entered_fetch.wait();
        let hw = h.clone();
        let waiter = Thread::spawn(move || hw.read_bytes(0..64));
        // Wait until the waiter enters `read_bytes` and parks on `fetched`.
        std::thread::sleep(std::time::Duration::from_millis(20));
        waiter_ready.wait();

        assert!(fetcher.join().is_err());
        let res = waiter.join().expect("waiter should wake instead of hang");
        assert!(res.is_err());
        assert!(h.read_bytes(0..64).is_err());
    }
}
