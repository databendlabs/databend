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

//! Blocking OpenDAL writes: callers produce bytes on a blocking thread while an
//! upload worker on the global I/O runtime streams them to storage.

use std::io;

use bytes::Bytes;
use bytes::BytesMut;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
pub use databend_storages_common_blocks::BlockingWrite;
use opendal::Buffer;
use opendal::Operator;

/// Smallest chunk handed to OpenDAL. It is the multipart minimum of S3, GCS and OBS, so on
/// those services a write of whole chunks becomes one part instead of being coalesced.
pub const BLOCKING_WRITE_CHUNK_SIZE: usize = 5 * 1024 * 1024;
/// Chunks queued ahead of one upload worker, about 128 MiB of default-size chunks. A slow upload
/// rarely stalls the producer, and the worker uploads queued chunks together: every write to
/// object storage pays a round trip.
pub const BLOCKING_WRITE_MAX_CHUNKS: usize = 128 * 1024 * 1024 / BLOCKING_WRITE_CHUNK_SIZE;
/// Most bytes the upload worker merges into one write. A write is one part, sent within one
/// storage IO timeout and resent whole on a retry, so it stays well below the queue.
pub const BLOCKING_WRITE_MAX_MERGED_BYTES: usize = 32 * 1024 * 1024;

/// Chunk size for `operator`: the default, raised to the service's multipart minimum when that
/// is larger. Read from static capability metadata; no request is made.
pub fn blocking_write_chunk_size(operator: &Operator) -> usize {
    let capability = operator.info().full_capability();
    match capability.write_multi_min_size {
        Some(min_size) => BLOCKING_WRITE_CHUNK_SIZE.max(min_size),
        None => BLOCKING_WRITE_CHUNK_SIZE,
    }
}

/// Worst-case bytes retained by one blocking writer: the current producer
/// buffer, the bounded channel, and one chunk owned by the upload worker.
pub fn blocking_write_retained_bytes(operator: &Operator, max_chunks: usize) -> usize {
    blocking_write_chunk_size(operator).saturating_mul(max_chunks.max(1).saturating_add(2))
}

enum UploadCommand {
    Data(Bytes),
    Finish,
}

/// Create an OpenDAL-backed blocking writer. The upload worker starts on the first non-empty write;
/// closing an otherwise unused writer starts it only long enough to commit the empty file.
pub fn create_blocking_write(
    operator: Operator,
    path: String,
    max_chunks: usize,
) -> OpenDalBlockingWrite {
    OpenDalBlockingWrite::create(operator, path, max_chunks)
}

struct PendingWorker {
    operator: Operator,
    path: String,
    max_chunks: usize,
}

struct ActiveWorker {
    command_tx: async_channel::Sender<UploadCommand>,
    done_rx: async_channel::Receiver<Result<()>>,
}

impl ActiveWorker {
    fn send(&self, command: UploadCommand) -> io::Result<()> {
        self.command_tx
            .send_blocking(command)
            .map_err(|_| io::ErrorKind::BrokenPipe.into())
    }
}

enum UploadWorkerState {
    Unopened(PendingWorker),
    Open(ActiveWorker),
    Closed,
}

/// An OpenDAL-backed blocking writer that starts its upload worker on the first non-empty write.
pub struct OpenDalBlockingWrite {
    chunk_size: usize,
    current: Option<BytesMut>,
    bytes_written: u64,
    state: UploadWorkerState,
}

impl OpenDalBlockingWrite {
    fn create(operator: Operator, path: String, max_chunks: usize) -> Self {
        let chunk_size = blocking_write_chunk_size(&operator);
        Self {
            chunk_size,
            current: Some(BytesMut::with_capacity(chunk_size)),
            bytes_written: 0,
            state: UploadWorkerState::Unopened(PendingWorker {
                operator,
                path,
                max_chunks,
            }),
        }
    }

    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    fn init_upload_worker(&mut self) -> io::Result<()> {
        let pending = match std::mem::replace(&mut self.state, UploadWorkerState::Closed) {
            UploadWorkerState::Unopened(pending) => pending,
            state @ UploadWorkerState::Open(_) => {
                self.state = state;
                return Ok(());
            }
            UploadWorkerState::Closed => {
                return Err(io::Error::from(io::ErrorKind::BrokenPipe));
            }
        };
        self.state = UploadWorkerState::Open(start_upload_worker(pending));
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        let worker = match std::mem::replace(&mut self.state, UploadWorkerState::Closed) {
            UploadWorkerState::Unopened(pending) => start_upload_worker(pending),
            UploadWorkerState::Open(worker) => worker,
            UploadWorkerState::Closed => {
                return Err(ErrorCode::Internal(
                    "OpenDAL blocking writer is already closed",
                ));
            }
        };

        if let Some(buf) = self.current.take()
            && !buf.is_empty()
        {
            worker.send(UploadCommand::Data(buf.freeze()))?;
        }
        worker.send(UploadCommand::Finish)?;
        worker.command_tx.close();
        match worker.done_rx.recv_blocking() {
            Ok(result) => result,
            Err(_) => Err(upload_task_gone()),
        }
    }

    fn send_current(&mut self, buf: BytesMut) -> io::Result<()> {
        self.init_upload_worker()?;
        let UploadWorkerState::Open(worker) = &self.state else {
            unreachable!("upload worker was not started")
        };
        worker.send(UploadCommand::Data(buf.freeze()))
    }

    #[cfg(test)]
    fn upload_worker_started(&self) -> bool {
        matches!(self.state, UploadWorkerState::Open(_))
    }
}

impl io::Write for OpenDalBlockingWrite {
    fn write(&mut self, mut remaining: &[u8]) -> io::Result<usize> {
        if matches!(self.state, UploadWorkerState::Closed) {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe));
        }

        let total = remaining.len();
        if total > 0 {
            self.init_upload_worker()?;
        }
        while !remaining.is_empty() {
            let mut current = self
                .current
                .take()
                .unwrap_or_else(|| BytesMut::with_capacity(self.chunk_size));
            let space = self.chunk_size - current.len();
            let take = space.min(remaining.len());
            current.extend_from_slice(&remaining[..take]);
            remaining = &remaining[take..];

            if current.len() == self.chunk_size {
                self.send_current(current)?;
            } else {
                self.current = Some(current);
            }
        }

        self.bytes_written += total as u64;
        Ok(total)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl BlockingWrite for OpenDalBlockingWrite {
    fn close(&mut self) -> Result<()> {
        OpenDalBlockingWrite::close(self)
    }
}

impl Drop for OpenDalBlockingWrite {
    fn drop(&mut self) {
        if let UploadWorkerState::Open(worker) = &self.state {
            worker.command_tx.close();
        }
    }
}

fn start_upload_worker(pending: PendingWorker) -> ActiveWorker {
    let (command_tx, command_rx) =
        async_channel::bounded::<UploadCommand>(pending.max_chunks.max(1));
    let (done_tx, done_rx) = async_channel::bounded::<Result<()>>(1);

    GlobalIORuntime::instance().spawn(async move {
        let result = match pending.operator.writer(&pending.path).await {
            Ok(writer) => upload_loop(writer, command_rx.clone()).await,
            Err(e) => Err(e.into()),
        };
        command_rx.close();
        let _ = done_tx.send(result).await;
    });

    ActiveWorker {
        command_tx,
        done_rx,
    }
}

fn upload_task_gone() -> ErrorCode {
    ErrorCode::Internal("OpenDAL blocking writer background task exited unexpectedly")
}

/// What follows a batch of chunks taken from the upload queue.
#[derive(Debug, PartialEq, Eq)]
enum AfterBatch {
    More,
    Finish,
    Dropped,
}

/// Take `first` and the chunks already queued behind it, up to `max_bytes` in all, so that one
/// write uploads them together. A chunk larger than `max_bytes` is taken alone.
fn take_queued_chunks(
    command_rx: &async_channel::Receiver<UploadCommand>,
    first: Bytes,
    max_bytes: usize,
) -> (Vec<Bytes>, AfterBatch) {
    // No queued chunk is larger than the first: chunks are full, except the last one written.
    let chunk_size = first.len();
    let mut bytes = chunk_size;
    let mut chunks = vec![first];
    loop {
        if bytes.saturating_add(chunk_size) > max_bytes {
            return (chunks, AfterBatch::More);
        }
        match command_rx.try_recv() {
            Ok(UploadCommand::Data(chunk)) => {
                bytes += chunk.len();
                chunks.push(chunk);
            }
            Ok(UploadCommand::Finish) => return (chunks, AfterBatch::Finish),
            Err(async_channel::TryRecvError::Empty) => return (chunks, AfterBatch::More),
            Err(async_channel::TryRecvError::Closed) => return (chunks, AfterBatch::Dropped),
        }
    }
}

async fn upload_loop(
    mut writer: opendal::Writer,
    command_rx: async_channel::Receiver<UploadCommand>,
) -> Result<()> {
    loop {
        let (chunks, after) = match command_rx.recv().await {
            Ok(UploadCommand::Data(chunk)) => {
                take_queued_chunks(&command_rx, chunk, BLOCKING_WRITE_MAX_MERGED_BYTES)
            }
            Ok(UploadCommand::Finish) => (Vec::new(), AfterBatch::Finish),
            Err(_) => (Vec::new(), AfterBatch::Dropped),
        };
        if after == AfterBatch::Dropped {
            writer.abort().await?;
            return Err(ErrorCode::Internal(
                "OpenDAL blocking writer was dropped without finishing",
            ));
        }
        // The chunks share their buffers in one `Buffer`: merging them copies nothing.
        if !chunks.is_empty()
            && let Err(error) = writer.write(Buffer::from(chunks)).await
        {
            let _ = writer.abort().await;
            return Err(error.into());
        }
        if after == AfterBatch::Finish {
            if let Err(error) = writer.close().await {
                let _ = writer.abort().await;
                return Err(error.into());
            }
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;
    use crate::init_test_runtime;

    fn memory_operator() -> Operator {
        Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish()
    }

    #[test]
    fn test_writer_starts_upload_worker_lazily() {
        init_test_runtime();
        let op = memory_operator();
        let mut writer = create_blocking_write(op, "lazy-worker".to_string(), 1);

        assert!(!writer.upload_worker_started());
        writer.flush().unwrap();
        assert!(!writer.upload_worker_started());
        assert_eq!(writer.write(&[]).unwrap(), 0);
        assert!(!writer.upload_worker_started());

        writer.write_all(b"x").unwrap();
        assert!(writer.upload_worker_started());
        writer.close().unwrap();
    }

    #[test]
    fn test_close_unopened_writer_commits_empty_file() {
        init_test_runtime();
        let op = memory_operator();
        let path = "empty-blocking-writer".to_string();
        let mut writer = create_blocking_write(op.clone(), path.clone(), 1);

        assert!(!writer.upload_worker_started());
        writer.close().unwrap();
        assert_eq!(writer.bytes_written(), 0);

        let data = GlobalIORuntime::instance()
            .block_on(async { op.read(&path).await.map_err(ErrorCode::from) })
            .unwrap();
        assert!(data.is_empty());
    }

    #[test]
    fn test_writer_roundtrip() {
        init_test_runtime();
        let op = memory_operator();
        let path = "blocking-writer-roundtrip".to_string();
        let mut writer = create_blocking_write(op.clone(), path.clone(), 1);
        writer.write_all(b"0123456789abcdef").unwrap();
        writer.close().unwrap();
        assert_eq!(writer.bytes_written(), 16);
        assert!(writer.write_all(b"after close").is_err());

        let data = GlobalIORuntime::instance()
            .block_on(async { op.read(&path).await.map_err(ErrorCode::from) })
            .unwrap();
        assert_eq!(data.to_bytes().as_ref(), b"0123456789abcdef");
    }

    #[test]
    fn test_take_queued_chunks_merges_the_backlog() {
        let (tx, rx) = async_channel::bounded(4);
        tx.send_blocking(UploadCommand::Data(Bytes::from_static(b"b")))
            .unwrap();
        tx.send_blocking(UploadCommand::Data(Bytes::from_static(b"c")))
            .unwrap();
        let (chunks, after) = take_queued_chunks(&rx, Bytes::from_static(b"a"), usize::MAX);
        assert_eq!(chunks, [&b"a"[..], b"b", b"c"]);
        assert_eq!(after, AfterBatch::More);

        tx.send_blocking(UploadCommand::Data(Bytes::from_static(b"d")))
            .unwrap();
        tx.send_blocking(UploadCommand::Finish).unwrap();
        let (chunks, after) = take_queued_chunks(&rx, Bytes::from_static(b"c"), usize::MAX);
        assert_eq!(chunks, [&b"c"[..], b"d"]);
        assert_eq!(after, AfterBatch::Finish);

        tx.close();
        let (chunks, after) = take_queued_chunks(&rx, Bytes::from_static(b"e"), usize::MAX);
        assert_eq!(chunks, [&b"e"[..]]);
        assert_eq!(after, AfterBatch::Dropped);
    }

    #[test]
    fn test_take_queued_chunks_stops_at_the_byte_limit() {
        let (tx, rx) = async_channel::bounded(8);
        let send = |data: &'static [u8]| {
            tx.send_blocking(UploadCommand::Data(Bytes::from_static(data)))
                .unwrap()
        };
        // Full chunks of four bytes, then the last, partial one.
        send(b"bbbb");
        send(b"cccc");
        send(b"dddd");
        send(b"e");
        tx.send_blocking(UploadCommand::Finish).unwrap();

        // A third chunk would pass ten bytes: the rest of the queue stays for the next write.
        let (chunks, after) = take_queued_chunks(&rx, Bytes::from_static(b"aaaa"), 10);
        assert_eq!(chunks, [&b"aaaa"[..], b"bbbb"]);
        assert_eq!(after, AfterBatch::More);
        assert_eq!(rx.len(), 4);

        let UploadCommand::Data(first) = rx.try_recv().unwrap() else {
            unreachable!()
        };
        let (chunks, after) = take_queued_chunks(&rx, first, 10);
        assert_eq!(chunks, [&b"cccc"[..], b"dddd"]);
        assert_eq!(after, AfterBatch::More);

        // The partial chunk ends the file: the queued finish is seen with it.
        let UploadCommand::Data(first) = rx.try_recv().unwrap() else {
            unreachable!()
        };
        let (chunks, after) = take_queued_chunks(&rx, first, 10);
        assert_eq!(chunks, [&b"e"[..]]);
        assert_eq!(after, AfterBatch::Finish);

        // A chunk above the limit is still written, alone.
        send(b"gggg");
        let (chunks, after) = take_queued_chunks(&rx, Bytes::from_static(b"ffff"), 3);
        assert_eq!(chunks, [&b"ffff"[..]]);
        assert_eq!(after, AfterBatch::More);
        assert_eq!(rx.len(), 1);
    }

    #[test]
    fn test_merged_write_fits_the_queue_and_the_limit() {
        // The default chunks merge into a write of several parts' worth, below the queue.
        let merged = BLOCKING_WRITE_MAX_MERGED_BYTES / BLOCKING_WRITE_CHUNK_SIZE;
        assert_eq!(merged, 6);
        assert!(merged < BLOCKING_WRITE_MAX_CHUNKS);
    }

    #[test]
    fn test_writer_roundtrip_of_several_chunks() {
        init_test_runtime();
        let op = memory_operator();
        let path = "blocking-writer-chunks".to_string();
        // More than one merged write.
        let data = (0..BLOCKING_WRITE_CHUNK_SIZE * 8 + 7)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>();
        let mut writer = create_blocking_write(op.clone(), path.clone(), BLOCKING_WRITE_MAX_CHUNKS);
        // Uneven writes cross chunk boundaries; queued chunks upload merged.
        for part in data.chunks(1_000_003) {
            writer.write_all(part).unwrap();
        }
        writer.close().unwrap();
        assert_eq!(writer.bytes_written(), data.len() as u64);

        let read = GlobalIORuntime::instance()
            .block_on(async { op.read(&path).await.map_err(ErrorCode::from) })
            .unwrap();
        assert_eq!(read.to_bytes().as_ref(), data.as_slice());
    }
}

#[cfg(test)]
mod chunk_size_tests {
    use opendal::Operator;
    use opendal::services::Memory;

    use super::*;

    #[test]
    fn test_chunk_size_follows_the_service_minimum() {
        // Memory has no multipart minimum: the default applies.
        let memory = Operator::new(Memory::default()).unwrap().finish();
        assert_eq!(
            blocking_write_chunk_size(&memory),
            BLOCKING_WRITE_CHUNK_SIZE
        );

        // S3 requires 5 MiB parts; the default already satisfies it, so chunks are one part each.
        let s3 = Operator::new(opendal::services::S3::default().bucket("b").region("r"))
            .unwrap()
            .finish();
        let min_size = s3.info().full_capability().write_multi_min_size.unwrap();
        assert!(BLOCKING_WRITE_CHUNK_SIZE >= min_size);
        assert_eq!(blocking_write_chunk_size(&s3), BLOCKING_WRITE_CHUNK_SIZE);
        assert_eq!(
            blocking_write_retained_bytes(&s3, BLOCKING_WRITE_MAX_CHUNKS),
            BLOCKING_WRITE_CHUNK_SIZE * (BLOCKING_WRITE_MAX_CHUNKS + 2)
        );
    }
}
