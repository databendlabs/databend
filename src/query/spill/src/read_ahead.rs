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
use std::iter::Peekable;
use std::sync::Arc;
use std::vec::IntoIter;

use async_channel::Receiver;
use bytes::Bytes;
use databend_common_exception::Result;
use parking_lot::Mutex;
use tokio::task::JoinHandle;

use crate::store::BlockRead;
use crate::store::SpillStore;
use crate::store::task_lost;

/// The least a block read ahead is charged. A connection could transfer about this much while it
/// waits for the response to one request, so small blocks need no more connections than large ones.
const MIN_CHARGE: usize = 4 << 20;

#[derive(Default)]
struct State {
    used: usize,
    /// Readers with blocks left to request.
    readers: usize,
}

/// Bounds the memory of the blocks that all queries read ahead. Nobody waits for it.
pub(crate) struct ReadAheadMemory {
    limit: usize,
    state: Mutex<State>,
}

impl ReadAheadMemory {
    pub(crate) fn create(limit: usize) -> Arc<Self> {
        Arc::new(ReadAheadMemory {
            limit,
            state: Default::default(),
        })
    }

    fn add_reader(self: &Arc<Self>) -> ActiveReader {
        self.state.lock().readers += 1;
        ActiveReader(self.clone())
    }

    /// Reserves a block of `bytes` for a reader that already holds `held`. Each reader may hold
    /// an equal share, or one block if that is larger.
    fn try_reserve(self: &Arc<Self>, bytes: usize, held: usize) -> Option<ReservedBytes> {
        let bytes = bytes.max(MIN_CHARGE);
        let mut state = self.state.lock();
        let share = self.limit / state.readers.max(1);
        if state.used + bytes > self.limit || (held > 0 && held + bytes > share) {
            return None;
        }
        state.used += bytes;
        Some(ReservedBytes {
            memory: self.clone(),
            bytes,
        })
    }
}

struct ActiveReader(Arc<ReadAheadMemory>);

impl Drop for ActiveReader {
    fn drop(&mut self) {
        self.0.state.lock().readers -= 1;
    }
}

struct ReservedBytes {
    memory: Arc<ReadAheadMemory>,
    bytes: usize,
}

impl Drop for ReservedBytes {
    fn drop(&mut self) {
        self.memory.state.lock().used -= self.bytes;
    }
}

struct Request {
    response: Receiver<Result<Vec<Bytes>>>,
    task: JoinHandle<()>,
    /// `None` if the block was not requested ahead.
    reserved: Option<ReservedBytes>,
}

impl Drop for Request {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Reads the bytes of blocks in order. The next block is always requested, and more of them ahead
/// as far as [`ReadAheadMemory`] allows.
pub(crate) struct BlockBytesReader {
    store: Arc<SpillStore>,
    unrequested: Peekable<IntoIter<BlockRead>>,
    requested: VecDeque<Request>,
    /// `None` once all blocks are requested.
    active: Option<ActiveReader>,
}

impl BlockBytesReader {
    pub(crate) fn create(
        store: Arc<SpillStore>,
        reads: Vec<BlockRead>,
        may_read_ahead: impl FnOnce() -> bool,
    ) -> Self {
        let mut reader = BlockBytesReader {
            active: Some(store.read_ahead_memory().add_reader()),
            store,
            unrequested: reads.into_iter().peekable(),
            requested: VecDeque::new(),
        };
        reader.request(may_read_ahead);
        reader
    }

    /// `None` after the last block.
    pub(crate) fn next(
        &mut self,
        may_read_ahead: impl FnOnce() -> bool,
    ) -> Option<Result<Vec<Bytes>>> {
        let request = self.requested.pop_front()?;
        let bytes = request.response.recv_blocking();
        drop(request);
        self.request(may_read_ahead);
        Some(bytes.unwrap_or_else(|_| Err(task_lost())))
    }

    fn request(&mut self, may_read_ahead: impl FnOnce() -> bool) {
        if self.requested.is_empty()
            && let Some(read) = self.unrequested.next()
        {
            self.request_block(read, None);
        }
        if self.unrequested.peek().is_some() && may_read_ahead() {
            let memory = self.store.read_ahead_memory().clone();
            let mut held = self
                .requested
                .iter()
                .filter_map(|request| Some(request.reserved.as_ref()?.bytes))
                .sum();
            while let Some(read) = self.unrequested.peek()
                && let Some(reserved) = memory.try_reserve(read.bytes(), held)
            {
                held += reserved.bytes;
                let read = self.unrequested.next().unwrap();
                self.request_block(read, Some(reserved));
            }
        }
        if self.unrequested.peek().is_none() {
            self.active = None;
        }
    }

    fn request_block(&mut self, read: BlockRead, reserved: Option<ReservedBytes>) {
        let (response, task) = self.store.read(read);
        self.requested.push_back(Request {
            response,
            task,
            reserved,
        });
    }
}

#[cfg(test)]
mod tests {
    use opendal::Operator;

    use super::*;
    use crate::SpillTarget;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_dropped_reader_returns_memory() {
        let operator = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let store = SpillStore::create(operator, SpillTarget::Remote, 1).unwrap();
        let blocks = store.read_ahead_memory().limit / MIN_CHARGE + 10;
        let reads = (0..blocks)
            .map(|i| BlockRead {
                objects: store.write(&format!("query/{i}"), Bytes::from_static(b"block").into()),
                ranges: vec![0..2, 2..5],
            })
            .collect::<Vec<_>>();

        let first = BlockBytesReader::create(store.clone(), reads.clone(), || true);
        // The next block, and as many ahead as fit.
        assert_eq!(first.requested.len(), 1 + blocks - 10);

        // Another reader gets its next block even though the memory is used up.
        let mut second = BlockBytesReader::create(store.clone(), reads, || true);
        assert_eq!(second.requested.len(), 1);

        drop(first);
        let bytes = tokio::task::block_in_place(|| second.next(|| true));
        assert_eq!(bytes.unwrap().unwrap().concat(), b"block");
        assert_eq!(second.requested.len(), 1 + blocks - 10);

        drop(second);
        let state = store.read_ahead_memory().state.lock();
        assert_eq!((state.used, state.readers), (0, 0));
    }
}
