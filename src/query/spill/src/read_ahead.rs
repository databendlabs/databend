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
use std::sync::Arc;

use async_channel::Receiver;
use bytes::Bytes;
use databend_common_exception::Result;
use opendal::Buffer;
use parking_lot::Mutex;
use tokio::task::JoinHandle;

use crate::store::BlockRead;
use crate::store::OBJECT_SIZE;
use crate::store::SpillStore;
use crate::store::task_lost;

/// The least a request sent ahead is charged. A connection could transfer about this much while it
/// waits for the response to one request, so small requests use no more connections than large.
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

    /// Reserves `bytes` of a request for a reader whose other requests hold `held`. Each reader
    /// may hold an equal share, or one request if that is larger.
    fn try_reserve(self: &Arc<Self>, bytes: usize, held: usize) -> Option<ReservedBytes> {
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

pub(crate) struct ReservedBytes {
    memory: Arc<ReadAheadMemory>,
    bytes: usize,
}

impl Drop for ReservedBytes {
    fn drop(&mut self) {
        self.memory.state.lock().used -= self.bytes;
    }
}

struct Request {
    response: Receiver<Result<Vec<Buffer>>>,
    task: JoinHandle<()>,
    /// Blocks left to take.
    blocks: usize,
    /// The memory of the blocks that were requested ahead.
    reserved: Option<ReservedBytes>,
}

impl Drop for Request {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Reads the bytes of blocks in order. The next block is always requested, and more of them ahead
/// as far as [`ReadAheadMemory`] allows. Requests cost money: blocks that are stored next to each
/// other share one.
pub(crate) struct BlockBytesReader {
    store: Arc<SpillStore>,
    unrequested: VecDeque<BlockRead>,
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
            unrequested: reads.into(),
            requested: VecDeque::new(),
        };
        reader.request(may_read_ahead);
        reader
    }

    /// `None` after the last block. The last block of a request comes with the memory reserved for
    /// it, to be given back after the bytes, which keep the whole response alive.
    pub(crate) fn next(
        &mut self,
        may_read_ahead: impl FnOnce() -> bool,
    ) -> Option<Result<(Vec<Bytes>, Option<ReservedBytes>)>> {
        let request = self.requested.front_mut()?;
        let block = request.response.recv_blocking();
        request.blocks -= 1;
        let reserved = (request.blocks == 0)
            .then(|| self.requested.pop_front()?.reserved.take())
            .flatten();
        self.request(may_read_ahead);
        let block = block.unwrap_or_else(|_| Err(task_lost()));
        Some(block.map(|block| (block.iter().map(Buffer::to_bytes).collect(), reserved)))
    }

    fn request(&mut self, may_read_ahead: impl FnOnce() -> bool) {
        let Some(next) = self.unrequested.front().map(BlockRead::bytes) else {
            return;
        };
        let may_read_ahead = may_read_ahead();
        let memory = self.store.read_ahead_memory().clone();

        if self.requested.is_empty() {
            let (blocks, bytes) = self.next_request();
            let reserved = match may_read_ahead {
                true => memory.try_reserve(bytes - next, 0),
                false => None,
            };
            let blocks = if reserved.is_some() { blocks } else { 1 };
            self.send_request(blocks, reserved);
        }
        if may_read_ahead {
            let mut held = self
                .requested
                .iter()
                .filter_map(|request| Some(request.reserved.as_ref()?.bytes))
                .sum();
            while !self.unrequested.is_empty() {
                let (blocks, bytes) = self.next_request();
                // Not a part of the blocks instead: that would cost another request later.
                let Some(reserved) = memory.try_reserve(bytes.max(MIN_CHARGE), held) else {
                    break;
                };
                held += reserved.bytes;
                self.send_request(blocks, Some(reserved));
            }
        }
        if self.unrequested.is_empty() {
            self.active = None;
        }
    }

    /// The number of blocks, and their bytes, that are stored next to each other and fit in one
    /// object, or the next block alone.
    fn next_request(&self) -> (usize, usize) {
        let mut blocks = 0;
        let mut bytes = 0;
        for block in &self.unrequested {
            if blocks > 0
                && (!self.unrequested[blocks - 1].is_followed_by(block)
                    || bytes + block.bytes() > OBJECT_SIZE)
            {
                break;
            }
            blocks += 1;
            bytes += block.bytes();
        }
        (blocks, bytes)
    }

    fn send_request(&mut self, blocks: usize, reserved: Option<ReservedBytes>) {
        let (response, task) = self.store.read(self.unrequested.drain(..blocks).collect());
        self.requested.push_back(Request {
            response,
            task,
            blocks,
            reserved,
        });
    }
}

#[cfg(test)]
mod tests {
    use databend_common_base::runtime::Runtime;
    use opendal::Operator;

    use super::*;
    use crate::SpillTarget;

    fn create_store() -> Arc<SpillStore> {
        let operator = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let runtime = Arc::new(Runtime::with_worker_threads(1, None).unwrap());
        SpillStore::create(operator, SpillTarget::Remote, 1, runtime).unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_adjacent_blocks_share_requests() {
        let store = create_store();
        let objects = store.write("query/1", Bytes::from_static(b"aabbccdd").into());
        // The third block is not read.
        let reads = [0, 1, 3].map(|i| BlockRead {
            objects: objects.clone(),
            ranges: vec![2 * i..2 * i + 1, 2 * i + 1..2 * i + 2],
        });

        for (may_read_ahead, requests) in [(true, [2, 2, 1, 0]), (false, [1, 1, 1, 0])] {
            let mut reader =
                BlockBytesReader::create(store.clone(), reads.to_vec(), || may_read_ahead);
            for (requests, block) in requests.into_iter().zip([b"aa", b"bb", b"dd"]) {
                assert_eq!(reader.requested.len(), requests);
                let bytes = tokio::task::block_in_place(|| reader.next(|| may_read_ahead));
                assert_eq!(bytes.unwrap().unwrap().0.concat(), block);
            }
            assert!(reader.next(|| may_read_ahead).is_none());
            assert_eq!(store.read_ahead_memory().state.lock().used, 0);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_dropped_reader_returns_memory() {
        let store = create_store();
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
        assert_eq!(bytes.unwrap().unwrap().0.concat(), b"block");
        assert_eq!(second.requested.len(), 1 + blocks - 10);

        drop(second);
        let state = store.read_ahead_memory().state.lock();
        assert_eq!((state.used, state.readers), (0, 0));
    }
}
