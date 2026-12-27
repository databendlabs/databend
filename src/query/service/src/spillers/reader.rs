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

use std::mem;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use bytes::BytesMut;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use futures::StreamExt;
use futures::stream::FuturesOrdered;
use opendal::Operator;

use super::SpillTarget;
use super::codec::ChunkDecoder;
use super::object::ChunkInner;
use super::object::ObjectPacker;
use super::object::SpilledChunk;
use super::record_read_profile;
use super::runtime::task_lost;

/// The most bytes of one request.
const REQUEST_SIZE: usize = 4 << 20;
/// What a reader requests at once: a remote storage takes long to answer a request, so one chunk
/// at a time is slow if the chunks are small.
const REQUESTED_BYTES: usize = 24 << 20;
const REQUESTS: usize = 16;
/// What the readers of one merge request at once together.
const MERGE_REQUESTED_BYTES: usize = 128 << 20;

#[derive(Clone, Copy, Debug)]
pub struct ReadOptions {
    /// The most rows of a returned block.
    pub max_rows: usize,
    /// How many readers are read at the same time, as by a merge. They share the memory of a few.
    pub concurrent_readers: usize,
}

impl ReadOptions {
    fn requested_bytes(&self) -> usize {
        REQUESTED_BYTES.min(MERGE_REQUESTED_BYTES / self.concurrent_readers)
    }
}

impl Default for ReadOptions {
    fn default() -> Self {
        ReadOptions {
            max_rows: usize::MAX,
            concurrent_readers: 1,
        }
    }
}

/// Reads chunks back in order, see `SpillStore::read`.
pub struct SpillReader {
    chunks: std::vec::IntoIter<SpilledChunk>,
    fetched: async_channel::Receiver<Result<Bytes>>,
    max_rows: usize,
    decoder: ChunkDecoder,
    target: SpillTarget,
}

impl SpillReader {
    pub(super) fn create(
        packer: &ObjectPacker,
        target: SpillTarget,
        chunks: Vec<SpilledChunk>,
        options: ReadOptions,
    ) -> Self {
        for chunk in &chunks {
            chunk.0.object.close();
        }

        let (sender, fetched) = async_channel::bounded(1);
        let operator = packer.operator().clone();
        packer.runtime().spawn(
            "SpillRead",
            fetch(operator, chunks.clone(), options.requested_bytes(), sender),
        );
        SpillReader {
            chunks: chunks.into_iter(),
            fetched,
            max_rows: options.max_rows,
            decoder: ChunkDecoder::default(),
            target,
        }
    }

    /// The next block, or `None` after the last chunk.
    pub fn read(&mut self) -> Result<Option<DataBlock>> {
        loop {
            if let Some(block) = self.decoder.next_block()? {
                return Ok(Some(block));
            }
            let Some(chunk) = self.chunks.next() else {
                return Ok(None);
            };
            let start = Instant::now();
            let data = self.fetched.recv_blocking().map_err(|_| task_lost())??;
            let block = self.decoder.start(&chunk.0.format, data, self.max_rows)?;
            record_read_profile(self.target, start.elapsed(), chunk.bytes());
            if block.is_some() {
                return Ok(block);
            }
        }
    }
}

/// Fetches `chunks` and sends them in order, until one fails or the reader is gone.
async fn fetch(
    operator: Operator,
    chunks: Vec<SpilledChunk>,
    requested_bytes: usize,
    sender: async_channel::Sender<Result<Bytes>>,
) {
    let mut requests = chunks
        .into_iter()
        .flat_map(|SpilledChunk(chunk)| {
            (0..chunk.bytes).step_by(REQUEST_SIZE).map(move |start| {
                let len = REQUEST_SIZE.min(chunk.bytes - start);
                (chunk.clone(), start, len)
            })
        })
        .peekable();
    let mut running = FuturesOrdered::new();
    let mut running_bytes = 0;
    // One buffer per chunk, charged to the query. The buffers of the HTTP responses are not kept:
    // the connection task allocates them charged to no query.
    let mut unrequested = BytesMut::new();
    let mut received = BytesMut::new();
    loop {
        while let Some((chunk, start, len)) = requests.next_if(|(_, _, len)| {
            running.is_empty()
                || (running.len() < REQUESTS && running_bytes + len <= requested_bytes)
        }) {
            if start == 0 {
                unrequested = BytesMut::with_capacity(chunk.bytes);
            }
            let rest = unrequested.split_off(len);
            let buffer = mem::replace(&mut unrequested, rest);
            running_bytes += len;
            running.push_back(request(operator.clone(), chunk, start, buffer));
        }

        let data = match running.next().await {
            Some(Ok((buffer, last))) => {
                running_bytes -= buffer.len();
                received.unsplit(buffer);
                if !last {
                    continue;
                }
                Ok(mem::take(&mut received).freeze())
            }
            Some(Err(err)) => Err(err),
            None => return,
        };
        let failed = data.is_err();
        if sender.send(data).await.is_err() || failed {
            return;
        }
    }
}

/// Fills `buffer` with the data of `chunk` from `start`. Returns whether it is the last of it.
async fn request(
    operator: Operator,
    chunk: Arc<ChunkInner>,
    start: usize,
    mut buffer: BytesMut,
) -> Result<(BytesMut, bool)> {
    chunk.object.ready().await?;
    let end = start + buffer.capacity();
    let reader = operator.reader(chunk.object.path()).await?;
    let range = chunk.offset + start as u64..chunk.offset + end as u64;
    reader.read_into(&mut buffer, range).await?;
    Ok((buffer, end == chunk.bytes))
}
