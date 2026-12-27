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

use std::sync::Arc;
use std::time::Instant;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_storage::DataOperator;
use parking_lot::Mutex;

use super::SpillAdapter;
use super::SpillTarget;
use super::codec::ChunkEncoder;
use super::object::ChunkInner;
use super::object::ObjectPacker;
use super::object::SpilledChunk;
use super::reader::ReadOptions;
use super::reader::SpillReader;
use super::record_write_profile;
use super::runtime::SpillRuntime;

/// Writes blocks to the spill storage of a query and reads them back.
///
/// It writes what it is given and never batches small blocks. How the chunks are encoded and laid
/// out in objects is not visible outside.
#[derive(Clone)]
pub struct SpillStore(Arc<StoreInner>);

pub(crate) struct StoreInner {
    packer: Arc<ObjectPacker>,
    target: SpillTarget,
    /// Encoders not in use.
    encoders: Mutex<Vec<ChunkEncoder>>,
}

impl SpillStore {
    pub(crate) fn create(prefix: String, adapter: Arc<dyn SpillAdapter>) -> Self {
        let data_operator = DataOperator::instance();
        SpillStore(Arc::new(StoreInner {
            packer: ObjectPacker::create(
                data_operator.spill_operator(),
                prefix,
                adapter,
                SpillRuntime::instance(),
            ),
            target: SpillTarget::from_storage_params(data_operator.spill_params()),
            encoders: Default::default(),
        }))
    }

    pub(crate) fn from_inner(inner: Arc<StoreInner>) -> Self {
        SpillStore(inner)
    }

    pub(crate) fn inner(&self) -> &Arc<StoreInner> {
        &self.0
    }

    /// Writes `blocks`, which have the same column types, as one chunk. It can be read at once.
    pub fn write(&self, blocks: Vec<DataBlock>) -> Result<SpilledChunk> {
        let start = Instant::now();
        let inner = &self.0;
        inner.packer.check_failure()?;

        let rows = blocks.iter().map(|block| block.num_rows()).sum();
        // Parquet does not keep the row count of a block without columns.
        if rows == 0 || blocks[0].num_columns() == 0 {
            return Err(ErrorCode::Internal(format!(
                "Cannot spill {rows} rows without data"
            )));
        }

        let mut encoder = inner.take_encoder(&blocks[0])?;
        let encoded = encoder.encode(blocks)?;
        if !encoder.is_full() {
            inner.encoders.lock().push(encoder);
        }

        let bytes = encoded.len;
        let (object, offset) = inner.packer.append(encoded.data, bytes);
        record_write_profile(inner.target, start.elapsed(), bytes);
        Ok(SpilledChunk(Arc::new(ChunkInner {
            object,
            offset,
            bytes,
            rows,
            format: encoded.format,
        })))
    }

    /// Reads `chunks` in order. The first ones are fetched right away.
    pub fn read(&self, chunks: Vec<SpilledChunk>, options: ReadOptions) -> SpillReader {
        SpillReader::create(&self.0.packer, self.0.target, chunks, options)
    }
}

impl StoreInner {
    fn take_encoder(&self, block: &DataBlock) -> Result<ChunkEncoder> {
        let schema = block.infer_schema();
        let mut encoders = self.encoders.lock();
        if let Some(index) = encoders.iter().position(|e| *e.schema() == schema) {
            return Ok(encoders.swap_remove(index));
        }
        drop(encoders);
        ChunkEncoder::try_create(schema)
    }
}
