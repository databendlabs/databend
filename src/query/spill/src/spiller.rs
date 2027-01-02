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
use std::time::Duration;
use std::time::Instant;
use std::vec::IntoIter;

use databend_base::uniq_id::GlobalUniq;
use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use opendal::Buffer;
use parquet::arrow::FieldLevels;
use parquet::file::metadata::RowGroupMetaData;

use crate::SpillTarget;
use crate::encoding::decode_block;
use crate::encoding::decoded_types;
use crate::encoding::encode_blocks;
use crate::encoding::encoded_ranges;
use crate::read_ahead::BlockBytesReader;
use crate::record_read_profile;
use crate::record_write_profile;
use crate::store::BlockRead;
use crate::store::SpillStore;
use crate::store::SpilledObject;
use crate::store::task_lost;

/// The query that spills.
pub trait SpillQuery: Send + Sync {
    /// The directory of its spilled objects.
    fn spill_prefix(&self) -> String;

    /// Counts objects, `bytes` large together, in the statistics of the query, which deletes them
    /// when it ends.
    fn add_spilled_objects(&self, paths: Vec<String>, bytes: usize);

    /// Whether the memory is so short that operators spill. Then no blocks are read ahead.
    fn is_memory_short(&self) -> bool;
}

/// What an operator spills with. The operator decides which blocks to write and when; paths,
/// encoding, upload, statistics and cleanup are up to the spiller.
#[derive(Clone)]
pub struct Spiller {
    query: Arc<dyn SpillQuery>,
    store: Arc<SpillStore>,
    progress: Option<Arc<Progress>>,
}

impl Spiller {
    pub fn create(query: Arc<dyn SpillQuery>) -> Spiller {
        Spiller {
            query,
            store: SpillStore::instance(),
            progress: None,
        }
    }

    /// Also counts the spilled rows and bytes in `progress`.
    pub fn with_progress(self, progress: Arc<Progress>) -> Spiller {
        Spiller {
            progress: Some(progress),
            ..self
        }
    }

    /// Writes the blocks, and returns each block that has rows as written. The blocks are taken
    /// one by one. Their upload is not waited for, and starts before the last one is taken.
    pub fn write(
        &self,
        blocks: impl IntoIterator<Item = Result<DataBlock>>,
    ) -> Result<Vec<SpilledBlock>> {
        let mut blocks = blocks.into_iter();
        let mut spilled = vec![];
        while let Some(encoded) = encode_blocks(&mut blocks)? {
            let rows = encoded.blocks.iter().map(|b| b.num_rows() as usize).sum();
            let objects = self.write_encoded(encoded.data, rows, encoded.elapsed);
            spilled.extend(encoded.blocks.into_iter().map(|metadata| SpilledBlock {
                objects: objects.clone(),
                schema: encoded.schema.clone(),
                metadata,
            }));
        }
        Ok(spilled)
    }

    /// Reads the blocks back in order. All of them have the same column types.
    pub fn read(&self, blocks: Vec<SpilledBlock>) -> Result<SpilledBlockReader> {
        SpilledBlockReader::create(self, blocks)
    }

    /// Stores `rows` encoded rows, which took `encoding` to encode.
    fn write_encoded(&self, data: Buffer, rows: usize, encoding: Duration) -> Arc<[SpilledObject]> {
        let start = Instant::now();
        let bytes = data.len();
        if let Some(progress) = &self.progress {
            progress.incr(&ProgressValues { rows, bytes });
        }
        let path = format!("{}/{}", self.query.spill_prefix(), GlobalUniq::unique());
        let objects = self.store.write(&path, data);
        let paths = objects.iter().map(|o| o.path().to_string()).collect();
        self.query.add_spilled_objects(paths, bytes);
        record_write_profile(self.store.target(), encoding + start.elapsed(), bytes);
        objects
    }
}

/// What an operator holds of a block it spilled, to read it back.
#[derive(Clone, Debug)]
pub struct SpilledBlock {
    /// Where the block is stored, with the blocks encoded together with it.
    objects: Arc<[SpilledObject]>,
    schema: DataSchemaRef,
    /// The place of the block in the bytes of `objects`.
    metadata: RowGroupMetaData,
}

impl SpilledBlock {
    pub fn num_rows(&self) -> usize {
        self.metadata.num_rows() as usize
    }

    /// The size of the block as stored.
    pub fn bytes(&self) -> usize {
        self.metadata.compressed_size() as usize
    }
}

/// Reads spilled blocks back in order.
pub struct SpilledBlockReader {
    /// The blocks left to read.
    blocks: IntoIter<RowGroupMetaData>,
    query: Arc<dyn SpillQuery>,
    bytes: BlockBytesReader,
    schema: DataSchemaRef,
    types: FieldLevels,
    target: SpillTarget,
}

impl SpilledBlockReader {
    fn create(spiller: &Spiller, blocks: Vec<SpilledBlock>) -> Result<Self> {
        let Some(SpilledBlock {
            schema, metadata, ..
        }) = blocks.first()
        else {
            return Err(ErrorCode::Internal("No spilled blocks to read"));
        };
        let schema = schema.clone();
        let types = decoded_types(&schema, metadata)?;

        let (blocks, reads): (Vec<_>, Vec<_>) = blocks
            .into_iter()
            .map(|block| {
                let read = BlockRead {
                    objects: block.objects,
                    ranges: encoded_ranges(&block.metadata),
                };
                (block.metadata, read)
            })
            .unzip();

        let Spiller { query, store, .. } = spiller;
        Ok(SpilledBlockReader {
            blocks: blocks.into_iter(),
            bytes: BlockBytesReader::create(store.clone(), reads, || !query.is_memory_short()),
            query: query.clone(),
            schema,
            types,
            target: store.target(),
        })
    }

    /// `None` after the last block.
    pub fn read(&mut self) -> Result<Option<DataBlock>> {
        let Some(metadata) = self.blocks.next() else {
            return Ok(None);
        };

        let start = Instant::now();
        let query = &self.query;
        // The bytes of each column.
        let (chunks, _reserved) = self
            .bytes
            .next(|| !query.is_memory_short())
            .ok_or_else(task_lost)??;
        let bytes = chunks.iter().map(|chunk| chunk.len()).sum();
        let block = decode_block(&self.schema, &self.types, metadata, chunks)?;
        record_read_profile(self.target, start.elapsed(), bytes);
        Ok(Some(block))
    }
}
