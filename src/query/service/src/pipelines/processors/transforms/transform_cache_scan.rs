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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::core::check_interrupt;
use databend_common_pipeline::sources::SyncSource;
use databend_common_pipeline::sources::SyncSourcer;
use databend_common_sql::IndexType;
use databend_common_sql::Symbol;
use databend_common_storages_parquet::ReadSettings;

use crate::pipelines::processors::HashJoinDesc;
use crate::pipelines::processors::HashJoinState;
use crate::pipelines::processors::transforms::HybridLevelStates;
use crate::sessions::QueryContext;
use crate::sessions::TableContextProgress;
use crate::spillers::SpillsDataReader;

#[derive(Clone)]
pub enum CacheSourceState {
    OldHashJoinCacheState(HashJoinCacheState),
    NewHashJoinCacheState(NewHashJoinCacheState),
}

impl CacheSourceState {
    fn next_data_block(&mut self) -> Result<Option<DataBlock>> {
        match self {
            CacheSourceState::OldHashJoinCacheState(state) => Ok(state.next_data_block()),
            CacheSourceState::NewHashJoinCacheState(state) => state.next_data_block(),
        }
    }
}

#[derive(Clone)]
pub struct HashJoinCacheState {
    initialized: bool,
    column_indexes: Vec<Symbol>,
    columns: Vec<Vec<BlockEntry>>,
    num_rows: Vec<usize>,
    num_cache_blocks: usize,
    hash_join_state: Arc<HashJoinState>,
    output_buffer: VecDeque<DataBlock>,
    max_block_size: usize,
}

impl HashJoinCacheState {
    pub fn new(
        column_indexes: Vec<Symbol>,
        hash_join_state: Arc<HashJoinState>,
        max_block_size: usize,
    ) -> Self {
        Self {
            initialized: false,
            column_indexes,
            columns: Vec::new(),
            num_rows: Vec::new(),
            num_cache_blocks: 0,
            hash_join_state,
            output_buffer: VecDeque::new(),
            max_block_size,
        }
    }
    fn next_data_block(&mut self) -> Option<DataBlock> {
        if !self.initialized {
            self.num_cache_blocks = self.hash_join_state.num_build_chunks();
            for column_index in self.column_indexes.iter() {
                let column = self.hash_join_state.get_cached_columns(*column_index);
                self.columns.push(column);
            }
            self.num_rows = self.hash_join_state.get_cached_num_rows();
            self.initialized = true;
        }

        if let Some(data_block) = self.output_buffer.pop_front() {
            return Some(data_block);
        }

        let next_cache_block_index = self.hash_join_state.next_cache_block_index();
        if next_cache_block_index >= self.num_cache_blocks {
            // Release memory.
            self.columns.clear();
            return None;
        }

        let block_entries = (0..self.columns.len())
            .map(|idx| self.columns[idx][next_cache_block_index].clone())
            .collect::<Vec<BlockEntry>>();
        let num_rows = self.num_rows[next_cache_block_index];
        let data_block = DataBlock::new(block_entries, num_rows);

        for data_block in data_block.split_by_rows_no_tail(self.max_block_size) {
            self.output_buffer.push_back(data_block);
        }

        self.output_buffer.pop_front()
    }
}

pub struct NewHashJoinCacheState {
    states: HybridLevelStates,
    desc: Arc<HashJoinDesc>,
    /// Offsets of the output columns in the spill files, which hold every build column.
    file_offsets: Vec<usize>,
    /// Offsets of the output columns in the memory chunks, which are stored projected.
    chunk_offsets: Vec<usize>,
    /// The next chunk or spill file to read, shared by the sources of one scan.
    next: Arc<AtomicUsize>,
    read_settings: ReadSettings,
    reader: Option<SpillsDataReader>,
}

impl Clone for NewHashJoinCacheState {
    fn clone(&self) -> Self {
        NewHashJoinCacheState {
            states: self.states.clone(),
            desc: self.desc.clone(),
            file_offsets: self.file_offsets.clone(),
            chunk_offsets: self.chunk_offsets.clone(),
            next: self.next.clone(),
            read_settings: self.read_settings,
            // Every source reads its own files.
            reader: None,
        }
    }
}

impl NewHashJoinCacheState {
    /// `column_indexes` are the indexes of the output columns in the build schema.
    pub fn new(
        column_indexes: Vec<IndexType>,
        states: HybridLevelStates,
        desc: Arc<HashJoinDesc>,
        read_settings: ReadSettings,
    ) -> NewHashJoinCacheState {
        let chunk_offsets = column_indexes
            .iter()
            .map(|index| desc.build_projection.range(..index).count())
            .collect();
        NewHashJoinCacheState {
            states,
            desc,
            file_offsets: column_indexes,
            chunk_offsets,
            next: Arc::new(AtomicUsize::new(0)),
            read_settings,
            reader: None,
        }
    }

    fn next_data_block(&mut self) -> Result<Option<DataBlock>> {
        if !self.states.hybrid.check_spilled() {
            let index = self.next.fetch_add(1, Ordering::Relaxed);
            let chunk = self.states.basic.chunks.get(index);
            return Ok(chunk.map(|chunk| select_columns(chunk, &self.chunk_offsets)));
        }

        // The join restores the files only after its probe input, which this scan feeds, ends.
        loop {
            check_interrupt()?;
            if let Some(reader) = &mut self.reader {
                if let Some(block) = reader.read()? {
                    return Ok(Some(select_columns(&block, &self.file_offsets)));
                }
                self.reader = None;
            }

            let index = self.next.fetch_add(1, Ordering::Relaxed);
            let Some(file) = self.states.hybrid.spilled_build_file(index) else {
                return Ok(None);
            };
            self.reader = Some(file.reader(self.desc.build_schema.clone(), self.read_settings)?);
        }
    }
}

fn select_columns(block: &DataBlock, offsets: &[usize]) -> DataBlock {
    let columns = offsets
        .iter()
        .map(|offset| block.get_by_offset(*offset).clone())
        .collect();
    DataBlock::new(columns, block.num_rows())
}

pub struct TransformCacheScan {
    cache_source_state: CacheSourceState,
}

impl TransformCacheScan {
    pub fn create(
        ctx: Arc<QueryContext>,
        output_port: Arc<OutputPort>,
        cache_source_state: CacheSourceState,
    ) -> Result<ProcessorPtr> {
        SyncSourcer::create(ctx.get_scan_progress(), output_port, TransformCacheScan {
            cache_source_state,
        })
    }
}

impl SyncSource for TransformCacheScan {
    const NAME: &'static str = "TransformCacheScan";

    fn generate(&mut self) -> Result<Option<DataBlock>> {
        self.cache_source_state.next_data_block()
    }
}
