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

mod block_reader;
mod block_reader_deserialize;
pub mod block_reader_merge_io;
mod block_reader_merge_io_async;
mod block_reader_parquet_deserialize;
pub mod parquet;
mod stored_column_fallback;

pub use block_reader::BlockReadContext;
pub use block_reader::BlockReader;
pub use block_reader_merge_io::BlockReadResult;
pub use block_reader_merge_io::DataItem;
pub use low_level_block_reader::FuseLowLevelBlockReadOptions;
pub use low_level_block_reader::FuseLowLevelBlockReader;
pub use low_level_block_reader::FuseLowLevelColumnBatchReader;
pub use low_level_block_reader::FuseLowLevelColumnReader;
pub use low_level_block_reader::FuseLowLevelDataReader;
pub use low_level_block_reader::FuseLowLevelFullRowReader;
pub use parquet::FieldLevelsCache;
pub use parquet::PageCut;
pub use parquet::PageHeader;
pub(crate) use parquet::ParquetBatches;
pub use parquet::RowSelection;
pub use parquet::column_chunks_to_record_batch;
pub use parquet::cut_page;
pub use stored_column_fallback::StoredColumnDeps;
pub use stored_column_fallback::StoredColumnFallback;
mod low_level_block_reader;
