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

mod block;
pub mod bloom;
mod index_loader;
mod inverted_index;
pub mod meta;
mod missing_file;
mod segment_reader;
mod snapshot_history_reader;
mod spatial_index;
mod statistics;
mod utils;
mod vector_index;
mod virtual_column;

pub use block::BlockReadContext;
pub use block::BlockReadResult;
pub use block::BlockReader;
pub use block::DataItem;
pub use block::FieldLevelsCache;
pub use block::FuseLowLevelBlockReadOptions;
pub use block::FuseLowLevelBlockReader;
pub use block::FuseLowLevelColumnBatchReader;
pub use block::FuseLowLevelColumnReader;
pub use block::FuseLowLevelDataReader;
pub use block::FuseLowLevelFullRowReader;
pub use block::PageCut;
pub use block::PageHeader;
pub(crate) use block::ParquetBatches;
pub use block::RowSelection;
pub use block::column_chunks_to_record_batch;
pub use block::cut_page;
pub use block::parquet::DATA_PAGE;
pub use block::parquet::DATA_PAGE_V2;
pub use block::parquet::DICTIONARY_PAGE;
pub(crate) use block::parquet::ParquetReadSchema;
pub(crate) use block::parquet::chunk_parts;
pub(crate) use block::parquet::non_repeated_page_locations;
pub(crate) use block::parquet::pages;
pub use bloom::BloomBlockFilterReader;
pub use inverted_index::InvertedIndexFilterResult;
pub use inverted_index::InvertedIndexReader;
pub use inverted_index::InvertedIndexWarmupInfo;
pub use meta::IndexMetaKey;
pub use meta::IndexMetaReader;
pub use meta::SegmentInfoReader;
pub use meta::SegmentStatsReader;
pub use meta::SnapshotReader;
pub use meta::SnapshotStatsReader;
pub use missing_file::TableFileOwner;
pub use segment_reader::ColumnOrientedSegmentReader;
pub use segment_reader::RowOrientedSegmentReader;
pub use segment_reader::SegmentReader;
pub use segment_reader::read_column_oriented_segment;
pub use snapshot_history_reader::snapshot_history;
pub use spatial_index::SpatialIndexReadResult;
pub use spatial_index::SpatialIndexReader;
pub use spatial_index::load_spatial_index_files;
pub use spatial_index::load_spatial_index_meta;
pub use statistics::*;
pub use utils::build_columns_meta;
pub use vector_index::BundleReadCache;
pub use vector_index::VectorIndexIdentity;
pub use vector_index::VectorIndexReader;
pub use vector_index::load_bundle_reads;
pub use vector_index::load_vector_index_files;
pub use vector_index::load_vector_index_meta;
pub use virtual_column::VirtualBlockReadResult;
pub use virtual_column::VirtualColumnReader;
pub use virtual_column::VirtualParquetSchemaCache;
pub use virtual_column::load_virtual_column_file_meta;
