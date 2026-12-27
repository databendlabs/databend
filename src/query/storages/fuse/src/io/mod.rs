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

pub mod cache;
pub mod granule_index;
mod inverted_index_user_dictionary;
mod locations;
mod range_reader;
pub mod read;
mod segments;
mod snapshots;
mod table_files;
mod write;

pub use cache::FuseCaches;
pub use cache::IndexMetaCache;
pub use cache::InvertedIndexCache;
pub use cache::SegmentCache;
pub use cache::SegmentZoneMapCache;
pub use cache::SnapshotCache;
pub use cache::SnapshotKey;
pub use inverted_index_user_dictionary::InvertedIndexUserDictionary;
pub use inverted_index_user_dictionary::MAX_INVERTED_INDEX_USER_DICTIONARY_SIZE;
pub use inverted_index_user_dictionary::resolve_inverted_index_user_dictionary;
pub use inverted_index_user_dictionary::resolve_inverted_index_user_dictionary_blocking;
pub use locations::TableMetaLocationGenerator;
pub use locations::compact_index_version;
pub(crate) use range_reader::create_file_range_reader;
pub use read::BlockReadContext;
pub use read::BlockReadResult;
pub use read::BlockReader;
pub use read::BloomBlockFilterReader;
pub use read::DATA_PAGE;
pub use read::DATA_PAGE_V2;
pub use read::DICTIONARY_PAGE;
pub use read::DataItem;
pub use read::FieldLevelsCache;
pub use read::FuseLowLevelBlockReadOptions;
pub use read::FuseLowLevelBlockReader;
pub use read::FuseLowLevelColumnBatchReader;
pub use read::FuseLowLevelColumnReader;
pub use read::FuseLowLevelDataReader;
pub use read::FuseLowLevelFullRowReader;
pub(crate) use read::GranuleDataReader;
pub use read::IndexMetaKey;
pub use read::IndexMetaReader;
pub use read::InvertedIndexReader;
pub use read::PageCut;
pub use read::PageHeader;
pub(crate) use read::ParquetBatches;
pub use read::RowSelection;
pub use read::SegmentInfoReader;
pub use read::SegmentStatsReader;
pub use read::SnapshotReader;
pub use read::SnapshotStatsReader;
pub use read::TableFileOwner;
pub use read::VirtualBlockReadResult;
pub use read::VirtualColumnReader;
pub use read::VirtualParquetSchemaCache;
pub use read::build_columns_meta;
pub use read::cut_page;
pub use read::read_segment_stats;
pub use read::snapshot_history;
pub use segments::SegmentsIO;
pub use segments::SerializedSegment;
pub use snapshots::SnapshotLiteExtended;
pub use snapshots::SnapshotsIO;
pub use table_files::TableFiles;
pub use write::BlockBuilder;
pub use write::BlockColumnSketches;
pub use write::BlockColumnSketchesBuilder;
pub use write::BlockSerialization;
pub use write::BlockStats;
pub use write::BlockStatsBuilder;
pub use write::BlockWriteMeters;
pub use write::BlockWriteTimings;
pub use write::BlockWriter;
pub use write::BloomIndexRebuilder;
pub use write::BloomIndexState;
pub use write::CachedMetaWriter;
pub use write::FuseBlockWriteOptions;
pub use write::FuseBlockWriter;
pub(crate) use write::GranuleMins;
pub use write::GranulePruningReadContext;
pub use write::InvertedIndexBuilder;
pub use write::InvertedIndexWriter;
pub use write::JsonPathStatisticsBuilder;
pub use write::MAX_BLOCK_UNCOMPRESSED_SIZE;
pub use write::MetaWriter;
pub(crate) use write::OffsetsIndex;
pub use write::PendingBlockSerialization;
pub(crate) use write::PrefetchedGranuleMins;
pub use write::SpatialIndexBuilder;
pub use write::VectorIndexBuilder;
pub use write::VectorIndexSearchOptions;
pub use write::VirtualColumnBuildMode;
pub use write::VirtualColumnBuilder;
pub use write::VirtualColumnLayoutPlanner;
pub use write::VirtualColumnLayoutPolicy;
pub use write::VirtualColumnState;
pub use write::WriteSettings;
pub use write::block_index;
pub use write::build_column_hlls;
pub(crate) use write::build_virtual_segment_schema;
pub(crate) use write::create_index_schema;
pub(crate) use write::create_tokenizer_manager;
pub(crate) use write::num_granules_of;
pub use write::serialize_block;
pub(crate) use write::virtual_offset_mark;
pub use write::write_data;

pub(crate) use crate::io::write::SpatialIndexResult;
