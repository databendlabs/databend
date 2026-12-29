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

use databend_common_base::base::GlobalInstance;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_storages_common_cache::BlockCondition;
use databend_storages_common_cache::CacheManager;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::CachedVectorIndex;
use databend_storages_common_cache::MemCache;
use databend_storages_common_cache::SizedColumnArray;
use databend_storages_common_cache::TopNBoundaryValue;
use databend_storages_common_cache::kinds::bloom;
use databend_storages_common_cache::kinds::column;
use databend_storages_common_cache::kinds::inverted;
use databend_storages_common_cache::kinds::secondary_index;
use databend_storages_common_cache::kinds::secondary_index::DirectoryFooter;
use databend_storages_common_cache::kinds::secondary_index::DirectoryRowsValue;
use databend_storages_common_cache::kinds::secondary_index::LsmBytes;
use databend_storages_common_cache::kinds::segment;
use databend_storages_common_cache::kinds::spatial;
use databend_storages_common_cache::kinds::table;
use databend_storages_common_cache::kinds::vector;
use databend_storages_common_cache::kinds::virtual_column;
use databend_storages_common_cache::kinds::zone_map;
use databend_storages_common_cache::kinds::zone_map::SegmentZoneMapChunk;
use databend_storages_common_index::BloomIndexMeta;
use databend_storages_common_index::InvertedIndexLookupBytes;
use databend_storages_common_index::InvertedIndexMeta;
use databend_storages_common_index::InvertedIndexPayloadBytes;
use databend_storages_common_index::InvertedIndexSearcher;
use databend_storages_common_index::InvertedIndexTermInfo;
use databend_storages_common_index::SpatialIndexFile;
use databend_storages_common_index::SpatialIndexMeta;
use databend_storages_common_index::VectorIndexFile;
use databend_storages_common_index::VectorIndexMeta;
use databend_storages_common_index::VirtualColumnFileMeta;
use databend_storages_common_index::filters::FilterImpl;
use parquet::file::metadata::ParquetMetaData;

use crate::io::cache::SegmentCache;
use crate::io::cache::SnapshotCache;

/// Process-wide caches of fuse tables. Every kind is bound to its value type here.
pub struct FuseCaches {
    pub snapshots: SnapshotCache,
    pub segments: SegmentCache,
    pub index_metas: IndexMetaCache,
    /// One entry per bloom index column, keyed by `{index_path}-{filter_name}`.
    pub bloom_filters: MemCache<Arc<FilterImpl>>,
    /// Spatial index columns, keyed by `{index_path}-{column}`.
    pub spatial_files: MemCache<SpatialIndexFile>,
    /// FP16 refine pages of vector indexes, keyed by `{index_path}:{page}`.
    pub vector_refine_pages: MemCache<VectorIndexFile>,
    /// Pruning results of deterministic scans (`enable_prune_cache`).
    pub prune_results: MemCache<(PartStatistics, Partitions)>,
    /// Prewhere results by filter and block (`enable_condition_cache`).
    pub conditions: MemCache<BlockCondition>,
    /// Runtime TopN boundaries by scan (`enable_condition_cache`).
    pub top_n_boundaries: MemCache<TopNBoundaryValue>,
    pub inverted: InvertedIndexCache,
    /// Decoded HNSW indexes. Readers holding one keep it charged.
    pub vector_indexes: MemCache<CachedVectorIndex>,
    /// Deserialized columns, keyed by `TableDataCacheKey` with the type.
    pub column_arrays: MemCache<SizedColumnArray>,
    pub segment_zone_maps: SegmentZoneMapCache,
    pub secondary_index: SecondaryIndexCache,
}

/// SECONDARY indexes: directory files and immutable LSM regions.
#[derive(Clone)]
pub struct SecondaryIndexCache {
    /// Footers of `blocks` files, keyed by file location.
    pub directory_meta: MemCache<DirectoryFooter>,
    /// Whole `segments` files keyed by location, and row groups of `blocks` files keyed by
    /// `{location}#{row_group}`.
    pub directory_rows: MemCache<DirectoryRowsValue>,
    pub lsm_meta: MemCache<LsmBytes>,
    pub lsm: MemCache<LsmBytes>,
}

impl SecondaryIndexCache {
    pub fn with_policy(&self, policy: CachePolicy) -> Self {
        SecondaryIndexCache {
            directory_meta: self.directory_meta.with_policy(policy),
            directory_rows: self.directory_rows.with_policy(policy),
            lsm_meta: self.lsm_meta.with_policy(policy),
            lsm: self.lsm.with_policy(policy),
        }
    }
}

/// Segment zone map files: the footer and the column chunks read from it.
#[derive(Clone)]
pub struct SegmentZoneMapCache {
    /// Footers, keyed by file location.
    pub meta: MemCache<Arc<ParquetMetaData>>,
    /// Compressed column chunks, keyed by `{location}#{row_group}#{field}`.
    pub chunks: MemCache<SegmentZoneMapChunk>,
}

impl SegmentZoneMapCache {
    pub fn with_policy(&self, policy: CachePolicy) -> Self {
        SegmentZoneMapCache {
            meta: self.meta.with_policy(policy),
            chunks: self.chunks.with_policy(policy),
        }
    }
}

/// Inverted index bundles: the footer, then whole lookup files or 64 KiB pages.
#[derive(Clone)]
pub struct InvertedIndexCache {
    /// Persisted footers, keyed by `inverted_index_meta_cache_key`.
    pub meta: MemCache<InvertedIndexMeta>,
    /// Term dictionaries and small fieldnorm / fast files, whole or paged.
    pub lookup: MemCache<InvertedIndexLookupBytes>,
    /// Pages of postings, positions, store and large fieldnorm / fast files.
    pub payload: MemCache<InvertedIndexPayloadBytes>,
    /// Complete `.idx` / `.pos` components, apart from pages so warmups cannot evict hot pages.
    pub full_payload: MemCache<InvertedIndexPayloadBytes>,
    /// Bundles opened for search, keyed by location, size and cache policy.
    pub searcher: MemCache<InvertedIndexSearcher>,
    /// The term infos the searches of each searcher looked up, by `InvertedIndexSearcher::term_key`.
    pub term_info: MemCache<InvertedIndexTermInfo>,
}

impl InvertedIndexCache {
    pub fn with_policy(&self, policy: CachePolicy) -> Self {
        InvertedIndexCache {
            meta: self.meta.with_policy(policy),
            lookup: self.lookup.with_policy(policy),
            payload: self.payload.with_policy(policy),
            full_payload: self.full_payload.with_policy(policy),
            searcher: self.searcher.with_policy(policy),
            term_info: self.term_info.with_policy(policy),
        }
    }
}

/// Footers of index files, keyed by index file path. Entries are `Arc`, like snapshots.
#[derive(Clone)]
pub struct IndexMetaCache {
    pub bloom: MemCache<Arc<BloomIndexMeta>>,
    pub vector: MemCache<Arc<VectorIndexMeta>>,
    pub spatial: MemCache<Arc<SpatialIndexMeta>>,
    pub virtual_column: MemCache<Arc<VirtualColumnFileMeta>>,
}

impl IndexMetaCache {
    pub fn with_policy(&self, policy: CachePolicy) -> Self {
        IndexMetaCache {
            bloom: self.bloom.with_policy(policy),
            vector: self.vector.with_policy(policy),
            spatial: self.spatial.with_policy(policy),
            virtual_column: self.virtual_column.with_policy(policy),
        }
    }
}

impl FuseCaches {
    pub fn new(manager: &CacheManager) -> Arc<Self> {
        Arc::new(FuseCaches {
            snapshots: SnapshotCache {
                snapshots: manager.cache::<table::Snapshot>(),
                stats: manager.cache::<table::SnapshotStats>(),
            },
            segments: SegmentCache {
                segments: manager.cache::<segment::Info>(),
                column_oriented: manager.cache::<segment::ColumnOriented>(),
                block_metas: manager.cache::<segment::BlockMetas>(),
                stats: manager.cache::<segment::Stats>(),
            },
            index_metas: IndexMetaCache {
                bloom: manager.cache::<bloom::IndexMeta>(),
                vector: manager.cache::<vector::Meta>(),
                spatial: manager.cache::<spatial::Meta>(),
                virtual_column: manager.cache::<virtual_column::Meta>(),
            },
            bloom_filters: manager.cache::<bloom::Filter>(),
            spatial_files: manager.cache::<spatial::Index>(),
            vector_refine_pages: manager.cache::<vector::Refine>(),
            prune_results: manager.cache::<table::PruneResult>(),
            conditions: manager.cache::<table::Condition>(),
            top_n_boundaries: manager.cache::<table::TopNBoundary>(),
            inverted: InvertedIndexCache {
                meta: manager.cache::<inverted::Meta>(),
                lookup: manager.cache::<inverted::Lookup>(),
                payload: manager.cache::<inverted::Payload>(),
                full_payload: manager.cache::<inverted::FullPayload>(),
                searcher: manager.cache::<inverted::Searcher>(),
                term_info: manager.cache::<inverted::TermInfo>(),
            },
            vector_indexes: manager.cache::<vector::Index>(),
            column_arrays: manager.cache::<column::Array>(),
            segment_zone_maps: SegmentZoneMapCache {
                meta: manager.cache::<zone_map::Meta>(),
                chunks: manager.cache::<zone_map::Chunk>(),
            },
            secondary_index: SecondaryIndexCache {
                directory_meta: manager.cache::<secondary_index::DirectoryMeta>(),
                directory_rows: manager.cache::<secondary_index::DirectoryRows>(),
                lsm_meta: manager.cache::<secondary_index::LsmMeta>(),
                lsm: manager.cache::<secondary_index::Lsm>(),
            },
        })
    }

    /// Registers the process-wide instance. Called once, right after the cache manager is set up.
    pub fn init(manager: &CacheManager) {
        GlobalInstance::set(Self::new(manager));
        crate::operations::RefreshCleanLedger::init_global();
    }

    /// The caches read under `policy` too (`MemCache::with_policy`): with
    /// `CachePolicy::READ_ONLY`, lookups as usual, but values read on a miss are not cached;
    /// writes still go in.
    pub fn with_policy(&self, policy: CachePolicy) -> Arc<Self> {
        Arc::new(FuseCaches {
            snapshots: self.snapshots.with_policy(policy),
            segments: self.segments.with_policy(policy),
            index_metas: self.index_metas.with_policy(policy),
            bloom_filters: self.bloom_filters.with_policy(policy),
            spatial_files: self.spatial_files.with_policy(policy),
            vector_refine_pages: self.vector_refine_pages.with_policy(policy),
            prune_results: self.prune_results.with_policy(policy),
            conditions: self.conditions.with_policy(policy),
            top_n_boundaries: self.top_n_boundaries.with_policy(policy),
            inverted: self.inverted.with_policy(policy),
            vector_indexes: self.vector_indexes.with_policy(policy),
            column_arrays: self.column_arrays.with_policy(policy),
            segment_zone_maps: self.segment_zone_maps.with_policy(policy),
            secondary_index: self.secondary_index.with_policy(policy),
        })
    }

    pub fn instance() -> Arc<Self> {
        GlobalInstance::get()
    }
}
