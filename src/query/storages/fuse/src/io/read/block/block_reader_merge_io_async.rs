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

use std::collections::HashMap;
use std::collections::HashSet;
use std::time::Instant;

use bytes::BytesMut;
use databend_common_base::runtime::UnlimitedFuture;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_metrics::cache::metrics_inc_cache_miss_bytes;
use databend_common_metrics::storage::*;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::TableDataCacheKey;
use databend_storages_common_cache::UnitsRead;
use databend_storages_common_cache::kinds::column;
use databend_storages_common_io::MergeIOReadResult;
use databend_storages_common_io::MergeIOReader;
use databend_storages_common_io::OwnerMemory;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockDataFile;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnMeta;
use opendal::Buffer;

use crate::BlockReadResult;
use crate::io::BlockReadContext;
use crate::io::BlockReader;
use crate::io::FuseCaches;
use crate::io::read::block::parquet::ColumnEncoding;

impl BlockReader {
    #[async_backtrace::framed]
    pub async fn read_columns_data_by_merge_io(
        &self,
        settings: &ReadSettings,
        location: &str,
        columns_meta: &HashMap<ColumnId, ColumnMeta>,
        ignore_column_ids: &Option<HashSet<ColumnId>>,
    ) -> Result<BlockReadResult> {
        self.read_context()
            .read_columns_data_by_merge_io(settings, location, columns_meta, ignore_column_ids)
            .await
    }

    /// Reads the projected columns of a block from each of its data files at the same time.
    #[async_backtrace::framed]
    pub async fn read_files_by_merge_io(
        &self,
        settings: &ReadSettings,
        files: &[BlockDataFile<'_>],
        ignore_column_ids: &Option<HashSet<ColumnId>>,
    ) -> Result<BlockReadResult> {
        self.read_context()
            .read_files_by_merge_io(settings, files, ignore_column_ids)
            .await
    }
}

impl BlockReader {
    /// Reads the projected columns of `block` but `ignore_column_ids`, as
    /// [`Self::read_files_by_merge_io`] does. A block in one file whose columns no cache may
    /// hold, and whose columns to read hold at least half of the file, is read with one request
    /// for the whole file, instead of a request per merged range of column chunks.
    #[async_backtrace::framed]
    pub async fn read_block_files(
        &self,
        settings: &ReadSettings,
        block: &BlockMeta,
        ignore_column_ids: &Option<HashSet<ColumnId>>,
    ) -> Result<BlockReadResult> {
        let context = self.read_context();
        if !self.reads_whole_file(block, ignore_column_ids) {
            return context
                .read_files_by_merge_io(settings, &block.data_files(), ignore_column_ids)
                .await;
        }
        context
            .read_whole_file(
                &block.location.0,
                block.file_size,
                &block.col_metas,
                ignore_column_ids,
            )
            .await
    }

    /// The bytes of `block` that [`Self::read_block_files`] reads with `settings`: the merged
    /// reads, with the bytes between the column chunks they read.
    pub fn block_files_read_size(
        &self,
        settings: &ReadSettings,
        block: &BlockMeta,
        ignore_column_ids: &Option<HashSet<ColumnId>>,
    ) -> u64 {
        if self.reads_whole_file(block, ignore_column_ids) {
            return block.file_size;
        }
        block
            .data_files()
            .iter()
            .map(|file| {
                let ranges = self
                    .projected_column_metas(file.col_metas, ignore_column_ids)
                    .map(|meta| {
                        let (offset, len) = meta.offset_length();
                        offset..offset + len
                    });
                MergeIOReader::merge_ranges(settings, &self.operator, ranges).merged_bytes()
            })
            .sum()
    }

    /// The chunks in `col_metas` of the projected columns but `ignore_column_ids`.
    fn projected_column_metas<'a>(
        &'a self,
        col_metas: &'a HashMap<ColumnId, ColumnMeta>,
        ignore_column_ids: &'a Option<HashSet<ColumnId>>,
    ) -> impl Iterator<Item = &'a ColumnMeta> + 'a {
        self.project_indices
            .values()
            .filter(move |(column_id, _, _)| {
                ignore_column_ids
                    .as_ref()
                    .is_none_or(|ignored| !ignored.contains(column_id))
            })
            .filter_map(move |(column_id, _, _)| col_metas.get(column_id))
    }

    fn projected_bytes(
        &self,
        block: &BlockMeta,
        ignore_column_ids: &Option<HashSet<ColumnId>>,
    ) -> u64 {
        self.read_context()
            .project_indices()
            .values()
            .filter(|(column_id, _, _)| {
                ignore_column_ids
                    .as_ref()
                    .is_none_or(|ignored| !ignored.contains(column_id))
            })
            .filter_map(|(column_id, _, _)| block.column_meta(column_id))
            .map(|meta| meta.offset_length().1)
            .sum()
    }

    fn reads_whole_file(
        &self,
        block: &BlockMeta,
        ignore_column_ids: &Option<HashSet<ColumnId>>,
    ) -> bool {
        if block.is_split() {
            return false;
        }
        let cached = FuseCaches::instance()
            .column_arrays
            .with_policy(self.policy)
            .is_enabled()
            || DiskCachedStorage::new(self.operator.clone())
                .uses_disk(CacheKind::of::<column::Data>(), self.policy.disk);
        // A file that also holds the chunks of dropped or ignored columns is read by range.
        !cached && self.projected_bytes(block, ignore_column_ids) * 2 >= block.file_size
    }
}

impl BlockReadContext {
    /// The projected columns of the file at `location`, of `len` bytes, read with one request.
    async fn read_whole_file(
        &self,
        location: &str,
        len: u64,
        columns_meta: &HashMap<ColumnId, ColumnMeta>,
        ignore_column_ids: &Option<HashSet<ColumnId>>,
    ) -> Result<BlockReadResult> {
        metrics_inc_remote_io_read_parts(1);
        let start = Instant::now();
        let op = self.operator().clone();
        let buffer = UnlimitedFuture::create(async move {
            let reader = op.reader(location).await?;
            // One exact-sized buffer, charged to the reading query, as merge IO reads.
            let mut buf = BytesMut::with_capacity(len as usize);
            reader.read_into(&mut buf, 0..len).await?;
            Ok::<_, opendal::Error>(Buffer::from(buf.freeze()))
        })
        .await
        .map_err(|err| self.file_owner.missing_file_error("Block file", err.into()))?;
        metrics_inc_remote_io_read_milliseconds(start.elapsed().as_millis() as u64);
        metrics_inc_remote_io_seeks(1);
        metrics_inc_remote_io_read_bytes(len);
        metrics_inc_remote_io_seeks_after_merged(1);
        metrics_inc_remote_io_read_bytes_after_merged(len);
        Profile::record_usize_profile(ProfileStatisticsName::ScanBytesFromRemote, len as usize);

        let mut columns_chunk_offsets = HashMap::with_capacity(columns_meta.len());
        for (column_id, _, _) in self.project_indices().values() {
            if ignore_column_ids
                .as_ref()
                .is_some_and(|ignored| ignored.contains(column_id))
            {
                continue;
            }
            if let Some(column_meta) = columns_meta.get(column_id) {
                let (offset, len) = column_meta.offset_length();
                let range = offset as usize..(offset + len) as usize;
                columns_chunk_offsets.insert(*column_id, (0, range));
            }
        }
        let fetched = MergeIOReadResult::create(
            OwnerMemory::create(vec![(0, buffer)]),
            columns_chunk_offsets,
            location.to_string(),
        );
        let block_read_res = BlockReadResult::from(UnitsRead {
            cached: HashMap::new(),
            fetched,
        });
        self.report_cache_metrics(&block_read_res, std::iter::once(&(0..len)));
        Ok(block_read_res)
    }

    /// Reads the projected columns of a block from each of its data files at the same time.
    #[async_backtrace::framed]
    pub async fn read_files_by_merge_io(
        &self,
        settings: &ReadSettings,
        files: &[BlockDataFile<'_>],
        ignore_column_ids: &Option<HashSet<ColumnId>>,
    ) -> Result<BlockReadResult> {
        if let [file] = files {
            return self
                .read_columns_data_by_merge_io(
                    settings,
                    file.location,
                    file.col_metas,
                    ignore_column_ids,
                )
                .await;
        }
        let reads = files.iter().map(|file| {
            self.read_columns_data_by_merge_io(
                settings,
                file.location,
                file.col_metas,
                ignore_column_ids,
            )
        });
        let results = futures::future::try_join_all(reads).await?;
        Ok(BlockReadResult::merge(results))
    }

    #[async_backtrace::framed]
    pub async fn read_columns_data_by_merge_io(
        &self,
        settings: &ReadSettings,
        location: &str,
        columns_meta: &HashMap<ColumnId, ColumnMeta>,
        ignore_column_ids: &Option<HashSet<ColumnId>>,
    ) -> Result<BlockReadResult> {
        // Perf
        {
            metrics_inc_remote_io_read_parts(1);
        }

        let mut ranges = vec![];
        // for async read, try using table data cache (if enabled in settings)
        let column_array_cache = &FuseCaches::instance()
            .column_arrays
            .with_policy(self.policy());
        let mut cached_column_array = vec![];

        let column_cache_key_builder = ColumnCacheKeyBuilder::new(location);

        for (column_id, _, data_type) in self.project_indices().values() {
            if let Some(ignore_column_ids) = ignore_column_ids {
                if ignore_column_ids.contains(column_id) {
                    continue;
                }
            }

            if let Some(column_meta) = columns_meta.get(column_id) {
                let (offset, len) = column_meta.offset_length();

                let column_array_cache_key = column_cache_key_builder.array_cache_key(
                    column_id,
                    column_meta,
                    &ColumnEncoding::cache_type_key(self.column_encoding(*column_id), data_type),
                );

                // first, check in memory table data cache
                // column_array_cache
                // Bytes are reported as from memory, not from the data cache.
                if let Some(cache_array) =
                    column_array_cache.lookup(column_array_cache_key.as_ref())
                {
                    // Record bytes scanned from memory cache (table data only)
                    Profile::record_usize_profile(
                        ProfileStatisticsName::ScanBytesFromMemory,
                        len as usize,
                    );
                    cached_column_array.push((*column_id, cache_array));
                    continue;
                }
                if column_array_cache.is_enabled() {
                    metrics_inc_cache_miss_bytes(len, column_array_cache.name());
                }

                // Not in memory: the column chunk, from the block meta, is a unit of the disk
                // cache. Its range comes from the meta, not from the merged IO, so the key is
                // the same whatever the query's projection.
                ranges.push((*column_id, offset..(offset + len)));
            }
        }

        let units = DiskCachedStorage::new(self.operator().clone())
            .read_units(
                CacheKind::of::<column::Data>(),
                location,
                &ranges,
                self.policy().disk,
                settings,
            )
            .await
            .map_err(|err| self.file_owner.missing_file_error("Block file", err))?;
        let remote: Vec<_> = ranges
            .iter()
            .filter(|(id, _)| !units.cached.contains_key(id))
            .map(|(_, range)| range.clone())
            .collect();
        for range in &remote {
            let len = range.end - range.start;
            metrics_inc_remote_io_seeks(1);
            metrics_inc_remote_io_read_bytes(len);
            Profile::record_usize_profile(ProfileStatisticsName::ScanBytesFromRemote, len as usize);
        }

        let block_read_res = BlockReadResult::from(units).with_column_arrays(cached_column_array);

        self.report_cache_metrics(&block_read_res, remote.iter());

        Ok(block_read_res)
    }
}

struct ColumnCacheKeyBuilder<'a> {
    block_path: &'a str,
}

impl<'a> ColumnCacheKeyBuilder<'a> {
    fn new(block_path: &'a str) -> Self {
        Self { block_path }
    }
    fn array_cache_key(
        &self,
        column_id: &ColumnId,
        column_meta: &ColumnMeta,
        data_type: &str,
    ) -> TableDataCacheKey {
        let (offset, len) = column_meta.offset_length();
        TableDataCacheKey::new(self.block_path, *column_id, offset, len, data_type)
    }
}
