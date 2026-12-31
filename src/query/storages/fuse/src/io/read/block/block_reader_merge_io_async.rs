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

use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::types::DataType;
use databend_common_metrics::cache::metrics_inc_cache_miss_bytes;
use databend_common_metrics::storage::*;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::TableDataCacheKey;
use databend_storages_common_cache::UnitsRead;
use databend_storages_common_cache::kinds::column;
use databend_storages_common_io::MergeIOReader;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_io::TrimmedRead;
use databend_storages_common_table_meta::meta::BlockDataFile;
use databend_storages_common_table_meta::meta::ColumnMeta;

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

impl BlockReadContext {
    /// Reads the projected columns of a block from each of its data files at the same time.
    #[async_backtrace::framed]
    pub async fn read_files_by_merge_io(
        &self,
        settings: &ReadSettings,
        files: &[BlockDataFile<'_>],
        ignore_column_ids: &Option<HashSet<ColumnId>>,
    ) -> Result<BlockReadResult> {
        let (extra, adjusted) = self
            .stored_fallback()
            .map(|fb| fb.extra_io_for_files(files, self.project_indices(), ignore_column_ids))
            .unwrap_or_default();
        let ignore = adjusted.as_ref().map_or(ignore_column_ids, |_| &adjusted);
        if let [file] = files {
            return self
                .read_file_extra(settings, file.location, file.col_metas, ignore, &extra)
                .await;
        }
        let reads = files.iter().map(|file| {
            self.read_file_extra(settings, file.location, file.col_metas, ignore, &extra)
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
        let file = BlockDataFile {
            location,
            col_metas: columns_meta,
            compression: databend_storages_common_table_meta::meta::Compression::None,
        };
        self.read_files_by_merge_io(settings, &[file], ignore_column_ids)
            .await
    }

    #[async_backtrace::framed]
    async fn read_file_extra(
        &self,
        settings: &ReadSettings,
        location: &str,
        columns_meta: &HashMap<ColumnId, ColumnMeta>,
        ignore_column_ids: &Option<HashSet<ColumnId>>,
        extra_columns: &[(ColumnId, DataType)],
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

        for (column_id, data_type) in self
            .project_indices()
            .values()
            .map(|(id, _, dt)| (id, dt))
            .chain(extra_columns.iter().map(|(id, dt)| (id, dt)))
        {
            if let Some(ignore_column_ids) = ignore_column_ids {
                if ignore_column_ids.contains(column_id) {
                    continue;
                }
            }

            if let Some(column_meta) = columns_meta.get(column_id) {
                let (offset, len) = column_meta.offset_length();
                if matches!(data_type.remove_nullable(), DataType::Variant) {
                    Profile::record_usize_profile(
                        ProfileStatisticsName::VariantScanBytes,
                        len as usize,
                    );
                }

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
        let bytes = record_remote(&units);
        let block_read_res = BlockReadResult::from(units).with_column_arrays(cached_column_array);
        self.report_cache_metrics(&block_read_res, bytes);
        Ok(block_read_res)
    }

    pub(crate) async fn read_trimmed(
        &self,
        location: &str,
        plan: TrimmedRead,
    ) -> Result<BlockReadResult> {
        let fetched = MergeIOReader::read_trimmed(self.operator().clone(), location, plan)
            .await
            .map_err(|err| self.file_owner.missing_file_error("Block file", err))?;
        let units = UnitsRead {
            fetched,
            cached: HashMap::new(),
        };
        let bytes = record_remote(&units);
        let result = BlockReadResult::from(units);
        self.report_cache_metrics(&result, bytes);
        Ok(result)
    }
}

fn record_remote(units: &UnitsRead) -> usize {
    let mut bytes = 0;
    for (_, range) in units.fetched.columns_chunk_offsets.values() {
        let len = range.len();
        metrics_inc_remote_io_seeks(1);
        metrics_inc_remote_io_read_bytes(len as u64);
        Profile::record_usize_profile(ProfileStatisticsName::ScanBytesFromRemote, len);
        bytes += len;
    }
    bytes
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
