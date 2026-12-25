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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::LimitMemGuard;
use databend_common_base::runtime::MemoryMeter;
use databend_common_base::runtime::MemorySnapshot;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FieldIndex;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::local_block_meta_serde;
use databend_common_metrics::storage::metrics_inc_block_index_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_index_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_index_write_nums;
use databend_common_metrics::storage::metrics_inc_block_spatial_index_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_spatial_index_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_spatial_index_write_nums;
use databend_common_metrics::storage::metrics_inc_block_vector_index_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_vector_index_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_vector_index_write_nums;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_virtual_column_write_nums;
use databend_common_metrics::storage::metrics_inc_block_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_write_nums;
use databend_storages_common_blocks::SerializedParquet;
use databend_storages_common_blocks::build_parquet_writer_properties;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_table_meta::meta::BlockHLLState;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::BlockTopN;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::DraftVirtualBlockMeta;
use databend_storages_common_table_meta::meta::DraftVirtualColumnPathStatistics;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use opendal::Buffer;
use opendal::Operator;

use super::FuseBlockWriteOptions;
use super::FuseBlockWriter;
use super::parquet_block_writer::ParquetBlockWriter;
use crate::FuseStorageFormat;
use crate::io::BloomIndexState;
use crate::io::FuseCaches;
use crate::io::TableMetaLocationGenerator;
use crate::io::granule_index::GranuleIndexSpec;
use crate::io::granule_index::materialize_cluster_key_columns;
use crate::io::write::GranuleIndexState;
use crate::io::write::JsonPathStatisticsBuilder;
use crate::io::write::SpatialIndexState;
use crate::io::write::VirtualColumnBuilder;
use crate::io::write::VirtualColumnState;
use crate::io::write::WriteSettings;
use crate::io::write::block_index::BlockIndexSpec;
use crate::io::write::block_index::PendingBlockIndexOutput;
use crate::io::write::block_index::PendingIndexFile;
use crate::operations::column_parquet_metas;
use crate::statistics::ClusterStatsGenerator;
use crate::statistics::ClusterStatsState;

pub fn serialize_block(
    write_settings: &WriteSettings,
    schema: &TableSchemaRef,
    block: DataBlock,
) -> Result<(HashMap<ColumnId, ColumnMeta>, Buffer)> {
    serialize_block_with_column_stats(write_settings, schema, None, block)
}

pub fn serialize_block_with_column_stats(
    write_settings: &WriteSettings,
    schema: &TableSchemaRef,
    column_stats: Option<&StatisticsOfColumns>,
    block: DataBlock,
) -> Result<(HashMap<ColumnId, ColumnMeta>, Buffer)> {
    GlobalIORuntime::debug_assert_not_on_io_runtime("parquet block serialize");
    let schema = Arc::new(schema.remove_virtual_computed_fields());
    match write_settings.storage_format {
        FuseStorageFormat::Parquet => {
            // Plain write: `granule_rows = None`, no page-boundary forcing, no granule index.
            let props = Arc::new(build_parquet_writer_properties(
                write_settings.table_compression,
                write_settings.enable_parquet_dictionary,
                column_stats,
                None,
                block.num_rows(),
                &schema,
                write_settings.data_page_rows,
                write_settings.data_page_bytes,
                write_settings.string_dictionary_page_size,
            ));
            let mut writer = ParquetBlockWriter::new(props, schema.clone(), None);
            writer.write(block)?;
            let SerializedParquet {
                payload, metadata, ..
            } = writer.finish_plain()?;
            let meta = column_parquet_metas(&metadata, &schema)?;
            Ok((meta, Buffer::from(payload)))
        }
        FuseStorageFormat::Unsupported => Err(crate::unsupported_storage_format_error()),
    }
}

/// Take ownership here to avoid extra copy. Accepts anything convertible to an opendal
/// `Buffer`, including a multi-chunk `Buffer` that is written out without consolidation.
#[async_backtrace::framed]
pub async fn write_data(
    data: impl Into<Buffer>,
    data_accessor: &Operator,
    location: &str,
) -> Result<()> {
    data_accessor.write(location, data).await?;

    Ok(())
}

/// Blocks whose build and upload take at least this long log their stage timings.
const SLOW_BLOCK_WRITE: Duration = Duration::from_secs(1);

/// The time each stage of building one block took, for the log of slow block writes.
#[derive(Debug, Default)]
pub struct BlockWriteTimings {
    stages: Vec<(String, Duration)>,
    /// `(stage, peak, retained)` bytes the stage allocated less what it freed, counted on
    /// the threads that ran it and on this node only: the most at once, and what was left
    /// when the block was built. `build` covers the whole build. A stage that frees what an
    /// earlier stage allocated counts less than it holds; what other threads allocate for a
    /// stage, as uploads do, is not counted, and what they free is still counted as held.
    memory: Vec<(String, usize, usize)>,
    /// Bytes of the rows written into the block, as the writer received them.
    input_bytes: usize,
    /// Memory of the query and the process at the points of the build and the upload.
    snapshots: Vec<(&'static str, MemorySnapshot)>,
}

/// The memory each stage of building one block allocates, by stage name.
#[derive(Default)]
pub struct BlockWriteMeters {
    meters: Vec<(String, MemoryMeter)>,
}

impl BlockWriteMeters {
    /// Runs `f` with its allocations accounted to the stage `name`.
    pub fn track<T>(&mut self, name: &str, f: impl FnOnce() -> T) -> T {
        let index = match self.meters.iter().position(|(stage, _)| stage == name) {
            Some(index) => index,
            None => {
                self.meters.push((name.to_string(), MemoryMeter::default()));
                self.meters.len() - 1
            }
        };
        self.meters[index].1.track(f)
    }

    /// Moves the peak and retained bytes of every stage into `timings`, renaming the stages
    /// `rename` maps.
    pub fn report_into(self, timings: &mut BlockWriteTimings, rename: impl Fn(&str) -> String) {
        for (name, meter) in self.meters {
            timings.add_memory(&rename(&name), meter.peak_bytes(), meter.bytes());
        }
    }
}

impl BlockWriteTimings {
    /// Adds `elapsed` to the stage `name`.
    pub fn add(&mut self, name: &str, elapsed: Duration) {
        match self.stages.iter_mut().find(|(stage, _)| stage == name) {
            Some((_, total)) => *total += elapsed,
            None => self.stages.push((name.to_string(), elapsed)),
        }
    }

    /// Runs `f` and adds its time to the stage `name`.
    pub fn time<T>(&mut self, name: &str, f: impl FnOnce() -> T) -> T {
        let start = Instant::now();
        let result = f();
        self.add(name, start.elapsed());
        result
    }

    fn total(&self) -> Duration {
        self.stages.iter().map(|(_, elapsed)| *elapsed).sum()
    }

    /// Adds the peak and retained bytes of the stage `name`.
    pub fn add_memory(&mut self, name: &str, peak: usize, retained: usize) {
        match self.memory.iter_mut().find(|(stage, _, _)| stage == name) {
            Some((_, total_peak, total_retained)) => {
                *total_peak = (*total_peak).max(peak);
                *total_retained += retained;
            }
            None => self.memory.push((name.to_string(), peak, retained)),
        }
    }

    pub fn add_input_bytes(&mut self, bytes: usize) {
        self.input_bytes += bytes;
    }

    /// Records the memory of the query and the process at `point`.
    pub fn snapshot(&mut self, point: &'static str) {
        self.snapshots.push((point, MemorySnapshot::current()));
    }

    /// `stage=peak/retained` MiB of every stage that allocated, the largest peak first.
    fn report_memory(&self) -> String {
        let mut stages = self
            .memory
            .iter()
            .filter(|(_, peak, retained)| *peak > 0 || *retained > 0)
            .collect::<Vec<_>>();
        stages.sort_by_key(|(_, peak, _)| std::cmp::Reverse(*peak));
        stages
            .iter()
            .map(|(name, peak, retained)| format!("{name}={}/{}", peak >> 20, retained >> 20))
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// `[point: query=.. query_peak=.. process=..]` MiB of every snapshot, in order.
    fn report_snapshots(&self) -> String {
        self.snapshots
            .iter()
            .map(|(point, snapshot)| format!("[{point}: {snapshot}]"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// `stage=milliseconds` of every stage, the longest first.
    fn report(&self) -> String {
        let mut stages = self.stages.iter().collect::<Vec<_>>();
        stages.sort_by_key(|(_, elapsed)| std::cmp::Reverse(*elapsed));
        stages
            .iter()
            .map(|(name, elapsed)| format!("{name}={}", elapsed.as_millis()))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

#[derive(Debug)]
#[doc(hidden)]
pub struct PendingBlockSerialization {
    pub(crate) block_raw_data: Buffer,
    pub(crate) block_meta: BlockMeta,
    pub(crate) block_indexes: crate::io::write::block_index::PendingBlockIndexOutput,
    pub(crate) virtual_column_state: Option<VirtualColumnState>,
    pub(crate) path_statistics: Option<HashMap<ColumnId, DraftVirtualColumnPathStatistics>>,
    pub(crate) granule_index_state: Option<GranuleIndexState>,
    pub(crate) granule_index_payloads: Vec<crate::io::granule_index::PendingGranuleIndexPayload>,
    pub(crate) column_hlls: Option<BlockHLLState>,
    pub(crate) column_top_n: Option<BlockTopN>,
    pub(crate) timings: BlockWriteTimings,
}

impl PendingBlockSerialization {
    /// Uploads the block and the files it refers to. `concurrent` uploads them in parallel,
    /// timed as a single stage.
    async fn write_down(self, dal: &Operator, concurrent: bool) -> Result<ExtendedBlockMeta> {
        let block_location = self.block_meta.location.0.clone();
        let mut build = self.timings;
        let mut upload = BlockWriteTimings::default();
        let file_size = self.block_raw_data.len();
        let virtual_columns = self
            .virtual_column_state
            .as_ref()
            .and_then(|state| state.draft_virtual_block_meta.virtual_columns.clone());
        let virtual_column_size = virtual_columns
            .as_ref()
            .map_or(0, |meta| meta.virtual_column_size);

        let data = BlockWriter::write_down_data_block(dal, self.block_raw_data, &block_location);
        let indexes = BlockWriter::write_down_indexes(dal, self.block_indexes);
        let granule_index = BlockWriter::write_down_granule_index_files(
            dal,
            self.granule_index_state,
            self.granule_index_payloads,
        );
        let virtual_column =
            BlockWriter::write_down_virtual_column_state(dal, self.virtual_column_state);
        if concurrent {
            let start = Instant::now();
            tokio::try_join!(data, indexes, granule_index, virtual_column)?;
            upload.add("upload_concurrent", start.elapsed());
        } else {
            let start = Instant::now();
            data.await?;
            upload.add("upload_data", start.elapsed());

            let start = Instant::now();
            indexes.await?;
            upload.add("upload_indexes", start.elapsed());

            let start = Instant::now();
            granule_index.await?;
            upload.add("upload_granule_index", start.elapsed());

            let start = Instant::now();
            virtual_column.await?;
            upload.add("upload_virtual_columns", start.elapsed());
        }
        build.snapshot("uploaded");

        if build.total() + upload.total() >= SLOW_BLOCK_WRITE {
            log::info!(
                event = "fuse.block_write_stages",
                location = block_location,
                rows = self.block_meta.row_count,
                block_size = self.block_meta.block_size,
                file_size,
                virtual_column_size,
                inverted_index_size = self.block_meta.inverted_index_size.unwrap_or(0),
                bloom_index_size = self.block_meta.bloom_filter_index_size,
                build_ms = build.total().as_millis() as u64,
                upload_ms = upload.total().as_millis() as u64,
                build_stages = build.report(),
                upload_stages = upload.report(),
                input_bytes = build.input_bytes,
                build_memory_peak_retained_mib = build.report_memory(),
                memory_mib = build.report_snapshots();
                "Block write stages"
            );
        }
        let draft_virtual_block_meta = match (virtual_columns, self.path_statistics) {
            (None, None) => None,
            (virtual_columns, path_statistics) => Some(DraftVirtualBlockMeta {
                virtual_columns,
                path_statistics,
            }),
        };

        Ok(ExtendedBlockMeta {
            block_meta: self.block_meta,
            draft_virtual_block_meta,
            column_hlls: self.column_hlls,
            column_top_n: self.column_top_n,
        })
    }
}

#[derive(Debug)]
pub enum BlockSerialization {
    #[doc(hidden)]
    Pending(PendingBlockSerialization),
    Written(ExtendedBlockMeta),
}

local_block_meta_serde!(BlockSerialization);

#[typetag::serde(name = "block_serialization_meta")]
impl BlockMetaInfo for BlockSerialization {}

#[derive(Clone)]
pub struct BlockBuilder {
    pub ctx: Arc<dyn TableContext>,
    pub operator: Operator,
    pub meta_locations: TableMetaLocationGenerator,
    pub source_schema: TableSchemaRef,
    pub write_settings: WriteSettings,
    pub cluster_stats_gen: ClusterStatsGenerator,
    pub bloom_columns_map: BTreeMap<FieldIndex, TableField>,
    pub ndv_columns_map: BTreeMap<FieldIndex, TableField>,
    pub top_n: Option<(BTreeMap<FieldIndex, TableField>, usize)>,
    /// One spec per declared granule-level index; empty makes the granule-level write path a no-op.
    pub granule_index_specs: Vec<Arc<dyn GranuleIndexSpec>>,
    pub block_index_specs: Vec<Arc<dyn BlockIndexSpec>>,
    pub virtual_column_builder: Option<VirtualColumnBuilder>,
    pub json_path_statistics_builder: Option<JsonPathStatisticsBuilder>,
    pub table_meta_timestamps: TableMetaTimestamps,
    /// Indicates whether column_hlls should be serialized into RawBlockHLL.
    pub serialize_hll: bool,
    /// Writes column group files, under the column group prefix, instead of block files.
    pub column_group_file: bool,
    /// Reset partial blocks to level 0 so they remain compactable. Recluster preserves
    /// the level because it tracks passes over the data.
    pub demote_partial_level: bool,
}

impl BlockBuilder {
    pub fn build<F>(&self, data_block: DataBlock, f: F) -> Result<BlockSerialization>
    where F: Fn(DataBlock, &ClusterStatsGenerator) -> Result<ClusterStatsState> {
        let prepare_start = Instant::now();
        let partition_stats = self
            .cluster_stats_gen
            .extract_partition_stats(&data_block)?;
        // `column_min_max` short-circuits the inline `gen_columns_statistics` pass; the
        // streaming `ColumnStatisticsState` used by `FuseBlockWriter` does not consume it.
        let ClusterStatsState {
            cluster_stats,
            data_block,
            column_min_max: _,
        } = f(data_block, &self.cluster_stats_gen)?;
        let granule_cluster_columns = if self.write_settings.index_granularity.is_some() {
            materialize_cluster_key_columns(
                &data_block,
                &self.cluster_stats_gen,
                self.cluster_stats_gen.granule_cluster_key_offsets(),
            )?
        } else {
            None
        };
        let options = FuseBlockWriteOptions::from_block_builder_parts(
            self.ctx.clone(),
            self.operator.clone(),
            self.meta_locations.clone(),
            self.source_schema.clone(),
            self.write_settings.clone(),
            self.cluster_stats_gen.block_thresholds(),
            self.bloom_columns_map.clone(),
            self.ndv_columns_map.clone(),
            self.top_n.clone(),
            self.block_index_specs.clone(),
            self.virtual_column_builder.clone(),
            self.json_path_statistics_builder.clone(),
            self.granule_index_specs.clone(),
            granule_cluster_columns,
            self.table_meta_timestamps,
            self.serialize_hll,
            self.column_group_file,
            cluster_stats,
            self.demote_partial_level,
            partition_stats,
        )?;
        let mut writer = FuseBlockWriter::create(options)?;
        writer.add_timing("prepare", prepare_start.elapsed());
        writer.write(data_block)?;
        writer.finish()
    }
}

pub struct BlockWriter;

impl BlockWriter {
    pub async fn write_down(
        dal: &Operator,
        pending: PendingBlockSerialization,
    ) -> Result<ExtendedBlockMeta> {
        pending.write_down(dal, false).await
    }

    /// Concurrent counterpart to [`Self::write_down`]: writes the data block, its indexes,
    /// granule index files, and virtual columns in parallel. A block the writer already
    /// wrote is returned as is.
    pub async fn write_down_serialized_block_concurrent(
        dal: &Operator,
        serialized: BlockSerialization,
    ) -> Result<ExtendedBlockMeta> {
        match serialized {
            BlockSerialization::Pending(pending) => pending.write_down(dal, true).await,
            BlockSerialization::Written(meta) => Ok(meta),
        }
    }

    pub async fn write_down_data_block(
        dal: &Operator,
        raw_block_data: Buffer,
        block_location: &str,
    ) -> Result<()> {
        let start = Instant::now();
        let size = raw_block_data.len();

        write_data(raw_block_data, dal, block_location).await?;

        metrics_inc_block_write_nums(1);
        metrics_inc_block_write_bytes(size as u64);
        metrics_inc_block_write_milliseconds(start.elapsed().as_millis() as u64);

        Ok(())
    }

    pub async fn write_down_indexes(dal: &Operator, output: PendingBlockIndexOutput) -> Result<()> {
        if let Some(index) = output.bloom {
            let start = Instant::now();
            let size = index.file.write(dal).await?;
            metrics_inc_block_index_write_nums(1);
            metrics_inc_block_index_write_bytes(size);
            metrics_inc_block_index_write_milliseconds(start.elapsed().as_millis() as u64);
        }
        // Inverted indexes were written while the block was built.
        if let Some(index) = output.vector {
            Self::write_down_vector_index_files(dal, index.files).await?;
        }
        if let Some(index) = output.spatial
            && let Some(file) = index.file
        {
            let start = Instant::now();
            let size = file.write(dal).await?;
            metrics_inc_block_spatial_index_write_nums(1);
            metrics_inc_block_spatial_index_write_bytes(size);
            metrics_inc_block_spatial_index_write_milliseconds(start.elapsed().as_millis() as u64);
        }
        Ok(())
    }

    /// Writes a bloom index to a new path, or one no cache holds: a rebuilt missing index.
    pub async fn write_down_bloom_index_state(
        dal: &Operator,
        state: Option<BloomIndexState>,
    ) -> Result<()> {
        let Some(state) = state else {
            return Ok(());
        };
        let start = Instant::now();
        let size = state.data.len() as u64;
        let location = &state.location.0;
        // Owned before the write: an allocation failing after it would skip the eviction.
        let evicted = [location.clone()];
        write_data(state.data, dal, location).await?;
        // The path may have been read before, missing: the disk cache keeps no such entry,
        // but a unit read of it may be queued.
        DiskCachedStorage::new(dal.clone())
            .evict_objects(&evicted)
            .await?;
        metrics_inc_block_index_write_nums(1);
        metrics_inc_block_index_write_bytes(size);
        metrics_inc_block_index_write_milliseconds(start.elapsed().as_millis() as u64);
        Ok(())
    }

    /// Rewrites a bloom index in place (ngram refresh) and drops the old one from the caches:
    /// its meta and the filters `old_filter_keys` from memory, after the write, as a reader
    /// may have put them back meanwhile from the file as it still was; its bytes from the disk
    /// cache. The write and the evictions run to their end on the IO runtime when the caller
    /// is cancelled: a rewrite that went through leaves no stale entry.
    pub async fn rewrite_bloom_index_state(
        dal: &Operator,
        index_state: BloomIndexState,
        old_filter_keys: Vec<String>,
    ) -> Result<()> {
        let dal = dal.clone();
        GlobalIORuntime::instance()
            .spawn(async move {
                let location = index_state.location.0.clone();
                Self::write_down_bloom_index_state(&dal, Some(index_state)).await?;
                // Not held to the query's memory limit, which the task keeps.
                let _unlimited = LimitMemGuard::enter_unlimited();
                let caches = FuseCaches::instance();
                caches.index_metas.bloom.evict(&location);
                for key in &old_filter_keys {
                    caches.bloom_filters.evict(key);
                }
                Ok(())
            })
            .await
            .map_err(|e| ErrorCode::Internal(format!("bloom index rewrite task failed: {e}")))?
    }

    pub(crate) async fn write_down_vector_index_files(
        dal: &Operator,
        files: Vec<(BlockIndexMeta, PendingIndexFile)>,
    ) -> Result<()> {
        for (_, file) in files {
            let start = Instant::now();
            let size = file.write(dal).await?;
            metrics_inc_block_vector_index_write_nums(1);
            metrics_inc_block_vector_index_write_bytes(size);
            metrics_inc_block_vector_index_write_milliseconds(start.elapsed().as_millis() as u64);
        }
        Ok(())
    }

    pub async fn write_down_spatial_index_state(
        dal: &Operator,
        state: Option<SpatialIndexState>,
    ) -> Result<()> {
        let Some(state) = state else {
            return Ok(());
        };
        let start = Instant::now();
        let size = state.data.len() as u64;
        write_data(state.data, dal, &state.location.0).await?;
        metrics_inc_block_spatial_index_write_nums(1);
        metrics_inc_block_spatial_index_write_bytes(size);
        metrics_inc_block_spatial_index_write_milliseconds(start.elapsed().as_millis() as u64);
        Ok(())
    }

    pub async fn write_down_granule_index_state(
        dal: &Operator,
        granule_index_state: Option<GranuleIndexState>,
    ) -> Result<()> {
        let Some(state) = granule_index_state else {
            return Ok(());
        };
        if let Some(mins) = state.mins {
            write_data(mins.data, dal, &mins.layout.location.0).await?;
        }
        write_data(state.offsets.data, dal, &state.offsets.layout.location.0).await
    }

    /// Writes the granule index files of a block and the granule-level index payloads.
    async fn write_down_granule_index_files(
        dal: &Operator,
        granule_index_state: Option<GranuleIndexState>,
        payloads: Vec<crate::io::granule_index::PendingGranuleIndexPayload>,
    ) -> Result<()> {
        Self::write_down_granule_index_state(dal, granule_index_state).await?;
        for payload in payloads {
            write_data(payload.data, dal, &payload.location.0).await?;
        }
        Ok(())
    }

    pub async fn write_down_virtual_column_state(
        dal: &Operator,
        virtual_column_state: Option<VirtualColumnState>,
    ) -> Result<()> {
        if let Some(virtual_column_state) = virtual_column_state {
            let Some(virtual_columns) = &virtual_column_state
                .draft_virtual_block_meta
                .virtual_columns
            else {
                return Ok(());
            };
            if virtual_columns.virtual_column_size == 0 {
                return Ok(());
            }
            let start = Instant::now();

            let index_size = virtual_columns.virtual_column_size;
            let location = &virtual_columns.virtual_location.0;
            write_data(virtual_column_state.data, dal, location).await?;
            metrics_inc_block_virtual_column_write_nums(1);
            metrics_inc_block_virtual_column_write_bytes(index_size);
            metrics_inc_block_virtual_column_write_milliseconds(start.elapsed().as_millis() as u64);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Unit tests run without the tracking allocator, so the meters read 0 here; the meter
    // itself is tested in `databend-common-base`.
    #[test]
    fn test_block_write_memory_report() {
        let mut timings = BlockWriteTimings::default();
        BlockWriteMeters::default().report_into(&mut timings, str::to_string);
        timings.add_memory("encode", 4 << 20, 1 << 20);
        timings.add_memory("index_write[bloom]", 8 << 20, 0);
        timings.add_memory("index_write[bloom]", 2 << 20, 0);
        timings.add_memory("unused", 0, 0);
        timings.snapshot("built");

        // Largest peak first, peaks of repeated stages kept at their maximum, idle stages
        // left out.
        assert_eq!(timings.report_memory(), "index_write[bloom]=8/0 encode=4/1");
        assert!(
            timings.report_snapshots().starts_with("[built: query="),
            "{}",
            timings.report_snapshots()
        );
    }
}
