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
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::time::Instant;

use arrow_schema::Schema;
use chrono::Utc;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::LimitMemGuard;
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
use databend_storages_common_blocks::ColumnWiseParquetWriter;
use databend_storages_common_blocks::SerializedParquet;
use databend_storages_common_blocks::blocks_to_parquet_with_stats;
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
use databend_storages_common_table_meta::meta::encode_column_hll;
use opendal::Buffer;
use opendal::Operator;

use crate::FuseStorageFormat;
use crate::io::BlockStatsBuilder;
use crate::io::BloomIndexState;
use crate::io::FuseCaches;
use crate::io::TableMetaLocationGenerator;
use crate::io::write::JsonPathStatisticsBuilder;
use crate::io::write::SpatialIndexState;
use crate::io::write::VirtualColumnBuilder;
use crate::io::write::VirtualColumnState;
use crate::io::write::WriteSettings;
use crate::io::write::block_index::BlockIndexSpec;
use crate::io::write::block_index::BlockIndexWriteContext;
use crate::io::write::block_index::PendingBlockIndexOutput;
use crate::io::write::block_index::PendingIndexFile;
use crate::io::write::block_index::collect_inverted_index_metas;
use crate::operations::column_parquet_metas;
use crate::statistics::ClusterStatsGenerator;
use crate::statistics::ClusterStatsState;
use crate::statistics::gen_columns_statistics;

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
    let schema = Arc::new(schema.remove_virtual_computed_fields());
    match write_settings.storage_format {
        FuseStorageFormat::Parquet => {
            let SerializedParquet { payload, metadata } = blocks_to_parquet_with_stats(
                &schema,
                vec![block],
                write_settings.table_compression,
                write_settings.enable_parquet_dictionary,
                None,
                column_stats,
                write_settings.data_page_rows,
                write_settings.data_page_bytes,
                write_settings.string_dictionary_page_size,
            )?;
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

#[derive(Debug)]
pub struct BlockSerialization {
    /// `Some(buf)` when the block data file still needs to be written; `None` when the
    /// block data file has already been uploaded (e.g. via column-wise or streaming multipart).
    pub block_raw_data: Option<Buffer>,
    pub block_meta: BlockMeta,
    pub block_indexes: PendingBlockIndexOutput,
    pub virtual_column_state: Option<VirtualColumnState>,
    pub path_statistics: Option<HashMap<ColumnId, DraftVirtualColumnPathStatistics>>,
    pub column_hlls: Option<BlockHLLState>,
    pub column_top_n: Option<BlockTopN>,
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
    pub block_index_specs: Vec<Arc<dyn BlockIndexSpec>>,
    pub virtual_column_builder: Option<VirtualColumnBuilder>,
    pub json_path_statistics_builder: Option<JsonPathStatisticsBuilder>,
    pub table_meta_timestamps: TableMetaTimestamps,
    /// Indicates whether column_hlls should be serialized into RawBlockHLL
    /// - true: Output as BlockHLLState::Serialized(RawBlockHLL)
    /// - false: Output as BlockHLLState::Deserialized(BlockHLL)
    pub serialize_hll: bool,
    /// Writes column group files, under the column group prefix, instead of block files.
    pub column_group_file: bool,
}

impl BlockBuilder {
    pub fn build<F>(&self, data_block: DataBlock, f: F) -> Result<BlockSerialization>
    where F: Fn(DataBlock, &ClusterStatsGenerator) -> Result<ClusterStatsState> {
        let (mut serialized, data_block) = self.prepare(data_block, f)?;
        let (col_metas, buffer) = serialize_block_with_column_stats(
            &self.write_settings,
            &self.source_schema,
            Some(&serialized.block_meta.col_stats),
            data_block,
        )?;
        serialized.block_meta.file_size = buffer.len() as u64;
        serialized.block_meta.col_metas = col_metas;
        serialized.block_raw_data = Some(buffer);
        Ok(serialized)
    }

    /// Like [`Self::build`], but defers parquet encoding: returns a [`ColumnWiseParquetWriter`]
    /// that encodes one column at a time so each can be uploaded before the next is encoded.
    /// The returned `block_meta` has `file_size == 0` and empty `col_metas`; the caller fills
    /// them in once the upload completes. Only valid for [`FuseStorageFormat::Parquet`].
    pub fn build_column_wise<F>(
        &self,
        data_block: DataBlock,
        f: F,
    ) -> Result<(BlockSerialization, ColumnWiseParquetWriter, TableSchemaRef)>
    where
        F: Fn(DataBlock, &ClusterStatsGenerator) -> Result<ClusterStatsState>,
    {
        let (serialized, data_block) = self.prepare(data_block, f)?;
        let schema = Arc::new(self.source_schema.remove_virtual_computed_fields());
        let props = build_parquet_writer_properties(
            self.write_settings.table_compression,
            self.write_settings.enable_parquet_dictionary,
            Some(&serialized.block_meta.col_stats),
            None,
            data_block.num_rows(),
            &schema,
            self.write_settings.data_page_rows,
            self.write_settings.data_page_bytes,
            self.write_settings.string_dictionary_page_size,
        );
        let arrow_schema = Arc::new(Schema::from(schema.as_ref()));
        let writer = ColumnWiseParquetWriter::new(arrow_schema, Arc::new(props), data_block)?;
        Ok((serialized, writer, schema))
    }

    /// Everything in [`Self::build`] except encoding the data block itself.
    fn prepare<F>(&self, data_block: DataBlock, f: F) -> Result<(BlockSerialization, DataBlock)>
    where F: Fn(DataBlock, &ClusterStatsGenerator) -> Result<ClusterStatsState> {
        let partition_stats = self
            .cluster_stats_gen
            .extract_partition_stats(&data_block)?;
        let ClusterStatsState {
            cluster_stats,
            data_block,
            column_min_max,
        } = f(data_block, &self.cluster_stats_gen)?;
        let (block_location, block_id) = if self.column_group_file {
            self.meta_locations
                .gen_column_group_location(self.table_meta_timestamps)
        } else {
            self.meta_locations
                .gen_block_location(self.table_meta_timestamps)
        };

        let index_context = BlockIndexWriteContext {
            func_ctx: self.ctx.get_function_context()?,
            physical_schema: self.source_schema.clone(),
            meta_locations: self.meta_locations.clone(),
            bloom_location: self.meta_locations.block_bloom_index_location(&block_id),
            operator: self.operator.clone(),
            write_settings: self.write_settings.clone(),
        };
        let index_writers = self
            .block_index_specs
            .iter()
            .map(|spec| spec.new_writer(index_context.clone()))
            .collect::<Result<Vec<_>>>()?;

        let mut block_indexes = PendingBlockIndexOutput::default();
        for mut index_writer in index_writers {
            index_writer.write(&data_block)?;
            block_indexes.merge(index_writer.finish()?)?;
        }

        let mut column_distinct_count = block_indexes
            .bloom
            .as_ref()
            .map(|i| i.column_distinct_count.clone())
            .unwrap_or_default();

        let top_n = self
            .top_n
            .as_ref()
            .map(|(top_n_columns_map, top_n_size)| (top_n_columns_map, *top_n_size));
        let mut block_stats_builder = BlockStatsBuilder::new(&self.ndv_columns_map, top_n, None)?;
        block_stats_builder.add_block(&data_block)?;
        let block_stats = block_stats_builder.finalize_with_top_n()?;
        let (column_hlls, column_top_n) = if let Some(stats) = block_stats {
            (
                (!stats.hll.is_empty()).then_some(stats.hll),
                (!stats.top_n.is_empty()).then_some(stats.top_n),
            )
        } else {
            (None, None)
        };
        if let Some(hlls) = &column_hlls {
            for (key, val) in hlls {
                if let Entry::Vacant(entry) = column_distinct_count.entry(*key) {
                    entry.insert(val.count());
                }
            }
        }

        let vector_stats = block_indexes
            .vector
            .as_mut()
            .and_then(|vector| vector.statistics.take());
        let spatial_stats = block_indexes
            .spatial
            .as_mut()
            .and_then(|spatial| spatial.statistics.take());

        let virtual_column_state =
            if let Some(ref virtual_column_builder) = self.virtual_column_builder {
                let mut virtual_column_builder = virtual_column_builder.clone();
                virtual_column_builder.add_block(&data_block)?;
                let virtual_column_state =
                    virtual_column_builder.finalize(&self.write_settings, &block_location)?;
                Some(virtual_column_state)
            } else {
                None
            };
        let path_statistics = if virtual_column_state.is_some() {
            virtual_column_state
                .as_ref()
                .and_then(|state| state.draft_virtual_block_meta.path_statistics.clone())
        } else if let Some(ref statistics_builder) = self.json_path_statistics_builder {
            let mut statistics_builder = statistics_builder.clone();
            statistics_builder.add_block(&data_block)?;
            Some(statistics_builder.finalize())
        } else {
            None
        };

        let row_count = data_block.num_rows() as u64;
        let col_stats = gen_columns_statistics(
            &data_block,
            Some(column_distinct_count),
            &self.source_schema,
            &self.write_settings.col_stats_truncate_lens,
            column_min_max,
        )?;

        let block_size = data_block.estimate_block_size(data_block.num_columns()) as u64;
        let mut inverted_index_size = None;
        let mut inverted_index_metas = Vec::with_capacity(block_indexes.inverted.len());
        for inverted in &block_indexes.inverted {
            inverted_index_size = Some(inverted_index_size.unwrap_or(0) + inverted.total_size);
            inverted_index_metas.push(inverted.to_block_index_meta());
        }
        let inverted_index_metas = collect_inverted_index_metas(inverted_index_metas);
        let block_meta = BlockMeta {
            row_count,
            block_size,
            file_size: 0,
            col_stats,
            col_metas: HashMap::new(),
            cluster_stats,
            partition_stats,
            location: block_location,
            bloom_filter_index_location: block_indexes
                .bloom
                .as_ref()
                .map(|v| v.file.location.clone()),
            bloom_filter_index_size: block_indexes
                .bloom
                .as_ref()
                .map(|v| v.file.size())
                .unwrap_or_default(),
            ngram_filter_index_size: block_indexes.bloom.as_ref().and_then(|v| v.ngram_size),
            vector_index_size: block_indexes
                .vector
                .as_ref()
                .filter(|v| !v.files.is_empty())
                .map(|v| v.files.iter().map(|(_, file)| file.size()).sum()),
            vector_index_location: None,
            vector_index_metas: Some(collect_inverted_index_metas(
                block_indexes
                    .vector
                    .as_ref()
                    .into_iter()
                    .flat_map(|v| v.files.iter().map(|(meta, _)| meta.clone())),
            )),
            spatial_index_size: block_indexes
                .spatial
                .as_ref()
                .and_then(|v| v.file.as_ref())
                .map(|file| file.size()),
            spatial_index_location: block_indexes
                .spatial
                .as_ref()
                .and_then(|v| v.file.as_ref())
                .map(|file| file.location.clone()),
            spatial_stats,
            vector_stats,
            compression: self.write_settings.table_compression.into(),
            inverted_index_size,
            inverted_index_metas: Some(inverted_index_metas),
            virtual_path_statistics: None,
            column_groups: Vec::new(),
            virtual_block_meta: None,
            create_on: Some(Utc::now()),
        };

        let column_hlls = column_hlls
            .map(|hlls| {
                if self.serialize_hll {
                    encode_column_hll(&hlls).map(BlockHLLState::Serialized)
                } else {
                    Ok(BlockHLLState::Deserialized(hlls))
                }
            })
            .transpose()?;
        let serialized = BlockSerialization {
            block_raw_data: None,
            block_meta,
            block_indexes,
            virtual_column_state,
            path_statistics,
            column_hlls,
            column_top_n,
        };
        Ok((serialized, data_block))
    }
}

pub struct BlockWriter;

impl BlockWriter {
    fn build_extended_block_meta(
        block_meta: BlockMeta,
        column_hlls: Option<BlockHLLState>,
        column_top_n: Option<BlockTopN>,
        virtual_column_state: Option<&VirtualColumnState>,
        path_statistics: Option<HashMap<ColumnId, DraftVirtualColumnPathStatistics>>,
    ) -> ExtendedBlockMeta {
        let draft_virtual_block_meta = match (
            virtual_column_state
                .and_then(|state| state.draft_virtual_block_meta.virtual_columns.clone()),
            path_statistics,
        ) {
            (None, None) => None,
            (virtual_columns, path_statistics) => Some(DraftVirtualBlockMeta {
                virtual_columns,
                path_statistics,
            }),
        };
        ExtendedBlockMeta {
            block_meta,
            draft_virtual_block_meta,
            column_hlls,
            column_top_n,
        }
    }

    pub async fn write_down(
        dal: &Operator,
        mut serialized: BlockSerialization,
    ) -> Result<ExtendedBlockMeta> {
        if let Some(raw) = serialized.block_raw_data.take() {
            Self::write_down_data_block(dal, raw, &serialized.block_meta.location.0).await?;
        }
        Self::write_down_except_data(dal, serialized).await
    }

    /// Write indexes and virtual columns of an already-uploaded data block, returning its meta.
    pub async fn write_down_except_data(
        dal: &Operator,
        serialized: BlockSerialization,
    ) -> Result<ExtendedBlockMeta> {
        let extended_block_meta = Self::build_extended_block_meta(
            serialized.block_meta,
            serialized.column_hlls,
            serialized.column_top_n,
            serialized.virtual_column_state.as_ref(),
            serialized.path_statistics,
        );

        Self::write_down_block_indexes(dal, serialized.block_indexes).await?;
        Self::write_down_virtual_column_state(dal, serialized.virtual_column_state).await?;

        Ok(extended_block_meta)
    }

    /// Concurrent counterpart to [`Self::write_down`]: writes the serialized data block,
    /// block indexes, and virtual column state in parallel.
    pub async fn write_down_serialized_block_concurrent(
        dal: &Operator,
        serialized: BlockSerialization,
    ) -> Result<ExtendedBlockMeta> {
        let block_location = serialized.block_meta.location.0.clone();
        let extended_block_meta = Self::build_extended_block_meta(
            serialized.block_meta,
            serialized.column_hlls,
            serialized.column_top_n,
            serialized.virtual_column_state.as_ref(),
            serialized.path_statistics,
        );

        let write_data_fut = async {
            if let Some(raw) = serialized.block_raw_data {
                Self::write_down_data_block(dal, raw, &block_location).await?;
            }
            Ok::<_, ErrorCode>(())
        };
        tokio::try_join!(
            write_data_fut,
            Self::write_down_block_indexes(dal, serialized.block_indexes),
            Self::write_down_virtual_column_state(dal, serialized.virtual_column_state),
        )?;

        Ok(extended_block_meta)
    }

    pub async fn write_down_block_indexes(
        dal: &Operator,
        block_indexes: PendingBlockIndexOutput,
    ) -> Result<()> {
        if let Some(bloom) = block_indexes.bloom {
            let start = Instant::now();
            let size = bloom.file.write(dal).await?;
            metrics_inc_block_index_write_nums(1);
            metrics_inc_block_index_write_nums(size);
            metrics_inc_block_index_write_milliseconds(start.elapsed().as_millis() as u64);
        }
        if let Some(vector) = block_indexes.vector {
            Self::write_down_vector_index_files(dal, vector.files).await?;
        }
        if let Some(file) = block_indexes.spatial.and_then(|spatial| spatial.file) {
            let start = Instant::now();
            let size = file.write(dal).await?;
            metrics_inc_block_spatial_index_write_nums(1);
            metrics_inc_block_spatial_index_write_bytes(size);
            metrics_inc_block_spatial_index_write_milliseconds(start.elapsed().as_millis() as u64);
        }
        Ok(())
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

    /// Writes a bloom index to a new path, or one no cache holds: a rebuilt missing index.
    pub async fn write_down_bloom_index_state(
        dal: &Operator,
        bloom_index_state: Option<BloomIndexState>,
    ) -> Result<()> {
        if let Some(index_state) = bloom_index_state {
            let start = Instant::now();

            let location = &index_state.location.0;
            // Owned before the write: an allocation failing after it would skip the eviction.
            let evicted = [location.clone()];
            write_data(index_state.data, dal, location).await?;
            // The path may have been read before, missing: the disk cache keeps no such entry,
            // but a unit read of it may be queued.
            DiskCachedStorage::new(dal.clone())
                .evict_objects(&evicted)
                .await?;

            metrics_inc_block_index_write_nums(1);
            metrics_inc_block_index_write_nums(index_state.size);
            metrics_inc_block_index_write_milliseconds(start.elapsed().as_millis() as u64);
        }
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
        spatial_index_state: Option<SpatialIndexState>,
    ) -> Result<()> {
        if let Some(spatial_index_state) = spatial_index_state {
            let start = Instant::now();

            let location = &spatial_index_state.location.0;
            let index_size = spatial_index_state.size;
            write_data(spatial_index_state.data, dal, location).await?;

            metrics_inc_block_spatial_index_write_nums(1);
            metrics_inc_block_spatial_index_write_bytes(index_size);
            metrics_inc_block_spatial_index_write_milliseconds(start.elapsed().as_millis() as u64);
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
