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
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use arrow_schema::Schema;
use chrono::Utc;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::FieldIndex;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::TableIndex;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storage::MultipartUploader;
use databend_storages_common_blocks::BlockParquetWriter;
use databend_storages_common_blocks::ColumnMultipartConfig;
use databend_storages_common_blocks::ColumnMultipartPlanner;
use databend_storages_common_blocks::NdvProvider;
use databend_storages_common_blocks::PlannedPart;
use databend_storages_common_blocks::SerializedParquet;
use databend_storages_common_blocks::StreamingParquetWriter;
use databend_storages_common_blocks::build_parquet_writer_properties;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::BloomIndexBuilder;
use databend_storages_common_index::INVERTED_INDEX_FILE_FORMAT_VERSION;
use databend_storages_common_index::Index;
use databend_storages_common_index::NgramArgs;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::meta::BlockHLL;
use databend_storages_common_table_meta::meta::BlockHLLState;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::BlockTopN;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::DraftVirtualColumnPathStatistics;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SpatialStatistics;
use databend_storages_common_table_meta::meta::StatisticsOfVectorColumns;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use opendal::Buffer;
use opendal::Operator;
use uuid::Uuid;

use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io::BlockSerialization;
use crate::io::BloomIndexState;
use crate::io::InvertedIndexBuilder;
use crate::io::InvertedIndexWriter;
use crate::io::JsonPathStatisticsBuilder;
use crate::io::SpatialIndexBuilder;
use crate::io::TableMetaLocationGenerator;
use crate::io::VectorIndexBuilder;
use crate::io::VirtualColumnBuilder;
use crate::io::VirtualColumnState;
use crate::io::WriteSettings;
use crate::io::create_inverted_index_builders;
use crate::io::write::BlockStatsBuilder;
use crate::io::write::SpatialIndexState;
use crate::io::write::block_index::PendingBlockIndexOutput;
use crate::io::write::block_index::PendingIndexFile;
use crate::io::write::block_index::PendingSpatialIndex;
use crate::io::write::block_index::PendingVectorIndex;
use crate::io::write::block_index::WrittenInvertedIndex;
use crate::io::write::block_index::collect_inverted_index_metas;
use crate::io::write::stream::ColumnStatisticsState;
use crate::io::write::stream::block_builder::ArrowParquetWriter::Initialized;
use crate::io::write::stream::block_builder::ArrowParquetWriter::InitializedStreaming;
use crate::io::write::stream::multipart::MultipartUploadSession;
use crate::operations::column_parquet_metas;

pub struct UninitializedArrowWriter {
    write_settings: WriteSettings,
    arrow_schema: Arc<Schema>,
    table_schema: TableSchemaRef,
    s3_multipart_uploader: Option<Arc<dyn MultipartUploader>>,
}
impl UninitializedArrowWriter {
    fn build_writer_properties(
        &self,
        cols_ndv_info: ColumnsNdvInfo,
    ) -> Arc<parquet::file::properties::WriterProperties> {
        let write_settings = &self.write_settings;
        let num_rows = cols_ndv_info.num_rows;

        Arc::new(build_parquet_writer_properties(
            write_settings.table_compression,
            write_settings.enable_parquet_dictionary,
            Some(cols_ndv_info),
            None,
            num_rows,
            self.table_schema.as_ref(),
            write_settings.data_page_rows,
            write_settings.data_page_bytes,
            write_settings.string_dictionary_page_size,
        ))
    }

    fn init(&self, cols_ndv_info: ColumnsNdvInfo) -> Result<BlockParquetWriter> {
        let writer_properties = self.build_writer_properties(cols_ndv_info);
        Ok(BlockParquetWriter::new(
            self.arrow_schema.clone(),
            writer_properties,
        ))
    }

    fn init_streaming(
        &self,
        cols_ndv_info: ColumnsNdvInfo,
        uploader: Arc<dyn MultipartUploader>,
    ) -> Result<StreamingArrowWriter> {
        let writer_properties = self.build_writer_properties(cols_ndv_info);
        Ok(StreamingArrowWriter {
            inner: StreamingParquetWriter::new(self.arrow_schema.clone(), writer_properties),
            planner: ColumnMultipartPlanner::new(ColumnMultipartConfig::default()),
            uploader,
            pending_parts: Vec::new(),
            session: None,
        })
    }
}

pub struct InitializedArrowWriter {
    inner: BlockParquetWriter,
}

pub struct StreamingArrowWriter {
    inner: StreamingParquetWriter,
    planner: ColumnMultipartPlanner,
    uploader: Arc<dyn MultipartUploader>,
    pending_parts: Vec<PlannedPart>,
    session: Option<MultipartUploadSession>,
}

pub enum ArrowParquetWriter {
    Uninitialized(UninitializedArrowWriter),
    Initialized(InitializedArrowWriter),
    InitializedStreaming(StreamingArrowWriter),
}
impl ArrowParquetWriter {
    fn new_uninitialized(
        write_settings: WriteSettings,
        table_schema: TableSchemaRef,
        s3_multipart_uploader: Option<Arc<dyn MultipartUploader>>,
    ) -> Self {
        let arrow_schema = Arc::new(table_schema.as_ref().into());
        ArrowParquetWriter::Uninitialized(UninitializedArrowWriter {
            write_settings,
            arrow_schema,
            table_schema,
            s3_multipart_uploader,
        })
    }

    fn start(&mut self, cols_ndv_info: ColumnsNdvInfo) -> Result<()> {
        let ArrowParquetWriter::Uninitialized(uninitialized) = self else {
            unreachable!("Unexpected writer state: ArrowParquetWriter has been initialized");
        };
        if let Some(uploader) = uninitialized.s3_multipart_uploader.clone() {
            let streaming = uninitialized.init_streaming(cols_ndv_info, uploader)?;
            *self = ArrowParquetWriter::InitializedStreaming(streaming);
        } else {
            let inner = uninitialized.init(cols_ndv_info)?;
            *self = ArrowParquetWriter::Initialized(InitializedArrowWriter { inner });
        }
        Ok(())
    }

    fn write(&mut self, block: DataBlock) -> Result<()> {
        match self {
            Initialized(writer) => {
                // The streaming writer encodes and compresses the block's columns immediately into
                // per-leaf column writers, so buffered memory is the compressed pages, not raw blocks.
                writer.inner.write_block(block)?;
            }
            InitializedStreaming(writer) => {
                writer.inner.write_block(block)?;
            }
            ArrowParquetWriter::Uninitialized(_) => {
                unreachable!("ArrowParquetWriter::write called before initialization");
            }
        }
        Ok(())
    }

    /// Encode all buffered blocks into a single row group, returning the per-column
    /// metadata together with the serialized parquet bytes as opendal chunks.
    fn finish(self, schema: &TableSchemaRef) -> Result<(HashMap<ColumnId, ColumnMeta>, Buffer)> {
        let SerializedParquet { payload, metadata } = match self {
            Initialized(writer) => writer.inner.finish()?,
            InitializedStreaming(writer) => {
                if writer.planner.has_uploaded() || writer.session.is_some() {
                    return Err(ErrorCode::Internal(
                        "ArrowParquetWriter::finish called on active multipart streaming writer",
                    ));
                }
                writer.inner.finish()?.into_single_put()?
            }
            ArrowParquetWriter::Uninitialized(_) => {
                unreachable!("ArrowParquetWriter::finish called before initialization");
            }
        };
        let col_metas = column_parquet_metas(&metadata, schema)?;
        Ok((col_metas, Buffer::from(payload)))
    }

    fn compressed_size(&self) -> usize {
        // Encoding happens eagerly in `write`, so the buffered compressed-page size is a live
        // estimate that `need_flush` can use directly.
        match self {
            Initialized(writer) => writer.inner.compressed_size(),
            InitializedStreaming(writer) => writer.inner.compressed_size(),
            ArrowParquetWriter::Uninitialized(_) => 0,
        }
    }
}

/// Prepared finalization state for a block whose data file is being uploaded via
/// S3 non-contiguous multipart upload.
pub(crate) struct PendingMultipartFinish {
    session: MultipartUploadSession,
    final_parts: Vec<PlannedPart>,
    serialized: BlockSerialization,
}

impl PendingMultipartFinish {
    /// Uploads remaining parts and completes the S3 multipart upload, returning
    /// the finalized [`BlockSerialization`] (`data_written == true`).
    pub(crate) async fn complete(self) -> Result<BlockSerialization> {
        let expected_size = self.serialized.block_meta.file_size as usize;
        self.session
            .finish_and_complete(self.final_parts, expected_size)
            .await?;
        Ok(self.serialized)
    }
}

pub struct ColumnsNdvInfo {
    cols_ndv: HashMap<ColumnId, usize>,
    num_rows: usize,
}

impl ColumnsNdvInfo {
    fn new(num_rows: usize, cols_ndv: HashMap<ColumnId, usize>) -> Self {
        Self { cols_ndv, num_rows }
    }
}
impl NdvProvider for ColumnsNdvInfo {
    fn column_ndv(&self, column_id: &ColumnId) -> Option<u64> {
        self.cols_ndv.get(column_id).map(|v| *v as u64)
    }
}

pub struct StreamBlockBuilder {
    properties: Arc<StreamBlockProperties>,
    block_writer: ArrowParquetWriter,
    block_location: Option<(Location, Uuid)>,
    inverted_index_writers: Vec<(String, InvertedIndexWriter)>,
    bloom_index_builder: BloomIndexBuilder,
    virtual_column_builder: Option<VirtualColumnBuilder>,
    json_path_statistics_builder: Option<JsonPathStatisticsBuilder>,
    vector_index_builder: Option<VectorIndexBuilder>,
    spatial_index_builder: Option<SpatialIndexBuilder>,
    block_stats_builder: BlockStatsBuilder,

    column_stats_state: ColumnStatisticsState,

    row_count: usize,
    block_size: usize,
}

impl StreamBlockBuilder {
    pub fn try_new_with_config(properties: Arc<StreamBlockProperties>) -> Result<Self> {
        let block_writer = match properties.write_settings.storage_format {
            FuseStorageFormat::Parquet => ArrowParquetWriter::new_uninitialized(
                properties.write_settings.clone(),
                properties.source_schema.clone(),
                properties.s3_multipart_uploader.clone(),
            ),
            FuseStorageFormat::Unsupported => {
                return Err(crate::unsupported_storage_format_error());
            }
        };

        let mut inverted_index_writers =
            Vec::with_capacity(properties.inverted_index_builders.len());
        for builder in &properties.inverted_index_builders {
            let location = builder.gen_inverted_index_location(&properties.meta_locations);
            let writer = InvertedIndexWriter::try_create(
                Arc::new(builder.schema.clone()),
                &builder.options,
                properties.operator.clone(),
                location.clone(),
                builder.user_dictionary.clone(),
            )?;
            inverted_index_writers.push((location, writer));
        }

        let bloom_index_builder = BloomIndexBuilder::create(
            properties.ctx.get_function_context()?,
            properties.write_settings.bloom_index_type,
            properties.bloom_columns_map.clone(),
            &properties.ngram_args,
        )?;

        let virtual_column_builder = properties.virtual_column_builder.clone();
        let json_path_statistics_builder = properties.json_path_statistics_builder.clone();
        let vector_index_builder = VectorIndexBuilder::try_create(
            &properties.table_indexes,
            properties.source_schema.clone(),
            true,
        )?;
        let spatial_index_builder = SpatialIndexBuilder::try_create(
            &properties.table_indexes,
            properties.source_schema.clone(),
            true,
        );
        let top_n = properties
            .top_n
            .as_ref()
            .map(|(top_n_columns_map, top_n_size)| (top_n_columns_map, *top_n_size));
        let block_stats_builder = BlockStatsBuilder::new(&properties.ndv_columns_map, top_n, None)?;
        let column_stats_state = ColumnStatisticsState::new(
            &properties.stats_columns,
            &properties.distinct_columns,
            &properties.write_settings.col_stats_truncate_lens,
        );
        Ok(StreamBlockBuilder {
            properties,
            block_writer,
            block_location: None,
            inverted_index_writers,
            bloom_index_builder,
            virtual_column_builder,
            json_path_statistics_builder,
            vector_index_builder,
            spatial_index_builder,
            block_stats_builder,
            row_count: 0,
            block_size: 0,
            column_stats_state,
        })
    }

    pub fn is_empty(&self) -> bool {
        self.row_count == 0
    }

    pub fn need_flush(&self) -> bool {
        let file_size = self.block_writer.compressed_size();
        self.row_count >= self.properties.block_thresholds.min_rows_per_block
            || self.block_size >= self.properties.block_thresholds.min_bytes_per_block * 2
            || (file_size >= self.properties.block_thresholds.min_compressed_per_block
                && self.block_size >= self.properties.block_thresholds.min_bytes_per_block)
    }

    pub fn write(&mut self, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }

        let had_existing_rows = self.row_count > 0;

        self.column_stats_state
            .add_block(&self.properties.source_schema, &block)?;
        self.bloom_index_builder.add_block(&block)?;
        self.block_stats_builder.add_block(&block)?;
        for (_, writer) in self.inverted_index_writers.iter_mut() {
            writer.add_block(&self.properties.source_schema, &block)?;
        }
        if let Some(ref mut virtual_column_builder) = self.virtual_column_builder {
            virtual_column_builder.add_block(&block)?;
        } else if let Some(ref mut statistics_builder) = self.json_path_statistics_builder {
            statistics_builder.add_block(&block)?;
        }
        if let Some(ref mut vector_index_builder) = self.vector_index_builder {
            vector_index_builder.add_block(&block)?;
        }
        if let Some(ref mut spatial_index_builder) = self.spatial_index_builder {
            spatial_index_builder.add_block(&block)?;
        }
        self.row_count += block.num_rows();
        self.block_size += block.estimate_block_size(block.num_columns());

        if !had_existing_rows {
            // Writer properties must be fixed before the ArrowWriter starts, so we rely on the first
            // block's NDV stats to heuristically configure the parquet writer.
            let mut cols_ndv = self.column_stats_state.peek_cols_ndv();
            cols_ndv.extend(self.block_stats_builder.peek_cols_ndv());
            self.block_writer
                .start(ColumnsNdvInfo::new(block.num_rows(), cols_ndv))?;
        }

        self.block_writer.write(block)?;

        // When S3 column streaming is active, plan any ready >= 5 MiB column parts so
        // the pipeline can upload and free them asynchronously before the next batch.
        if let InitializedStreaming(writer) = &mut self.block_writer {
            let est_scale = Self::estimate_growth_scale(
                &self.properties.block_thresholds,
                self.row_count,
                self.block_size,
            );
            let parts = writer
                .planner
                .plan_early_parts(&mut writer.inner, est_scale)?;
            if !parts.is_empty() {
                if writer.session.is_none() {
                    let (block_location, _) = self
                        .block_location
                        .get_or_insert_with(|| {
                            self.properties
                                .meta_locations
                                .gen_block_location(self.properties.table_meta_timestamps)
                        })
                        .clone();
                    writer.session = Some(MultipartUploadSession::new(
                        writer.uploader.clone(),
                        block_location.0,
                    ));
                }
                writer.pending_parts.extend(parts);
            }
        }
        Ok(())
    }

    pub fn has_pending_uploads(&self) -> bool {
        matches!(
            &self.block_writer,
            InitializedStreaming(writer) if !writer.pending_parts.is_empty()
        )
    }

    pub fn has_active_multipart(&self) -> bool {
        matches!(
            &self.block_writer,
            InitializedStreaming(writer)
                if writer.planner.has_uploaded()
                    || !writer.pending_parts.is_empty()
                    || writer.session.is_some()
        )
    }

    pub async fn upload_pending_parts(&mut self) -> Result<()> {
        let InitializedStreaming(writer) = &mut self.block_writer else {
            return Ok(());
        };
        let parts = std::mem::take(&mut writer.pending_parts);
        if parts.is_empty() {
            return Ok(());
        }
        let Some(session) = writer.session.as_mut() else {
            return Err(ErrorCode::Internal(
                "pending multipart parts exist without an active upload session",
            ));
        };
        session.upload_parts(parts).await
    }

    fn get_or_gen_block_location(&mut self) -> (Location, Uuid) {
        self.block_location
            .get_or_insert_with(|| {
                self.properties
                    .meta_locations
                    .gen_block_location(self.properties.table_meta_timestamps)
            })
            .clone()
    }

    fn estimate_growth_scale(
        thresholds: &BlockThresholds,
        row_count: usize,
        block_size: usize,
    ) -> f64 {
        let row_scale = if row_count > 0 {
            thresholds.min_rows_per_block as f64 / row_count as f64
        } else {
            1.0
        };
        let byte_scale = if block_size > 0 {
            (thresholds.min_bytes_per_block * 2) as f64 / block_size as f64
        } else {
            1.0
        };
        row_scale.min(byte_scale).clamp(1.0, 64.0)
    }

    fn finalize_non_data_artifacts(
        mut self,
    ) -> Result<(
        ArrowParquetWriter,
        FinalizedNonDataArtifacts,
        usize,
        usize,
        Arc<StreamBlockProperties>,
    )> {
        let (block_location, block_id) = self.get_or_gen_block_location();

        let bloom_index_location = self
            .properties
            .meta_locations
            .block_bloom_index_location(&block_id);
        let bloom_index = self.bloom_index_builder.finalize()?;
        let bloom_index_state = if let Some(bloom_index) = bloom_index {
            Some(BloomIndexState::from_bloom_index(
                &bloom_index,
                bloom_index_location,
            )?)
        } else {
            None
        };
        let mut column_distinct_count = bloom_index_state
            .as_ref()
            .map(|i| i.column_distinct_count.clone())
            .unwrap_or_default();
        let block_stats = self.block_stats_builder.finalize_with_top_n()?;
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
        let col_stats = self.column_stats_state.finalize(column_distinct_count);

        let mut written_inverted = Vec::with_capacity(self.inverted_index_writers.len());
        for (i, (location, writer)) in std::mem::take(&mut self.inverted_index_writers)
            .into_iter()
            .enumerate()
        {
            let sizes = writer.finalize()?;
            written_inverted.push(WrittenInvertedIndex {
                index_name: self.properties.inverted_index_builders[i].name.clone(),
                index_version: self.properties.inverted_index_builders[i].version.clone(),
                location: (location, INVERTED_INDEX_FILE_FORMAT_VERSION),
                bundle_size: sizes.bundle,
                total_size: sizes.bundle + sizes.siblings,
            });
        }
        let virtual_column_state =
            if let Some(ref mut virtual_column_builder) = self.virtual_column_builder {
                let virtual_column_state = virtual_column_builder
                    .finalize(&self.properties.write_settings, &block_location)?;
                Some(virtual_column_state)
            } else {
                None
            };
        let path_statistics = self
            .json_path_statistics_builder
            .as_mut()
            .map(JsonPathStatisticsBuilder::finalize)
            .or_else(|| {
                virtual_column_state
                    .as_ref()
                    .and_then(|state| state.draft_virtual_block_meta.path_statistics.clone())
            });
        let (vector_index_state, vector_stats) = if let Some(ref mut vector_index_builder) =
            self.vector_index_builder
        {
            let result = vector_index_builder.finalize_block(&self.properties.meta_locations)?;
            (result.files, result.statistics)
        } else {
            (Vec::new(), None)
        };

        let (spatial_index_state, spatial_stats) =
            if let Some(ref mut spatial_index_builder) = self.spatial_index_builder {
                let spatial_index_location = self
                    .properties
                    .meta_locations
                    .block_spatial_index_location();
                let spatial_result = spatial_index_builder.finalize(&spatial_index_location)?;
                (spatial_result.index_state, spatial_result.spatial_stats)
            } else {
                (None, None)
            };

        Ok((
            self.block_writer,
            FinalizedNonDataArtifacts {
                block_location,
                bloom_index_state,
                column_hlls,
                column_top_n,
                col_stats,
                written_inverted,
                virtual_column_state,
                path_statistics,
                vector_index_state,
                vector_stats,
                spatial_index_state,
                spatial_stats,
            },
            self.row_count,
            self.block_size,
            self.properties,
        ))
    }

    fn build_block_serialization(
        row_count: usize,
        block_size: usize,
        write_settings: &WriteSettings,
        artifacts: FinalizedNonDataArtifacts,
        col_metas: HashMap<ColumnId, ColumnMeta>,
        block_raw_data: Buffer,
        data_written: bool,
        file_size: u64,
    ) -> BlockSerialization {
        let FinalizedNonDataArtifacts {
            block_location,
            bloom_index_state,
            column_hlls,
            column_top_n,
            col_stats,
            written_inverted,
            virtual_column_state,
            path_statistics,
            vector_index_state,
            vector_stats,
            spatial_index_state,
            spatial_stats,
        } = artifacts;

        let vector_index_size = (!vector_index_state.is_empty())
            .then(|| vector_index_state.iter().map(|(meta, _)| meta.size).sum());
        let vector_index_metas =
            collect_inverted_index_metas(vector_index_state.iter().map(|(meta, _)| meta.clone()));

        let spatial_index_size = spatial_index_state.as_ref().map(|v| v.size);
        let spatial_index_location = spatial_index_state.as_ref().map(|v| v.location.clone());

        let mut inverted_index_size = None;
        let mut inverted_index_metas = Vec::with_capacity(written_inverted.len());
        for inverted in &written_inverted {
            inverted_index_size = Some(inverted_index_size.unwrap_or(0) + inverted.total_size);
            inverted_index_metas.push(inverted.to_block_index_meta());
        }
        let inverted_index_metas = collect_inverted_index_metas(inverted_index_metas);
        let block_meta = BlockMeta {
            row_count: row_count as u64,
            block_size: block_size as u64,
            file_size,
            col_stats,
            col_metas,
            // Stream block writing is only enabled for tables without a cluster key, so cluster
            // statistics cannot be produced on this path.
            cluster_stats: None,
            partition_stats: None,
            location: block_location,
            bloom_filter_index_location: bloom_index_state.as_ref().map(|v| v.location.clone()),
            bloom_filter_index_size: bloom_index_state
                .as_ref()
                .map(|v| v.size)
                .unwrap_or_default(),
            compression: write_settings.table_compression.into(),
            inverted_index_size,
            inverted_index_metas: Some(inverted_index_metas),
            vector_index_size,
            vector_index_location: None,
            vector_index_metas: Some(vector_index_metas),
            spatial_index_size,
            spatial_index_location,
            spatial_stats,
            vector_stats,
            create_on: Some(Utc::now()),
            ngram_filter_index_size: bloom_index_state
                .as_ref()
                .map(|v| v.ngram_size)
                .unwrap_or_default(),
            virtual_path_statistics: None,
            column_groups: Vec::new(),
            virtual_block_meta: None,
        };
        // Vector/spatial statistics already live in the block meta above; the pending output
        // only carries payloads awaiting upload.
        let block_indexes = PendingBlockIndexOutput {
            bloom: bloom_index_state.map(BloomIndexState::into_pending),
            inverted: written_inverted,
            vector: Some(PendingVectorIndex {
                files: vector_index_state,
                statistics: None,
            }),
            spatial: spatial_index_state.map(|state| PendingSpatialIndex {
                file: Some(PendingIndexFile {
                    location: state.location,
                    data: state.data,
                }),
                statistics: None,
            }),
        };
        BlockSerialization {
            block_raw_data,
            data_written,
            block_meta,
            block_indexes,
            virtual_column_state,
            path_statistics,
            column_hlls: column_hlls.map(BlockHLLState::Deserialized),
            column_top_n,
        }
    }

    pub fn finish(self) -> Result<BlockSerialization> {
        let (block_writer, artifacts, row_count, block_size, properties) =
            self.finalize_non_data_artifacts()?;
        let (col_metas, block_raw_data) = block_writer.finish(&properties.source_schema)?;
        let file_size = block_raw_data.len() as u64;
        Ok(Self::build_block_serialization(
            row_count,
            block_size,
            &properties.write_settings,
            artifacts,
            col_metas,
            block_raw_data,
            false,
            file_size,
        ))
    }

    pub(crate) fn finish_multipart_prepare(self) -> Result<PendingMultipartFinish> {
        let (block_writer, artifacts, row_count, block_size, properties) =
            self.finalize_non_data_artifacts()?;
        let InitializedStreaming(mut writer) = block_writer else {
            return Err(ErrorCode::Internal(
                "finish_multipart_prepare called on non-streaming block writer",
            ));
        };
        let finished = writer.inner.finish()?;
        let (final_parts, parquet_meta, file_size) = writer.planner.finish_parts(finished)?;
        let col_metas = column_parquet_metas(&parquet_meta, &properties.source_schema)?;

        let mut all_final_parts = std::mem::take(&mut writer.pending_parts);
        all_final_parts.extend(final_parts);

        let session = writer.session.ok_or_else(|| {
            ErrorCode::Internal("finish_multipart_prepare called without active upload session")
        })?;
        let serialized = Self::build_block_serialization(
            row_count,
            block_size,
            &properties.write_settings,
            artifacts,
            col_metas,
            Buffer::new(),
            true,
            file_size,
        );
        Ok(PendingMultipartFinish {
            session,
            final_parts: all_final_parts,
            serialized,
        })
    }
}

struct FinalizedNonDataArtifacts {
    block_location: Location,
    bloom_index_state: Option<BloomIndexState>,
    column_hlls: Option<BlockHLL>,
    column_top_n: Option<BlockTopN>,
    col_stats: HashMap<ColumnId, ColumnStatistics>,
    written_inverted: Vec<WrittenInvertedIndex>,
    virtual_column_state: Option<VirtualColumnState>,
    path_statistics: Option<HashMap<ColumnId, DraftVirtualColumnPathStatistics>>,
    vector_index_state: Vec<(BlockIndexMeta, PendingIndexFile)>,
    vector_stats: Option<StatisticsOfVectorColumns>,
    spatial_index_state: Option<SpatialIndexState>,
    spatial_stats: Option<HashMap<ColumnId, SpatialStatistics>>,
}

pub struct StreamBlockProperties {
    pub(crate) ctx: Arc<dyn TableContext>,
    pub(crate) operator: Operator,
    pub(crate) s3_multipart_uploader: Option<Arc<dyn MultipartUploader>>,
    pub(crate) write_settings: WriteSettings,
    pub(crate) block_thresholds: BlockThresholds,

    meta_locations: TableMetaLocationGenerator,
    source_schema: TableSchemaRef,

    stats_columns: Vec<(ColumnId, DataType)>,
    distinct_columns: Vec<(ColumnId, DataType)>,
    bloom_columns_map: BTreeMap<FieldIndex, TableField>,
    ndv_columns_map: BTreeMap<FieldIndex, TableField>,
    top_n: Option<(BTreeMap<FieldIndex, TableField>, usize)>,
    ngram_args: Vec<NgramArgs>,
    inverted_index_builders: Vec<InvertedIndexBuilder>,
    virtual_column_builder: Option<VirtualColumnBuilder>,
    json_path_statistics_builder: Option<JsonPathStatisticsBuilder>,
    table_meta_timestamps: TableMetaTimestamps,
    table_indexes: BTreeMap<String, TableIndex>,
}

impl StreamBlockProperties {
    pub fn try_create(
        ctx: Arc<dyn TableContext>,
        table: &FuseTable,
        kind: MutationKind,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<Arc<Self>> {
        let schema = table.schema();
        // remove virtual computed fields.
        let mut fields = schema
            .fields()
            .iter()
            .filter(|f| !matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_))))
            .cloned()
            .collect::<Vec<_>>();
        if !matches!(kind, MutationKind::Insert | MutationKind::Replace) {
            // add stream fields.
            for stream_column in table.stream_columns().iter() {
                fields.push(stream_column.table_field());
            }
        }

        let source_schema = Arc::new(TableSchema {
            fields,
            ..schema.as_ref().clone()
        });

        let write_settings = table.get_write_settings();

        let bloom_columns_map = table
            .bloom_index_cols
            .bloom_index_fields(source_schema.clone(), BloomIndex::supported_type)?;
        let ngram_args =
            FuseTable::create_ngram_index_args(&table.table_info.meta.indexes, &schema, true)?;
        let ndv_columns_map = table
            .approx_distinct_cols
            .distinct_column_fields(source_schema.clone(), RangeIndex::supported_table_type)?;
        let top_n = if matches!(kind, MutationKind::Insert) {
            table.append_top_n_columns(source_schema.clone())?
        } else {
            None
        };
        let bloom_ndv_columns = bloom_columns_map
            .values()
            .chain(ndv_columns_map.values())
            .map(|v| v.column_id())
            .collect::<HashSet<_>>();

        let inverted_index_builders = create_inverted_index_builders(table)?;

        // Recluster/compact/refresh materialize virtual columns and reuse the
        // path frequencies collected by VirtualColumnBuilder. Other mutations
        // only collect JSON path statistics.
        let (virtual_column_builder, json_path_statistics_builder) =
            if table.enable_virtual_column() {
                match kind {
                    MutationKind::Recluster | MutationKind::Compact | MutationKind::Refresh => (
                        VirtualColumnBuilder::try_create(
                            source_schema.clone(),
                            table.virtual_column_layout_policy(),
                        )
                        .ok(),
                        None,
                    ),
                    _ => (
                        None,
                        JsonPathStatisticsBuilder::try_create(
                            source_schema.clone(),
                            table.virtual_column_layout_policy(),
                        )
                        .ok(),
                    ),
                }
            } else {
                (None, None)
            };

        let mut stats_columns = vec![];
        let mut distinct_columns = vec![];
        let leaf_fields = source_schema.leaf_fields();
        for field in leaf_fields.iter() {
            let column_id = field.column_id();
            let data_type = DataType::from(field.data_type());
            if RangeIndex::supported_type(&data_type) {
                stats_columns.push((column_id, data_type.clone()));
                if !bloom_ndv_columns.contains(&column_id) {
                    distinct_columns.push((column_id, data_type));
                }
            }
        }
        let table_indexes = table.table_info.meta.indexes.clone();
        let s3_multipart_uploader = table.create_s3_multipart_uploader(&ctx)?;
        Ok(Arc::new(StreamBlockProperties {
            ctx,
            operator: table.get_operator(),
            s3_multipart_uploader,
            meta_locations: table.meta_location_generator().clone(),
            block_thresholds: table.get_block_thresholds(),
            source_schema,
            write_settings,
            virtual_column_builder,
            json_path_statistics_builder,
            stats_columns,
            distinct_columns,
            bloom_columns_map,
            ngram_args,
            inverted_index_builders,
            table_meta_timestamps,
            table_indexes,
            ndv_columns_map,
            top_n,
        }))
    }
}
