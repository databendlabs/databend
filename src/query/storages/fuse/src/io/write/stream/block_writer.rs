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
use std::time::Duration;
use std::time::Instant;

use chrono::Utc;
use databend_common_base::runtime::MemoryMeter;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockSize;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::FieldIndex;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_storages_common_blocks::NdvProvider;
use databend_storages_common_blocks::build_parquet_writer_properties;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::Index;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::meta::BlockHLLState;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ClusterStatistics;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::PartitionStatistics;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::encode_column_hll;
use databend_storages_common_table_meta::meta::pack_vector_statistics;
use opendal::Buffer;
use opendal::Operator;

use super::super::parquet_block_writer::GranuleWriteSettings;
use super::super::parquet_block_writer::ParquetBlockOutput;
use super::super::parquet_block_writer::ParquetBlockWriter;
use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io::BlockSerialization;
use crate::io::BlockWriteMeters;
use crate::io::BlockWriteTimings;
use crate::io::JsonPathStatisticsBuilder;
use crate::io::PendingBlockSerialization;
use crate::io::TableMetaLocationGenerator;
use crate::io::VirtualColumnBuilder;
use crate::io::WriteSettings;
use crate::io::granule_index::GranuleIndexSpec;
use crate::io::granule_index::build_granule_index_specs;
use crate::io::write::BlockColumnSketchesBuilder;
use crate::io::write::GranuleIndexState;
use crate::io::write::block_index::BlockIndexSpec;
use crate::io::write::block_index::BlockIndexWriteContext;
use crate::io::write::block_index::BlockIndexWriter;
use crate::io::write::block_index::PendingBlockIndexOutput;
use crate::io::write::block_index::PendingIndexFile;
use crate::io::write::block_index::collect_block_index_metas;
use crate::io::write::block_index::create_block_index_specs;
use crate::io::write::stream::ColumnStatisticsState;
use crate::io::write::stream::cluster_statistics::ClusterStatisticsBuilder;
use crate::io::write::stream::cluster_statistics::ClusterStatisticsState;

struct ColumnsNdvInfo {
    cols_ndv: HashMap<ColumnId, usize>,
}

impl NdvProvider for ColumnsNdvInfo {
    fn column_ndv(&self, column_id: &ColumnId) -> Option<u64> {
        self.cols_ndv.get(column_id).map(|v| *v as u64)
    }
}

/// Standard FUSE block writer driven by complete `DataBlock` inputs. It retains serialized
/// payloads in memory and returns a pending block serialization for asynchronous upload.
pub struct FuseBlockWriter {
    properties: Arc<FuseBlockWriteOptions>,
    /// The block's location, fixed at construction (not at `finish`): granule-index builders stream
    /// their payload files to storage as granules seal, so payload paths — derived from this — must
    /// exist before the first block is written.
    block_location: Location,
    /// `None` until the first block arrives: props depend on first-block NDV, so creation is
    /// deferred to `write`.
    block_writer: Option<ParquetBlockWriter>,
    block_index_writers: Vec<Box<dyn BlockIndexWriter>>,
    virtual_column_builder: Option<VirtualColumnBuilder>,
    json_path_statistics_builder: Option<JsonPathStatisticsBuilder>,
    column_sketches_builder: BlockColumnSketchesBuilder,

    cluster_stats_state: ClusterStatisticsState,
    column_stats_state: ColumnStatisticsState,

    row_count: usize,
    block_size: usize,

    /// The time of each stage, for the log of slow block writes.
    timings: BlockWriteTimings,
    /// The name of each block index writer, for the indexes that have one.
    index_names: Vec<Option<String>>,
    /// The time each block index writer spent on the rows written.
    index_write_times: Vec<Duration>,
    /// The memory each stage allocates, for the same log; block index writers are named by
    /// position until `finish` knows their kind.
    meters: BlockWriteMeters,
    /// The memory the whole build allocates, and holds when it ends.
    build_meter: MemoryMeter,
}

impl FuseBlockWriter {
    pub fn create(properties: Arc<FuseBlockWriteOptions>) -> Result<Self> {
        // Reject unsupported formats up front so the deferred `write` can assume Parquet.
        if matches!(
            properties.write_settings.storage_format,
            FuseStorageFormat::Unsupported
        ) {
            return Err(crate::unsupported_storage_format_error());
        }

        let (block_location, block_id) = if properties.column_group_file {
            properties
                .meta_locations
                .gen_column_group_location(properties.table_meta_timestamps)
        } else {
            properties
                .meta_locations
                .gen_block_location(properties.table_meta_timestamps)
        };

        let func_ctx = properties.ctx.get_function_context()?;
        let index_context = BlockIndexWriteContext {
            func_ctx,
            physical_schema: properties.source_schema.clone(),
            block_location: block_location.clone(),
            meta_locations: properties.meta_locations.clone(),
            table_meta_timestamps: properties.table_meta_timestamps,
            bloom_location: properties
                .meta_locations
                .block_bloom_index_location(&block_id),
            operator: properties.operator.clone(),
            write_settings: properties.write_settings.clone(),
        };
        let mut block_index_writers = Vec::with_capacity(properties.block_index_specs.len());
        let mut index_names = Vec::with_capacity(properties.block_index_specs.len());
        for spec in &properties.block_index_specs {
            block_index_writers.push(spec.new_writer(index_context.clone())?);
            index_names.push(spec.index_name().map(str::to_string));
        }

        let virtual_column_builder = properties.virtual_column_builder.clone();
        let json_path_statistics_builder = properties.json_path_statistics_builder.clone();
        let top_n = properties
            .top_n
            .as_ref()
            .map(|(columns, size)| (columns, *size));
        let column_sketches_builder =
            BlockColumnSketchesBuilder::new(&properties.ndv_columns_map, top_n, None)?;
        let cluster_stats_state =
            ClusterStatisticsState::new(properties.cluster_stats_builder.clone());
        let mut column_stats_state = ColumnStatisticsState::new(
            &properties.stats_columns,
            &properties.distinct_columns,
            &properties.write_settings.col_stats_truncate_lens,
        );
        if properties.exact_distinct {
            column_stats_state = column_stats_state.with_exact_distinct();
        }
        Ok(FuseBlockWriter {
            properties,
            block_location,
            block_writer: None,
            block_index_writers,
            virtual_column_builder,
            json_path_statistics_builder,
            column_sketches_builder,
            row_count: 0,
            block_size: 0,
            column_stats_state,
            cluster_stats_state,
            timings: BlockWriteTimings::default(),
            index_write_times: vec![Duration::ZERO; index_names.len()],
            index_names,
            meters: BlockWriteMeters::default(),
            build_meter: MemoryMeter::default(),
        })
    }

    /// Adds time spent on this block outside the writer to its stage timings.
    pub fn add_timing(&mut self, name: &str, elapsed: Duration) {
        self.timings.add(name, elapsed);
    }

    pub fn is_empty(&self) -> bool {
        self.row_count == 0
    }

    pub fn need_flush(&self) -> bool {
        let file_size = match &self.block_writer {
            Some(writer) => writer.compressed_size(),
            None => 0,
        };
        self.row_count >= self.properties.block_thresholds.min_rows_per_block
            || self.block_size
                >= self
                    .properties
                    .block_thresholds
                    .min_bytes_per_block
                    .saturating_mul(2)
            || (file_size >= self.properties.block_thresholds.min_compressed_per_block
                && self.block_size >= self.properties.block_thresholds.min_bytes_per_block)
    }

    pub fn write(&mut self, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        // The meters count what the build allocates less what it frees. The rows come from
        // outside the build: keep them alive until it returns, so that dropping them inside
        // does not count as a free of the build.
        let input = block.clone();
        let mut meter = std::mem::take(&mut self.build_meter);
        let result = meter.track(|| self.write_block(block));
        self.build_meter = meter;
        drop(input);
        result
    }

    fn write_block(&mut self, block: DataBlock) -> Result<()> {
        if self.row_count == 0 {
            self.timings.snapshot("build_started");
        }
        self.timings.add_input_bytes(block.memory_size());

        let start = Instant::now();
        let block = self.meters.track("cluster_stats", || {
            self.cluster_stats_state.add_block(block)
        })?;
        self.timings.add("cluster_stats", start.elapsed());

        let start = Instant::now();
        self.meters.track("column_stats", || {
            self.column_stats_state
                .add_block(&self.properties.source_schema, &block)
        })?;
        self.timings.add("column_stats", start.elapsed());

        for (i, (writer, elapsed)) in self
            .block_index_writers
            .iter_mut()
            .zip(&mut self.index_write_times)
            .enumerate()
        {
            let start = Instant::now();
            self.meters
                .track(&format!("index_write#{i}"), || writer.write(&block))?;
            *elapsed += start.elapsed();
        }

        let start = Instant::now();
        self.meters.track("column_sketches", || {
            self.column_sketches_builder.add_block(&block)
        })?;
        self.timings.add("column_sketches", start.elapsed());

        let start = Instant::now();
        if let Some(ref mut virtual_column_builder) = self.virtual_column_builder {
            self.meters.track("virtual_columns", || {
                virtual_column_builder.add_block(&block)
            })?;
            self.timings.add("virtual_columns", start.elapsed());
        } else if let Some(builder) = self.json_path_statistics_builder.as_mut() {
            self.meters
                .track("json_path_statistics", || builder.add_block(&block))?;
            self.timings.add("json_path_statistics", start.elapsed());
        }
        self.row_count += block.num_rows();
        self.block_size += block.estimate_block_size(block.num_columns());

        if self.block_writer.is_none() {
            let mut cols_ndv = self.column_stats_state.peek_cols_ndv();
            cols_ndv.extend(self.column_sketches_builder.peek_cols_ndv());
            let ndv_info = ColumnsNdvInfo { cols_ndv };
            self.block_writer = Some(self.new_block_writer(block.num_rows(), ndv_info)?);
        }

        // ParquetBlockWriter tracks the residual granule fill across calls, so just forward the block.
        let Some(writer) = self.block_writer.as_mut() else {
            return Err(ErrorCode::Internal(
                "stream block writer was not initialized",
            ));
        };
        let start = Instant::now();
        self.meters.track("encode", || writer.write(block))?;
        self.timings.add("encode", start.elapsed());
        Ok(())
    }

    /// Build the parquet writer for the first block, configured from its NDV snapshot.
    fn new_block_writer(
        &self,
        num_rows: usize,
        cols_ndv_info: ColumnsNdvInfo,
    ) -> Result<ParquetBlockWriter> {
        let write_settings = &self.properties.write_settings;
        let data_page_rows = write_settings
            .index_granularity
            .or(write_settings.data_page_rows);
        let enable_parquet_dictionary = write_settings.parquet_dictionary_enabled();
        let props = Arc::new(build_parquet_writer_properties(
            write_settings.table_compression,
            enable_parquet_dictionary,
            Some(cols_ndv_info),
            None,
            num_rows,
            self.properties.source_schema.as_ref(),
            data_page_rows,
            write_settings.data_page_bytes,
            write_settings.string_dictionary_page_size,
        ));
        let granule = if let Some(rows) = write_settings.index_granularity {
            let func_ctx = self.properties.ctx.get_function_context()?;
            let writers = self
                .properties
                .granule_index_specs
                .iter()
                .map(|spec| {
                    spec.new_writer(
                        func_ctx.clone(),
                        &self.properties.source_schema,
                        &self.block_location.0,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            let mins = self
                .properties
                .granule_cluster_keys
                .as_ref()
                .map(|columns| {
                    (
                        columns.clone(),
                        TableMetaLocationGenerator::gen_granule_mins_location_from_block_location(
                            &self.block_location.0,
                        ),
                    )
                });
            Some(GranuleWriteSettings::new(
                rows,
                writers,
                mins,
                TableMetaLocationGenerator::gen_granule_offsets_location_from_block_location(
                    &self.block_location.0,
                ),
            ))
        } else {
            None
        };
        Ok(ParquetBlockWriter::new(
            props,
            self.properties.source_schema.clone(),
            granule,
        ))
    }

    pub fn finish(mut self) -> Result<BlockSerialization> {
        let mut meter = std::mem::take(&mut self.build_meter);
        let mut serialized = meter.track(|| self.finish_block())?;
        if let BlockSerialization::Pending(pending) = &mut serialized {
            pending
                .timings
                .add_memory("build", meter.peak_bytes(), meter.bytes());
        }
        Ok(serialized)
    }

    fn finish_block(mut self) -> Result<BlockSerialization> {
        let block_location = self.block_location.clone();

        let mut timings = std::mem::take(&mut self.timings);
        let mut meters = std::mem::take(&mut self.meters);
        let mut block_indexes = PendingBlockIndexOutput::default();
        let index_writers = std::mem::take(&mut self.block_index_writers);
        let mut index_kinds = vec![String::new(); index_writers.len()];
        let (row_count, block_size) = (self.row_count, self.block_size);
        // Writers that need the encoded file size finish after the block is encoded.
        let mut deferred = Vec::new();
        for (i, writer) in index_writers.into_iter().enumerate() {
            if writer.needs_file_size(row_count, block_size) {
                deferred.push((i, writer));
                continue;
            }
            index_kinds[i] = finish_block_index(
                i,
                writer,
                (block_size, 0),
                &self.index_names[i],
                self.index_write_times[i],
                &mut meters,
                &mut timings,
                &mut block_indexes,
            )?;
        }
        let mut column_distinct_count = block_indexes
            .bloom
            .as_ref()
            .map(|index| index.column_distinct_count.clone())
            .unwrap_or_default();
        let column_sketches = timings.time("column_sketches_finish", || {
            meters.track("column_sketches_finish", || {
                self.column_sketches_builder.finalize_sketches()
            })
        })?;
        let (column_hlls, column_top_n) = if let Some(sketches) = column_sketches {
            (
                (!sketches.hll.is_empty()).then_some(sketches.hll),
                (!sketches.top_n.is_empty()).then_some(sketches.top_n),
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
        let col_stats = timings.time("column_stats_finish", || {
            meters.track("column_stats_finish", || {
                self.column_stats_state.finalize(column_distinct_count)
            })
        })?;

        let mut virtual_column_state =
            if let Some(ref mut virtual_column_builder) = self.virtual_column_builder {
                let virtual_column_state = timings.time("virtual_columns_finish", || {
                    meters.track("virtual_columns_finish", || {
                        virtual_column_builder.finalize_with_granules(
                            &self.properties.write_settings,
                            &block_location,
                            Some(&self.properties.meta_locations),
                            Some(self.properties.table_meta_timestamps),
                            self.properties.write_settings.index_granularity,
                        )
                    })
                })?;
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
        let (spatial_index_size, spatial_index_location, spatial_stats) =
            match &block_indexes.spatial {
                Some(index) => (
                    index.file.as_ref().map(PendingIndexFile::size),
                    index.file.as_ref().map(|file| file.location.clone()),
                    index.statistics.clone(),
                ),
                None => (None, None, None),
            };

        let ParquetBlockOutput {
            data: block_raw_data,
            col_metas,
            granule_index,
            granule_payloads,
        } = match self.block_writer.take() {
            Some(writer) => {
                let marks = virtual_column_state
                    .as_mut()
                    .map(|state| std::mem::take(&mut state.granule_marks))
                    .unwrap_or_default();
                timings.time("encode_finish", || {
                    meters.track("encode_finish", || writer.finish_with_extra_marks(marks))
                })?
            }
            // Empty builder: no block was ever written.
            None => ParquetBlockOutput {
                data: Buffer::new(),
                col_metas: HashMap::new(),
                granule_index: None,
                granule_payloads: Vec::new(),
            },
        };
        let file_size = block_raw_data.len();
        for (i, writer) in deferred {
            index_kinds[i] = finish_block_index(
                i,
                writer,
                (block_size, file_size),
                &self.index_names[i],
                self.index_write_times[i],
                &mut meters,
                &mut timings,
                &mut block_indexes,
            )?;
        }
        let (vector_index_size, vector_index_metas, vector_stats) = match &block_indexes.vector {
            Some(index) => (
                (!index.files.is_empty())
                    .then(|| index.files.iter().map(|(_, file)| file.size()).sum()),
                collect_block_index_metas(index.files.iter().map(|(meta, _)| meta.clone())),
                index.statistics.clone(),
            ),
            None => (None, Vec::new(), None),
        };
        let (packed_vector_stats, vector_stats) = pack_vector_statistics(vector_stats);
        let mut inverted_index_size = 0;
        let mut inverted_index_metas = Vec::with_capacity(block_indexes.inverted.len());
        for index in &block_indexes.inverted {
            inverted_index_size += index.total_size;
            inverted_index_metas.push(index.to_block_index_meta());
        }
        let inverted_index_size = (inverted_index_size > 0).then_some(inverted_index_size);
        let inverted_index_metas = collect_block_index_metas(inverted_index_metas);
        let perfect = self.properties.block_thresholds.is_full(BlockSize::new(
            self.row_count,
            self.block_size,
            file_size,
        ));
        let cluster_stats = match &self.properties.cluster_stats_override {
            Some(stats) => {
                let mut stats = stats.clone();
                if self.properties.demote_partial_level && !perfect {
                    stats.level = 0;
                }
                Some(stats)
            }
            None => self.cluster_stats_state.finalize(perfect)?,
        };
        let (bloom_filter_index_location, bloom_filter_index_size, ngram_filter_index_size) =
            match &block_indexes.bloom {
                Some(index) => (
                    Some(index.file.location.clone()),
                    index.file.size(),
                    index.ngram_size,
                ),
                None => (None, 0, None),
            };
        let granule_index_layout = granule_index.as_ref().map(GranuleIndexState::layout);
        let block_meta = BlockMeta {
            row_count: self.row_count as u64,
            block_size: self.block_size as u64,
            file_size: file_size as u64,
            col_stats,
            col_metas,
            cluster_stats,
            partition_stats: self.properties.partition_stats_override.clone(),
            location: block_location,
            bloom_filter_index_location,
            bloom_filter_index_size,
            compression: self.properties.write_settings.table_compression.into(),
            inverted_index_size,
            inverted_index_metas: Some(inverted_index_metas),
            vector_index_size,
            vector_index_location: None,
            vector_index_metas: Some(vector_index_metas),
            spatial_index_size,
            spatial_index_location,
            spatial_stats,
            granule_index: granule_index_layout,
            vector_stats,
            packed_vector_stats,
            create_on: Some(Utc::now()),
            ngram_filter_index_size,
            virtual_block_meta: None,
            virtual_path_statistics: None,
            column_groups: Vec::new(),
        };
        meters.report_into(&mut timings, |stage| {
            for (prefix, label) in [
                ("index_write#", "index_write"),
                ("index_finish#", "index_finish"),
            ] {
                if let Some(i) = stage
                    .strip_prefix(prefix)
                    .and_then(|i| i.parse::<usize>().ok())
                {
                    return format!("{label}[{}]", index_kinds[i]);
                }
            }
            stage.to_string()
        });
        timings.snapshot("built");
        let serialized = BlockSerialization::Pending(PendingBlockSerialization {
            block_raw_data,
            block_meta,
            block_indexes,
            virtual_column_state,
            path_statistics,
            granule_index_state: granule_index,
            granule_index_payloads: granule_payloads,
            column_hlls: match column_hlls {
                Some(hlls) if self.properties.serialize_hll => {
                    Some(BlockHLLState::Serialized(encode_column_hll(&hlls)?))
                }
                Some(hlls) => Some(BlockHLLState::Deserialized(hlls)),
                None => None,
            },
            column_top_n,
            timings,
        });
        Ok(serialized)
    }
}

/// Finishes one block index writer and records its output, returning the index kind.
#[allow(clippy::too_many_arguments)]
fn finish_block_index(
    i: usize,
    writer: Box<dyn BlockIndexWriter>,
    (block_size, file_size): (usize, usize),
    name: &Option<String>,
    write_time: Duration,
    meters: &mut BlockWriteMeters,
    timings: &mut BlockWriteTimings,
    block_indexes: &mut PendingBlockIndexOutput,
) -> Result<String> {
    let start = Instant::now();
    let output = meters.track(&format!("index_finish#{i}"), || {
        writer.finish(block_size, file_size)
    })?;
    // Indexes without a name are told apart by what they wrote.
    let kind = match name {
        Some(name) => format!("inverted:{name}"),
        None if output.bloom.is_some() => "bloom".to_string(),
        None if output.vector.is_some() => "vector".to_string(),
        None if output.spatial.is_some() => "spatial".to_string(),
        None => format!("index#{i}"),
    };
    timings.add(&format!("index_write[{kind}]"), write_time);
    timings.add(&format!("index_finish[{kind}]"), start.elapsed());
    block_indexes.merge(output)?;
    Ok(kind)
}

fn sample_granule_cluster_keys(columns: Vec<Column>, granule_rows: usize) -> Result<Vec<Column>> {
    if columns.is_empty() {
        return Err(ErrorCode::Internal(
            "granule cluster keys require at least one column",
        ));
    }
    if granule_rows == 0 {
        return Err(ErrorCode::Internal(
            "granule cluster key rows must be greater than zero",
        ));
    }

    let rows = columns[0].len();
    if columns.iter().any(|column| column.len() != rows) {
        return Err(ErrorCode::Internal(
            "granule cluster key columns have different row counts",
        ));
    }

    let indices = (0..rows)
        .step_by(granule_rows)
        .map(|row| row as u64)
        .collect::<Vec<_>>();
    let sampled = DataBlock::new_from_columns(columns).take(indices.as_slice())?;
    Ok(sampled
        .columns()
        .iter()
        .map(|entry| entry.to_column().wrap_nullable(None))
        .collect())
}

pub struct FuseBlockWriteOptions {
    pub(crate) ctx: Arc<dyn TableContext>,
    /// Table data operator; index writers receive it through `BlockIndexWriteContext`.
    operator: Operator,
    pub(crate) write_settings: WriteSettings,
    pub(crate) block_thresholds: BlockThresholds,

    meta_locations: TableMetaLocationGenerator,
    source_schema: TableSchemaRef,

    cluster_stats_builder: Arc<ClusterStatisticsBuilder>,
    stats_columns: Vec<(ColumnId, DataType)>,
    distinct_columns: Vec<(ColumnId, DataType)>,
    ndv_columns_map: BTreeMap<FieldIndex, TableField>,
    top_n: Option<(BTreeMap<FieldIndex, TableField>, usize)>,
    block_index_specs: Vec<Arc<dyn BlockIndexSpec>>,
    virtual_column_builder: Option<VirtualColumnBuilder>,
    json_path_statistics_builder: Option<JsonPathStatisticsBuilder>,
    table_meta_timestamps: TableMetaTimestamps,
    granule_index_specs: Vec<Arc<dyn GranuleIndexSpec>>,
    granule_cluster_keys: Option<Vec<Column>>,
    serialize_hll: bool,
    /// Whether the distinct counts of the columns without a bloom filter or HLL come from the
    /// whole column (`ColumnStatisticsState::with_exact_distinct`): the batch path, which
    /// holds the block in memory. The streaming path estimates them.
    exact_distinct: bool,
    /// Writes a column group file, under the column group prefix, instead of a block file.
    column_group_file: bool,
    cluster_stats_override: Option<ClusterStatistics>,
    /// Reset `cluster_stats_override` of a partial block to level 0 so it remains
    /// compactable. Recluster preserves the level because it tracks passes over the data.
    demote_partial_level: bool,
    // Exact PARTITION BY values for the block being written; extracted by the caller
    // before serialization since all rows of one block share one partition.
    partition_stats_override: Option<PartitionStatistics>,
}

impl FuseBlockWriteOptions {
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

        let vector_build_threshold =
            ctx.get_settings().get_vector_index_build_threshold()? as usize;
        let block_index_specs =
            create_block_index_specs(table, source_schema.clone(), vector_build_threshold)?;
        let granule_index_specs = build_granule_index_specs(
            &table.table_info.meta.indexes,
            &table.table_info.meta.schema,
        )?;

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

        let cluster_stats_builder =
            ClusterStatisticsBuilder::try_create(table, ctx.clone(), &source_schema)?;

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
        Ok(Arc::new(FuseBlockWriteOptions {
            ctx,
            operator: table.get_operator(),
            meta_locations: table.meta_location_generator().clone(),
            block_thresholds: table.get_block_thresholds(),
            source_schema,
            write_settings,
            cluster_stats_builder,
            virtual_column_builder,
            json_path_statistics_builder,
            stats_columns,
            distinct_columns,
            top_n,
            block_index_specs,
            table_meta_timestamps,
            ndv_columns_map,
            granule_index_specs,
            granule_cluster_keys: None,
            serialize_hll: false,
            exact_distinct: false,
            column_group_file: false,
            cluster_stats_override: None,
            demote_partial_level: false,
            partition_stats_override: None,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_block_builder_parts(
        ctx: Arc<dyn TableContext>,
        operator: Operator,
        meta_locations: TableMetaLocationGenerator,
        source_schema: TableSchemaRef,
        write_settings: WriteSettings,
        block_thresholds: BlockThresholds,
        bloom_columns_map: BTreeMap<FieldIndex, TableField>,
        ndv_columns_map: BTreeMap<FieldIndex, TableField>,
        top_n: Option<(BTreeMap<FieldIndex, TableField>, usize)>,
        block_index_specs: Vec<Arc<dyn BlockIndexSpec>>,
        virtual_column_builder: Option<VirtualColumnBuilder>,
        json_path_statistics_builder: Option<JsonPathStatisticsBuilder>,
        granule_index_specs: Vec<Arc<dyn GranuleIndexSpec>>,
        granule_cluster_columns: Option<Vec<databend_common_expression::Column>>,
        table_meta_timestamps: TableMetaTimestamps,
        serialize_hll: bool,
        column_group_file: bool,
        cluster_stats_override: Option<ClusterStatistics>,
        demote_partial_level: bool,
        partition_stats_override: Option<PartitionStatistics>,
    ) -> Result<Arc<Self>> {
        let bloom_ndv_columns = bloom_columns_map
            .values()
            .chain(ndv_columns_map.values())
            .map(TableField::column_id)
            .collect::<HashSet<_>>();
        let mut stats_columns = Vec::new();
        let mut distinct_columns = Vec::new();
        for field in source_schema.leaf_fields() {
            let column_id = field.column_id();
            let data_type = DataType::from(field.data_type());
            if RangeIndex::supported_type(&data_type) {
                stats_columns.push((column_id, data_type.clone()));
                if !bloom_ndv_columns.contains(&column_id) {
                    distinct_columns.push((column_id, data_type));
                }
            }
        }
        let granule_rows = write_settings.index_granularity;
        Ok(Arc::new(Self {
            ctx,
            operator,
            write_settings,
            block_thresholds,
            meta_locations,
            source_schema,
            cluster_stats_builder: Arc::new(ClusterStatisticsBuilder::default()),
            stats_columns,
            distinct_columns,
            ndv_columns_map,
            top_n,
            block_index_specs,
            virtual_column_builder,
            json_path_statistics_builder,
            table_meta_timestamps,
            granule_index_specs,
            granule_cluster_keys: match granule_cluster_columns {
                Some(columns) => Some(sample_granule_cluster_keys(
                    columns,
                    granule_rows.expect("granule cluster keys require granules"),
                )?),
                None => None,
            },
            serialize_hll,
            exact_distinct: true,
            column_group_file,
            cluster_stats_override,
            demote_partial_level,
            partition_stats_override,
        }))
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::number::Int32Type;
    use databend_common_expression::types::string::StringType;

    use super::*;

    #[test]
    fn test_sample_granule_cluster_keys_takes_all_keys_at_each_boundary() {
        let sampled = sample_granule_cluster_keys(
            vec![
                Int32Type::from_data(vec![1, 2, 3, 4, 5]),
                StringType::from_data(vec!["one", "two", "three", "four", "five"]),
            ],
            2,
        )
        .unwrap();

        assert_eq!(sampled, vec![
            Int32Type::from_opt_data(vec![Some(1), Some(3), Some(5)]),
            StringType::from_opt_data(vec![Some("one"), Some("three"), Some("five")]),
        ]);
    }
}
