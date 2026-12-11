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

use std::any::Any;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use databend_common_base::base::GlobalInstance;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::spawn as runtime_spawn;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::FieldIndex;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_metrics::storage::metrics_inc_block_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_write_nums;
use databend_common_metrics::storage::metrics_inc_recluster_write_block_nums;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storage::MutationStatus;
use databend_storages_common_blocks::ColumnWiseParquetWriter;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::meta::ColumnGroupBloomMeta;
use databend_storages_common_table_meta::meta::ColumnGroupFileMeta;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use opendal::Operator;
use parquet::file::metadata::ParquetMetaData;
use tokio::task::JoinHandle;

use super::recluster_inverted_index_merge::ReclusterIndexInput;
use super::recluster_inverted_index_merge::ReclusterIndexOutput;
use super::recluster_inverted_index_merge::ReclusterIndexRowRange;
use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::BlockSerialization;
use crate::io::BlockWriter;
use crate::io::JsonPathStatisticsBuilder;
use crate::io::VirtualColumnBuilder;
use crate::io::block_index::create_block_index_specs;
use crate::io::block_index::create_column_group_index_specs;
use crate::operations::column_parquet_metas;
use crate::operations::common::BlockMetaIndex;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::operations::common::RewrittenColumnGroup;
use crate::operations::mutation::ClusterStatsGenType;
use crate::operations::mutation::SerializeDataMeta;
use crate::statistics::ClusterStatsGenerator;

#[allow(clippy::large_enum_variant)]
enum State {
    Consume,
    NeedSerialize {
        block: DataBlock,
        stats_type: ClusterStatsGenType,
        index: Option<BlockMetaIndex>,
        virtual_column_layout: Option<VirtualColumnLayout>,
    },
    Serialized {
        serialized: BlockSerialization,
        /// The column group file of a dual-write partial UPDATE.
        group: Option<BlockSerialization>,
        index: Option<BlockMetaIndex>,
    },
    /// Column-wise path: encode the next column (sync).
    EncodeColumn(Box<PendingColumnWise>),
    /// Column-wise path: upload the encoded bytes of one column, or the footer (async).
    UploadColumn {
        pending: Box<PendingColumnWise>,
        chunks: Vec<Bytes>,
    },
}

/// Chunk size for OpenDAL multipart writes in column-wise upload (8 MiB).
/// Coalesces small columns on backends like Azblob/OSS/COS while meeting S3's 5 MiB minimum.
const COLUMN_WISE_WRITE_CHUNK_SIZE: usize = 8 * 1024 * 1024;

fn spawn_column_io<F>(fut: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    if let Some(io_rt) = GlobalInstance::try_get::<Arc<Runtime>>() {
        io_rt.spawn(fut)
    } else {
        runtime_spawn(fut)
    }
}

enum WriterState {
    Idle(opendal::Writer),
    /// Writer is owned by an IO-runtime task executing `write`/`close` so cancellation never
    /// drops OpenDAL's `RetryWriter` mid-await while its inner writer is temporarily taken out.
    InFlight {
        handle: JoinHandle<(opendal::Writer, Result<()>)>,
        is_close: bool,
    },
    /// Abort is already executing on the IO runtime and will complete even if the caller drops.
    Aborting(JoinHandle<()>),
    Closed,
}

/// Cancel-safe wrapper around `opendal::Writer` that owns the writer across IO awaits and
/// aborts any unfinished multipart upload on `Drop`.
struct AbortOnDropWriter(WriterState);

impl AbortOnDropWriter {
    fn new(writer: opendal::Writer) -> Self {
        Self(WriterState::Idle(writer))
    }

    async fn write_and_maybe_close(&mut self, chunks: Vec<Bytes>, close: bool) -> Result<()> {
        if !matches!(self.0, WriterState::Idle(_)) {
            return Err(ErrorCode::Internal(
                "column-wise multipart writer is not idle",
            ));
        }
        let WriterState::Idle(mut writer) = std::mem::replace(&mut self.0, WriterState::Closed)
        else {
            unreachable!()
        };
        let handle = spawn_column_io(async move {
            let res = async {
                if !chunks.is_empty() {
                    writer.write(chunks).await?;
                }
                if close {
                    writer.close().await?;
                }
                Ok(())
            }
            .await;
            (writer, res)
        });
        self.0 = WriterState::InFlight {
            handle,
            is_close: close,
        };

        // Await in-place so cancellation keeps `WriterState::InFlight` owned by Drop.
        let join_res = match &mut self.0 {
            WriterState::InFlight { handle, .. } => handle.await,
            _ => unreachable!(),
        };
        match join_res {
            Ok((writer, Ok(()))) => {
                if close {
                    self.0 = WriterState::Closed;
                    drop(writer);
                } else {
                    self.0 = WriterState::Idle(writer);
                }
                Ok(())
            }
            Ok((writer, Err(err))) => {
                self.0 = WriterState::Idle(writer);
                self.abort().await;
                Err(err)
            }
            Err(join_err) => {
                self.0 = WriterState::Closed;
                Err(ErrorCode::Internal(format!(
                    "column-wise multipart writer task failed: {join_err}"
                )))
            }
        }
    }

    async fn abort(&mut self) {
        let writer = match std::mem::replace(&mut self.0, WriterState::Closed) {
            WriterState::Idle(writer) => writer,
            WriterState::InFlight { handle, is_close } => {
                if let Ok((writer, res)) = handle.await
                    && !(is_close && res.is_ok())
                {
                    writer
                } else {
                    return;
                }
            }
            WriterState::Aborting(handle) => {
                self.0 = WriterState::Aborting(handle);
                if let WriterState::Aborting(handle) = &mut self.0 {
                    let _ = handle.await;
                }
                self.0 = WriterState::Closed;
                return;
            }
            WriterState::Closed => return,
        };
        let mut writer = writer;
        let handle = spawn_column_io(async move {
            if let Err(err) = writer.abort().await {
                log::warn!("failed to abort column-wise multipart writer: {err}");
            }
        });
        // Keep handle in `Aborting` across await so cancelling abort does not drop it un-aborted.
        self.0 = WriterState::Aborting(handle);
        if let WriterState::Aborting(handle) = &mut self.0 {
            let _ = handle.await;
        }
        self.0 = WriterState::Closed;
    }
}

impl Drop for AbortOnDropWriter {
    fn drop(&mut self) {
        match std::mem::replace(&mut self.0, WriterState::Closed) {
            WriterState::Closed | WriterState::Aborting(_) => {}
            WriterState::Idle(mut writer) => {
                let abort_fut = async move {
                    if let Err(err) = writer.abort().await {
                        log::warn!("failed to abort abandoned column-wise multipart writer: {err}");
                    }
                };
                if let Some(io_rt) = GlobalInstance::try_get::<Arc<Runtime>>() {
                    io_rt.spawn(abort_fut);
                } else if tokio::runtime::Handle::try_current().is_ok() {
                    runtime_spawn(abort_fut);
                } else {
                    log::warn!("cannot abort abandoned column-wise multipart writer: no runtime");
                }
            }
            WriterState::InFlight { handle, is_close } => {
                let cleanup_fut = async move {
                    if let Ok((mut writer, res)) = handle.await {
                        if !(is_close && res.is_ok())
                            && let Err(err) = writer.abort().await
                        {
                            log::warn!(
                                "failed to abort cancelled in-flight column-wise multipart writer: {err}"
                            );
                        }
                    }
                };
                if let Some(io_rt) = GlobalInstance::try_get::<Arc<Runtime>>() {
                    io_rt.spawn(cleanup_fut);
                } else if tokio::runtime::Handle::try_current().is_ok() {
                    runtime_spawn(cleanup_fut);
                } else {
                    log::warn!(
                        "cannot abort cancelled in-flight column-wise multipart writer: no runtime"
                    );
                }
            }
        }
    }
}

/// In-flight state of a block being encoded and uploaded one column at a time.
struct PendingColumnWise {
    serialized: BlockSerialization,
    /// The column group file of a dual-write partial UPDATE.
    group: Option<BlockSerialization>,
    index: Option<BlockMetaIndex>,
    /// `None` once the footer has been produced.
    parquet: Option<ColumnWiseParquetWriter>,
    schema: TableSchemaRef,
    writer: Option<AbortOnDropWriter>,
    /// Set together with the footer chunks; its presence marks the final upload.
    metadata: Option<ParquetMetaData>,
    written: u64,
    start: Instant,
}

/// How a serializer writes the blocks a partial UPDATE changes.
enum PartialUpdateOutput {
    /// `block_builder` writes the new values of the written columns as a column group file.
    ColumnGroup,
    /// `block_builder` writes the whole block, which older binaries read, and
    /// `group_builder` writes its columns at `fields` as a column group file, which this
    /// binary reads.
    DualWrite {
        fields: BTreeSet<FieldIndex>,
        group_builder: Box<BlockBuilder>,
    },
}

pub struct TransformSerializeBlock {
    state: State,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    output_data: Option<DataBlock>,

    block_builder: BlockBuilder,
    dal: Operator,
    table_id: Option<u64>, // Only used in multi table insert
    kind: MutationKind,
    /// Set for a partial UPDATE.
    partial_update: Option<PartialUpdateOutput>,
    pending_merge_hll: bool,
    pending_logical_change: (u64, u64),
    /// Encode parquet column by column and upload each column via multipart upload.
    column_wise_upload: bool,
    recluster_index_rows: Option<Vec<ReclusterIndexRowRange>>,
    recluster_output_row: u64,
    recluster_merged_names: Vec<String>,
}

impl TransformSerializeBlock {
    pub fn try_create(
        ctx: Arc<dyn TableContext>,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        table: &FuseTable,
        cluster_stats_gen: ClusterStatsGenerator,
        kind: MutationKind,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<Self> {
        Self::do_create(
            ctx,
            input,
            output,
            table,
            cluster_stats_gen,
            kind,
            false,
            None,
            table_meta_timestamps,
        )
    }

    pub fn try_create_with_tid(
        ctx: Arc<dyn TableContext>,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        table: &FuseTable,
        cluster_stats_gen: ClusterStatsGenerator,
        kind: MutationKind,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<Self> {
        Self::do_create(
            ctx,
            input,
            output,
            table,
            cluster_stats_gen,
            kind,
            true,
            None,
            table_meta_timestamps,
        )
    }

    pub fn try_create_with_virtual_layout(
        ctx: Arc<dyn TableContext>,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        table: &FuseTable,
        cluster_stats_gen: ClusterStatsGenerator,
        kind: MutationKind,
        virtual_column_layout: Arc<VirtualColumnLayout>,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<Self> {
        Self::do_create(
            ctx,
            input,
            output,
            table,
            cluster_stats_gen,
            kind,
            false,
            Some(virtual_column_layout),
            table_meta_timestamps,
        )
    }

    /// Writes each input block, which holds new values of `fields` of
    /// `table.schema_with_stream()`, as a column group file of the block it replaces.
    pub fn try_create_for_column_group(
        ctx: Arc<dyn TableContext>,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        table: &FuseTable,
        fields: &[FieldIndex],
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<Self> {
        let mut serializer = Self::do_create(
            ctx,
            input,
            output,
            table,
            ClusterStatsGenerator::default(),
            MutationKind::Update,
            false,
            None,
            table_meta_timestamps,
        )?;
        serializer.block_builder =
            column_group_builder(serializer.block_builder.clone(), table, fields)?;
        serializer.partial_update = Some(PartialUpdateOutput::ColumnGroup);
        Ok(serializer)
    }

    /// Writes each input block, which holds every field of `table.schema_with_stream()`, as a
    /// whole block that replaces the block it came from, and its `fields`, the fields a
    /// partial UPDATE writes, as a column group file of that whole block.
    ///
    /// The result is a dual-write block: an older binary reads the whole block, and this
    /// binary reads `fields` from the column group file.
    pub fn try_create_for_dual_write(
        ctx: Arc<dyn TableContext>,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        table: &FuseTable,
        cluster_stats_gen: ClusterStatsGenerator,
        fields: &[FieldIndex],
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<Self> {
        let mut serializer = Self::do_create(
            ctx,
            input,
            output,
            table,
            cluster_stats_gen,
            MutationKind::Update,
            false,
            None,
            table_meta_timestamps,
        )?;
        let mut group_builder = serializer.block_builder.clone();
        group_builder.cluster_stats_gen = ClusterStatsGenerator::default();
        let group_builder = column_group_builder(group_builder, table, fields)?;
        serializer.partial_update = Some(PartialUpdateOutput::DualWrite {
            fields: fields.iter().copied().collect(),
            group_builder: Box::new(group_builder),
        });
        Ok(serializer)
    }

    fn do_create(
        ctx: Arc<dyn TableContext>,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        table: &FuseTable,
        cluster_stats_gen: ClusterStatsGenerator,
        kind: MutationKind,
        with_tid: bool,
        virtual_column_layout: Option<Arc<VirtualColumnLayout>>,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<Self> {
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
        let block_index_specs = create_block_index_specs(table, source_schema.clone())?;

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
                        .map(|builder| match &virtual_column_layout {
                            Some(layout) => builder.with_adaptive_layout(layout.clone()),
                            None => builder,
                        })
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
        let serialize_hll = if matches!(
            kind,
            MutationKind::Insert
                | MutationKind::Replace
                | MutationKind::Update
                | MutationKind::MergeInto
        ) {
            // Merge blocks hll when insert, replace, update or merge into.
            false
        } else {
            true
        };

        let write_settings = table.get_write_settings();
        let dal = table.get_operator();
        let column_wise_upload = ctx
            .get_settings()
            .get_enable_fuse_parquet_column_wise_upload()?
            && matches!(write_settings.storage_format, FuseStorageFormat::Parquet)
            && dal.info().full_capability().write_can_multi;
        let block_builder = BlockBuilder {
            ctx,
            operator: dal.clone(),
            meta_locations: table.meta_location_generator().clone(),
            source_schema,
            write_settings,
            cluster_stats_gen,
            bloom_columns_map,
            ndv_columns_map,
            top_n,
            block_index_specs,
            virtual_column_builder,
            json_path_statistics_builder,
            table_meta_timestamps,
            serialize_hll,
            column_group_file: false,
        };
        Ok(TransformSerializeBlock {
            state: State::Consume,
            input,
            output,
            output_data: None,
            block_builder,
            dal,
            table_id: if with_tid { Some(table.get_id()) } else { None },
            kind,
            partial_update: None,
            recluster_index_rows: None,
            recluster_output_row: 0,
            recluster_merged_names: Vec::new(),
            pending_merge_hll: false,
            pending_logical_change: (0, 0),
            column_wise_upload,
        })
    }

    pub fn into_processor(self) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(Box::new(self)))
    }

    pub fn into_pipe_item(self) -> PipeItem {
        let input = self.input.clone();
        let output = self.output.clone();
        let processor_ptr = ProcessorPtr::create(Box::new(self));
        PipeItem::create(processor_ptr, vec![input], vec![output])
    }

    pub fn get_block_builder(&self) -> BlockBuilder {
        self.block_builder.clone()
    }

    fn mutation_logs(
        entry: MutationLogEntry,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
    ) -> DataBlock {
        let meta = MutationLogs {
            entries: vec![entry],
            logical_updated_rows,
            logical_deleted_rows,
        };
        DataBlock::empty_with_meta(Box::new(meta))
    }
}

#[async_trait::async_trait]
impl Processor for TransformSerializeBlock {
    fn name(&self) -> String {
        "TransformSerializeBlock".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            // Clear any in-progress column-wise upload promptly so its multipart writer aborts.
            self.state = State::Consume;
            self.input.finish();
            return Ok(Event::Finished);
        }

        if matches!(
            self.state,
            State::NeedSerialize { .. } | State::EncodeColumn(_)
        ) {
            return Ok(Event::Sync);
        }

        if matches!(
            self.state,
            State::Serialized { .. } | State::UploadColumn { .. }
        ) {
            return Ok(Event::Async);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if let Some(data_block) = self.output_data.take() {
            self.output.push_data(Ok(data_block));
            return Ok(Event::NeedConsume);
        }

        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }

        if !self.input.has_data() {
            self.input.set_need_data();
            return Ok(Event::NeedData);
        }

        let mut input_data = self.input.pull_data().unwrap()?;
        let meta = input_data.take_meta();
        if let Some(meta) = meta {
            if ReclusterIndexInput::downcast_ref_from(&meta).is_some() {
                let input = ReclusterIndexInput::downcast_from(meta).unwrap();
                if !matches!(self.kind, MutationKind::Recluster) {
                    return Err(ErrorCode::Internal(
                        "index merge metadata outside recluster",
                    ));
                }
                self.recluster_output_row = input.output_row;
                self.recluster_index_rows = Some(input.rows);
                self.recluster_merged_names = input.merged_names;
                self.state = State::NeedSerialize {
                    block: input_data,
                    stats_type: ClusterStatsGenType::Generally,
                    index: None,
                    virtual_column_layout: None,
                };
                return Ok(Event::Sync);
            }
            let meta = SerializeDataMeta::downcast_from(meta)
                .ok_or_else(|| ErrorCode::Internal("It's a bug"))?;
            match meta {
                SerializeDataMeta::DeletedSegment(deleted_segment) => {
                    // delete a whole segment, segment level
                    let logical_deleted_rows = deleted_segment.summary.row_count;
                    let data_block = Self::mutation_logs(
                        MutationLogEntry::DeletedSegment { deleted_segment },
                        0,
                        logical_deleted_rows,
                    );
                    self.output.push_data(Ok(data_block));
                    Ok(Event::NeedConsume)
                }
                SerializeDataMeta::SerializeBlock(serialize_block) => {
                    if input_data.is_empty() {
                        // delete a whole block, block level
                        let data_block = Self::mutation_logs(
                            MutationLogEntry::DeletedBlock {
                                index: serialize_block.index,
                            },
                            serialize_block.logical_updated_rows,
                            serialize_block.logical_deleted_rows,
                        );
                        self.output.push_data(Ok(data_block));
                        Ok(Event::NeedConsume)
                    } else {
                        // replace the old block
                        self.pending_logical_change = (
                            serialize_block.logical_updated_rows,
                            serialize_block.logical_deleted_rows,
                        );
                        self.state = State::NeedSerialize {
                            block: input_data,
                            stats_type: serialize_block.stats_type,
                            index: Some(serialize_block.index),
                            virtual_column_layout: serialize_block.virtual_column_layout,
                        };
                        Ok(Event::Sync)
                    }
                }
                SerializeDataMeta::SerializeAppend => {
                    self.pending_merge_hll = true;
                    self.state = State::NeedSerialize {
                        block: input_data,
                        stats_type: ClusterStatsGenType::Generally,
                        index: None,
                        virtual_column_layout: None,
                    };
                    Ok(Event::Sync)
                }
                SerializeDataMeta::CompactExtras(compact_extras) => {
                    // compact extras
                    let data_block = Self::mutation_logs(
                        MutationLogEntry::CompactExtras {
                            extras: compact_extras,
                        },
                        0,
                        0,
                    );
                    self.output.push_data(Ok(data_block));
                    Ok(Event::NeedConsume)
                }
            }
        } else if input_data.is_empty() {
            // do nothing
            let data_block = Self::mutation_logs(MutationLogEntry::DoNothing, 0, 0);
            self.output.push_data(Ok(data_block));
            Ok(Event::NeedConsume)
        } else {
            self.state = State::NeedSerialize {
                block: input_data,
                stats_type: ClusterStatsGenType::Generally,
                index: None,
                virtual_column_layout: None,
            };
            Ok(Event::Sync)
        }
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Consume) {
            State::NeedSerialize {
                block,
                stats_type,
                index,
                virtual_column_layout,
            } => {
                // Check if the datablock is valid, this is needed to ensure data is correct
                block.check_valid()?;

                let mut block_builder = self.block_builder.clone();
                block_builder
                    .block_index_specs
                    .retain(|spec| match spec.index_name() {
                        Some(name) => !self
                            .recluster_merged_names
                            .iter()
                            .any(|merged| merged == name),
                        None => true,
                    });
                if let Some(layout) = virtual_column_layout
                    && let Some(builder) = block_builder.virtual_column_builder.take()
                {
                    block_builder.virtual_column_builder =
                        Some(builder.with_adaptive_layout(Arc::new(layout)));
                }
                let gen_stats = |block, generator: &ClusterStatsGenerator| match &stats_type {
                    ClusterStatsGenType::Generally => generator.gen_stats_for_append(block),
                    ClusterStatsGenType::WithOrigin(origin_stats) => {
                        generator.gen_with_origin_stats(block, origin_stats.clone())
                    }
                };
                let group = match &self.partial_update {
                    Some(PartialUpdateOutput::DualWrite {
                        fields,
                        group_builder,
                    }) => Some(group_builder.build(block.clone().project(fields), gen_stats)?),
                    _ => None,
                };
                if self.column_wise_upload {
                    let (serialized, parquet, schema) =
                        block_builder.build_column_wise(block, gen_stats)?;
                    let pending = Box::new(PendingColumnWise {
                        serialized,
                        group,
                        index,
                        parquet: Some(parquet),
                        schema,
                        writer: None,
                        metadata: None,
                        written: 0,
                        start: Instant::now(),
                    });
                    self.state = Self::encode_next_column(pending)?;
                } else {
                    let serialized = block_builder.build(block, gen_stats)?;
                    self.state = State::Serialized {
                        serialized,
                        group,
                        index,
                    };
                }
            }
            State::EncodeColumn(pending) => {
                self.state = Self::encode_next_column(pending)?;
            }
            _ => return Err(ErrorCode::Internal("It's a bug.")),
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Consume) {
            State::Serialized {
                serialized,
                group,
                index,
            } => {
                let merge_hll = std::mem::take(&mut self.pending_merge_hll);
                let (logical_updated_rows, logical_deleted_rows) =
                    std::mem::take(&mut self.pending_logical_change);
                let extended_block_meta = match group {
                    Some(group) => {
                        let (mut whole_block, group) = futures::try_join!(
                            BlockWriter::write_down(&self.dal, serialized),
                            BlockWriter::write_down(&self.dal, group),
                        )?;
                        whole_block.block_meta = whole_block
                            .block_meta
                            .into_dual_write(rewritten_column_group(group).group)?;
                        whole_block
                    }
                    None => BlockWriter::write_down(&self.dal, serialized).await?,
                };
                self.on_block_written(
                    extended_block_meta,
                    index,
                    merge_hll,
                    logical_updated_rows,
                    logical_deleted_rows,
                )?;
            }
            State::UploadColumn {
                mut pending,
                chunks,
            } => {
                Self::upload_chunks(&self.dal, &mut pending, chunks).await?;
                if pending.metadata.is_none() {
                    self.state = State::EncodeColumn(pending);
                    return Ok(());
                }

                let PendingColumnWise {
                    mut serialized,
                    group,
                    index,
                    schema,
                    writer,
                    metadata,
                    written,
                    start,
                    ..
                } = *pending;
                // Explicitly drop the closed writer before awaiting sidecar/group writes so
                // any held storage IO concurrency permit is released first.
                drop(writer);

                serialized.block_meta.col_metas =
                    column_parquet_metas(&metadata.unwrap(), &schema)?;
                serialized.block_meta.file_size = written;
                metrics_inc_block_write_nums(1);
                metrics_inc_block_write_bytes(written);
                metrics_inc_block_write_milliseconds(start.elapsed().as_millis() as u64);

                let merge_hll = std::mem::take(&mut self.pending_merge_hll);
                let (logical_updated_rows, logical_deleted_rows) =
                    std::mem::take(&mut self.pending_logical_change);
                let extended_block_meta = match group {
                    Some(group) => {
                        let (mut whole_block, group) = futures::try_join!(
                            BlockWriter::write_down(&self.dal, serialized),
                            BlockWriter::write_down(&self.dal, group),
                        )?;
                        whole_block.block_meta = whole_block
                            .block_meta
                            .into_dual_write(rewritten_column_group(group).group)?;
                        whole_block
                    }
                    None => BlockWriter::write_down(&self.dal, serialized).await?,
                };
                self.on_block_written(
                    extended_block_meta,
                    index,
                    merge_hll,
                    logical_updated_rows,
                    logical_deleted_rows,
                )?;
            }
            _ => return Err(ErrorCode::Internal("It's a bug.")),
        }
        Ok(())
    }
}

impl TransformSerializeBlock {
    /// Encode the next column into an upload state; once all columns are written, produce the
    /// footer as the final upload.
    fn encode_next_column(mut pending: Box<PendingColumnWise>) -> Result<State> {
        let parquet = pending
            .parquet
            .as_mut()
            .ok_or_else(|| ErrorCode::Internal("column-wise parquet writer already finished"))?;
        let chunks = match parquet.write_next_column()? {
            Some(chunks) => chunks,
            None => {
                let (chunks, metadata) = pending.parquet.take().unwrap().finish()?;
                pending.metadata = Some(metadata);
                chunks
            }
        };
        Ok(State::UploadColumn { pending, chunks })
    }

    /// Push one column's (or the footer's) bytes into the multipart writer; close it after the
    /// footer. Uses a fixed 8 MiB chunk size so small columns are coalesced even on backends
    /// (Azblob/OSS/COS) that lack a 5 MiB minimum part size.
    async fn upload_chunks(
        dal: &Operator,
        pending: &mut PendingColumnWise,
        chunks: Vec<Bytes>,
    ) -> Result<()> {
        if pending.writer.is_none() {
            let cap = dal.info().full_capability();
            let mut chunk_size = COLUMN_WISE_WRITE_CHUNK_SIZE;
            if let Some(min_size) = cap.write_multi_min_size {
                chunk_size = chunk_size.max(min_size);
            }
            if let Some(max_size) = cap.write_multi_max_size {
                chunk_size = chunk_size.min(max_size);
            }
            let writer = dal
                .writer_with(&pending.serialized.block_meta.location.0)
                .chunk(chunk_size)
                .await?;
            pending.writer = Some(AbortOnDropWriter::new(writer));
        }
        let writer = pending.writer.as_mut().unwrap();
        let size: usize = chunks.iter().map(|c| c.len()).sum();
        let close = pending.metadata.is_some();
        if size > 0 || close {
            writer.write_and_maybe_close(chunks, close).await?;
            pending.written += size as u64;
        }
        Ok(())
    }

    fn on_block_written(
        &mut self,
        extended_block_meta: ExtendedBlockMeta,
        index: Option<BlockMetaIndex>,
        merge_hll: bool,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
    ) -> Result<()> {
        let bytes =
            if let Some(draft_virtual_block_meta) = &extended_block_meta.draft_virtual_block_meta {
                (extended_block_meta.block_meta.block_size
                    + draft_virtual_block_meta
                        .virtual_columns
                        .as_ref()
                        .map(|meta| meta.virtual_column_size)
                        .unwrap_or_default()) as usize
            } else {
                extended_block_meta.block_meta.block_size as usize
            };
        let progress_values = ProgressValues {
            rows: extended_block_meta.block_meta.row_count as usize,
            bytes,
        };
        self.block_builder
            .ctx
            .get_write_progress()
            .incr(&progress_values);

        if let Some(rows) = self.recluster_index_rows.take() {
            metrics_inc_recluster_write_block_nums();
            self.output_data = Some(DataBlock::empty_with_meta(Box::new(ReclusterIndexOutput {
                meta: extended_block_meta,
                output_row: self.recluster_output_row,
                rows,
            })));
            self.recluster_merged_names.clear();
            return Ok(());
        }
        let mutation_log_data_block =
            if matches!(self.partial_update, Some(PartialUpdateOutput::ColumnGroup)) {
                let index = index.ok_or_else(|| {
                    ErrorCode::Internal("a column group file must replace a block")
                })?;
                Self::mutation_logs(
                    MutationLogEntry::AppendColumnGroup {
                        index,
                        column_group: Box::new(rewritten_column_group(extended_block_meta)),
                    },
                    logical_updated_rows,
                    logical_deleted_rows,
                )
            } else if let Some(index) = index {
                // we are replacing the block represented by the `index`
                Self::mutation_logs(
                    MutationLogEntry::ReplacedBlock {
                        index,
                        block_meta: Arc::new(extended_block_meta),
                    },
                    logical_updated_rows,
                    logical_deleted_rows,
                )
            } else {
                // appending new data block
                if matches!(self.kind, MutationKind::Insert) {
                    if self.table_id.is_none() {
                        self.block_builder.ctx.mutation_state().add_mutation_status(
                            MutationStatus {
                                insert_rows: extended_block_meta.block_meta.row_count,
                                update_rows: 0,
                                deleted_rows: 0,
                            },
                        );
                    }
                }

                if matches!(self.kind, MutationKind::Insert) {
                    DataBlock::empty_with_meta(Box::new(extended_block_meta))
                } else {
                    if matches!(self.kind, MutationKind::Recluster) {
                        metrics_inc_recluster_write_block_nums();
                    }
                    Self::mutation_logs(
                        MutationLogEntry::AppendBlock {
                            block_meta: Arc::new(extended_block_meta),
                            merge_hll,
                        },
                        logical_updated_rows,
                        logical_deleted_rows,
                    )
                }
            };
        self.output_data = Some(mutation_log_data_block);
        Ok(())
    }
}

/// `builder` changed to write `fields` of `table.schema_with_stream()` as a column group file,
/// with the Bloom index of those fields and no other index.
fn column_group_builder(
    mut builder: BlockBuilder,
    table: &FuseTable,
    fields: &[FieldIndex],
) -> Result<BlockBuilder> {
    let schema_with_stream = table.schema_with_stream();
    let column_ids = fields
        .iter()
        .map(|index| schema_with_stream.field(*index).column_id())
        .collect::<HashSet<_>>();
    let mut source_schema = builder.source_schema.as_ref().clone();
    source_schema
        .fields
        .retain(|field| column_ids.contains(&field.column_id()));
    let source_schema = Arc::new(source_schema);
    builder.bloom_columns_map = table
        .bloom_index_cols
        .bloom_index_fields(source_schema.clone(), BloomIndex::supported_type)?;
    builder.ndv_columns_map = table
        .approx_distinct_cols
        .distinct_column_fields(source_schema.clone(), RangeIndex::supported_table_type)?;
    builder.block_index_specs = create_column_group_index_specs(table, source_schema.clone())?;
    builder.top_n = None;
    builder.virtual_column_builder = None;
    builder.json_path_statistics_builder = None;
    builder.source_schema = source_schema;
    builder.column_group_file = true;
    Ok(builder)
}

/// The column group file that `written` describes, as a block of only the written columns.
fn rewritten_column_group(written: ExtendedBlockMeta) -> RewrittenColumnGroup {
    let block = written.block_meta;
    RewrittenColumnGroup {
        group: ColumnGroupFileMeta {
            location: block.location,
            file_size: block.file_size,
            leaf_column_metas: block.col_metas,
            bloom: block
                .bloom_filter_index_location
                .map(|location| ColumnGroupBloomMeta {
                    location,
                    file_size: block.bloom_filter_index_size,
                }),
            compression: block.compression,
        },
        col_stats: block.col_stats,
        column_hlls: written.column_hlls,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use opendal::Buffer;
    use opendal::Metadata;
    use opendal::layers::RetryLayer;
    use opendal::raw::Access;
    use opendal::raw::Layer;
    use opendal::raw::LayeredAccess;
    use opendal::raw::OpList;
    use opendal::raw::OpRead;
    use opendal::raw::OpWrite;
    use opendal::raw::RpList;
    use opendal::raw::RpRead;
    use opendal::raw::RpWrite;
    use opendal::raw::oio;
    use opendal::services::Memory;
    use tokio::sync::Notify;

    use super::*;

    #[derive(Clone, Debug)]
    struct PauseWriteLayer {
        pause_on_write_call: usize,
        write_calls: Arc<AtomicUsize>,
        abort_calls: Arc<AtomicUsize>,
        write_paused: Arc<Notify>,
        release_write: Arc<Notify>,
        abort_done: Arc<Notify>,
    }

    #[derive(Debug)]
    struct PauseWriteAccessor<A: Access> {
        inner: A,
        state: PauseWriteLayer,
    }

    struct PauseWriter<W: oio::Write> {
        inner: W,
        state: PauseWriteLayer,
    }

    impl<W: oio::Write> oio::Write for PauseWriter<W> {
        async fn write(&mut self, bs: Buffer) -> opendal::Result<()> {
            let call = self.state.write_calls.fetch_add(1, Ordering::SeqCst) + 1;
            if call == self.state.pause_on_write_call {
                self.state.write_paused.notify_one();
                self.state.release_write.notified().await;
            }
            self.inner.write(bs).await
        }

        async fn close(&mut self) -> opendal::Result<Metadata> {
            self.inner.close().await
        }

        async fn abort(&mut self) -> opendal::Result<()> {
            let res = self.inner.abort().await;
            self.state.abort_calls.fetch_add(1, Ordering::SeqCst);
            self.state.abort_done.notify_one();
            res
        }
    }

    impl<A: Access> LayeredAccess for PauseWriteAccessor<A> {
        type Inner = A;
        type Reader = A::Reader;
        type Writer = PauseWriter<A::Writer>;
        type Lister = A::Lister;
        type Deleter = A::Deleter;

        fn inner(&self) -> &Self::Inner {
            &self.inner
        }

        async fn read(&self, path: &str, args: OpRead) -> opendal::Result<(RpRead, Self::Reader)> {
            self.inner.read(path, args).await
        }

        async fn write(
            &self,
            path: &str,
            args: OpWrite,
        ) -> opendal::Result<(RpWrite, Self::Writer)> {
            let (rp, w) = self.inner.write(path, args).await?;
            Ok((rp, PauseWriter {
                inner: w,
                state: self.state.clone(),
            }))
        }

        async fn list(&self, path: &str, args: OpList) -> opendal::Result<(RpList, Self::Lister)> {
            self.inner.list(path, args).await
        }

        async fn delete(&self) -> opendal::Result<(opendal::raw::RpDelete, Self::Deleter)> {
            self.inner.delete().await
        }
    }

    impl<A: Access> Layer<A> for PauseWriteLayer {
        type LayeredAccess = PauseWriteAccessor<A>;

        fn layer(&self, inner: A) -> Self::LayeredAccess {
            PauseWriteAccessor {
                inner,
                state: self.clone(),
            }
        }
    }

    #[tokio::test]
    async fn test_abort_on_drop_writer_aborts_after_mid_write_cancellation_with_retry_layer() {
        let state = PauseWriteLayer {
            pause_on_write_call: 2,
            write_calls: Arc::new(AtomicUsize::new(0)),
            abort_calls: Arc::new(AtomicUsize::new(0)),
            write_paused: Arc::new(Notify::new()),
            release_write: Arc::new(Notify::new()),
            abort_done: Arc::new(Notify::new()),
        };

        // RetryLayer sits above PauseWriteLayer, matching production `build_operator`:
        // RetryWrapper takes its inner writer out during `write()`, so cancelling `write()`
        // directly would lose the inner writer and prevent `abort()` from reaching the backend.
        let op = Operator::new(Memory::default())
            .unwrap()
            .layer(state.clone())
            .layer(RetryLayer::new())
            .finish();

        let writer = op
            .writer_with("blocks/cancel.parquet")
            .chunk(4)
            .await
            .unwrap();
        let mut guard = AbortOnDropWriter::new(writer);

        // First write exceeds the 4-byte chunk so OpenDAL's WriteGenerator flushes part 1
        // immediately (simulating an initiated multipart upload with >=1 uploaded part).
        guard
            .write_and_maybe_close(vec![Bytes::from_static(b"12345678")], false)
            .await
            .unwrap();
        assert_eq!(state.write_calls.load(Ordering::SeqCst), 1);

        // Second write flushes the buffered part 2 and pauses mid-write inside RetryLayer::write;
        // cancel the caller future and drop the guard while that write is still paused.
        let write_paused = state.write_paused.clone();
        let write_task = runtime_spawn(async move {
            let _ = guard
                .write_and_maybe_close(vec![Bytes::from_static(b"90ab")], false)
                .await;
        });

        tokio::time::timeout(Duration::from_secs(2), write_paused.notified())
            .await
            .expect("second part write should enter backend and pause");

        // Cancel the caller task (dropping AbortOnDropWriter while InFlight).
        write_task.abort();
        let _ = write_task.await;
        assert_eq!(state.abort_calls.load(Ordering::SeqCst), 0);

        // Release the paused backend write; Drop's cleanup task must recover the intact
        // RetryWrapper and invoke backend abort() exactly once.
        state.release_write.notify_one();
        tokio::time::timeout(Duration::from_secs(2), state.abort_done.notified())
            .await
            .expect("backend abort must run after paused write settles");
        assert_eq!(state.abort_calls.load(Ordering::SeqCst), 1);
    }
}
