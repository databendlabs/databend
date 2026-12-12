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
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::GlobalIORuntime;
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
use databend_common_metrics::storage::metrics_inc_recluster_write_block_nums;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storage::MutationStatus;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::meta::ColumnGroupBloomMeta;
use databend_storages_common_table_meta::meta::ColumnGroupFileMeta;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use opendal::Operator;

use super::recluster_inverted_index_merge::ReclusterIndexInput;
use super::recluster_inverted_index_merge::ReclusterIndexOutput;
use super::recluster_inverted_index_merge::ReclusterIndexRowRange;
use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::BlockSerialization;
use crate::io::BlockWriter;
use crate::io::JsonPathStatisticsBuilder;
use crate::io::VirtualColumnBuilder;
use crate::io::block_index::create_block_index_specs;
use crate::io::block_index::create_column_group_index_specs;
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

struct PendingUpload {
    handle: tokio::task::JoinHandle<Result<ExtendedBlockMeta>>,
    index: Option<BlockMetaIndex>,
    merge_hll: bool,
    logical_change: (u64, u64),
}

pub struct TransformSerializeBlock {
    state: State,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    output_data: Option<DataBlock>,
    deferred_control_output: Option<DataBlock>,
    in_flight_uploads: VecDeque<PendingUpload>,
    max_in_flight_uploads: usize,

    block_builder: BlockBuilder,
    dal: Operator,
    table_id: Option<u64>, // Only used in multi table insert
    kind: MutationKind,
    /// Set for a partial UPDATE.
    partial_update: Option<PartialUpdateOutput>,
    pending_merge_hll: bool,
    pending_logical_change: (u64, u64),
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

        let block_builder = BlockBuilder {
            ctx,
            operator: table.get_operator(),
            meta_locations: table.meta_location_generator().clone(),
            source_schema,
            write_settings: table.get_write_settings(),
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
            deferred_control_output: None,
            in_flight_uploads: VecDeque::new(),
            max_in_flight_uploads: 1,
            block_builder,
            dal: table.get_operator(),
            table_id: if with_tid { Some(table.get_id()) } else { None },
            kind,
            partial_update: None,
            recluster_index_rows: None,
            recluster_output_row: 0,
            recluster_merged_names: Vec::new(),
            pending_merge_hll: false,
            pending_logical_change: (0, 0),
        })
    }

    /// Pipeline up to `limit` background S3 uploads per processor so CPU block
    /// serialization overlaps with object-storage PUT latency.
    pub fn with_max_in_flight_uploads(mut self, limit: usize) -> Self {
        self.max_in_flight_uploads = limit.max(1);
        self
    }

    fn finalize_uploaded_block(
        &mut self,
        extended_block_meta: ExtendedBlockMeta,
        index: Option<BlockMetaIndex>,
        merge_hll: bool,
        (logical_updated_rows, logical_deleted_rows): (u64, u64),
    ) -> Result<DataBlock> {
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
            self.recluster_merged_names.clear();
            return Ok(DataBlock::empty_with_meta(Box::new(ReclusterIndexOutput {
                meta: extended_block_meta,
                output_row: self.recluster_output_row,
                rows,
            })));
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
                if matches!(self.kind, MutationKind::Insert) && self.table_id.is_none() {
                    self.block_builder
                        .ctx
                        .mutation_state()
                        .add_mutation_status(MutationStatus {
                            insert_rows: extended_block_meta.block_meta.row_count,
                            update_rows: 0,
                            deleted_rows: 0,
                        });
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
        Ok(mutation_log_data_block)
    }

    fn emit_control_output(&mut self, data_block: DataBlock) -> Event {
        if self.in_flight_uploads.is_empty() {
            self.output.push_data(Ok(data_block));
            Event::NeedConsume
        } else {
            self.deferred_control_output = Some(data_block);
            Event::Async
        }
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
        if matches!(self.state, State::NeedSerialize { .. }) {
            return Ok(Event::Sync);
        }

        if matches!(self.state, State::Serialized { .. }) {
            return Ok(Event::Async);
        }

        if self.output.is_finished() {
            for pending in self.in_flight_uploads.drain(..) {
                pending.handle.abort();
            }
            self.input.finish();
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if let Some(data_block) = self.output_data.take() {
            self.output.push_data(Ok(data_block));
            return Ok(Event::NeedConsume);
        }

        if self.deferred_control_output.is_some() {
            if !self.in_flight_uploads.is_empty() {
                return Ok(Event::Async);
            }
            let data_block = self.deferred_control_output.take().unwrap();
            self.output.push_data(Ok(data_block));
            return Ok(Event::NeedConsume);
        }

        if self
            .in_flight_uploads
            .front()
            .is_some_and(|pending| pending.handle.is_finished())
        {
            return Ok(Event::Async);
        }

        if self.in_flight_uploads.len() >= self.max_in_flight_uploads {
            return Ok(Event::Async);
        }

        if self.input.is_finished() {
            if !self.in_flight_uploads.is_empty() {
                return Ok(Event::Async);
            }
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
                    Ok(self.emit_control_output(data_block))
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
                        Ok(self.emit_control_output(data_block))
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
                    Ok(self.emit_control_output(data_block))
                }
            }
        } else if input_data.is_empty() {
            // do nothing
            let data_block = Self::mutation_logs(MutationLogEntry::DoNothing, 0, 0);
            Ok(self.emit_control_output(data_block))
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
                let serialized = block_builder.build(block, gen_stats)?;

                if self.max_in_flight_uploads > 1
                    && group.is_none()
                    && self.recluster_index_rows.is_none()
                {
                    let dal = self.dal.clone();
                    let merge_hll = std::mem::take(&mut self.pending_merge_hll);
                    let logical_change = std::mem::take(&mut self.pending_logical_change);
                    let handle = GlobalIORuntime::instance().spawn(async move {
                        BlockWriter::write_down_serialized_block_concurrent(&dal, serialized).await
                    });
                    self.in_flight_uploads.push_back(PendingUpload {
                        handle,
                        index,
                        merge_hll,
                        logical_change,
                    });
                } else {
                    self.state = State::Serialized {
                        serialized,
                        group,
                        index,
                    };
                }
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
                let logical_change = std::mem::take(&mut self.pending_logical_change);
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
                let data_block = self.finalize_uploaded_block(
                    extended_block_meta,
                    index,
                    merge_hll,
                    logical_change,
                )?;
                self.output_data = Some(data_block);
            }
            State::Consume => {
                let pending = self
                    .in_flight_uploads
                    .pop_front()
                    .ok_or_else(|| ErrorCode::Internal("It's a bug."))?;
                let extended_block_meta = pending.handle.await.map_err(|err| {
                    ErrorCode::Internal(format!("Block upload task cancelled: {err}"))
                })??;
                let data_block = self.finalize_uploaded_block(
                    extended_block_meta,
                    pending.index,
                    pending.merge_hll,
                    pending.logical_change,
                )?;
                self.output_data = Some(data_block);
            }
            _ => return Err(ErrorCode::Internal("It's a bug.")),
        }
        Ok(())
    }
}

impl Drop for TransformSerializeBlock {
    fn drop(&mut self) {
        for pending in self.in_flight_uploads.drain(..) {
            pending.handle.abort();
        }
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
