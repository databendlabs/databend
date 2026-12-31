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
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_base::base::ProgressValues;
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

use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::BlockSerialization;
use crate::io::BlockWriter;
use crate::io::JsonPathStatisticsBuilder;
use crate::io::VirtualColumnBuilder;
use crate::operations::common::BlockMetaIndex;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::operations::common::RewrittenColumnGroup;
use crate::operations::mutation::ClusterStatsGenType;
use crate::operations::mutation::CompactIndexTarget;
use crate::operations::mutation::SerializeDataMeta;
use crate::operations::recluster::ReclusterIndexInput;
use crate::operations::recluster::ReclusterIndexOutput;
use crate::operations::recluster::ReclusterIndexRowRange;
use crate::operations::table_index::IndexBuildThresholds;
use crate::operations::table_index::create_block_index_specs;
use crate::operations::table_index::create_column_group_index_specs;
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

pub struct TransformSerializeBlock {
    state: State,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    output_data: Option<DataBlock>,

    pub(crate) block_builder: BlockBuilder,
    dal: Operator,
    table_id: Option<u64>, // Only used in multi table insert
    kind: MutationKind,
    /// Set for a partial UPDATE.
    partial_update: Option<PartialUpdateOutput>,
    pending_merge_hll: bool,
    pending_logical_change: (u64, u64),
    recluster_index_rows: Option<Arc<Vec<ReclusterIndexRowRange>>>,
    recluster_output_row: u64,
    recluster_merged_names: Vec<String>,
    /// Where the compaction output being written with merged inverted indexes goes.
    compact_target: Option<CompactIndexTarget>,
    /// Rows a step before the serializers removed, which no block's log counts. The
    /// serializers that share it report it once their input finishes.
    upstream_deleted_rows: Option<Arc<AtomicU64>>,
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
        let block_builder =
            create_column_group_block_builder(ctx, table, fields, table_meta_timestamps, false)?;
        Ok(TransformSerializeBlock {
            state: State::Consume,
            input,
            output,
            output_data: None,
            block_builder,
            dal: table.get_operator(),
            table_id: None,
            kind: MutationKind::Update,
            partial_update: Some(PartialUpdateOutput::ColumnGroup),
            recluster_index_rows: None,
            recluster_output_row: 0,
            recluster_merged_names: Vec::new(),
            compact_target: None,
            pending_merge_hll: false,
            pending_logical_change: (0, 0),
            upstream_deleted_rows: None,
        })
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
        let build_thresholds = IndexBuildThresholds::from_ctx(ctx.as_ref())?;
        let block_index_specs = create_block_index_specs(
            table,
            source_schema.clone(),
            build_thresholds,
            !kind.builds_async_indexes(),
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
            demote_partial_level: !matches!(kind, MutationKind::Recluster),
        };
        Ok(TransformSerializeBlock {
            state: State::Consume,
            input,
            output,
            output_data: None,
            block_builder,
            dal: table.get_operator(),
            table_id: if with_tid { Some(table.get_id()) } else { None },
            kind,
            partial_update: None,
            recluster_index_rows: None,
            recluster_output_row: 0,
            recluster_merged_names: Vec::new(),
            compact_target: None,
            pending_merge_hll: false,
            pending_logical_change: (0, 0),
            upstream_deleted_rows: None,
        })
    }

    pub fn with_upstream_deleted_rows(mut self, rows: Option<Arc<AtomicU64>>) -> Self {
        self.upstream_deleted_rows = rows;
        self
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
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if let Some(data_block) = self.output_data.take() {
            self.output.push_data(Ok(data_block));
            return Ok(Event::NeedConsume);
        }

        if self.input.is_finished() {
            if let Some(rows) = &self.upstream_deleted_rows {
                let rows = rows.swap(0, Ordering::Relaxed);
                if rows > 0 {
                    let data_block = Self::mutation_logs(MutationLogEntry::DoNothing, 0, rows);
                    self.output.push_data(Ok(data_block));
                    return Ok(Event::NeedConsume);
                }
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
                // Recluster appends its outputs; a compaction output replaces a block.
                let (stats_type, index, virtual_column_layout) = match &input.compact {
                    None if matches!(self.kind, MutationKind::Recluster) => {
                        (ClusterStatsGenType::Generally, None, None)
                    }
                    Some(target) if matches!(self.kind, MutationKind::Compact) => (
                        target.serialize.stats_type.clone(),
                        Some(target.serialize.index.clone()),
                        target.serialize.virtual_column_layout.clone(),
                    ),
                    _ => {
                        return Err(ErrorCode::Internal(
                            "index merge metadata outside recluster and compaction",
                        ));
                    }
                };
                self.recluster_output_row = input.output_row;
                self.recluster_index_rows = Some(input.rows);
                self.recluster_merged_names = input.merged_names;
                self.compact_target = input.compact;
                self.state = State::NeedSerialize {
                    block: input_data,
                    stats_type,
                    index,
                    virtual_column_layout,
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
                        let entry = match self.kind {
                            // A compact task writes to a new segment: one whose rows all
                            // expired replaces no block.
                            MutationKind::Compact => MutationLogEntry::DoNothing,
                            // delete a whole block, block level
                            _ => MutationLogEntry::DeletedBlock {
                                index: serialize_block.index,
                            },
                        };
                        let data_block = Self::mutation_logs(
                            entry,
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
                    let deleted_rows = compact_extras.deleted_rows;
                    let data_block = Self::mutation_logs(
                        MutationLogEntry::CompactExtras {
                            extras: compact_extras,
                        },
                        0,
                        deleted_rows,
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
                let serialized = block_builder.build(block, gen_stats)?;

                self.state = State::Serialized {
                    serialized,
                    group,
                    index,
                };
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
                let merge_hll = std::mem::take(&mut self.pending_merge_hll)
                    || matches!(self.kind, MutationKind::MergeInto);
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

                let bytes = if let Some(draft_virtual_block_meta) =
                    &extended_block_meta.draft_virtual_block_meta
                {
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
                    let compact = self.compact_target.take();
                    if compact.is_none() {
                        metrics_inc_recluster_write_block_nums();
                    }
                    self.output_data =
                        Some(DataBlock::empty_with_meta(Box::new(ReclusterIndexOutput {
                            meta: extended_block_meta,
                            output_row: self.recluster_output_row,
                            rows,
                            compact,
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
            }
            _ => return Err(ErrorCode::Internal("It's a bug.")),
        }
        Ok(())
    }
}

/// Builds a [`BlockBuilder`] that writes only `fields` of `table.schema_with_stream()` as a
/// column group file, with Bloom indexes for those fields and no unrelated table-wide index or
/// virtual-column builders.
pub(crate) fn create_column_group_block_builder(
    ctx: Arc<dyn TableContext>,
    table: &FuseTable,
    fields: &[FieldIndex],
    table_meta_timestamps: TableMetaTimestamps,
    serialize_hll: bool,
) -> Result<BlockBuilder> {
    let schema_with_stream = table.schema_with_stream();
    let column_ids = fields
        .iter()
        .map(|index| schema_with_stream.field(*index).column_id())
        .collect::<HashSet<_>>();
    let selected_fields = schema_with_stream
        .fields()
        .iter()
        .filter(|field| {
            !matches!(field.computed_expr(), Some(ComputedExpr::Virtual(_)))
                && column_ids.contains(&field.column_id())
        })
        .cloned()
        .collect();
    let source_schema = Arc::new(TableSchema {
        fields: selected_fields,
        ..table.schema().as_ref().clone()
    });
    let bloom_columns_map = table
        .bloom_index_cols
        .bloom_index_fields(source_schema.clone(), BloomIndex::supported_type)?;
    let ndv_columns_map = table
        .approx_distinct_cols
        .distinct_column_fields(source_schema.clone(), RangeIndex::supported_table_type)?;
    let block_index_specs = create_column_group_index_specs(table, source_schema.clone())?;
    Ok(BlockBuilder {
        ctx,
        operator: table.get_operator(),
        meta_locations: table.meta_location_generator().clone(),
        source_schema,
        write_settings: table.get_write_settings(),
        cluster_stats_gen: ClusterStatsGenerator::default(),
        bloom_columns_map,
        ndv_columns_map,
        top_n: None,
        block_index_specs,
        virtual_column_builder: None,
        json_path_statistics_builder: None,
        table_meta_timestamps,
        serialize_hll,
        column_group_file: true,
        demote_partial_level: true,
    })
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
pub(crate) fn rewritten_column_group(written: ExtendedBlockMeta) -> RewrittenColumnGroup {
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
