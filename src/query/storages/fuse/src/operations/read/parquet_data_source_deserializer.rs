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
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::plan::BlockMetaOptions;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_metrics::storage::*;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use roaring::RoaringTreemap;

use super::parquet_data_source::BlockSource;
use super::parquet_data_source::ParquetDataSource;
use super::read_state::BlockBatches;
use super::read_state::BlockScanStats;
use super::read_state::ReadState;
use super::read_state::ReadStateBatch;
use super::read_state::ReadStateOutput;
use super::read_state::deserialize_selected;
use super::runtime_filter_late_read::PrefilteredRf;
use super::util::add_data_block_meta;
use super::util::selected_row_offsets;
use crate::fuse_part::FuseBlockPartInfo;
use crate::io::BlockReader;
use crate::io::FieldLevelsCache;
use crate::io::RowSelection;
use crate::io::VirtualColumnReader;
use crate::operations::read::data_source_with_meta::DataSourceWithMeta;

pub struct DeserializeDataTransform {
    ctx: Arc<dyn TableContext>,
    scan_id: usize,
    scan_progress: Arc<Progress>,
    block_reader: Arc<BlockReader>,

    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    output_data: VecDeque<DataBlock>,
    src_schema: DataSchema,
    output_schema: DataSchema,
    parts: Vec<PartInfoPtr>,
    chunks: Vec<BlockSource>,

    virtual_reader: Arc<Option<VirtualColumnReader>>,

    base_block_ids: Option<Scalar>,
    block_meta_options: BlockMetaOptions,

    prewhere_info: Option<PrewhereInfo>,
    read_state: Option<ReadState>,
    /// The reader of the output columns, for the blocks where the statistics show the prewhere
    /// filter true for every row (`BlockMetaIndex::prewhere_all_true`), and their read state
    /// with the schema of the blocks it returns. `None` without a prewhere filter, or with
    /// virtual columns, which `ReadDataTransform` then reads with every column.
    all_true_reader: Option<Arc<BlockReader>>,
    all_true_state: Option<(ReadState, DataSchema)>,
    /// The block whose batches are being output, see [`ReadState::start_batches`].
    pending: Option<PendingBlock>,
    /// Reusable Parquet field-levels cache for decoding `remain_cols` in the two-phase RF path.
    late_rf_remain_field_levels: Option<(Arc<BlockReader>, FieldLevelsCache)>,
    prewhere_selectivity_threshold: u64,
}

/// A block decoded in batches: the next batch is decoded only once downstream took the
/// output of the previous one.
struct PendingBlock {
    part: PartInfoPtr,
    batches: BlockBatches,
    /// The scan of the block reported so far. The scan is reported as the batches are
    /// decoded: the processor may be dropped without finishing the block, e.g. when a
    /// nested executor stops pulling.
    reported: BlockScanStats,
    /// Time spent decoding the batches so far.
    elapsed: Duration,
    /// Whether the read state is that of the blocks where the prewhere filter is true for
    /// every row.
    all_true: bool,
}

unsafe impl Send for DeserializeDataTransform {}

impl DeserializeDataTransform {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        block_reader: Arc<BlockReader>,
        plan: &DataSourcePlan,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        virtual_reader: Arc<Option<VirtualColumnReader>>,
    ) -> Result<ProcessorPtr> {
        let scan_progress = ctx.get_scan_progress();

        let src_schema = with_virtual_fields(
            (block_reader.schema().as_ref()).into(),
            virtual_reader.as_ref().as_ref(),
        );

        let mut output_schema = plan.schema().as_ref().clone();
        output_schema.remove_internal_fields();
        let output_schema: DataSchema = (&output_schema).into();

        let prewhere_info = plan
            .push_downs
            .as_ref()
            .and_then(|p| p.prewhere.as_ref())
            .cloned();
        let all_true_reader = match &prewhere_info {
            Some(prewhere_info) if virtual_reader.is_none() => {
                Some(block_reader.change_projection(prewhere_info.output_columns.clone())?)
            }
            _ => None,
        };

        let prewhere_selectivity_threshold =
            ctx.get_settings().get_prewhere_selectivity_threshold()?;

        Ok(ProcessorPtr::create(Box::new(DeserializeDataTransform {
            ctx: ctx.clone(),
            scan_id: plan.scan_id,
            scan_progress,
            block_reader,
            input,
            output,
            output_data: VecDeque::new(),
            src_schema,
            output_schema,
            parts: vec![],
            chunks: vec![],
            virtual_reader,
            base_block_ids: plan.base_block_ids.clone(),
            block_meta_options: plan.block_meta_options.clone(),
            prewhere_info,
            read_state: None,
            all_true_reader,
            all_true_state: None,
            pending: None,
            late_rf_remain_field_levels: None,
            prewhere_selectivity_threshold,
        })))
    }
}

impl DeserializeDataTransform {
    /// A block whose rows come from the index matches alone. Use the same row-id and
    /// score mapping as a filtered scan: the index can return rows in score order,
    /// not block-offset order.
    fn process_index_rows(&mut self, part: &PartInfoPtr, offsets: RoaringTreemap) -> Result<()> {
        let part = FuseBlockPartInfo::from_part(part)?;
        let rows = offsets.len() as usize;
        self.record_scan_progress(BlockScanStats { rows, bytes: 0 });
        self.output_data.push_back(add_data_block_meta(
            DataBlock::empty_with_rows(rows),
            part,
            Some(offsets),
            self.base_block_ids.clone(),
            &self.block_meta_options,
        )?);
        Ok(())
    }

    fn deserialize_parquet(
        &mut self,
        part_info: PartInfoPtr,
        mut read_res: ParquetDataSource,
    ) -> Result<()> {
        let start = Instant::now();
        let part = FuseBlockPartInfo::from_part(&part_info)?;

        let prefiltered_rf_selection = match read_res.prefiltered_rf.take() {
            Some(PrefilteredRf::Decoded {
                selection,
                rf_block,
                rf_schema,
                rf_scan_bytes,
                remain_reader,
            }) => {
                let remain_chunks = read_res.data.columns_chunks()?;
                if self
                    .late_rf_remain_field_levels
                    .as_ref()
                    .is_none_or(|(reader, _)| !Arc::ptr_eq(reader, &remain_reader))
                {
                    self.late_rf_remain_field_levels =
                        Some((remain_reader.clone(), remain_reader.field_levels_cache()));
                }
                let (_, field_levels) = self.late_rf_remain_field_levels.as_mut().unwrap();
                let mut remain_scan_bytes = 0usize;
                let remain_block = deserialize_selected(
                    &remain_reader,
                    part,
                    remain_chunks,
                    Some(&selection),
                    self.prewhere_selectivity_threshold,
                    &mut remain_scan_bytes,
                    field_levels,
                )?;
                let mut merged_block = rf_block;
                merged_block.merge_block(remain_block);
                let mut merged_fields = rf_schema.fields().clone();
                merged_fields.extend(remain_reader.data_fields());
                let merged_schema = DataSchema::new(merged_fields);
                let data_block = if self.output_schema.fields().is_empty() {
                    DataBlock::empty_with_rows(merged_block.num_rows())
                } else {
                    merged_block.resort(&merged_schema, &self.output_schema)?
                };

                self.record_scan(start.elapsed(), BlockScanStats {
                    rows: part.nums_rows,
                    bytes: rf_scan_bytes + remain_scan_bytes,
                });

                let offsets = if self.block_meta_options.query_internal_columns {
                    Some(selected_row_offsets(&selection))
                } else {
                    None
                };
                self.output_data.push_back(add_data_block_meta(
                    data_block,
                    part,
                    offsets,
                    self.base_block_ids.clone(),
                    &self.block_meta_options,
                )?);
                return Ok(());
            }
            Some(PrefilteredRf::SelectionOnly(selection)) => Some(selection),
            None => None,
        };

        let mut columns_chunks = read_res.data.columns_chunks()?;

        let all_true = self.all_true_reader.is_some() && part.prewhere_all_true();
        self.init_read_state(all_true)?;

        let no_output_columns =
            self.output_schema.fields().is_empty() && self.virtual_reader.is_none();
        let query_internal_columns = self.block_meta_options.query_internal_columns;
        if prefiltered_rf_selection.is_none() && self.can_split_block(part) {
            match self.read_state_mut(all_true).start_batches(
                columns_chunks,
                part,
                no_output_columns,
                query_internal_columns,
            )? {
                Ok(batches) => {
                    // The batches own the column chunks they decode from.
                    drop(read_res);
                    self.pending = Some(PendingBlock {
                        part: part_info,
                        batches,
                        reported: BlockScanStats::default(),
                        elapsed: start.elapsed(),
                        all_true,
                    });
                    return self.process_pending();
                }
                Err(chunks) => columns_chunks = chunks,
            }
        }

        let ReadStateOutput {
            block: mut data_block,
            bitmap_selection,
            mut scan_stats,
        } = self
            .read_state_mut(all_true)
            .deserialize_and_filter_with_rf(
                columns_chunks,
                part,
                no_output_columns,
                read_res.condition.as_ref(),
                read_res.io_skipped,
                prefiltered_rf_selection.as_ref(),
            )?;

        // Virtual columns are read in addition to the columns `ReadState`
        // accounted for, so add them to the scan statistics.
        if let Some(virtual_reader) = self.virtual_reader.as_ref() {
            let bytes_before = data_block.memory_size();
            let virtual_block_location = read_res
                .virtual_data
                .as_ref()
                .map(|data| data.virtual_block_location.clone());
            // `src_schema` describes the block `ReadState` returned, which leaves out the
            // columns only its early stage reads, followed by the virtual columns.
            data_block = virtual_reader
                .deserialize_virtual_columns(
                    data_block,
                    &self.src_schema,
                    read_res.virtual_data,
                    bitmap_selection
                        .as_ref()
                        .map(|bitmap| RowSelection::from(bitmap).selection),
                )
                .inspect_err(|error| {
                    log::warn!(
                        "failed to deserialize virtual columns: block_location={}, virtual_block_location={:?}, error={}",
                        part.location,
                        virtual_block_location,
                        error
                    );
                })?;
            scan_stats.add_decoded_bytes(
                data_block.memory_size().saturating_sub(bytes_before),
                data_block.num_rows(),
            );
        }

        self.record_scan(start.elapsed(), scan_stats);

        let data_block = data_block.resort(self.src_schema(all_true), &self.output_schema)?;

        // Fill `BlockMetaIndex` as `DataBlock.meta` if query internal columns,
        // `TransformAddInternalColumns` will generate internal columns using `BlockMetaIndex` in next pipeline.
        let offsets = if self.block_meta_options.query_internal_columns {
            bitmap_selection.as_ref().map(selected_row_offsets)
        } else {
            None
        };

        self.output_data.push_back(add_data_block_meta(
            data_block,
            part,
            offsets,
            self.base_block_ids.clone(),
            &self.block_meta_options,
        )?);
        Ok(())
    }

    /// Whether the rows of `part` may be output as several blocks: virtual columns are
    /// decoded for the whole block, `_origin_block_row_num` numbers the rows of each
    /// output block from zero, MERGE INTO target builds track whole blocks, and
    /// `add_data_block_meta` remaps whole-block inverted/vector index scores per output block.
    fn can_split_block(&self, part: &FuseBlockPartInfo) -> bool {
        self.virtual_reader.is_none()
            && !self.block_meta_options.update_stream_columns
            && !self.block_meta_options.reserve_block_index
            && !(self.block_meta_options.query_internal_columns
                && part.block_meta_index().is_some_and(|meta| {
                    meta.inverted_index_matches.is_some() || meta.vector_index_matches.is_some()
                }))
    }

    /// Decodes the next batch of the pending block with output rows, queues its output
    /// blocks and reports the scan of the batches decoded.
    fn process_pending(&mut self) -> Result<()> {
        let Some(pending) = self.pending.as_mut() else {
            return Ok(());
        };
        let start = Instant::now();
        let part_info = pending.part.clone();
        let part = FuseBlockPartInfo::from_part(&part_info)?;
        let all_true = pending.all_true;
        let read_state = match all_true {
            true => &mut self.all_true_state.as_mut().unwrap().0,
            false => self.read_state.as_mut().unwrap(),
        };
        let mut done = false;
        let mut batches = vec![];
        while batches.is_empty() {
            match pending.batches.next_batches(read_state)? {
                Some(next) => batches = next,
                None => {
                    done = true;
                    break;
                }
            }
        }
        pending.elapsed += start.elapsed();
        let scan_stats = pending.batches.scan_stats();
        let increase = BlockScanStats {
            rows: scan_stats.rows - pending.reported.rows,
            bytes: scan_stats.bytes - pending.reported.bytes,
        };
        pending.reported = scan_stats;
        self.record_scan_progress(increase);
        for ReadStateBatch { block, offsets } in batches {
            let data_block = block.resort(self.src_schema(all_true), &self.output_schema)?;
            self.output_data.push_back(add_data_block_meta(
                data_block,
                part,
                offsets,
                self.base_block_ids.clone(),
                &self.block_meta_options,
            )?);
        }
        if done {
            self.finish_pending();
        }
        Ok(())
    }

    /// Creates the read state of the blocks where the prewhere filter is true for every row, or
    /// of the others, if not yet.
    fn init_read_state(&mut self, all_true: bool) -> Result<()> {
        if all_true {
            if self.all_true_state.is_none() {
                let reader = self.all_true_reader.clone().unwrap();
                let read_state =
                    ReadState::create_all_true(self.ctx.clone(), self.scan_id, reader)?;
                let schema = read_state.output_schema.clone();
                self.all_true_state = Some((read_state, schema));
            }
            return Ok(());
        }
        if self.read_state.is_none() {
            let read_state = ReadState::create(
                self.ctx.clone(),
                self.scan_id,
                self.prewhere_info.as_ref(),
                self.block_reader.clone(),
            )?;
            // The read state leaves out the columns only its early stage reads.
            self.src_schema = with_virtual_fields(
                read_state.output_schema.clone(),
                self.virtual_reader.as_ref().as_ref(),
            );
            self.read_state = Some(read_state);
        }
        Ok(())
    }

    fn read_state_mut(&mut self, all_true: bool) -> &mut ReadState {
        match all_true {
            true => &mut self.all_true_state.as_mut().unwrap().0,
            false => self.read_state.as_mut().unwrap(),
        }
    }

    /// The schema of the blocks the read state returns, followed by the virtual columns.
    fn src_schema(&self, all_true: bool) -> &DataSchema {
        match all_true {
            true => &self.all_true_state.as_ref().unwrap().1,
            false => &self.src_schema,
        }
    }

    /// Drops the pending block, if any, and records the time spent decoding it.
    fn finish_pending(&mut self) {
        if let Some(pending) = self.pending.take() {
            metrics_inc_remote_io_deserialize_milliseconds(pending.elapsed.as_millis() as u64);
        }
    }

    fn record_scan(&self, elapsed: Duration, scan_stats: BlockScanStats) {
        // Perf.
        {
            metrics_inc_remote_io_deserialize_milliseconds(elapsed.as_millis() as u64);
        }
        self.record_scan_progress(scan_stats);
    }

    fn record_scan_progress(&self, scan_stats: BlockScanStats) {
        // Report the rows and bytes the scan actually processed, not what
        // survived prewhere / runtime filters: scan progress drives
        // `system.processes`, `system_history.query_history` and the
        // `ScanBytes` profile, which measure scan workload rather than
        // filter output.
        let progress_values = ProgressValues {
            rows: scan_stats.rows,
            bytes: scan_stats.bytes,
        };
        self.scan_progress.incr(&progress_values);
        Profile::record_usize_profile(ProfileStatisticsName::ScanBytes, scan_stats.bytes);
    }
}

#[async_trait::async_trait]
impl Processor for DeserializeDataTransform {
    fn name(&self) -> String {
        String::from("DeserializeDataTransform")
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.finish_pending();
            self.input.finish();
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            self.input.set_not_need_data();
            return Ok(Event::NeedConsume);
        }

        if let Some(data_block) = self.output_data.pop_front() {
            self.output.push_data(Ok(data_block));
            return Ok(Event::NeedConsume);
        }

        if self.pending.is_some() || !self.chunks.is_empty() {
            if !self.input.has_data() {
                self.input.set_need_data();
            }

            return Ok(Event::Sync);
        }

        if self.input.has_data() {
            let mut data_block = self.input.pull_data().unwrap()?;
            if let Some(source_meta) = data_block.take_meta() {
                if let Some(source_meta) =
                    DataSourceWithMeta::<BlockSource>::downcast_from(source_meta)
                {
                    self.parts = source_meta.meta;
                    self.chunks = source_meta.data;
                    return Ok(Event::Sync);
                }
            }

            unreachable!();
        }

        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }

        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        if self.pending.is_some() {
            return self.process_pending();
        }

        let part = self.parts.pop();
        let chunks = self.chunks.pop();
        let Some((part, source)) = part.zip(chunks) else {
            return Ok(());
        };
        match source {
            BlockSource::IndexRows(offsets) => self.process_index_rows(&part, offsets),
            BlockSource::Parquet(read_res) => self.deserialize_parquet(part, read_res),
        }
    }
}

/// `schema` followed by the virtual columns, in the order they are appended to blocks.
fn with_virtual_fields(
    schema: DataSchema,
    virtual_reader: Option<&VirtualColumnReader>,
) -> DataSchema {
    let Some(virtual_reader) = virtual_reader else {
        return schema;
    };
    let mut fields = schema.fields().clone();
    for virtual_column_field in &virtual_reader.virtual_column_info.virtual_column_fields {
        fields.push(DataField::new(
            &virtual_column_field.name,
            DataType::from(&*virtual_column_field.data_type),
        ));
    }
    DataSchema::new(fields)
}
