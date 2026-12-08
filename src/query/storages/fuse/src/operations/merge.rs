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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_pipeline::core::PipeItem;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use super::merge_into::ColumnGroupWriter;
use super::merge_into::InPlaceUpdateSpec;
use super::merge_into::MatchedAggregator;
use super::merge_into::MatchedAggregatorConfig;
use super::merge_into::PartialPatch;
use super::merge_into::PartialUpdateMode;
use super::merge_into::PatchSpec;
use super::merge_into::PatcherShared;
use super::merge_into::TransformBlockPatcher;
use super::mutation::SegmentIndex;
use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::JsonPathStatisticsBuilder;
use crate::io::block_index::create_block_index_specs;
use crate::statistics::ClusterStatsGenerator;

impl FuseTable {
    // todo: (JackTan25) add pipeline picture
    // The big picture of the merge into pipeline:
    //
    //                                                                                                                                                +-------------------+
    //                                                                                         +-----------------------------+    output_port_row_id  |                   |
    //                                            +-----------------------+     Matched        |                             +------------------------>-ResizeProcessor(1)+---------------+
    //                                            |                       +---+--------------->|    MatchedSplitProcessor    |                        |                   |               |
    //                                            |                       |   |                |                             +----------+             +-------------------+               |
    //         +----------------------+           |                       +---+                +-----------------------------+          |                                                 |
    //         |       MergeInto      +---------->|MutationSplitProcessor |                                                       output_port_updated                                     |
    //         +----------------------+           |                       +---+                +-----------------------------+          |             +-------------------+               |
    //                                            |                       |   | NotMatched     |                             |          |             |                   |               |
    //                                            |                       +---+--------------->| MergeIntoNotMatchedProcessor+----------+------------->-ResizeProcessor(1)+-----------+   |
    //                                            +-----------------------+                    |                             |                        |                   |           |   |
    //                                                                                         +-----------------------------+                        +-------------------+           |   |
    //                                                                                                                                                                                |   |
    //                                                                                                                                                                                |   |
    //                                                                                                                                                                                |   |
    //                                                                                                                                                                                |   |
    //                                                                                                                                                                                |   |
    //                                                                               +-------------------------------------------------+                                              |   |
    //                                                                               |                                                 |                                              |   |
    //                                                                               |                                                 |                                              |   |
    //           +--------------------------+        +-------------------------+     |         ++---------------------------+          |     +--------------------------------------+ |   |
    // +---------+ TransformSerializeSegment<--------+ TransformSerializeBlock <-----+---------+|TransformAddComputedColumns|<---------+-----+TransformResortAddOnWithoutSourceSchema<-+   |
    // |         +--------------------------+        +-------------------------+     |         ++---------------------------+          |     +--------------------------------------+     |
    // |                                                                             |                                                 |                                                  |
    // |                                                                             |                                                 |                                                  |
    // |                                                                             |                                                 |                                                  |
    // |                                                                             |                                                 |                                                  |
    // |          +---------------+                 +------------------------------+ |               ++---------------+                |               +---------------+                  |
    // +----------+ TransformDummy|<----------------+ AsyncAccumulatingTransformer <-+---------------+|TransformDummy |<---------------+---------------+TransformDummy <------------------+
    // |          +---------------+                 +------------------------------+ |               ++---------------+                |               +---------------+
    // |                                                                             |                                                 |
    // |                                                                             |  If it includes 'computed', this section        |
    // |                                                                             |  of code will be executed, otherwise it won't   |
    // |                                                                             |                                                 |
    // |                                                                            -+-------------------------------------------------+
    // |
    // |
    // |
    // |        +------------------+            +-----------------------+        +-----------+
    // +------->|ResizeProcessor(1)+----------->|TableMutationAggregator+------->|CommitSink |
    //          +------------------+            +-----------------------+        +-----------+
    /// Rewrites the target blocks of the matched rows, as the RowFetch-based matched path does.
    fn matched_block_builder(
        &self,
        ctx: Arc<dyn TableContext>,
        cluster_stats_gen: ClusterStatsGenerator,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<BlockBuilder> {
        let new_schema: TableSchemaRef = self
            .schema_with_stream()
            .remove_virtual_computed_fields()
            .into();
        let bloom_columns_map = self
            .bloom_index_cols()
            .bloom_index_fields(new_schema.clone(), BloomIndex::supported_type)?;
        let ndv_columns_map = self
            .approx_distinct_cols()
            .distinct_column_fields(new_schema.clone(), RangeIndex::supported_table_type)?;
        let block_index_specs = create_block_index_specs(self, new_schema.clone())?;

        let json_path_statistics_builder = if self.enable_virtual_column() {
            JsonPathStatisticsBuilder::try_create(
                new_schema.clone(),
                self.virtual_column_layout_policy(),
            )
            .ok()
        } else {
            None
        };

        Ok(BlockBuilder {
            ctx,
            operator: self.get_operator(),
            meta_locations: self.meta_location_generator().clone(),
            source_schema: new_schema,
            write_settings: self.get_write_settings(),
            cluster_stats_gen,
            bloom_columns_map,
            ndv_columns_map,
            top_n: None,
            block_index_specs,
            virtual_column_builder: None,
            json_path_statistics_builder,
            table_meta_timestamps,
            serialize_hll: true,
            column_group_file: false,
        })
    }

    pub fn rowid_aggregate_mutator(
        &self,
        ctx: Arc<dyn TableContext>,
        cluster_stats_gen: ClusterStatsGenerator,
        segment_locations: Vec<(SegmentIndex, Location)>,
        target_build_optimization: bool,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<PipeItem> {
        let block_builder =
            self.matched_block_builder(ctx, cluster_stats_gen, table_meta_timestamps)?;
        let config = MatchedAggregatorConfig::try_create(self, block_builder)?;
        let aggregator =
            MatchedAggregator::create(config, segment_locations, target_build_optimization);
        Ok(aggregator.into_pipe_item())
    }

    /// `num_patchers` [`TransformBlockPatcher`]s for the in-place matched path of MERGE INTO
    /// and UPDATE ... FROM. They share the IO budget and take one task per target block.
    pub fn in_place_update_patchers(
        &self,
        ctx: Arc<dyn TableContext>,
        spec: &InPlaceUpdateSpec,
        cluster_stats_gen: ClusterStatsGenerator,
        segment_locations: Vec<(SegmentIndex, Location)>,
        table_meta_timestamps: TableMetaTimestamps,
        num_patchers: usize,
    ) -> Result<Vec<PipeItem>> {
        let func_ctx = ctx.get_function_context()?;
        let block_builder =
            self.matched_block_builder(ctx, cluster_stats_gen, table_meta_timestamps)?;
        let stored_types = self
            .schema_with_stream()
            .remove_virtual_computed_fields()
            .fields()
            .iter()
            .map(|field| DataType::from(field.data_type()))
            .collect::<Vec<_>>();
        let stored_schema = block_builder.source_schema.clone();
        let mut stream_columns = Vec::new();
        if self.change_tracking_enabled() {
            for column in self.stream_columns() {
                stream_columns.push(stored_schema.index_of(column.column_name())?);
            }
        }
        // The stream columns of a patched block change, so it is always written.
        let can_skip_unchanged_block = stream_columns.is_empty();
        let partial = match spec.partial_update {
            Some(mode) => {
                let patch_spec = PatchSpec::try_create(
                    spec,
                    &stored_types,
                    can_skip_unchanged_block,
                    func_ctx.clone(),
                )?;
                let mut columns = match mode {
                    PartialUpdateMode::ColumnGroup => patch_spec.columns(),
                    PartialUpdateMode::DualWrite => (0..stored_schema.num_fields()).collect(),
                };
                columns.extend(stream_columns.iter().copied());
                let leaf_columns = |read: bool| {
                    (0..stored_schema.num_fields())
                        .filter(|position| columns.contains(position) == read)
                        .flat_map(|position| stored_schema.field(position).leaf_column_ids())
                        .collect::<HashSet<_>>()
                };
                let (leaf_columns, unread_columns) = (leaf_columns(true), leaf_columns(false));
                let mut group_builder = block_builder.clone();
                group_builder.cluster_stats_gen = ClusterStatsGenerator::default();
                Some(PartialPatch {
                    mode,
                    columns,
                    leaf_columns,
                    unread_columns: (!unread_columns.is_empty()).then_some(unread_columns),
                    groups: ColumnGroupWriter {
                        table: self.clone(),
                        builder: group_builder,
                    },
                })
            }
            None => None,
        };
        let config = MatchedAggregatorConfig::try_create(self, block_builder)?;
        let shared = PatcherShared::create(
            config,
            segment_locations,
            num_patchers,
            stream_columns,
            partial,
        );
        (0..num_patchers)
            .map(|_| {
                let spec = PatchSpec::try_create(
                    spec,
                    &stored_types,
                    can_skip_unchanged_block,
                    func_ctx.clone(),
                )?;
                Ok(TransformBlockPatcher::into_pipe_item(shared.clone(), spec))
            })
            .collect()
    }
}
