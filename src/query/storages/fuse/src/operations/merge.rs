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

use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::TableSchemaRef;
use databend_common_pipeline::core::PipeItem;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use super::merge_into::InPlacePatchShared;
use super::merge_into::MatchedAggregator;
use super::merge_into::MatchedAggregatorConfig;
use super::mutation::SegmentIndex;
use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::JsonPathStatisticsBuilder;
use crate::io::block_index::create_block_index_specs;
use crate::io::granule_index::build_granule_index_specs;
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
        serialize_hll: bool,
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
        let vector_build_threshold =
            ctx.get_settings().get_vector_index_build_threshold()? as usize;
        let block_index_specs =
            create_block_index_specs(self, new_schema.clone(), vector_build_threshold)?;
        let granule_index_specs =
            build_granule_index_specs(&self.table_info.meta.indexes, &self.table_info.meta.schema)?;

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
            granule_index_specs,
            block_index_specs,
            virtual_column_builder: None,
            json_path_statistics_builder,
            table_meta_timestamps,
            serialize_hll,
            column_group_file: false,
            demote_partial_level: true,
        })
    }

    pub fn rowid_aggregate_mutator(
        &self,
        ctx: Arc<dyn TableContext>,
        cluster_stats_gen: ClusterStatsGenerator,
        segment_locations: Vec<(SegmentIndex, Location)>,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<PipeItem> {
        let block_builder =
            self.matched_block_builder(ctx, cluster_stats_gen, table_meta_timestamps, true)?;
        let config = MatchedAggregatorConfig::try_create(self, block_builder)?;
        let aggregator = MatchedAggregator::create(config, segment_locations);
        Ok(aggregator.into_pipe_item())
    }

    /// What the in-place prefetch and patch workers of MERGE INTO and UPDATE ... FROM share.
    pub fn in_place_patch_shared(
        &self,
        ctx: Arc<dyn TableContext>,
        cluster_stats_gen: ClusterStatsGenerator,
        segment_locations: Vec<(SegmentIndex, Location)>,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<Arc<InPlacePatchShared>> {
        let block_builder =
            self.matched_block_builder(ctx, cluster_stats_gen, table_meta_timestamps, false)?;
        InPlacePatchShared::try_create(self, block_builder, segment_locations)
    }
}
