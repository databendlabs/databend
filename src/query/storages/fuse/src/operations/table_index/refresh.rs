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

//! Shared 3-stage table-index refresh pipeline used by both distributed SQL
//! `REFRESH <type> INDEX` and local post-write refresh hooks.

use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::PrefetchAsyncSourcer;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use parking_lot::Mutex;

use crate::FuseTable;
use crate::operations::CommitSink;
use crate::operations::MutationGenerator;
use crate::operations::TableMutationAggregator;
use crate::operations::table_index::meta::IndexRefreshPartInfo;
use crate::operations::table_index::meta::PlannedTableIndexRefresh;
use crate::operations::table_index::plan::build_index_specs;
use crate::operations::table_index::plan::plan_refresh_table_index;
use crate::operations::table_index::processors::BuildTableIndexTransform;
use crate::operations::table_index::processors::IndexRefreshPartSource;
use crate::operations::table_index::processors::TableIndexRefreshSource;
use crate::operations::table_index::processors::WriteTableIndexTransform;

impl FuseTable {
    /// Builds the 3-stage block refresh pipeline (without commit sink) for either
    /// distributed worker fragments (`IndexRefreshPartSource::CtxPartitions`) or
    /// local execution (`IndexRefreshPartSource::Queue`):
    ///
    /// 1. Stage 1 (Async I/O): `PrefetchAsyncSourcer(TableIndexRefreshSource)` — merge-IO prefetch
    /// 2. Stage 2 (Sync CPU): `BuildTableIndexTransform` — decompress + build index artifacts
    /// 3. Stage 3 (Async I/O): `WriteTableIndexTransform` — async upload + metadata assembly
    pub fn build_table_index_refresh_pipeline(
        &self,
        ctx: Arc<dyn TableContext>,
        index_names: &[String],
        table_meta_timestamps: TableMetaTimestamps,
        part_source: IndexRefreshPartSource,
        total_blocks: usize,
        pipeline: &mut Pipeline,
    ) -> Result<()> {
        let specs = Arc::new(build_index_specs(self, index_names, true)?);
        let max_threads = (ctx.get_settings().get_max_threads()? as usize)
            .min(total_blocks)
            .max(1);
        let read_settings = ReadSettings::from_ctx(&ctx)?;
        let storage_format = self.get_write_settings().storage_format;
        let operator = self.get_operator();
        let locations = self.meta_location_generator().clone();
        let active_vector_versions = self
            .get_table_info()
            .meta
            .indexes
            .iter()
            .filter(|(_, index)| index.index_type == TableIndexType::Vector)
            .map(|(name, index)| (name.clone(), index.version.clone()))
            .collect();
        let processed = Arc::new(AtomicUsize::new(0));
        let all_fields: Vec<usize> = specs
            .iter()
            .flat_map(|spec| spec.fields.iter().copied())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let base_reader = self.create_block_reader(
            ctx.clone(),
            Projection::Columns(all_fields),
            CachePolicy::READ_ONLY,
        )?;
        let read_ctx = base_reader.read_context();
        let leaf_ids_by_field_idx = Arc::new(
            self.schema()
                .fields()
                .iter()
                .map(|f| f.leaf_column_ids())
                .collect::<Vec<_>>(),
        );

        // Stage 1 (Async I/O): prefetch compressed Parquet column chunks for projected index columns.
        pipeline.add_source(
            |output| {
                let source = TableIndexRefreshSource::create(
                    read_ctx.clone(),
                    leaf_ids_by_field_idx.clone(),
                    part_source.clone(),
                    specs.clone(),
                    read_settings,
                    1,
                );
                PrefetchAsyncSourcer::create(ctx.get_scan_progress(), output, source)
            },
            max_threads,
        )?;

        // Stage 2 (Sync CPU): deserialize projected columns and build index artifacts.
        pipeline.add_block_meta_transformer(|| {
            BuildTableIndexTransform::create(
                ctx.clone(),
                base_reader.clone(),
                specs.clone(),
                operator.clone(),
                locations.clone(),
                table_meta_timestamps,
                storage_format,
            )
        });

        // Stage 3 (Async I/O): upload artifacts, assemble updated BlockMeta, emit MutationLogs.
        let writer = WriteTableIndexTransform::create(
            ctx,
            operator,
            locations,
            table_meta_timestamps,
            active_vector_versions,
            processed,
            total_blocks,
        );
        pipeline.add_async_transformer(|| writer.clone());
        Ok(())
    }

    /// Local single-node entry point used by post-write `refresh_hook` and storage tests.
    ///
    /// One snapshot, one read of each selected block, and one OCC-retriable metadata
    /// publication for all selected indexes. `Some([])` is deliberately not a full-table refresh.
    pub async fn do_refresh_indexes(
        &self,
        ctx: Arc<dyn TableContext>,
        index_names: &[String],
        segment_locs: Option<Vec<Location>>,
        pipeline: &mut Pipeline,
    ) -> Result<u64> {
        self.check_mutable()?;
        let Some(PlannedTableIndexRefresh {
            snapshot,
            indexes,
            parts,
            table_meta_timestamps,
        }) = plan_refresh_table_index(self, ctx.clone(), index_names, segment_locs, None).await?
        else {
            return Ok(0);
        };

        let count = parts.len();
        let mut queue = VecDeque::with_capacity(count);
        for part in &parts.partitions {
            queue.push_back(IndexRefreshPartInfo::from_part(part)?.clone());
        }
        let active_names: Vec<String> = indexes.iter().map(|index| index.name.clone()).collect();
        self.build_table_index_refresh_pipeline(
            ctx.clone(),
            &active_names,
            table_meta_timestamps,
            IndexRefreshPartSource::Queue(Arc::new(Mutex::new(queue))),
            count,
            pipeline,
        )?;
        pipeline.try_resize(1)?;
        pipeline.add_async_accumulating_transformer(|| {
            TableMutationAggregator::create(
                self,
                ctx.clone(),
                snapshot.segments.clone(),
                Default::default(),
                vec![],
                Statistics::default(),
                MutationKind::Refresh,
                table_meta_timestamps,
            )
        });
        let generator = MutationGenerator::new(Some(snapshot), MutationKind::Refresh)
            .with_expected_indexes(indexes);
        pipeline.add_sink(|input| {
            CommitSink::try_create(
                self,
                ctx.clone(),
                None,
                Default::default(),
                generator.clone(),
                input,
                None,
                None,
                table_meta_timestamps,
                false,
                None,
            )
        })?;
        Ok(count as u64)
    }
}
