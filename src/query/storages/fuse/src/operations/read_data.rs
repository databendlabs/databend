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

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::Runtime;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::ReadPartitionsPruningMode;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableDataType;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::EmptySource;
use databend_storages_common_cache::CachePolicy;

use crate::FuseLazyPartInfo;
use crate::FuseTable;
use crate::SegmentLocation;
use crate::io::BlockReader;
use crate::io::VirtualColumnReader;
use crate::operations::read::build_fuse_source_pipeline;
use crate::operations::read::fuse_source::build_fuse_partitions_source_pipeline;
use crate::operations::read::fuse_source::build_fuse_read_transform_pipeline;

type FuseDataReaders = (Arc<BlockReader>, Arc<Option<VirtualColumnReader>>);

impl FuseTable {
    pub fn create_block_reader(
        &self,
        ctx: Arc<dyn TableContext>,
        projection: Projection,
        policy: CachePolicy,
    ) -> Result<Arc<BlockReader>> {
        let table_schema = self.schema_with_stream();
        BlockReader::create(
            ctx,
            self.file_owner(),
            self.operator.clone(),
            table_schema,
            projection,
            policy,
        )
    }

    // Build the block reader.
    pub fn build_block_reader(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        policy: CachePolicy,
    ) -> Result<Arc<BlockReader>> {
        let block_reader = self.create_block_reader(
            ctx,
            PushDownInfo::projection_of_push_downs(
                &self.schema_with_stream(),
                plan.push_downs.as_ref(),
            ),
            policy,
        )?;
        // The columns the plan above the scan reads only the lengths of.
        let length_only = plan
            .push_downs
            .as_ref()
            .map_or(&[][..], |push_downs| &push_downs.length_only_columns);
        if length_only.is_empty() {
            return Ok(block_reader);
        }
        let columns = block_reader
            .schema()
            .fields()
            .iter()
            .filter(|field| {
                length_only.contains(field.name())
                    && field.data_type().remove_nullable() == TableDataType::String
            })
            .map(|field| field.column_id())
            .collect();
        Ok(block_reader.with_length_only_columns(columns))
    }

    pub(crate) fn adjust_io_request(&self, ctx: &Arc<dyn TableContext>) -> Result<usize> {
        let max_threads = ctx.get_settings().get_max_threads()? as usize;
        let max_io_requests = ctx.get_settings().get_max_storage_io_requests()? as usize;

        Ok(std::cmp::max(max_threads, max_io_requests))
    }

    pub(crate) fn adjust_io_request_for_plan(
        &self,
        ctx: &Arc<dyn TableContext>,
        plan: &DataSourcePlan,
    ) -> Result<usize> {
        let base = self.adjust_io_request(ctx)?;
        let is_remote = !matches!(self.operator.info().scheme(), "fs" | "memory" | "moka");
        if !is_remote {
            return Ok(base);
        }
        let settings = ctx.get_settings();
        let max_threads = settings.get_max_threads()? as usize;
        let max_io_requests = settings.get_max_storage_io_requests()? as usize;
        if max_threads < 8 || max_io_requests < 64 {
            return Ok(base);
        }
        let max_mem = settings.get_max_memory_usage()?;
        if max_mem > 0 && max_mem < 8 * 1024 * 1024 * 1024 {
            return Ok(base);
        }
        let projected_cols = plan.schema().num_fields();
        let high_mem = max_mem == 0 || max_mem >= 32 * 1024 * 1024 * 1024;
        let very_high_mem = max_mem == 0 || max_mem >= 64 * 1024 * 1024 * 1024;
        let target = if projected_cols <= 4 && max_threads >= 16 && high_mem {
            base.saturating_mul(8).min(512)
        } else if projected_cols <= 8 {
            if max_threads >= 16 && high_mem {
                base.saturating_mul(6).min(384)
            } else {
                base.saturating_mul(4).min(256)
            }
        } else if projected_cols <= 24 {
            if max_threads >= 16 && high_mem {
                base.saturating_mul(3).min(192)
            } else {
                base.saturating_mul(2).min(128)
            }
        } else if max_threads >= 16 && very_high_mem {
            base.saturating_mul(2).min(128)
        } else {
            base
        };
        Ok(target)
    }

    fn build_data_readers(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        policy: CachePolicy,
    ) -> Result<FuseDataReaders> {
        let block_reader = self.build_block_reader(ctx.clone(), plan, policy)?;
        let virtual_reader = Arc::new(
            PushDownInfo::virtual_columns_of_push_downs(&plan.push_downs)
                .as_ref()
                .map(|virtual_column| {
                    VirtualColumnReader::try_create(
                        ctx,
                        self.operator.clone(),
                        virtual_column.clone(),
                        self.table_compression,
                        block_reader.policy,
                        block_reader.dictionary_ndv_ratio,
                    )
                })
                .transpose()?,
        );

        Ok((block_reader, virtual_reader))
    }

    /// Build a source that only emits the block partitions produced by the pruning pipeline.
    pub fn do_read_pruned_partitions(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
    ) -> Result<()> {
        self.check_format_supported()?;
        let Some(receiver) = self.pruned_result_receiver.lock().take() else {
            return match plan.parts.is_empty() {
                true => pipeline.add_source(EmptySource::create, 1),
                false => Err(ErrorCode::Internal(
                    "Distributed Fuse prune operator did not produce a partition receiver",
                )),
            };
        };

        let batch_size = ctx.get_settings().get_storage_fetch_part_num()? as usize;
        // Metadata delivery is cheap and a single receiver preserves useful batching. Block reads
        // are expanded back to the configured IO parallelism after the exchange.
        build_fuse_partitions_source_pipeline(ctx, pipeline, plan, 1, Some(receiver), batch_size)
    }

    /// Attach block reading to a pipeline that already emits `BlockPartitionMeta`.
    pub fn do_read_data_from_partitions(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        policy: CachePolicy,
    ) -> Result<()> {
        self.check_format_supported()?;
        let (block_reader, virtual_reader) = self.build_data_readers(ctx.clone(), plan, policy)?;
        let max_threads = ctx.get_settings().get_max_threads()? as usize;
        let max_io_requests = self.adjust_io_request_for_plan(&ctx, plan)?;

        build_fuse_read_transform_pipeline(
            ctx,
            self.storage_format,
            self.schema_with_stream(),
            pipeline,
            block_reader,
            max_threads,
            max_io_requests,
            max_io_requests,
            plan,
            virtual_reader,
            true,
        )
    }

    #[inline]
    pub fn do_read_data(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        policy: CachePolicy,
    ) -> Result<()> {
        let max_threads = ctx.get_settings().get_max_threads()? as usize;
        let max_io_requests = self.adjust_io_request_for_plan(&ctx, plan)?;
        self.do_read_data_with_parallelism(
            ctx,
            plan,
            pipeline,
            policy,
            max_threads,
            max_io_requests,
        )
    }

    pub(crate) fn do_read_data_with_parallelism(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        policy: CachePolicy,
        max_threads: usize,
        max_io_requests: usize,
    ) -> Result<()> {
        let snapshot_loc = plan.statistics.snapshot.clone();
        let mut lazy_init_segments = Vec::with_capacity(plan.parts.len());

        for part in &plan.parts.partitions {
            if let Some(lazy_part_info) = part.as_any().downcast_ref::<FuseLazyPartInfo>() {
                lazy_init_segments.push(SegmentLocation {
                    segment_idx: lazy_part_info.segment_index,
                    location: lazy_part_info.segment_location.clone(),
                    snapshot_loc: snapshot_loc.clone(),
                });
            }
        }

        let (block_reader, virtual_reader) = self.build_data_readers(ctx.clone(), plan, policy)?;

        let enable_prune_pipeline = ctx.get_settings().get_enable_prune_pipeline()?;
        let rx = if !enable_prune_pipeline && !lazy_init_segments.is_empty() {
            // If the prune pipeline is disabled and is lazy init segments, we need to fallback
            let table = self.clone();
            let table_schema = self.schema_with_stream();
            let push_downs = plan.push_downs.clone();
            let ctx = ctx.clone();
            let (tx, rx) = async_channel::bounded(max_io_requests);
            pipeline.set_on_init(move || {
                // We cannot use the runtime associated with the query to avoid increasing its lifetime.
                GlobalIORuntime::instance().spawn(async move {
                    // avoid block global io runtime
                    let runtime =
                        Runtime::with_worker_threads(2, Some("prune-snap-blk".to_string()))?;
                    let handler = runtime.spawn(async move {
                        match table
                            .prune_snapshot_blocks(
                                ctx,
                                push_downs,
                                table_schema,
                                lazy_init_segments,
                                0,
                                ReadPartitionsPruningMode::Normal,
                                None,
                            )
                            .await
                        {
                            Ok((_, partitions, _)) => {
                                for part in partitions.partitions {
                                    // the sql may be killed or early stop, ignore the error
                                    if let Err(_e) = tx.send(Ok(part)).await {
                                        break;
                                    }
                                }
                            }
                            Err(err) => {
                                let _ = tx.send(Err(err)).await;
                            }
                        }
                    });

                    if let Err(cause) = handler.await {
                        log::warn!("Join error while in prune pipeline, cause: {:?}", cause);
                    }

                    Result::Ok(())
                });

                Ok(())
            });
            Some(rx)
        } else {
            self.pruned_result_receiver.lock().take()
        };

        let table_schema = self.schema_with_stream();
        build_fuse_source_pipeline(
            ctx.clone(),
            self.storage_format,
            table_schema,
            pipeline,
            block_reader,
            max_threads,
            plan,
            max_io_requests,
            virtual_reader,
            rx,
        )?;

        Ok(())
    }
}
