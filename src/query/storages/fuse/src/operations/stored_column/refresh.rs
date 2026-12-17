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
use std::sync::atomic::AtomicUsize;

use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::sources::PrefetchAsyncSourcer;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use crate::FuseTable;
use crate::operations::stored_column::processors::BuildStoredColumnTransform;
use crate::operations::stored_column::processors::CompiledStoredColumns;
use crate::operations::stored_column::processors::StoredColumnRefreshSource;
use crate::operations::stored_column::processors::WriteStoredColumnTransform;

impl FuseTable {
    /// Builds the 3-stage block refresh pipeline for `REFRESH STORED COLUMN`:
    ///
    /// 1. Stage 1 (Async I/O): `PrefetchAsyncSourcer(StoredColumnRefreshSource)` — minimal dep merge-IO
    /// 2. Stage 2 (Sync CPU): `BuildStoredColumnTransform` — decode, eval stored exprs, build `_cg/` + Bloom
    /// 3. Stage 3 (Async I/O): `WriteStoredColumnTransform` — upload `_cg/` + Bloom, emit `AppendColumnGroup`
    pub fn build_stored_column_refresh_pipeline(
        &self,
        ctx: Arc<dyn TableContext>,
        table_meta_timestamps: TableMetaTimestamps,
        total_blocks: usize,
        pipeline: &mut Pipeline,
    ) -> Result<()> {
        let schema = self.schema_with_stream();
        let compiled = Arc::new(CompiledStoredColumns::try_new(
            &ctx,
            &schema,
            self.change_tracking_enabled(),
            self.get_table_info().ident.seq,
        )?);
        // Construct the base BlockReader once on the query worker thread so neither default-expr
        // binding nor Arrow/Parquet schema conversion ever executes on `GlobalIORuntime`.
        let base_reader = self.create_block_reader(
            ctx.clone(),
            Projection::Columns((0..schema.num_fields()).collect()),
            CachePolicy::READ_ONLY,
        )?;
        let max_threads = (ctx.get_settings().get_max_threads()? as usize)
            .min(total_blocks)
            .max(1);
        let read_settings = ReadSettings::from_ctx(&ctx)?;
        let storage_format = self.get_write_settings().storage_format;
        let operator = self.get_operator();
        let processed = Arc::new(AtomicUsize::new(0));

        // Stage 1 (Async I/O): prefetch compressed Parquet chunks for dependency columns only.
        pipeline.add_source(
            |output| {
                let source = StoredColumnRefreshSource::create(
                    ctx.clone(),
                    base_reader.read_context(),
                    compiled.clone(),
                    read_settings,
                    1,
                );
                PrefetchAsyncSourcer::create(ctx.get_scan_progress(), output, source)
            },
            max_threads,
        )?;

        // Stage 2 (Sync CPU): decode minimal inputs, evaluate stored expressions, serialize `_cg/`.
        pipeline.add_block_meta_transformer(|| {
            BuildStoredColumnTransform::create(
                ctx.clone(),
                self.clone(),
                base_reader.clone(),
                compiled.clone(),
                storage_format,
                table_meta_timestamps,
            )
        });

        // Stage 3 (Async I/O): upload `_cg/` + Bloom and emit `MutationLogEntry::AppendColumnGroup`.
        let writer = WriteStoredColumnTransform::create(operator, processed, total_blocks);
        pipeline.add_async_transformer(|| writer.clone());
        Ok(())
    }
}
