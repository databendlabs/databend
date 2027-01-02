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

use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::Projection;
pub use databend_common_catalog::row_fetch::BlockThreshold;
pub use databend_common_catalog::row_fetch::RowFetchSemaphores;
pub use databend_common_catalog::row_fetch::RowFetcher;
pub use databend_common_catalog::row_fetch::RowsFetchMetadata;
pub use databend_common_catalog::row_fetch::RowsFetcher;
pub use databend_common_catalog::row_fetch::TransformRowsFetcher;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::types::DataType;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;

use super::parquet_rows_fetcher::ParquetRowsFetcher;
use super::parquet_rows_fetcher::RowFetchDecodedBlockCache;
use super::parquet_rows_fetcher::RowFetchSegmentCache;
use super::parquet_rows_fetcher::decoded_block_cache_bytes_for_memory_limit;
use super::parquet_rows_fetcher::segment_cache_bytes_for_memory_limit;
use crate::FuseStorageFormat;
use crate::FuseTable;

#[allow(clippy::too_many_arguments)]
pub fn create_fuse_row_fetcher(
    fuse_table: &FuseTable,
    ctx: Arc<dyn TableContext>,
    row_id_col_offset: usize,
    source: &DataSourcePlan,
    projection: Projection,
    need_wrap_nullable: bool,
    cache_policy: CachePolicy,
    semaphores: RowFetchSemaphores,
) -> Result<RowFetcher> {
    let fuse_table = Arc::new(fuse_table.to_owned());
    let table_schema = source.source_info.schema();
    let projected_schema = projection.project_schema(table_schema.as_ref());
    let fetched_data_types = projected_schema
        .fields()
        .iter()
        .map(|field| DataType::from(field.data_type()))
        .collect::<Vec<_>>();
    let block_reader =
        fuse_table.create_block_reader(ctx.clone(), projection.clone(), cache_policy)?;

    match &fuse_table.storage_format {
        FuseStorageFormat::Parquet => {
            let read_settings = ReadSettings::from_ctx(&ctx)?;
            let max_io_requests =
                (ctx.get_settings().get_max_storage_io_requests()? as usize).max(1);
            let block_threshold = BlockThreshold::new(
                ctx.get_settings().get_max_block_size()? as usize,
                ctx.get_settings().get_max_block_bytes()? as usize,
            );
            let max_memory_usage = ctx.get_settings().get_max_memory_usage()? as usize;
            let segment_cache_bytes = segment_cache_bytes_for_memory_limit(max_memory_usage);
            let fetched_segments = Arc::new(RowFetchSegmentCache::new(segment_cache_bytes));
            let decoded_block_cache_bytes =
                decoded_block_cache_bytes_for_memory_limit(max_memory_usage);
            let decoded_blocks =
                Arc::new(RowFetchDecodedBlockCache::new(decoded_block_cache_bytes));

            Ok(Box::new(move |input, output| {
                Ok(TransformRowsFetcher::create(
                    input,
                    output,
                    row_id_col_offset,
                    ParquetRowsFetcher::create(
                        fuse_table.clone(),
                        projection.clone(),
                        block_reader.clone(),
                        read_settings,
                        max_io_requests,
                        semaphores.clone(),
                        fetched_segments.clone(),
                        decoded_blocks.clone(),
                    ),
                    need_wrap_nullable,
                    fetched_data_types.clone(),
                    block_threshold,
                ))
            }))
        }
        FuseStorageFormat::Unsupported => Err(crate::unsupported_storage_format_error()),
    }
}

pub fn row_fetch_processor(
    ctx: Arc<dyn TableContext>,
    row_id_col_offset: usize,
    source: &DataSourcePlan,
    projection: Projection,
    need_wrap_nullable: bool,
    cache_policy: CachePolicy,
    semaphores: RowFetchSemaphores,
) -> Result<RowFetcher> {
    let table = ctx.build_table_from_source_plan(source)?;
    let fuse_table = table
        .as_any()
        .downcast_ref::<FuseTable>()
        .ok_or_else(|| ErrorCode::Internal("Row fetcher is only supported by Fuse engine"))?;
    create_fuse_row_fetcher(
        fuse_table,
        ctx,
        row_id_col_offset,
        source,
        projection,
        need_wrap_nullable,
        cache_policy,
        semaphores,
    )
}
