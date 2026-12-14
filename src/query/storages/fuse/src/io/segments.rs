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

use std::any::TypeId;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_base::runtime::run_cpu;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableSchemaRef;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SegmentInfo;
use fastrace::func_path;
use fastrace::prelude::*;
use opendal::Operator;
use tokio::sync::Semaphore;

use super::read::SegmentReader;
use crate::io::FuseCaches;
use crate::io::SegmentInfoReader;

#[derive(Clone)]
pub struct SerializedSegment {
    pub path: String,
    pub segment: Arc<SegmentInfo>,
}

// Read segment related operations.
pub struct SegmentsIO {
    ctx: Arc<dyn TableContext>,
    operator: Operator,
    schema: TableSchemaRef,
}

impl SegmentsIO {
    pub fn create(ctx: Arc<dyn TableContext>, operator: Operator, schema: TableSchemaRef) -> Self {
        Self {
            ctx,
            operator,
            schema,
        }
    }

    /// The cache policy of reads through `self`: the statement's, and `policy`.
    fn policy(&self, policy: CachePolicy) -> CachePolicy {
        policy.at_most(self.ctx.cache_policy())
    }

    // Read one segment file by location.
    #[async_backtrace::framed]
    pub async fn read_compact_segment(
        dal: Operator,
        segment_location: Location,
        table_schema: TableSchemaRef,
        policy: CachePolicy,
    ) -> Result<Arc<CompactSegmentInfo>> {
        let cache = FuseCaches::instance().segments.with_policy(policy);
        let reader = SegmentInfoReader::new(dal, table_schema);
        cache.get(&reader, segment_location).await
    }

    // Read all segments information from s3 in concurrently.
    #[async_backtrace::framed]
    #[fastrace::trace]
    pub async fn read_segments<T>(
        &self,
        segment_locations: &[Location],
        policy: CachePolicy,
    ) -> Result<Vec<Result<T>>>
    where
        T: TryFrom<Arc<CompactSegmentInfo>> + Send + 'static,
    {
        let policy = self.policy(policy);
        // combine all the tasks.
        let mut iter = segment_locations.iter();
        let tasks = std::iter::from_fn(|| {
            iter.next().map(|location| {
                let dal = self.operator.clone();
                let table_schema = self.schema.clone();
                let segment_location = location.clone();
                async move {
                    let compact_segment =
                        Self::read_compact_segment(dal, segment_location, table_schema, policy)
                            .await?;
                    compact_segment
                        .try_into()
                        .map_err(|_| ErrorCode::Internal("Failed to convert compact segment info"))
                }
                .in_span(Span::enter_with_local_parent(func_path!()))
            })
        });

        let threads_nums = self.ctx.get_settings().get_max_threads()? as usize;
        let permit_nums = threads_nums * 2;
        execute_futures_in_parallel(
            tasks,
            threads_nums,
            permit_nums,
            "fuse-req-segments-worker".to_owned(),
        )
        .await
    }

    /// Read a batch on the global IO runtime using a caller's shared IO budget.
    /// Results follow input order. Submitted reads may finish after cancellation;
    /// acquiring before spawn bounds tasks waiting for IO permits.
    #[async_backtrace::framed]
    #[fastrace::trace]
    pub async fn read_segments_with_semaphore<T>(
        dal: Operator,
        table_schema: TableSchemaRef,
        segment_locations: &[Location],
        policy: CachePolicy,
        semaphore: Arc<Semaphore>,
    ) -> Result<Vec<Result<T>>>
    where
        T: TryFrom<Arc<CompactSegmentInfo>> + Send + 'static,
    {
        let runtime = GlobalIORuntime::instance();
        let mut tasks = Vec::with_capacity(segment_locations.len());
        for location in segment_locations {
            let permit =
                semaphore.clone().acquire_owned().await.map_err(|e| {
                    ErrorCode::Internal(format!("segment IO semaphore closed: {e}"))
                })?;
            let dal = dal.clone();
            let schema = table_schema.clone();
            let location = location.clone();
            tasks.push(runtime.spawn(async move {
                let segment = Self::read_compact_segment(dal, location, schema, policy).await?;
                drop(permit);
                if TypeId::of::<T>() == TypeId::of::<Arc<CompactSegmentInfo>>() {
                    segment
                        .try_into()
                        .map_err(|_| ErrorCode::Internal("Failed to convert compact segment info"))
                } else {
                    run_cpu(move || {
                        segment.try_into().map_err(|_| {
                            ErrorCode::Internal("Failed to convert compact segment info")
                        })
                    })
                    .await
                }
            }));
        }
        futures::future::try_join_all(tasks)
            .await
            .map_err(|e| ErrorCode::Internal(format!("segment IO task failed: {e}")))
    }

    #[async_backtrace::framed]
    #[fastrace::trace]
    pub async fn generic_read_compact_segments<R: SegmentReader>(
        &self,
        segment_locations: &[&Location],
        policy: CachePolicy,
        projection: &HashSet<String>,
    ) -> Result<Vec<Result<Arc<R::CompactSegment>>>> {
        let policy = self.policy(policy);
        let mut iter = segment_locations.iter();
        let tasks = std::iter::from_fn(|| {
            iter.next().map(|&location| {
                let dal = self.operator.clone();
                let table_schema = self.schema.clone();
                let segment_location = location.clone();
                let projection = projection.clone();
                async move {
                    let segment = R::read_compact_segment(
                        dal,
                        segment_location,
                        &projection,
                        table_schema,
                        policy,
                    )
                    .await?;
                    Ok(segment)
                }
                .in_span(Span::enter_with_local_parent(func_path!()))
            })
        });

        let threads_nums = self.ctx.get_settings().get_max_threads()? as usize;
        let permit_nums = threads_nums * 2;
        execute_futures_in_parallel(
            tasks,
            threads_nums,
            permit_nums,
            "fuse-req-segments-worker".to_owned(),
        )
        .await
    }

    #[async_backtrace::framed]
    #[fastrace::trace]
    pub async fn generic_read_segments<R: SegmentReader>(
        &self,
        segment_locations: &[Location],
        policy: CachePolicy,
        projection: &HashSet<String>,
    ) -> Result<Vec<Result<R::Segment>>> {
        let policy = self.policy(policy);
        let mut iter = segment_locations.iter();
        let tasks = std::iter::from_fn(|| {
            iter.next().map(|location| {
                let dal = self.operator.clone();
                let table_schema = self.schema.clone();
                let segment_location = location.clone();
                let projection = projection.clone();
                async move {
                    let segment =
                        R::read_segment(dal, segment_location, &projection, table_schema, policy)
                            .await?;
                    Ok(segment)
                }
                .in_span(Span::enter_with_local_parent(func_path!()))
            })
        });

        let threads_nums = self.ctx.get_settings().get_max_threads()? as usize;
        let permit_nums = threads_nums * 2;
        execute_futures_in_parallel(
            tasks,
            threads_nums,
            permit_nums,
            "fuse-req-segments-worker".to_owned(),
        )
        .await
    }
}
