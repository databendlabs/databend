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

//! Local single-node table-index refresh entry point backed by `plan_unified_refresh`
//! and `UnifiedRefreshProcessor` (used by post-write `refresh_hook` and storage tests).

use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::Statistics;
use parking_lot::Mutex;

use crate::FuseTable;
use crate::operations::CommitSink;
use crate::operations::MutationGenerator;
use crate::operations::PlannedUnifiedRefresh;
use crate::operations::RefreshPlanBudget;
use crate::operations::TableMutationAggregator;
use crate::operations::UnifiedRefreshPipelineParams;
use crate::operations::plan_unified_refresh;

impl FuseTable {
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
        self.do_refresh_indexes_with_lock_opt(
            ctx,
            index_names,
            segment_locs,
            &LockTableOption::LockWithRetry,
            pipeline,
        )
        .await
    }

    /// Variant of [`Self::do_refresh_indexes`] that respects `lock_opt` so synchronous
    /// post-write hooks already holding the statement lock (`LockTableOption::NoLock`)
    /// do not queue a second non-reentrant lock revision behind themselves.
    pub async fn do_refresh_indexes_with_lock_opt(
        &self,
        ctx: Arc<dyn TableContext>,
        index_names: &[String],
        segment_locs: Option<Vec<Location>>,
        lock_opt: &LockTableOption,
        pipeline: &mut Pipeline,
    ) -> Result<u64> {
        self.check_mutable_for_maintenance()?;
        if index_names.is_empty() || segment_locs.as_ref().is_some_and(Vec::is_empty) {
            return Ok(0);
        }

        let touches_ngram = !self.is_temp()
            && index_names.iter().any(|name| {
                self.table_info
                    .meta
                    .indexes
                    .get(name)
                    .is_some_and(|idx| idx.index_type == TableIndexType::Ngram)
            });
        let lock_guard = if touches_ngram && *lock_opt != LockTableOption::NoLock {
            ctx.clone()
                .acquire_table_lock_by_id(
                    self.table_info.catalog(),
                    self.table_info.ident.table_id,
                    lock_opt,
                )
                .await?
        } else {
            None
        };

        let filter = RefreshComponentFilter::Indexes {
            names: index_names.to_vec(),
            expected_type: None,
            segment_locs,
        };
        let Some(PlannedUnifiedRefresh {
            snapshot,
            parts,
            active_indexes,
            segment_layouts,
            presampled_blocks,
            table_meta_timestamps,
            ..
        }) = plan_unified_refresh(
            ctx.clone(),
            self,
            &filter,
            None,
            None,
            RefreshPlanBudget::default(),
        )
        .await?
        else {
            return Ok(0);
        };

        let count = parts.len();
        let queue: VecDeque<_> = parts.partitions.into_iter().collect();
        let index_names: Vec<String> = active_indexes.iter().map(|i| i.name.clone()).collect();
        self.build_unified_refresh_pipeline(
            ctx.clone(),
            UnifiedRefreshPipelineParams {
                index_names,
                segment_layouts,
                presampled_blocks,
                table_meta_timestamps,
                total_blocks: count,
                local_parts: Some(Arc::new(Mutex::new(queue))),
            },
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
            .with_expected_indexes(active_indexes);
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
        pipeline.add_lock_guard(lock_guard);
        Ok(count as u64)
    }
}
