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

use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::*;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::*;
use databend_common_expression::*;
use databend_common_meta_app::schema::*;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_storages_common_table_meta::meta::*;
use parking_lot::Mutex;

use crate::FuseTable;
use crate::operations::*;

pub async fn do_refresh_table_index(
    table: &FuseTable,
    ctx: Arc<dyn TableContext>,
    index_name: String,
    index_type: TableIndexType,
    index_schema: TableSchemaRef,
    segment_locs: Option<Vec<Location>>,
    pipeline: &mut Pipeline,
) -> Result<u64> {
    if !matches!(
        index_type,
        TableIndexType::Ngram | TableIndexType::Vector | TableIndexType::Spatial
    ) {
        return Err(ErrorCode::RefreshIndexError(format!(
            "Refresh index type {index_type} not support"
        )));
    }
    let index = get_refresh_index(table, &index_name)?;
    if index.index_type != index_type {
        return Err(ErrorCode::RefreshIndexError(format!(
            "Index {index_name} is not a {index_type} index"
        )));
    }
    check_index_schema(&index_name, index, &index_schema)?;
    table
        .do_refresh_indexes(ctx, &[index_name], segment_locs, pipeline)
        .await
}

pub(crate) fn check_index_schema(
    name: &str,
    index: &TableIndex,
    schema: &TableSchemaRef,
) -> Result<()> {
    if !schema
        .fields()
        .iter()
        .map(TableField::column_id)
        .eq(index.column_ids.iter().copied())
    {
        return Err(ErrorCode::RefreshIndexError(format!(
            "Index {name} definition changed before refresh"
        )));
    }
    Ok(())
}

pub(crate) fn get_refresh_index<'a>(
    table: &'a FuseTable,
    index_name: &str,
) -> Result<&'a TableIndex> {
    table
        .get_table_info()
        .meta
        .indexes
        .get(index_name)
        .ok_or_else(|| ErrorCode::RefreshIndexError(format!("Index: {index_name} not found")))
}

impl FuseTable {
    pub async fn do_refresh_indexes(
        &self,
        ctx: Arc<dyn TableContext>,
        index_names: &[String],
        segment_locs: Option<Vec<Location>>,
        pipeline: &mut Pipeline,
    ) -> Result<u64> {
        let opt = LockTableOption::LockWithRetry;
        self.do_refresh_indexes_with_lock_opt(ctx, index_names, segment_locs, &opt, pipeline)
            .await
    }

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
        let idxs = &self.table_info.meta.indexes;
        let has_ng = !self.is_temp()
            && index_names.iter().any(|n| {
                idxs.get(n)
                    .is_some_and(|i| i.index_type == TableIndexType::Ngram)
            });
        let lock_guard = if has_ng && *lock_opt != LockTableOption::NoLock {
            let (cat, tid) = (self.table_info.catalog(), self.table_info.ident.table_id);
            ctx.clone()
                .acquire_table_lock_by_id(cat, tid, lock_opt)
                .await?
        } else {
            None
        };

        let filter = RefreshComponentFilter::Indexes {
            names: index_names.to_vec(),
            expected_type: None,
            segment_locs,
        };
        let Some(p) =
            plan_unified_refresh(ctx.clone(), self, &filter, None, None, None, false, false)
                .await?
        else {
            return Ok(0);
        };

        let (count, ts) = (p.parts.len(), p.table_meta_timestamps);
        let queue: VecDeque<_> = p.parts.partitions.into_iter().collect();
        let params = UnifiedRefreshPipelineParams {
            index_names: p.spec_index_names,
            segment_layouts: p.segment_layouts,
            presampled_blocks: p.presampled_blocks,
            table_meta_timestamps: ts,
            total_blocks: count,
            local_parts: Some(Arc::new(Mutex::new(queue))),
        };
        self.build_unified_refresh_pipeline(ctx.clone(), params, pipeline)?;
        pipeline.try_resize(1)?;
        let segs = p.snapshot.segments.clone();
        pipeline.add_async_accumulating_transformer(|| {
            TableMutationAggregator::create(
                self,
                ctx.clone(),
                segs.clone(),
                Default::default(),
                vec![],
                Statistics::default(),
                MutationKind::Refresh,
                ts,
            )
        });
        let generator = MutationGenerator::new(Some(p.snapshot), MutationKind::Refresh)
            .with_expected_indexes(p.active_indexes);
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
                ts,
                false,
                None,
            )
        })?;
        pipeline.add_lock_guard(lock_guard);
        Ok(count as u64)
    }
}
