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
use std::sync::OnceLock;

use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::FunctionContext;
use databend_storages_common_io::TrimmedRead;

use super::read_block_context::ReadBlockContext;
use super::read_state::EarlyBatchesOutput;
use super::read_state::EarlyPlan;
use super::read_state::EarlyStage;
use super::read_state::plan_early_stage;
use crate::FuseBlockPartInfo;
use crate::fuse_part::ColumnSizes;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::io::page_directory;

/// IO and decode must agree on the same projection across the pipeline resize.
pub(super) struct SharedPlan {
    prewhere: PrewhereInfo,
    sizes: ColumnSizes,
    max_io_requests: usize,
    plan: OnceLock<Result<Option<EarlyPlan>>>,
}

impl SharedPlan {
    pub fn new(prewhere: PrewhereInfo, sizes: ColumnSizes, max_io_requests: usize) -> Self {
        Self {
            prewhere,
            sizes,
            max_io_requests,
            plan: OnceLock::new(),
        }
    }

    pub fn prepare(
        &self,
        reader: &BlockReader,
        parts: &[PartInfoPtr],
        scan_id: usize,
    ) -> Result<()> {
        if let Some(result) = self.plan.get() {
            return result.as_ref().map(|_| ()).map_err(Clone::clone);
        }
        let Some(first) = parts.iter().find_map(|p| {
            let part = FuseBlockPartInfo::from_part(p).ok()?;
            (!part.prewhere_all_true()).then_some(part)
        }) else {
            return Ok(());
        };
        self.plan
            .get_or_init(|| {
                if first.nums_rows == 0 || !reader.ctx.get_runtime_filters(scan_id).is_empty() {
                    return Ok(None);
                }
                // An exchange may deliver partitions without local pruning statistics.
                self.sizes.observe(parts);
                plan_early_stage(
                    &self.prewhere,
                    &reader.original_schema,
                    &[],
                    &self.prewhere.prewhere_columns,
                    Some(first),
                    self.sizes.get().map(|sample| {
                        // Only add a second IO round if the sample exceeds one wave.
                        let projection =
                            (sample.blocks > self.max_io_requests).then_some(&reader.projection);
                        (projection, &sample.bytes)
                    }),
                )
            })
            .as_ref()
            .map(|_| ())
            .map_err(Clone::clone)
    }

    pub fn get(&self) -> Option<&Option<EarlyPlan>> {
        self.plan.get()?.as_ref().ok()
    }
}

pub(super) struct TwoPhasePrewhere {
    pub first: Arc<ReadBlockContext>,
    pub rest: Arc<ReadBlockContext>,
    stages: Vec<EarlyStage>,
    first_ids: HashSet<ColumnId>,
    rest_ids: HashSet<ColumnId>,
    page_reader: Option<Arc<BlockReader>>,
    threshold: u64,
}
impl TwoPhasePrewhere {
    pub fn create(
        reader: &BlockReader,
        plan: &EarlyPlan,
        ctx: &ReadBlockContext,
        func: &FunctionContext,
    ) -> Result<Option<Self>> {
        let Some(count) = plan.first_stages else {
            return Ok(None);
        };
        let prefix = &plan.stages[..count];
        let mut projection = Projection::Columns(vec![]);
        for stage in prefix {
            projection.merge(&stage.projection);
        }
        let rest = reader.projection.difference(&projection);
        if projection.is_empty() || rest.is_empty() {
            return Ok(None);
        }
        let first = reader.change_projection(projection)?;
        let rest = reader.change_projection(rest)?;
        let first_ids = first.projected_schema.to_leaf_column_id_set();
        let rest_ids = rest.projected_schema.to_leaf_column_id_set();
        if !first_ids.is_disjoint(&rest_ids) {
            return Ok(None);
        }
        let settings = reader.ctx.get_settings();
        let max_rows = (settings.get_max_block_size()? as usize).max(1);
        let stages = prefix
            .iter()
            .map(|stage| EarlyStage::create(reader, stage.clone(), func, max_rows))
            .collect::<Result<_>>()?;
        let context = |r: &BlockReader| {
            ReadBlockContext::create(
                reader.ctx.clone(),
                ctx.storage_format(),
                r.read_context(),
                ctx.virtual_reader(),
            )
        };
        Ok(Some(Self {
            first: context(&first)?,
            rest: context(&rest)?,
            stages,
            first_ids,
            rest_ids,
            // Any unevaluated early stage still needs full-length column chunks.
            page_reader: (count == plan.stages.len() && !ctx.has_virtual_reader()).then_some(rest),
            threshold: settings.get_prewhere_selectivity_threshold()?,
        }))
    }
    pub fn eligible(&self, part: &FuseBlockPartInfo) -> bool {
        if part.nums_rows == 0
            || !part.column_groups.is_empty()
            || self.first_ids.len() + self.rest_ids.len() != part.columns_meta.len()
        {
            return false;
        }
        self.first_ids
            .iter()
            .chain(&self.rest_ids)
            .all(|id| part.columns_meta.contains_key(id))
    }

    pub fn trim(
        &self,
        part: &FuseBlockPartInfo,
        early: &mut EarlyBatchesOutput,
    ) -> Option<TrimmedRead> {
        let (read, windows) = page_directory::plan(
            self.page_reader.as_deref()?,
            &self.rest.read_settings(),
            part,
            &self.rest_ids,
            early.selection.as_ref()?,
        )?;
        early.row_windows = Some(windows);
        Some(read)
    }

    pub fn evaluate(
        &mut self,
        part: &FuseBlockPartInfo,
        data: &BlockReadResult,
    ) -> Result<EarlyBatchesOutput> {
        super::read_state::filter_early_stages(
            &mut self.stages,
            part,
            &mut data.columns_chunks()?,
            &HashSet::new(),
            EarlyBatchesOutput::default(),
            false,
            self.threshold,
            None,
        )
    }
}
