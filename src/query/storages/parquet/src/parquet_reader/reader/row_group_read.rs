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
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::TopKSorter;
use parquet::arrow::arrow_reader::RowSelection;

use super::RowGroupReader;
use crate::parquet_reader::policy::PolicyType;
use crate::parquet_reader::policy::ReadPolicyBuilder;
use crate::parquet_reader::policy::ReadPolicyImpl;
use crate::parquet_reader::predicate::ParquetPredicate;
use crate::parquet_reader::read_policy::evaluate_predicate;
use crate::parquet_reader::read_policy::narrow_selection;
use crate::parquet_reader::row_group::InMemoryRowGroup;
use crate::row_lineage::FileRowLineageDescriptor;
use crate::row_lineage::RowGroupLineageCursor;
use crate::runtime_filter::ParquetRuntimeFilter;
use crate::runtime_filter::RuntimeFilterEval;

/// A row group being read, in turns of fetching the columns of a stage and decoding them.
/// [`Self::fetch`] only does IO, and [`Self::advance`] only uses CPU.
pub(crate) struct RowGroupRead {
    pub(super) reader: Arc<RowGroupReader>,
    pub(super) policy: PolicyType,
    pub(super) row_group: InMemoryRowGroup,
    pub(super) selection: Option<RowSelection>,
    pub(super) runtime_filter: Option<Arc<ParquetRuntimeFilter>>,
    pub(super) stage: ReadStage,
    pub(super) row_lineage: Option<Arc<FileRowLineageDescriptor>>,
}

pub(super) enum ReadStage {
    /// Drop the rows of equality delete files.
    Delete(Arc<ParquetPredicate>),
    /// Drop the rows filtered out by join runtime filters (`ExactKeyFilter` / `RuntimeBloomFilter`).
    RuntimeFilter(Arc<ParquetRuntimeFilter>),
    /// Drop the rows filtered out by the read policy.
    Filter,
    /// Read the rows left, with their columns decoded by the previous stage.
    Output(Option<DataBlock>),
}

pub(crate) enum ReadTurn {
    /// Fetch the columns of the next stage.
    Fetch(RowGroupRead),
    /// Decode the rows to output, optionally carrying the final row selection and v3 lineage cursor.
    Output(
        ReadPolicyImpl,
        Option<RowSelection>,
        Option<RowGroupLineageCursor>,
    ),
    /// No row is left.
    Skip,
}

impl RowGroupRead {
    /// Whether this is the last stage, which holds the blocks to output.
    pub(crate) fn is_output(&self) -> bool {
        matches!(self.stage, ReadStage::Output(_))
    }

    pub(crate) async fn fetch(&mut self) -> Result<()> {
        let builder = &self.reader.policy_builders[self.policy as usize];
        let projection = match &self.stage {
            ReadStage::Delete(predicate) => Some(predicate.projection()),
            ReadStage::RuntimeFilter(rf) => Some(rf.projection()),
            ReadStage::Filter => {
                if self.reader.should_coalesce_filter_and_output_fetch(
                    self.row_group.has_page_locations() || self.selection.is_some(),
                ) {
                    Some(&self.reader.all_read_projection)
                } else {
                    builder.filter_projection()
                }
            }
            ReadStage::Output(_) => Some(builder.output_projection()),
        };
        if let Some(projection) = projection {
            self.row_group
                .fetch(projection, self.selection.as_ref())
                .await?;
        }
        if matches!(self.stage, ReadStage::Output(_))
            && let Some(lineage_proj) = self
                .row_lineage
                .as_ref()
                .and_then(|desc| desc.physical_projection())
        {
            self.row_group
                .fetch(lineage_proj, self.selection.as_ref())
                .await?;
        }
        Ok(())
    }

    pub(crate) fn advance(
        mut self,
        sorter: &mut Option<TopKSorter>,
        keep_selection: bool,
    ) -> Result<ReadTurn> {
        GlobalIORuntime::debug_assert_not_on_io_runtime("decode parquet row group");

        let builder = &self.reader.policy_builders[self.policy as usize];
        self.stage = match self.stage {
            ReadStage::Delete(predicate) => {
                let Some((_, filter)) =
                    evaluate_predicate(&self.row_group, &predicate, &self.selection)?
                else {
                    return Ok(ReadTurn::Skip);
                };
                narrow_selection(&mut self.selection, filter);
                match self.runtime_filter.take().filter(|rf| !rf.all_disabled()) {
                    Some(rf) => ReadStage::RuntimeFilter(rf),
                    None => Self::policy_stage(builder.as_ref()),
                }
            }
            ReadStage::RuntimeFilter(rf) => match rf.evaluate(&self.row_group, &self.selection)? {
                RuntimeFilterEval::SkipAll => return Ok(ReadTurn::Skip),
                RuntimeFilterEval::KeepAll => Self::policy_stage(builder.as_ref()),
                RuntimeFilterEval::Filtered(filter) => {
                    narrow_selection(&mut self.selection, filter);
                    Self::policy_stage(builder.as_ref())
                }
            },
            ReadStage::Filter => {
                match builder.filter(&self.row_group, &mut self.selection, sorter)? {
                    Some(prefetched) => {
                        self.reader.record_filter_row_group_outcome(false);
                        ReadStage::Output(Some(prefetched))
                    }
                    None => {
                        self.reader.record_filter_row_group_outcome(true);
                        return Ok(ReadTurn::Skip);
                    }
                }
            }
            ReadStage::Output(prefetched) => {
                let cursor_selection = keep_selection.then(|| self.selection.clone()).flatten();
                let lineage_cursor = self
                    .row_lineage
                    .as_ref()
                    .map(|desc| {
                        desc.build_row_group_cursor(&self.row_group, self.selection.clone())
                    })
                    .transpose()?;
                let policy = builder.build(
                    &self.row_group,
                    self.selection,
                    prefetched,
                    self.reader.batch_size,
                )?;
                return Ok(ReadTurn::Output(policy, cursor_selection, lineage_cursor));
            }
        };
        Ok(ReadTurn::Fetch(self))
    }

    /// The first stage of a read policy.
    pub(super) fn policy_stage(builder: &dyn ReadPolicyBuilder) -> ReadStage {
        match builder.filter_projection() {
            Some(_) => ReadStage::Filter,
            None => ReadStage::Output(None),
        }
    }
}
