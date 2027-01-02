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
use std::sync::atomic::Ordering;

use bytes::Bytes;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TopKSorter;
use databend_common_metrics::storage::metrics_inc_omit_filter_rowgroups;
use databend_common_metrics::storage::metrics_inc_omit_filter_rows;
use databend_common_storage::OperatorRegistry;
use opendal::Operator;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::arrow::arrow_reader::RowSelector;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::SchemaDescPtr;

use super::DeleteFilter;
use super::deletes::DeleteCache;
use super::row_group_read::ReadStage;
use super::row_group_read::RowGroupRead;
use crate::parquet_reader::policy::POLICY_PREDICATE_ONLY;
use crate::parquet_reader::policy::PolicyBuilders;
use crate::parquet_reader::policy::PolicyType;
use crate::parquet_reader::row_group::InMemoryRowGroup;
use crate::partition::ParquetRowGroupPart;
use crate::read_schema::ParquetSchemaResolver;
use crate::read_settings::ReadSettings;
use crate::row_lineage::FileRowLineageDescriptor;
use crate::runtime_filter::ParquetRuntimeFilter;

/// The reader to read a row group.
pub struct RowGroupReader {
    pub(super) ctx: Arc<dyn TableContext>,
    pub(super) op_registry: Arc<dyn OperatorRegistry>,

    pub(super) default_policy: PolicyType,
    pub(super) policy_builders: PolicyBuilders,

    pub(super) table_schema: TableSchemaRef,
    pub(super) schema_desc: SchemaDescPtr,
    pub(super) schema_desc_from: Option<String>,
    pub(super) schema_desc_from_arrow_fallback: bool,
    pub(super) arrow_schema: Option<arrow_schema::Schema>,
    pub(super) schema_resolver: Option<Arc<dyn ParquetSchemaResolver>>,
    // Options
    pub(super) batch_size: usize,
    /// The column leaves read by the default policy.
    pub(super) read_leaves: Vec<usize>,
    /// Combined projection of filter + output leaves used to coalesce IO into a single S3 range
    /// fetch per row group when sampled row-group skip ratio is near zero and no page index exists,
    /// while still evaluating `RowSelection` late materialization before Arrow payload decoding.
    pub(super) all_read_projection: ProjectionMask,
    pub(super) filter_rgs_evaluated: AtomicUsize,
    pub(super) filter_rgs_skipped: AtomicUsize,
    /// Shared per-node delete file cache across all files and buckets in a scan.
    pub(super) delete_cache: Arc<DeleteCache>,
}

const MIN_SAMPLED_FILTER_ROW_GROUPS: usize = 4;

impl RowGroupReader {
    /// Returns true when `ReadStage::Filter` should coalesce filter + output column fetches into a
    /// single object-store request (saving a second S3 RTT per row group when `< 12.5%` of row
    /// groups skip completely and no Parquet page offset index is available), while still executing
    /// `RowSelection` filtering on CPU before decoding output columns.
    #[inline]
    pub(crate) fn should_coalesce_filter_and_output_fetch(&self, has_page_locations: bool) -> bool {
        if has_page_locations {
            return false;
        }
        let evaluated = self.filter_rgs_evaluated.load(Ordering::Relaxed);
        if evaluated < MIN_SAMPLED_FILTER_ROW_GROUPS {
            return false;
        }
        let skipped = self.filter_rgs_skipped.load(Ordering::Relaxed);
        skipped.saturating_mul(8) < evaluated
    }

    #[inline]
    pub(crate) fn record_filter_row_group_outcome(&self, skipped_all_rows: bool) {
        self.filter_rgs_evaluated.fetch_add(1, Ordering::Relaxed);
        if skipped_all_rows {
            self.filter_rgs_skipped.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn operator<'a>(&self, location: &'a str) -> Result<(Operator, &'a str)> {
        Ok(self.op_registry.get_operator_path(location)?)
    }

    pub(crate) fn delete_cache(&self) -> &Arc<DeleteCache> {
        &self.delete_cache
    }

    pub(crate) fn schema_resolver(&self) -> Option<&Arc<dyn ParquetSchemaResolver>> {
        self.schema_resolver.as_ref()
    }

    pub(crate) fn arrow_schema(&self) -> Option<&arrow_schema::Schema> {
        self.arrow_schema.as_ref()
    }

    pub fn schema_desc(&self) -> &SchemaDescPtr {
        &self.schema_desc
    }

    pub fn schema_desc_from(&self) -> Option<&str> {
        self.schema_desc_from.as_deref()
    }

    pub fn schema_desc_from_arrow_fallback(&self) -> bool {
        self.schema_desc_from_arrow_fallback
    }

    /// The compressed bytes read from a row group, unless rows are filtered out first.
    pub(crate) fn read_bytes(&self, row_group: &RowGroupMetaData) -> u64 {
        self.read_leaves
            .iter()
            .map(|leaf| row_group.column(*leaf).byte_range().1)
            .sum()
    }

    /// Start to read a row group. Returns [None] if the TopK rows so far rule it out.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start_read(
        self: &Arc<Self>,
        read_settings: &ReadSettings,
        part: ParquetRowGroupPart,
        topk_sorter: &Option<TopKSorter>,
        deletes: Option<DeleteFilter>,
        mut runtime_filter: Option<Arc<ParquetRuntimeFilter>>,
        inline_bytes: Option<Bytes>,
        row_lineage: Option<Arc<FileRowLineageDescriptor>>,
    ) -> Result<Option<RowGroupRead>> {
        if let Some((sorter, min_max)) = topk_sorter.as_ref().zip(part.sort_min_max.as_ref()) {
            if sorter.never_match(min_max) {
                return Ok(None);
            }
        }
        let page_locations = part.page_locations.as_ref().map(|x| {
            x.iter()
                .map(|x| x.iter().map(PageLocation::from).collect())
                .collect::<Vec<Vec<_>>>()
        });
        let (op, path) = self.operator(&part.location)?;
        let row_group = InMemoryRowGroup::new(path, op, part.meta, page_locations, *read_settings)
            .with_inline_bytes(inline_bytes);
        let mut part_selection = part
            .selectors
            .as_ref()
            .map(|x| x.iter().map(RowSelector::from).collect::<Vec<_>>())
            .map(RowSelection::from);

        let mut policy = self.default_policy;
        if part.omit_filter {
            // Remove predicate.
            // PRED_ONLY (0b01) -> NO_PREFETCH (0b00)
            // PRED_AND_TOPK (0b11) -> TOPK_ONLY (0b10)
            policy &= !POLICY_PREDICATE_ONLY;
            part_selection = None;
            metrics_inc_omit_filter_rowgroups(1);
            metrics_inc_omit_filter_rows(row_group.row_count() as u64);
        }

        let (delete_selection, delete_predicate) = match deletes {
            Some(deletes) => (Some(deletes.row_selection), deletes.predicate),
            None => (None, None),
        };
        let selection = match (part_selection, delete_selection) {
            (Some(result_selection), Some(delete_selection)) => {
                Some(result_selection.intersection(&delete_selection))
            }
            (selection, None) | (None, selection) => selection,
        };
        let stage = match delete_predicate {
            Some(predicate) => ReadStage::Delete(predicate),
            None => match runtime_filter.take().filter(|rf| !rf.all_disabled()) {
                Some(rf) => ReadStage::RuntimeFilter(rf),
                None => RowGroupRead::policy_stage(self.policy_builders[policy as usize].as_ref()),
            },
        };

        Ok(Some(RowGroupRead {
            reader: self.clone(),
            policy,
            row_group,
            selection,
            runtime_filter,
            stage,
            row_lineage,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn should_coalesce(evaluated: usize, skipped: usize, has_page_locations: bool) -> bool {
        if has_page_locations || evaluated < MIN_SAMPLED_FILTER_ROW_GROUPS {
            return false;
        }
        skipped.saturating_mul(8) < evaluated
    }

    #[test]
    fn test_adaptive_coalesced_fetch_policy_transitions() {
        // Initial sampling phase (< 4 row groups) always uses two-phase fetch.
        for evaluated in 0..MIN_SAMPLED_FILTER_ROW_GROUPS {
            assert!(!should_coalesce(evaluated, 0, false));
        }
        // High hit-rate scans (0 skipped in 4 RGs, or 1 skipped in 9 RGs) without page locations
        // coalesce filter + output into a single object-store range fetch.
        assert!(should_coalesce(4, 0, false));
        assert!(should_coalesce(9, 1, false));
        // Page-indexed files or selective scans (>= 12.5% skipped RGs) keep strict two-phase fetch.
        assert!(!should_coalesce(4, 0, true));
        assert!(!should_coalesce(8, 1, false));
        assert!(!should_coalesce(4, 2, false));
    }
}
