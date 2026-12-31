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

use bytes::Bytes;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TopKSorter;
use databend_common_metrics::storage::metrics_inc_omit_filter_rowgroups;
use databend_common_metrics::storage::metrics_inc_omit_filter_rows;
use databend_common_storage::OperatorRegistry;
use opendal::Operator;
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
    /// Shared per-node delete file cache across all files and buckets in a scan.
    pub(super) delete_cache: Arc<DeleteCache>,
}

impl RowGroupReader {
    pub fn operator<'a>(&self, location: &'a str) -> Result<(Operator, &'a str)> {
        Ok(self.op_registry.get_operator_path(location)?)
    }

    pub(crate) fn delete_cache(&self) -> &Arc<DeleteCache> {
        &self.delete_cache
    }

    pub(crate) fn schema_resolver(&self) -> Option<&Arc<dyn ParquetSchemaResolver>> {
        self.schema_resolver.as_ref()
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
    pub(crate) fn start_read(
        self: &Arc<Self>,
        read_settings: &ReadSettings,
        part: ParquetRowGroupPart,
        topk_sorter: &Option<TopKSorter>,
        deletes: Option<DeleteFilter>,
        inline_bytes: Option<Bytes>,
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
            None => RowGroupRead::policy_stage(self.policy_builders[policy as usize].as_ref()),
        };

        Ok(Some(RowGroupRead {
            reader: self.clone(),
            policy,
            row_group,
            selection,
            stage,
        }))
    }
}
