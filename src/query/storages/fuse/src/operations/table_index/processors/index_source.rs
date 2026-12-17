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

//! Stage 1 (Async I/O): prefetch compressed Parquet column chunks via merge-IO.

use std::collections::BTreeSet;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_pipeline::sources::PrefetchAsyncSource;
use databend_storages_common_io::ReadSettings;
use parking_lot::Mutex;

use crate::io::BlockReadContext;
use crate::operations::ensure_legacy_block;
use crate::operations::table_index::meta::IndexRefreshPartInfo;
use crate::operations::table_index::meta::IndexSpec;
use crate::operations::table_index::meta::TableIndexRefreshInput;

/// Source of block partitions for table-index refresh.
///
/// Distributed execution reads reshuffled partitions from `TableContext::get_partition()`;
/// local hooks (e.g. post-write `refresh_hook`) pull from an isolated queue so they never
/// disturb the parent context's partitions.
#[derive(Clone)]
pub enum IndexRefreshPartSource {
    CtxPartitions(Arc<dyn TableContext>),
    Queue(Arc<Mutex<VecDeque<IndexRefreshPartInfo>>>),
}

impl IndexRefreshPartSource {
    fn next_part(&self) -> Result<Option<IndexRefreshPartInfo>> {
        match self {
            IndexRefreshPartSource::CtxPartitions(ctx) => {
                let Some(part) = ctx.get_partition() else {
                    return Ok(None);
                };
                Ok(Some(IndexRefreshPartInfo::from_part(&part)?.clone()))
            }
            IndexRefreshPartSource::Queue(queue) => Ok(queue.lock().pop_front()),
        }
    }
}

pub struct TableIndexRefreshSource {
    read_ctx: BlockReadContext,
    leaf_ids_by_field_idx: Arc<Vec<Vec<ColumnId>>>,
    part_source: IndexRefreshPartSource,
    specs: Arc<Vec<Arc<IndexSpec>>>,
    settings: ReadSettings,
    prefetch_num: usize,
}

impl TableIndexRefreshSource {
    pub fn create(
        read_ctx: BlockReadContext,
        leaf_ids_by_field_idx: Arc<Vec<Vec<ColumnId>>>,
        part_source: IndexRefreshPartSource,
        specs: Arc<Vec<Arc<IndexSpec>>>,
        settings: ReadSettings,
        prefetch_num: usize,
    ) -> Self {
        Self {
            read_ctx,
            leaf_ids_by_field_idx,
            part_source,
            specs,
            settings,
            prefetch_num,
        }
    }

    fn leaf_ids_for_projection(&self, projection: &[usize]) -> HashSet<ColumnId> {
        let mut leaves = HashSet::with_capacity(projection.len());
        for &idx in projection {
            leaves.extend(self.leaf_ids_by_field_idx[idx].iter().copied());
        }
        leaves
    }
}

#[async_trait::async_trait]
impl PrefetchAsyncSource for TableIndexRefreshSource {
    const NAME: &'static str = "TableIndexRefreshSource";
    const SKIP_EMPTY_DATA_BLOCK: bool = false;

    fn is_full(&self, prefetched: &[DataBlock]) -> bool {
        prefetched.len() >= self.prefetch_num
    }

    async fn generate(&mut self) -> Result<Option<DataBlock>> {
        let Some(part) = self.part_source.next_part()? else {
            return Ok(None);
        };
        let has_ngram = part.missing.iter().any(|&spec_idx| {
            self.specs
                .get(spec_idx as usize)
                .is_some_and(|spec| spec.index.index_type == TableIndexType::Ngram)
        });
        if has_ngram {
            ensure_legacy_block(&part.block_meta, "ngram index refresh")?;
        }
        let projection: Vec<usize> = part
            .missing
            .iter()
            .filter_map(|&spec_idx| self.specs.get(spec_idx as usize))
            .flat_map(|spec| spec.fields.iter().copied())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let needed_leaf_ids = self.leaf_ids_for_projection(&projection);
        let read_res = self
            .read_ctx
            .read_files_for_columns(
                &self.settings,
                &part.block_meta.data_files(),
                &needed_leaf_ids,
            )
            .await?;
        Ok(Some(DataBlock::empty_with_meta(Box::new(
            TableIndexRefreshInput {
                part,
                projection,
                read_res,
            },
        ))))
    }
}
