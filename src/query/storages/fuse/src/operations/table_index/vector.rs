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

//! HNSW vector index (`_i_v_v2`) refresh handler, including legacy combined-file migration.

use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::TableIndexType;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::VectorIndexMeta;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::StatisticsOfVectorColumns;
use futures::future::try_join_all;
use opendal::Operator;

use super::handler::BlockIndexState;
use super::handler::InspectContext;
use super::handler::RefreshIndexHandler;
use super::presence::ObjectCheck;
use super::spec::IndexArtifactAssembler;
use super::spec::IndexSpec;
use crate::FUSE_TBL_VECTOR_INDEX_PREFIX_V2;
use crate::FuseTable;
use crate::io::BlockWriter;
use crate::io::VectorIndexBuilder;
use crate::io::block_index::PendingVectorIndex;
use crate::io::read::load_vector_index_meta;

struct WrittenVectorIndex {
    metas: Vec<BlockIndexMeta>,
    statistics: Option<StatisticsOfVectorColumns>,
}

pub(super) struct VectorRefreshHandler {
    active_vector_versions: Arc<BTreeMap<String, String>>,
}

impl VectorRefreshHandler {
    pub(super) fn new(table: &FuseTable) -> Self {
        let active_vector_versions = table
            .get_table_info()
            .meta
            .indexes
            .iter()
            .filter(|(_, index)| index.index_type == TableIndexType::Vector)
            .map(|(name, index)| (name.clone(), index.version.clone()))
            .collect();
        Self {
            active_vector_versions: Arc::new(active_vector_versions),
        }
    }
}

#[async_trait::async_trait]
impl RefreshIndexHandler for VectorRefreshHandler {
    type Built = PendingVectorIndex;

    fn size_dependent(&self) -> bool {
        true
    }

    fn hash_config(&self, table: &FuseTable, vector_threshold: usize, hasher: &mut DefaultHasher) {
        let thresholds = table.get_block_thresholds();
        vector_threshold.hash(hasher);
        (
            thresholds.max_rows_per_block,
            thresholds.min_rows_per_block,
            thresholds.max_bytes_per_block,
            thresholds.min_bytes_per_block,
            thresholds.max_compressed_per_block,
            thresholds.min_compressed_per_block,
        )
            .hash(hasher);
    }

    fn inspect(&self, spec: &IndexSpec, block: &BlockMeta, cx: &InspectContext) -> BlockIndexState {
        let eligible = cx.thresholds.should_build_vector_index(
            cx.vector_build_threshold,
            block.row_count as usize,
            block.block_size as usize,
            block.file_size as usize,
        );
        if !eligible {
            return BlockIndexState::Clean;
        }
        match block
            .vector_index_meta(&spec.index.name)
            .filter(|m| m.index_version == spec.index.version)
        {
            Some(m) => BlockIndexState::VerifyObject(ObjectCheck {
                path: m.location.0.clone(),
                expected_size: m.size,
                list_dir_marker: Some(FUSE_TBL_VECTOR_INDEX_PREFIX_V2),
            }),
            None => BlockIndexState::Dirty,
        }
    }

    fn build(
        &self,
        cx: &IndexArtifactAssembler,
        spec: &IndexSpec,
        _block_location: &str,
        data: &DataBlock,
    ) -> Result<Self::Built> {
        let indexes = BTreeMap::from([(spec.index.name.clone(), spec.index.clone())]);
        let mut builder = VectorIndexBuilder::try_create(&indexes, spec.schema.clone(), false)?
            .ok_or_else(|| ErrorCode::RefreshIndexError("No vector index to refresh"))?;
        builder.add_block(data)?;
        builder.finalize_block(&cx.locations, cx.table_meta_timestamps, |_| true)
    }

    async fn write_apply(
        &self,
        cx: &IndexArtifactAssembler,
        meta: &mut BlockMeta,
        built: Vec<Self::Built>,
    ) -> Result<u64> {
        let operator = &cx.operator;
        let results = try_join_all(built.into_iter().map(|item| async move {
            if item.files.is_empty() {
                return Err(ErrorCode::RefreshIndexError("Failed to build vector index"));
            }
            let metas = item.files.iter().map(|(m, _)| m.clone()).collect();
            BlockWriter::write_down_vector_index_files(operator, item.files).await?;
            Ok::<_, ErrorCode>(WrittenVectorIndex {
                metas,
                statistics: item.statistics,
            })
        }))
        .await?;

        let written_bytes: u64 = results.iter().flat_map(|v| &v.metas).map(|m| m.size).sum();

        let mut metas = meta.vector_index_metas.take().unwrap_or_default();
        let old_named_size: u64 = metas.iter().map(|m| m.size).sum();
        let legacy_size = if meta.vector_index_location.is_some() {
            meta.vector_index_size
                .unwrap_or(0)
                .checked_sub(old_named_size)
                .ok_or_else(|| ErrorCode::StorageOther("Invalid vector index size accounting"))?
        } else {
            0
        };
        metas.retain(|m| self.active_vector_versions.get(&m.index_name) == Some(&m.index_version));
        let mut stats = meta.all_vector_column_statistics();
        for result in results {
            for new_meta in result.metas {
                metas.retain(|old| old.index_name != new_meta.index_name);
                metas.push(new_meta);
            }
            if let Some(new_stats) = result.statistics {
                stats.extend(new_stats);
            }
        }
        metas.sort_unstable_by(|a, b| a.index_name.cmp(&b.index_name));
        let keep_legacy = match &meta.vector_index_location {
            Some(location) => {
                legacy_serves_other_index(
                    &cx.operator,
                    &location.0,
                    &self.active_vector_versions,
                    &metas,
                    cx.ctx.cache_policy(),
                )
                .await?
            }
            None => false,
        };
        if !keep_legacy {
            meta.vector_index_location = None;
        }
        let total =
            metas.iter().map(|m| m.size).sum::<u64>() + if keep_legacy { legacy_size } else { 0 };
        meta.vector_index_size = (total != 0).then_some(total);
        meta.vector_index_metas = Some(metas);
        meta.set_vector_column_statistics((!stats.is_empty()).then_some(stats));
        Ok(written_bytes)
    }
}

/// Keeps a legacy combined vector file only while it still serves another active vector index
/// that has not migrated to its own v2 bundle.
async fn legacy_serves_other_index(
    operator: &Operator,
    path: &str,
    active_versions: &BTreeMap<String, String>,
    metas: &[BlockIndexMeta],
    policy: CachePolicy,
) -> Result<bool> {
    let unmigrated: Vec<_> = active_versions
        .iter()
        .filter(|(name, version)| {
            !metas
                .iter()
                .any(|meta| &meta.index_name == *name && &meta.index_version == *version)
        })
        .collect();
    if unmigrated.is_empty() {
        return Ok(false);
    }
    let meta = load_vector_index_meta(operator.clone(), path, policy).await?;
    let VectorIndexMeta::Legacy(meta) = meta.as_ref() else {
        return Ok(false);
    };
    Ok(unmigrated
        .into_iter()
        .any(|(name, version)| meta.metadata.get(name) == Some(version)))
}
