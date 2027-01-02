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

//! Full-text inverted index (`_i_i_v2`) refresh handler.

use std::collections::hash_map::DefaultHasher;
use std::sync::Arc;
use std::time::Instant;

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_meta_app::schema::TableIndex;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_generate_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_write_nums;
use databend_storages_common_index::INVERTED_INDEX_FILE_FORMAT_VERSION;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use futures::future::try_join_all;
use lindera::dictionary::UserDictionary;
use opendal::Operator;

use super::handler::BlockIndexState;
use super::handler::IndexBuildThresholds;
use super::handler::InspectContext;
use super::handler::RefreshIndexHandler;
use super::handler::hash_threshold_config;
use super::presence::ObjectCheck;
use super::spec::IndexArtifactAssembler;
use super::spec::IndexSpec;
use crate::FUSE_TBL_INVERTED_INDEX_PREFIX_V2;
use crate::FuseTable;
use crate::io::InvertedIndexWriter;
use crate::io::block_index::WrittenInvertedIndex;
use crate::io::resolve_inverted_index_user_dictionary_blocking;
use crate::io::write_data;

pub(super) struct PendingInvertedIndex {
    index_name: String,
    index_version: String,
    location: Location,
    data: Vec<u8>,
    bundle_size: u64,
    total_size: u64,
}

pub(super) struct InvertedRefreshHandler {
    dictionary: Option<Arc<UserDictionary>>,
}

impl InvertedRefreshHandler {
    pub(super) fn try_create(
        table: &FuseTable,
        index: &TableIndex,
        prepare_for_build: bool,
    ) -> Result<Self> {
        let dictionary = if prepare_for_build {
            let operator = table.get_operator();
            resolve_inverted_index_user_dictionary_blocking(&operator, &index.options)?
        } else {
            None
        };
        Ok(Self { dictionary })
    }
}

#[async_trait::async_trait]
impl RefreshIndexHandler for InvertedRefreshHandler {
    type Built = PendingInvertedIndex;

    fn size_dependent(&self) -> bool {
        true
    }

    fn hash_config(
        &self,
        table: &FuseTable,
        build_thresholds: IndexBuildThresholds,
        hasher: &mut DefaultHasher,
    ) {
        hash_threshold_config(table, build_thresholds.inverted, hasher);
    }

    fn inspect(&self, spec: &IndexSpec, block: &BlockMeta, cx: &InspectContext) -> BlockIndexState {
        let eligible = cx.thresholds.should_build_index(
            cx.build_thresholds.inverted,
            block.row_count as usize,
            block.block_size as usize,
            block.file_size as usize,
        );
        if !eligible {
            return BlockIndexState::Clean;
        }
        let meta = block.inverted_index_meta(&spec.index.name).filter(|m| {
            !m.location.0.is_empty()
                && m.index_version == spec.index.version
                && m.location.1 == INVERTED_INDEX_FILE_FORMAT_VERSION
        });
        match meta {
            Some(m) => BlockIndexState::VerifyObject(ObjectCheck {
                path: m.location.0.clone(),
                expected_size: m.size,
                list_dir_marker: Some(FUSE_TBL_INVERTED_INDEX_PREFIX_V2),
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
        let location = cx
            .locations
            .gen_inverted_index_v2_location(&spec.index.version, cx.table_meta_timestamps);
        let start = Instant::now();
        let mut writer = InvertedIndexWriter::try_create(
            Arc::new(DataSchema::from(spec.schema.as_ref())),
            &spec.index.options,
            cx.operator.clone(),
            location.clone(),
            self.dictionary.clone(),
        )?;
        writer.add_block(&spec.schema, data)?;
        let (bytes, sizes) = writer.finalize_to_bytes()?;
        metrics_inc_block_inverted_index_generate_milliseconds(start.elapsed().as_millis() as u64);
        Ok(PendingInvertedIndex {
            index_name: spec.index.name.clone(),
            index_version: spec.index.version.clone(),
            location: (location, INVERTED_INDEX_FILE_FORMAT_VERSION),
            data: bytes,
            bundle_size: sizes.bundle,
            total_size: sizes.bundle + sizes.siblings,
        })
    }

    async fn write_apply(
        &self,
        cx: &IndexArtifactAssembler,
        meta: &mut BlockMeta,
        built: Vec<Self::Built>,
    ) -> Result<u64> {
        let operator = &cx.operator;
        let written = try_join_all(
            built
                .into_iter()
                .map(|item| write_pending_inverted_index(operator, item)),
        )
        .await?;
        let bytes: u64 = written.iter().map(|i| i.total_size).sum();

        let mut metas = meta.inverted_index_metas.take().unwrap_or_default();
        metas.retain(|old| !written.iter().any(|new| new.index_name == old.index_name));
        let retained_size: u64 = metas.iter().map(|m| m.size).sum();
        metas.extend(written.into_iter().map(|index| index.to_block_index_meta()));
        metas.sort_unstable_by(|a, b| a.index_name.cmp(&b.index_name));
        meta.inverted_index_size = Some(retained_size + bytes);
        meta.inverted_index_metas = Some(metas);
        Ok(bytes)
    }
}

async fn write_pending_inverted_index(
    operator: &Operator,
    pending: PendingInvertedIndex,
) -> Result<WrittenInvertedIndex> {
    let start = Instant::now();
    write_data(pending.data, operator, &pending.location.0).await?;
    let elapsed = start.elapsed().as_millis() as u64;
    metrics_inc_block_inverted_index_write_nums(1);
    metrics_inc_block_inverted_index_write_bytes(pending.total_size);
    metrics_inc_block_inverted_index_write_milliseconds(elapsed);
    Ok(WrittenInvertedIndex {
        index_name: pending.index_name,
        index_version: pending.index_version,
        location: pending.location,
        bundle_size: pending.bundle_size,
        total_size: pending.total_size,
    })
}
