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

//! Ngram bloom index (`_i_b_v2`) refresh handler.
//!
//! Writes a fresh `h{uuid_v7}` bloom index file preserving existing ordinary bloom and sibling
//! ngram columns so historical snapshots and clones referencing the old file remain immutable.

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::TableIndex;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::BloomIndexBuilder;
use databend_storages_common_index::BloomIndexMeta;
use databend_storages_common_index::BloomIndexType;
use databend_storages_common_index::filters::BlockFilter;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Versioned;
use opendal::ErrorKind;
use opendal::Operator;

use super::handler::BlockIndexState;
use super::handler::InspectContext;
use super::handler::ProbeCache;
use super::handler::RefreshIndexHandler;
use super::spec::IndexArtifactAssembler;
use super::spec::IndexSpec;
use crate::FuseTable;
use crate::io::BlockWriter;
use crate::io::BloomIndexState;
use crate::io::TableMetaLocationGenerator;
use crate::io::read::bloom::block_filter_reader::load_bloom_filter_by_columns;
use crate::io::read::bloom::block_filter_reader::load_index_meta;
use crate::operations::ensure_legacy_block;

pub(super) struct NgramRefreshHandler;

#[async_trait::async_trait]
impl RefreshIndexHandler for NgramRefreshHandler {
    type Built = BloomIndex;

    fn distributable(&self) -> bool {
        false
    }

    fn auto_refresh(&self, block: &BlockMeta, on_unmaterialized_stored: bool) -> bool {
        !block.is_split() && !on_unmaterialized_stored
    }

    fn validate_block(&self, block: &BlockMeta) -> Result<()> {
        ensure_legacy_block(block, "ngram index refresh")
    }

    fn inspect(
        &self,
        _spec: &IndexSpec,
        _block: &BlockMeta,
        _cx: &InspectContext,
    ) -> BlockIndexState {
        BlockIndexState::ProbeStorage
    }

    async fn probe_storage(
        &self,
        spec: &IndexSpec,
        block: &BlockMeta,
        cx: &InspectContext,
        cache: &mut ProbeCache,
    ) -> Result<bool> {
        let bloom = cache
            .get_or_try_init(|| load_existing_bloom_meta(&cx.operator, block, cx.cache_policy))
            .await?;
        needs_ngram_refresh(&spec.index, &spec.schema, bloom.as_deref())
    }

    fn build(
        &self,
        cx: &IndexArtifactAssembler,
        spec: &IndexSpec,
        _block_location: &str,
        data: &DataBlock,
    ) -> Result<Self::Built> {
        let indexes = BTreeMap::from([(spec.index.name.clone(), spec.index.clone())]);
        let args = FuseTable::create_ngram_index_args(&indexes, &spec.schema, false)?;
        let mut builder = BloomIndexBuilder::create(
            cx.ctx.get_function_context()?,
            BloomIndexType::default(),
            BTreeMap::new(),
            &args,
        )?;
        builder.add_block(data)?;
        builder
            .finalize()?
            .ok_or_else(|| ErrorCode::RefreshIndexError("Failed to build Ngram index"))
    }

    async fn write_apply(
        &self,
        cx: &IndexArtifactAssembler,
        meta: &mut BlockMeta,
        built: Vec<Self::Built>,
    ) -> Result<u64> {
        let path = bloom_index_path(meta);
        let existing_bloom =
            load_existing_bloom_meta(&cx.operator, meta, cx.ctx.cache_policy()).await?;
        let mut fields = Vec::new();
        let mut filters = Vec::new();
        let mut replaced_prefixes = HashSet::new();
        for result in &built {
            for field in result.filter_schema.fields() {
                let prefix = field
                    .name()
                    .split_once(')')
                    .map(|(prefix, _)| format!("{prefix})"))
                    .ok_or_else(|| ErrorCode::Internal("Invalid Ngram filter name"))?;
                replaced_prefixes.insert(prefix);
            }
        }
        if let Some(existing) = &existing_bloom {
            let names = existing
                .columns
                .iter()
                .map(|(name, _)| name)
                .filter(|name| {
                    !replaced_prefixes
                        .iter()
                        .any(|prefix| name.starts_with(prefix))
                })
                .cloned()
                .collect::<Vec<_>>();
            if !names.is_empty() {
                let old = load_bloom_filter_by_columns(
                    cx.operator.clone(),
                    &cx.read_settings,
                    &names,
                    &path,
                    meta.bloom_filter_index_size,
                    cx.ctx.cache_policy(),
                )
                .await?;
                fields.extend(old.filter_schema.fields().iter().cloned());
                filters.extend(old.filters);
            }
        }
        for result in built {
            fields.extend(result.filter_schema.fields().iter().cloned());
            filters.extend(result.filters);
        }
        let bloom = BloomIndex::from_filter_block(
            cx.ctx.get_function_context()?,
            Arc::new(TableSchema::new(fields)),
            filters,
            BlockFilter::VERSION,
        )?;
        let location = cx
            .locations
            .gen_bloom_index_location(cx.table_meta_timestamps);
        let state = BloomIndexState::from_bloom_index(&bloom, location)?;
        let size = state.size();
        meta.bloom_filter_index_location = Some(state.location.clone());
        meta.bloom_filter_index_size = size;
        meta.ngram_filter_index_size = state.ngram_size();
        BlockWriter::write_down_bloom_index_state(&cx.operator, Some(state)).await?;
        Ok(size)
    }
}

fn bloom_index_path(block: &BlockMeta) -> String {
    match &block.bloom_filter_index_location {
        Some((path, _)) => path.clone(),
        None => TableMetaLocationGenerator::gen_bloom_index_location_from_block_location(
            &block.location.0,
        ),
    }
}

async fn load_existing_bloom_meta(
    operator: &Operator,
    block: &BlockMeta,
    policy: CachePolicy,
) -> Result<Option<Arc<BloomIndexMeta>>> {
    let path = bloom_index_path(block);
    let stat = match operator.stat(&path).await {
        Ok(stat) => stat,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let meta =
        load_index_meta(operator.clone(), &path, stat.content_length(), None, policy).await?;
    Ok(Some(meta))
}

fn needs_ngram_refresh(
    index: &TableIndex,
    schema: &TableSchemaRef,
    bloom: Option<&BloomIndexMeta>,
) -> Result<bool> {
    let Some(meta) = bloom else {
        return Ok(true);
    };
    let args = FuseTable::create_ngram_index_args(
        &BTreeMap::from([(index.name.clone(), index.clone())]),
        schema,
        false,
    )?;
    Ok(!args.iter().all(|arg| {
        let name = BloomIndex::build_filter_ngram_name(
            arg.column_id(),
            arg.gram_size(),
            arg.bloom_size(),
            arg.hash_algorithm(),
        );
        meta.columns.iter().any(|(column, _)| column == &name)
    }))
}
