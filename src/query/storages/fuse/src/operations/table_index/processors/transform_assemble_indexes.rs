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

//! Async helper that uploads built table-index artifacts and merges metadata into `BlockMeta`.

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::NumberDataType;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::VectorIndexMeta;
use databend_storages_common_index::filters::BlockFilter;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::Versioned;
use futures::future::try_join_all;
use log::info;
use opendal::Operator;
use parquet::file::metadata::KeyValue;

use crate::io::BlockWriter;
use crate::io::BloomIndexState;
use crate::io::SpatialIndexBuilder;
use crate::io::SpatialIndexResult;
use crate::io::TableMetaLocationGenerator;
use crate::io::read::bloom::BloomColumnFilterReader;
use crate::io::read::bloom::block_filter_reader::load_bloom_filter_by_columns;
use crate::io::read::load_spatial_index_files;
use crate::io::read::load_vector_index_meta;
use crate::operations::table_index::inverted_index::write_pending_inverted_index;
use crate::operations::table_index::meta::BuiltSpatialIndex;
use crate::operations::table_index::meta::IndexArtifact;
use crate::operations::table_index::meta::PreparedBloomIndex;
use crate::operations::table_index::meta::PreparedSpatialIndex;
use crate::operations::table_index::meta::WrittenVectorIndex;
use crate::operations::table_index::plan::load_existing_bloom_meta;
use crate::operations::table_index::plan::load_existing_spatial_meta;

pub(crate) struct LoadedRetainedBloom {
    path: String,
    retained: Option<BlockFilter>,
    old_filter_keys: Vec<String>,
}

pub(crate) struct LoadedRetainedSpatial {
    kept_columns: Vec<(String, Column)>,
    kept_metadata: Vec<(String, String)>,
}

#[derive(Clone)]
pub(crate) struct IndexArtifactAssembler {
    ctx: Arc<dyn TableContext>,
    operator: Operator,
    locations: TableMetaLocationGenerator,
    table_meta_timestamps: TableMetaTimestamps,
    active_vector_versions: BTreeMap<String, String>,
}

impl IndexArtifactAssembler {
    pub(crate) fn create(
        ctx: Arc<dyn TableContext>,
        operator: Operator,
        locations: TableMetaLocationGenerator,
        table_meta_timestamps: TableMetaTimestamps,
        active_vector_versions: BTreeMap<String, String>,
    ) -> Self {
        Self {
            ctx,
            operator,
            locations,
            table_meta_timestamps,
            active_vector_versions,
        }
    }

    /// Uploads all built index artifacts for one block in parallel and updates `updated` in place,
    /// returning the total index bytes written to storage.
    #[async_backtrace::framed]
    pub(crate) async fn upload_and_apply_artifacts(
        &self,
        updated: &mut BlockMeta,
        artifacts: Vec<IndexArtifact>,
    ) -> Result<u64> {
        let mut pending_inverted = Vec::new();
        let mut pending_vectors = Vec::new();
        let mut prepared_blooms = Vec::new();
        let mut prepared_spatial = Vec::new();
        for artifact in artifacts {
            match artifact {
                IndexArtifact::PendingInverted(index) => pending_inverted.push(index),
                IndexArtifact::PendingVector(index) => pending_vectors.push(index),
                IndexArtifact::PreparedBloom(index) => prepared_blooms.push(index),
                IndexArtifact::Bloom(_) => {
                    return Err(ErrorCode::Internal(
                        "Unencoded BloomIndex must be serialized on sync CPU thread before async upload",
                    ));
                }
                IndexArtifact::PreparedSpatial(index) => prepared_spatial.push(index),
                IndexArtifact::Spatial(_) => {
                    return Err(ErrorCode::Internal(
                        "Unencoded BuiltSpatialIndex must be serialized on sync CPU thread before async upload",
                    ));
                }
            }
        }

        let mut written_bytes = 0u64;
        let inverted = if pending_inverted.is_empty() {
            Vec::new()
        } else {
            let operator = &self.operator;
            let res = try_join_all(
                pending_inverted
                    .into_iter()
                    .map(|pending| write_pending_inverted_index(operator, pending)),
            )
            .await?;
            written_bytes += res.iter().map(|i| i.total_size).sum::<u64>();
            res
        };

        let vectors = if pending_vectors.is_empty() {
            Vec::new()
        } else {
            let operator = &self.operator;
            let res = try_join_all(pending_vectors.into_iter().map(|pending| async move {
                if pending.files.is_empty() {
                    return Err(ErrorCode::RefreshIndexError("Failed to build vector index"));
                }
                let metas: Vec<BlockIndexMeta> =
                    pending.files.iter().map(|(meta, _)| meta.clone()).collect();
                BlockWriter::write_down_vector_index_files(operator, pending.files).await?;
                Ok::<_, ErrorCode>(WrittenVectorIndex {
                    metas,
                    statistics: pending.statistics,
                })
            }))
            .await?;
            written_bytes += res
                .iter()
                .flat_map(|v| &v.metas)
                .map(|m| m.size)
                .sum::<u64>();
            res
        };

        if !inverted.is_empty() {
            let mut metas = updated.inverted_index_metas.take().unwrap_or_default();
            metas.retain(|old| !inverted.iter().any(|new| new.index_name == old.index_name));
            let retained_size: u64 = metas.iter().map(|meta| meta.size).sum();
            let total = retained_size + inverted.iter().map(|index| index.total_size).sum::<u64>();
            metas.extend(
                inverted
                    .into_iter()
                    .map(|index| index.to_block_index_meta()),
            );
            metas.sort_unstable_by(|a, b| a.index_name.cmp(&b.index_name));
            updated.inverted_index_size = Some(total);
            updated.inverted_index_metas = Some(metas);
        }
        if !vectors.is_empty() {
            self.merge_vectors(updated, vectors).await?;
        }
        for prepared in prepared_blooms {
            written_bytes += self.write_prepared_bloom(updated, prepared).await?;
        }
        for prepared in prepared_spatial {
            written_bytes += self.write_prepared_spatial(updated, prepared).await?;
        }
        Ok(written_bytes)
    }

    async fn merge_vectors(
        &self,
        block: &mut BlockMeta,
        results: Vec<WrittenVectorIndex>,
    ) -> Result<()> {
        let mut metas = block.vector_index_metas.take().unwrap_or_default();
        let old_named_size: u64 = metas.iter().map(|meta| meta.size).sum();
        let legacy_size = if block.vector_index_location.is_some() {
            block
                .vector_index_size
                .unwrap_or(0)
                .checked_sub(old_named_size)
                .ok_or_else(|| ErrorCode::StorageOther("Invalid vector index size accounting"))?
        } else {
            0
        };
        metas.retain(|meta| {
            self.active_vector_versions.get(&meta.index_name) == Some(&meta.index_version)
        });
        let mut stats = block.all_vector_column_statistics();
        for result in results {
            for meta in result.metas {
                metas.retain(|old| old.index_name != meta.index_name);
                metas.push(meta);
            }
            if let Some(new_stats) = result.statistics {
                stats.extend(new_stats);
            }
        }
        metas.sort_unstable_by(|a, b| a.index_name.cmp(&b.index_name));
        let keep_legacy = match &block.vector_index_location {
            Some(location) => {
                legacy_serves_other_index(
                    &self.operator,
                    &location.0,
                    &self.active_vector_versions,
                    &metas,
                    self.ctx.cache_policy(),
                )
                .await?
            }
            None => false,
        };
        if !keep_legacy {
            block.vector_index_location = None;
        }
        let total = metas.iter().map(|meta| meta.size).sum::<u64>()
            + if keep_legacy { legacy_size } else { 0 };
        block.vector_index_size = (total != 0).then_some(total);
        block.vector_index_metas = Some(metas);
        block.set_vector_column_statistics((!stats.is_empty()).then_some(stats));
        Ok(())
    }

    /// Async I/O stage: loads retained non-replaced Bloom columns from existing `_i_b/` file.
    pub(crate) async fn load_retained_bloom(
        &self,
        block: &BlockMeta,
        results: &[BloomIndex],
    ) -> Result<LoadedRetainedBloom> {
        let path = TableMetaLocationGenerator::gen_bloom_index_location_from_block_location(
            &block.location.0,
        );
        let existing_bloom =
            load_existing_bloom_meta(&self.operator, block, self.ctx.cache_policy()).await?;
        let mut replaced_prefixes = HashSet::new();
        for result in results {
            for field in result.filter_schema.fields() {
                let prefix = field
                    .name()
                    .split_once(')')
                    .map(|(prefix, _)| format!("{prefix})"))
                    .ok_or_else(|| ErrorCode::Internal("Invalid Ngram filter name"))?;
                replaced_prefixes.insert(prefix);
            }
        }
        let mut old_ngram_names = Vec::new();
        let mut retained = None;
        if let Some(meta) = &existing_bloom {
            let names = meta
                .columns
                .iter()
                .filter_map(|(name, _)| {
                    if replaced_prefixes
                        .iter()
                        .any(|prefix| name.starts_with(prefix))
                    {
                        old_ngram_names.push(name.clone());
                        None
                    } else {
                        Some(name.clone())
                    }
                })
                .collect::<Vec<_>>();
            if !names.is_empty() {
                retained = Some(
                    load_bloom_filter_by_columns(
                        self.operator.clone(),
                        &ReadSettings::from_ctx(&self.ctx)?,
                        &names,
                        &path,
                        block.bloom_filter_index_size,
                        self.ctx.cache_policy(),
                    )
                    .await?,
                );
            }
        }
        let old_filter_keys = old_ngram_names
            .iter()
            .map(|name| BloomColumnFilterReader::cache_key(&path, name))
            .collect();
        Ok(LoadedRetainedBloom {
            path,
            retained,
            old_filter_keys,
        })
    }

    /// Sync CPU stage: combines retained and newly built Bloom columns and encodes Parquet bytes
    /// (`blocks_to_parquet`) strictly off `GlobalIORuntime`.
    pub(crate) fn encode_merged_bloom(
        &self,
        loaded: LoadedRetainedBloom,
        results: Vec<BloomIndex>,
    ) -> Result<PreparedBloomIndex> {
        let mut fields = Vec::new();
        let mut filters = Vec::new();
        if let Some(old) = loaded.retained {
            fields.extend(old.filter_schema.fields().iter().cloned());
            filters.extend(old.filters);
        }
        for result in results {
            for (field, filter) in result
                .filter_schema
                .fields()
                .iter()
                .zip(result.filters.iter())
            {
                fields.push(field.clone());
                filters.push(filter.clone());
            }
        }
        let bloom = BloomIndex::from_filter_block(
            self.ctx.get_function_context()?,
            Arc::new(TableSchema::new(fields)),
            filters,
            BlockFilter::VERSION,
        )?;
        let state = BloomIndexState::from_bloom_index(&bloom, (loaded.path, BlockFilter::VERSION))?;
        Ok(PreparedBloomIndex {
            state,
            old_filter_keys: loaded.old_filter_keys,
        })
    }

    /// Async I/O stage: writes pre-encoded Ngram/Bloom Parquet bytes to storage.
    async fn write_prepared_bloom(
        &self,
        block: &mut BlockMeta,
        prepared: PreparedBloomIndex,
    ) -> Result<u64> {
        let written_size = prepared.state.size();
        if !block.is_split() && block.bloom_filter_index_location.is_none() {
            block.bloom_filter_index_location = Some(prepared.state.location.clone());
        }
        block.bloom_filter_index_size = written_size;
        block.ngram_filter_index_size = prepared.state.ngram_size();
        BlockWriter::rewrite_bloom_index_state(
            &self.operator,
            prepared.state,
            prepared.old_filter_keys,
        )
        .await?;
        Ok(written_size)
    }

    /// Async I/O stage: loads retained non-replaced Spatial columns from existing `_i_s/` file.
    pub(crate) async fn load_retained_spatial(
        &self,
        block: &BlockMeta,
        results: &[BuiltSpatialIndex],
    ) -> Result<LoadedRetainedSpatial> {
        let Some(old) =
            load_existing_spatial_meta(&self.operator, block, self.ctx.cache_policy()).await?
        else {
            return Ok(LoadedRetainedSpatial {
                kept_columns: Vec::new(),
                kept_metadata: Vec::new(),
            });
        };
        let location = block
            .spatial_index_location
            .as_ref()
            .ok_or_else(|| ErrorCode::Internal("Missing spatial index location"))?;
        let mut replaced = HashSet::new();
        let mut replaced_indexes = HashSet::new();
        for r in results {
            replaced_indexes.insert(r.name.as_str());
            replaced.extend(r.ids.iter().map(ToString::to_string));
        }
        let names: Vec<String> = old
            .columns
            .iter()
            .map(|(name, _)| name)
            .filter(|name| !replaced.contains(name.strip_suffix("_srid").unwrap_or(name)))
            .cloned()
            .collect();
        let kept = if names.is_empty() {
            Vec::new()
        } else {
            load_spatial_index_files(
                self.operator.clone(),
                &ReadSettings::from_ctx(&self.ctx)?,
                &names,
                &location.0,
                self.ctx.cache_policy(),
            )
            .await?
        };
        let kept_columns = names.into_iter().zip(kept).collect();
        let kept_metadata = old
            .metadata
            .iter()
            .filter(|(name, _)| !replaced_indexes.contains(name.as_str()))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        Ok(LoadedRetainedSpatial {
            kept_columns,
            kept_metadata,
        })
    }

    /// Sync CPU stage: merges retained and newly built Spatial R-tree columns and serializes
    /// Parquet bytes (`blocks_to_parquet` Zstd) strictly off `GlobalIORuntime`.
    pub(crate) fn encode_merged_spatial(
        &self,
        block: &BlockMeta,
        loaded: LoadedRetainedSpatial,
        results: Vec<BuiltSpatialIndex>,
    ) -> Result<PreparedSpatialIndex> {
        let start = Instant::now();
        info!(
            "Start assemble spatial indexes for block: {}",
            block.location.0
        );
        let mut columns = BTreeMap::new();
        let mut metadata = BTreeMap::new();
        let mut stats = block.spatial_stats.clone().unwrap_or_default();
        for BuiltSpatialIndex {
            columns: result,
            stats: new_stats,
            ids,
            ..
        } in results
        {
            stats.retain(|id, _| !ids.contains(id));
            if let Some(new_stats) = new_stats {
                stats.extend(new_stats);
            }
            for (field, column) in result.index_fields.into_iter().zip(result.index_columns) {
                columns.insert(field.name().clone(), column);
            }
            for entry in result.metadata {
                if let Some(version) = entry.value {
                    metadata.insert(entry.key, version);
                }
            }
        }
        for (name, column) in loaded.kept_columns {
            columns.insert(name, BlockEntry::Column(column));
        }
        for (name, version) in loaded.kept_metadata {
            metadata.entry(name).or_insert(version);
        }
        let mut result = SpatialIndexResult::default();
        for (name, column) in columns {
            result.index_fields.push(TableField::new(
                &name,
                if name.ends_with("_srid") {
                    TableDataType::Number(NumberDataType::Int32)
                } else {
                    TableDataType::Binary
                },
            ));
            result.index_columns.push(column);
        }
        result.metadata = metadata
            .into_iter()
            .map(|(key, value)| KeyValue {
                key,
                value: Some(value),
            })
            .collect();
        let state = if result.index_fields.is_empty() {
            None
        } else {
            Some(SpatialIndexBuilder::serialize_spatial_index(
                result,
                &self
                    .locations
                    .block_spatial_index_location(self.table_meta_timestamps),
            )?)
        };
        info!(
            "Finish assemble spatial indexes for block: {}, cost={} ms",
            block.location.0,
            start.elapsed().as_millis()
        );
        Ok(PreparedSpatialIndex {
            state,
            stats: (!stats.is_empty()).then_some(stats),
        })
    }

    /// Async I/O stage: uploads pre-encoded Spatial Parquet bytes and stamps `BlockMeta`.
    async fn write_prepared_spatial(
        &self,
        block: &mut BlockMeta,
        prepared: PreparedSpatialIndex,
    ) -> Result<u64> {
        let written_size = prepared.state.as_ref().map_or(0, |state| state.size);
        block.spatial_index_size = prepared.state.as_ref().map(|state| state.size);
        block.spatial_index_location = prepared.state.as_ref().map(|state| state.location.clone());
        block.spatial_stats = prepared.stats;
        BlockWriter::write_down_spatial_index_state(&self.operator, prepared.state).await?;
        Ok(written_size)
    }
}

/// Keep a legacy combined file only while it serves another active index which
/// has not migrated to a current bundle. Fully migrated blocks need no I/O.
async fn legacy_serves_other_index(
    operator: &Operator,
    path: &str,
    active_versions: &BTreeMap<String, String>,
    metas: &[BlockIndexMeta],
    policy: CachePolicy,
) -> Result<bool> {
    let unmigrated = {
        let mut indexes = Vec::new();
        for (name, version) in active_versions {
            if !metas
                .iter()
                .any(|meta| &meta.index_name == name && &meta.index_version == version)
            {
                indexes.push((name.clone(), version.clone()));
            }
        }
        indexes
    };
    if unmigrated.is_empty() {
        return Ok(false);
    }
    let meta = load_vector_index_meta(operator.clone(), path, policy).await?;
    let VectorIndexMeta::Legacy(meta) = meta.as_ref() else {
        return Ok(false);
    };
    Ok(unmigrated
        .into_iter()
        .any(|(name, version)| meta.metadata.get(&name) == Some(&version)))
}
