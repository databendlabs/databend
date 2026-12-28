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

//! R-tree spatial index (`_i_s_v2`) refresh handler.

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::schema::TableIndex;
use databend_common_metrics::storage::metrics_inc_block_spatial_index_generate_milliseconds;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::SpatialIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::SpatialStatistics;
use databend_storages_common_table_meta::meta::StatisticsOfSpatialColumns;
use log::info;
use opendal::ErrorKind;
use opendal::Operator;
use parquet::file::metadata::KeyValue;

use super::handler::BlockIndexState;
use super::handler::InspectContext;
use super::handler::ProbeCache;
use super::handler::RefreshIndexHandler;
use super::spec::IndexArtifactAssembler;
use super::spec::IndexSpec;
use crate::io::BlockWriter;
use crate::io::SpatialIndexBuilder;
use crate::io::SpatialIndexResult;
use crate::io::read::load_spatial_index_files;
use crate::io::read::load_spatial_index_meta;

pub(super) struct BuiltSpatialIndex {
    columns: SpatialIndexResult,
    stats: Option<StatisticsOfSpatialColumns>,
    ids: Vec<ColumnId>,
    name: String,
}

pub(super) struct SpatialRefreshHandler;

#[async_trait::async_trait]
impl RefreshIndexHandler for SpatialRefreshHandler {
    type Built = BuiltSpatialIndex;

    fn inspect(
        &self,
        spec: &IndexSpec,
        block: &BlockMeta,
        _cx: &InspectContext,
    ) -> BlockIndexState {
        if all_columns_proven_unindexable(block, &spec.index) {
            BlockIndexState::Clean
        } else {
            BlockIndexState::ProbeStorage
        }
    }

    async fn probe_storage(
        &self,
        spec: &IndexSpec,
        block: &BlockMeta,
        cx: &InspectContext,
        cache: &mut ProbeCache,
    ) -> Result<bool> {
        let spatial = cache
            .get_or_try_init(|| load_existing_spatial_meta(&cx.operator, block, cx.cache_policy))
            .await?;
        Ok(needs_spatial_refresh(
            block,
            &spec.index,
            spatial.as_deref(),
        ))
    }

    fn build(
        &self,
        _cx: &IndexArtifactAssembler,
        spec: &IndexSpec,
        block_location: &str,
        data: &DataBlock,
    ) -> Result<Self::Built> {
        let indexes = BTreeMap::from([(spec.index.name.clone(), spec.index.clone())]);
        let start = Instant::now();
        info!(
            "Start build spatial index {} for refresh, block: {}",
            spec.index.name, block_location
        );
        let mut builder = SpatialIndexBuilder::try_create(&indexes, spec.schema.clone(), false)
            .ok_or_else(|| ErrorCode::RefreshIndexError("No spatial index to refresh"))?;
        builder.add_block(data)?;
        let (columns, stats) = builder.build_refresh()?;
        let elapsed_ms = start.elapsed().as_millis() as u64;
        metrics_inc_block_spatial_index_generate_milliseconds(elapsed_ms);
        info!(
            "Finish build spatial index {} for refresh, block: {}, cost={} ms",
            spec.index.name, block_location, elapsed_ms
        );
        Ok(BuiltSpatialIndex {
            columns,
            stats,
            ids: spec.index.column_ids.clone(),
            name: spec.index.name.clone(),
        })
    }

    async fn write_apply(
        &self,
        cx: &IndexArtifactAssembler,
        meta: &mut BlockMeta,
        built: Vec<Self::Built>,
    ) -> Result<u64> {
        let start = Instant::now();
        info!(
            "Start assemble spatial indexes for block: {}",
            meta.location.0
        );
        let existing_spatial =
            load_existing_spatial_meta(&cx.operator, meta, cx.ctx.cache_policy()).await?;
        let mut columns = BTreeMap::new();
        let mut metadata = BTreeMap::new();
        let mut stats = meta.spatial_stats.take().unwrap_or_default();
        let mut replaced = HashSet::new();
        let mut replaced_indexes = HashSet::new();
        for BuiltSpatialIndex {
            columns: result,
            stats: new_stats,
            ids,
            name,
        } in built
        {
            replaced_indexes.insert(name);
            replaced.extend(ids.iter().map(ToString::to_string));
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
        if let Some(old) = &existing_spatial {
            let location = meta
                .spatial_index_location
                .as_ref()
                .ok_or_else(|| ErrorCode::Internal("Missing spatial index location"))?;
            let names = old
                .columns
                .iter()
                .map(|(name, _)| name)
                .filter(|name| !replaced.contains(name.strip_suffix("_srid").unwrap_or(name)))
                .cloned()
                .collect::<Vec<_>>();
            if !names.is_empty() {
                let kept = load_spatial_index_files(
                    cx.operator.clone(),
                    &cx.read_settings,
                    &names,
                    &location.0,
                    cx.ctx.cache_policy(),
                )
                .await?;
                for (name, column) in names.into_iter().zip(kept) {
                    columns.insert(name, BlockEntry::Column(column));
                }
            }
            for (name, version) in &old.metadata {
                if !replaced_indexes.contains(name) {
                    metadata
                        .entry(name.clone())
                        .or_insert_with(|| version.clone());
                }
            }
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
                &cx.locations
                    .block_spatial_index_location(cx.table_meta_timestamps),
            )?)
        };
        let size = state.as_ref().map_or(0, |s| s.size);
        meta.spatial_index_size = state.as_ref().map(|s| s.size);
        meta.spatial_index_location = state.as_ref().map(|s| s.location.clone());
        meta.spatial_stats = (!stats.is_empty()).then_some(stats);
        info!(
            "Finish assemble spatial indexes for block: {}, cost={} ms",
            meta.location.0,
            start.elapsed().as_millis()
        );
        BlockWriter::write_down_spatial_index_state(&cx.operator, state).await?;
        Ok(size)
    }
}

fn is_column_proven_unindexable(block: &BlockMeta, id: &ColumnId) -> bool {
    block.row_count == 0
        || block
            .spatial_stats
            .as_ref()
            .and_then(|s| s.get(id))
            .is_some_and(SpatialStatistics::is_unindexable)
}

fn all_columns_proven_unindexable(block: &BlockMeta, index: &TableIndex) -> bool {
    !index.column_ids.is_empty()
        && index
            .column_ids
            .iter()
            .all(|id| is_column_proven_unindexable(block, id))
}

fn needs_spatial_refresh(
    block: &BlockMeta,
    index: &TableIndex,
    spatial: Option<&SpatialIndexMeta>,
) -> bool {
    if all_columns_proven_unindexable(block, index) {
        return false;
    }
    let Some(meta) = spatial else {
        return true;
    };
    let stats = block.spatial_stats.as_ref();
    meta.metadata.get(&index.name) != Some(&index.version)
        || !index.column_ids.iter().all(|id| {
            is_column_proven_unindexable(block, id)
                || (meta.columns.iter().any(|(name, _)| name == &id.to_string())
                    && stats.is_some_and(|stats| stats.contains_key(id)))
        })
}

async fn load_existing_spatial_meta(
    operator: &Operator,
    block: &BlockMeta,
    policy: CachePolicy,
) -> Result<Option<Arc<SpatialIndexMeta>>> {
    let Some(location) = &block.spatial_index_location else {
        return Ok(None);
    };
    match operator.stat(&location.0).await {
        Ok(_) => Ok(Some(
            load_spatial_index_meta(operator.clone(), &location.0, policy).await?,
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}
