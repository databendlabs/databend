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

//! Prepared secondary-index refresh specifications and artifact assembly coordinator.

use std::any::TypeId;
use std::collections::BTreeSet;
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::TableIndex;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream::iter;
use opendal::Operator;

use super::handler::ErasedArtifact;
use super::handler::ErasedRefreshHandler;
use super::handler::InspectContext;
use super::handler::ProbeCache;
use super::registry::create_refresh_handler;
use crate::FuseTable;
use crate::io::TableMetaLocationGenerator;
use crate::operations::refresh::project_columns;

/// Prepared index definition, table-schema projection offsets, and its type-specific handler.
pub(crate) struct IndexSpec {
    pub index: TableIndex,
    pub fields: Vec<usize>,
    pub schema: TableSchemaRef,
    pub handler: Box<dyn ErasedRefreshHandler>,
}

/// Built artifact tagged with its [`IndexSpec`] position for batched async write-down.
pub(crate) struct BuiltIndexArtifact {
    spec_idx: u16,
    payload: ErasedArtifact,
}

struct ArtifactGroup {
    kind: TypeId,
    spec_pos: usize,
    payloads: Vec<ErasedArtifact>,
}

#[derive(Clone)]
pub(crate) struct IndexArtifactAssembler {
    pub(super) ctx: Arc<dyn TableContext>,
    pub(super) operator: Operator,
    pub(super) locations: TableMetaLocationGenerator,
    pub(super) read_settings: ReadSettings,
    pub(super) table_meta_timestamps: TableMetaTimestamps,
    specs: Arc<Vec<Arc<IndexSpec>>>,
}

impl IndexArtifactAssembler {
    pub(crate) fn create(
        ctx: Arc<dyn TableContext>,
        table: &FuseTable,
        specs: Arc<Vec<Arc<IndexSpec>>>,
        read_settings: ReadSettings,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Self {
        Self {
            ctx,
            operator: table.get_operator(),
            locations: table.meta_location_generator().clone(),
            read_settings,
            table_meta_timestamps,
            specs,
        }
    }

    pub(crate) fn build_for_block(
        &self,
        missing: &[u16],
        projection: &[usize],
        block_location: &str,
        block: &DataBlock,
    ) -> Result<Vec<BuiltIndexArtifact>> {
        let mut artifacts = Vec::with_capacity(missing.len());
        for &spec_idx in missing {
            let spec = self
                .specs
                .get(spec_idx as usize)
                .ok_or_else(|| ErrorCode::Internal("Missing refresh index spec"))?;
            let index_block = project_columns(block, projection, &spec.fields)?;
            let payload = spec
                .handler
                .build_erased(self, spec, block_location, &index_block)?;
            artifacts.push(BuiltIndexArtifact { spec_idx, payload });
        }
        Ok(artifacts)
    }

    #[async_backtrace::framed]
    pub(crate) async fn upload_and_apply_artifacts(
        &self,
        updated: &mut BlockMeta,
        artifacts: Vec<BuiltIndexArtifact>,
    ) -> Result<u64> {
        let mut groups: Vec<ArtifactGroup> = Vec::new();
        for artifact in artifacts {
            let spec_pos = artifact.spec_idx as usize;
            let kind = self.specs[spec_pos].handler.kind_id();
            if let Some(group) = groups.iter_mut().find(|g| g.kind == kind) {
                group.payloads.push(artifact.payload);
            } else {
                groups.push(ArtifactGroup {
                    kind,
                    spec_pos,
                    payloads: vec![artifact.payload],
                });
            }
        }
        let mut written = 0u64;
        for group in groups {
            written += self.specs[group.spec_pos]
                .handler
                .write_apply_erased(self, updated, group.payloads)
                .await?;
        }
        Ok(written)
    }
}

/// Builds sorted, deduplicated [`IndexSpec`]s from `index_names`.
pub(crate) fn build_index_specs(
    table: &FuseTable,
    index_names: &[String],
    prepare_for_build: bool,
) -> Result<Vec<Arc<IndexSpec>>> {
    let schema = table.schema();
    let mut specs = Vec::with_capacity(index_names.len());
    for name in index_names.iter().collect::<BTreeSet<_>>() {
        let index = table
            .get_table_info()
            .meta
            .indexes
            .get(name)
            .ok_or_else(|| ErrorCode::RefreshIndexError(format!("Index: {name} not found")))?;
        let handler = create_refresh_handler(table, index, prepare_for_build)?;
        let fields = index
            .column_ids
            .iter()
            .map(|id| {
                schema
                    .fields()
                    .iter()
                    .position(|field| field.column_id() == *id)
                    .ok_or_else(|| {
                        ErrorCode::RefreshIndexError(format!(
                            "Index {name} references missing column {id}"
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        specs.push(Arc::new(IndexSpec {
            index: index.clone(),
            schema: Arc::new(schema.project(&fields)),
            fields,
            handler,
        }));
    }
    Ok(specs)
}

/// Probes storage footers concurrently across candidate blocks for handlers returning
/// [`super::handler::BlockIndexState::ProbeStorage`], sharing a per-block [`ProbeCache`] across
/// sibling indexes on the same block.
pub(crate) async fn probe_storage_dirty_indexes(
    cx: &InspectContext,
    specs: &[Arc<IndexSpec>],
    jobs: Vec<(usize, Arc<BlockMeta>, Vec<u16>)>,
    concurrency: usize,
) -> Result<Vec<(usize, Vec<u16>)>> {
    let specs = specs.to_vec();
    iter(jobs)
        .map(|(slot, block, probe_indices)| {
            let (cx, specs) = (cx.clone(), specs.clone());
            async move {
                let mut cache = ProbeCache::default();
                let mut dirty = Vec::new();
                for spec_idx in probe_indices {
                    let spec = &specs[spec_idx as usize];
                    if spec
                        .handler
                        .probe_storage(spec, &block, &cx, &mut cache)
                        .await?
                    {
                        dirty.push(spec_idx);
                    }
                }
                Ok::<_, ErrorCode>((slot, dirty))
            }
        })
        .buffered(concurrency)
        .try_collect()
        .await
}
