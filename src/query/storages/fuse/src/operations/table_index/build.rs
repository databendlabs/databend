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

//! Sync CPU helper that builds requested table-index artifacts from a decoded `DataBlock`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_metrics::storage::metrics_inc_block_spatial_index_generate_milliseconds;
use databend_storages_common_index::BloomIndexBuilder;
use databend_storages_common_index::BloomIndexType;
use log::info;

use super::assemble::IndexArtifactAssembler;
use super::meta::BuiltSpatialIndex;
use super::meta::IndexArtifact;
use super::meta::IndexSpec;
use crate::FuseTable;
use crate::io::SpatialIndexBuilder;
use crate::io::VectorIndexBuilder;
use crate::operations::refresh::project_columns;

impl IndexArtifactAssembler {
    pub(crate) fn build_for_block(
        &self,
        specs: &[Arc<IndexSpec>],
        missing: &[u16],
        projection: &[usize],
        block_location: &str,
        block: &DataBlock,
    ) -> Result<Vec<IndexArtifact>> {
        let mut artifacts = Vec::with_capacity(missing.len());
        for &spec_idx in missing {
            let spec = specs
                .get(spec_idx as usize)
                .ok_or_else(|| ErrorCode::Internal("Missing refresh index spec"))?;
            let index_block = project_columns(block, projection, &spec.fields)?;
            let indexes = BTreeMap::from([(spec.index.name.clone(), spec.index.clone())]);

            let artifact = match spec.index.index_type {
                TableIndexType::Inverted => IndexArtifact::PendingInverted(
                    spec.inverted
                        .as_ref()
                        .ok_or_else(|| ErrorCode::Internal("Missing inverted index builder"))?
                        .build_pending(
                            &self.operator,
                            &self.locations,
                            self.table_meta_timestamps,
                            &spec.schema,
                            &index_block,
                        )?,
                ),
                TableIndexType::Vector => {
                    let mut builder =
                        VectorIndexBuilder::try_create(&indexes, spec.schema.clone(), false)?
                            .ok_or_else(|| {
                                ErrorCode::RefreshIndexError("No vector index to refresh")
                            })?;
                    builder.add_block(&index_block)?;
                    IndexArtifact::PendingVector(builder.finalize_block(
                        &self.locations,
                        self.table_meta_timestamps,
                        |_| true,
                    )?)
                }
                TableIndexType::Ngram => {
                    let args = FuseTable::create_ngram_index_args(&indexes, &spec.schema, false)?;
                    let mut builder = BloomIndexBuilder::create(
                        self.ctx.get_function_context()?,
                        BloomIndexType::default(),
                        BTreeMap::new(),
                        &args,
                    )?;
                    builder.add_block(&index_block)?;
                    IndexArtifact::Bloom(builder.finalize()?.ok_or_else(|| {
                        ErrorCode::RefreshIndexError("Failed to build Ngram index")
                    })?)
                }
                TableIndexType::Spatial => {
                    let start = Instant::now();
                    info!(
                        "Start build spatial index {} for refresh, block: {}",
                        spec.index.name, block_location
                    );
                    let mut builder =
                        SpatialIndexBuilder::try_create(&indexes, spec.schema.clone(), false)
                            .ok_or_else(|| {
                                ErrorCode::RefreshIndexError("No spatial index to refresh")
                            })?;
                    builder.add_block(&index_block)?;
                    let (columns, stats) = builder.build_refresh()?;
                    let elapsed_ms = start.elapsed().as_millis() as u64;
                    metrics_inc_block_spatial_index_generate_milliseconds(elapsed_ms);
                    info!(
                        "Finish build spatial index {} for refresh, block: {}, cost={} ms",
                        spec.index.name, block_location, elapsed_ms
                    );
                    IndexArtifact::Spatial(BuiltSpatialIndex {
                        columns,
                        stats,
                        ids: spec.index.column_ids.clone(),
                        name: spec.index.name.clone(),
                    })
                }
                TableIndexType::Bloom => {
                    return Err(ErrorCode::RefreshIndexError(format!(
                        "BLOOM index {} is not supported by this release and cannot be refreshed",
                        spec.index.name
                    )));
                }
            };
            artifacts.push(artifact);
        }
        Ok(artifacts)
    }
}
