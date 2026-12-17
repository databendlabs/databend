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

//! Stage 2 (Sync CPU): decompress Parquet column chunks and build index artifacts.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_metrics::storage::metrics_inc_block_spatial_index_generate_milliseconds;
use databend_common_pipeline_transforms::processors::BlockMetaTransform;
use databend_common_pipeline_transforms::processors::UnknownMode;
use databend_storages_common_index::BloomIndexBuilder;
use databend_storages_common_index::BloomIndexType;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use log::info;
use opendal::Operator;

use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io::BlockReader;
use crate::io::SpatialIndexBuilder;
use crate::io::TableMetaLocationGenerator;
use crate::io::VectorIndexBuilder;
use crate::operations::table_index::meta::BuiltSpatialIndex;
use crate::operations::table_index::meta::BuiltTableIndex;
use crate::operations::table_index::meta::IndexArtifact;
use crate::operations::table_index::meta::IndexSpec;
use crate::operations::table_index::meta::TableIndexRefreshInput;

pub struct BuildTableIndexTransform {
    ctx: Arc<dyn TableContext>,
    base_reader: Arc<BlockReader>,
    readers: HashMap<Vec<usize>, Arc<BlockReader>>,
    scan_progress: Arc<Progress>,
    specs: Arc<Vec<Arc<IndexSpec>>>,
    operator: Operator,
    locations: TableMetaLocationGenerator,
    table_meta_timestamps: TableMetaTimestamps,
    storage_format: FuseStorageFormat,
}

impl BuildTableIndexTransform {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        base_reader: Arc<BlockReader>,
        specs: Arc<Vec<Arc<IndexSpec>>>,
        operator: Operator,
        locations: TableMetaLocationGenerator,
        table_meta_timestamps: TableMetaTimestamps,
        storage_format: FuseStorageFormat,
    ) -> Self {
        Self {
            scan_progress: ctx.get_scan_progress(),
            ctx,
            base_reader,
            readers: HashMap::new(),
            specs,
            operator,
            locations,
            table_meta_timestamps,
            storage_format,
        }
    }

    fn reader_for_projection(&mut self, projection: &[usize]) -> Result<Arc<BlockReader>> {
        if let Some(reader) = self.readers.get(projection) {
            return Ok(Arc::clone(reader));
        }
        let reader = self
            .base_reader
            .change_projection(Projection::Columns(projection.to_vec()))?;
        self.readers.insert(projection.to_vec(), reader.clone());
        Ok(reader)
    }
}

impl BlockMetaTransform<TableIndexRefreshInput> for BuildTableIndexTransform {
    const UNKNOWN_MODE: UnknownMode = UnknownMode::Pass;
    const NAME: &'static str = "BuildTableIndexTransform";

    fn transform(&mut self, input: TableIndexRefreshInput) -> Result<Vec<DataBlock>> {
        self.ctx
            .check_aborting()
            .map_err(|error| error.with_context("building refresh index"))?;

        let TableIndexRefreshInput {
            part,
            projection,
            read_res,
        } = input;

        let block_reader = self.reader_for_projection(&projection)?;
        let block = block_reader.deserialize_files(
            part.block_meta.row_count as usize,
            &part.block_meta.data_files(),
            read_res.columns_chunks()?,
            &self.storage_format,
        )?;
        self.scan_progress.incr(&ProgressValues {
            rows: block.num_rows(),
            bytes: block.memory_size(),
        });

        let mut artifacts = Vec::with_capacity(part.missing.len());
        for &spec_idx in &part.missing {
            let spec = self
                .specs
                .get(spec_idx as usize)
                .ok_or_else(|| ErrorCode::Internal("Missing refresh index spec"))?;
            let columns = spec
                .fields
                .iter()
                .map(|field| {
                    let offset = projection
                        .binary_search(field)
                        .map_err(|_| ErrorCode::Internal("Missing refresh projection"))?;
                    Ok(block.get_by_offset(offset).clone())
                })
                .collect::<Result<Vec<_>>>()?;
            let index_block = DataBlock::new(columns, block.num_rows());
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
                    // The planner already checked the original block, not this projection.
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
                        spec.index.name, part.block_meta.location.0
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
                        spec.index.name, part.block_meta.location.0, elapsed_ms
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

        // Release decoded source columns before passing artifacts to async upload.
        drop(block);

        Ok(vec![DataBlock::empty_with_meta(Box::new(
            BuiltTableIndex { part, artifacts },
        ))])
    }
}
