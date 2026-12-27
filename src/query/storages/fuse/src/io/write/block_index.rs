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

//! Write protocol for block-level indexes produced with a FUSE data block.
//!
//! Specs share ordinary writer configuration with optional, source-validated merge admission.
//! Immutable specs carry no output locations: each writer binds a fresh location from context.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchemaRef;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::StatisticsOfSpatialColumns;
use databend_storages_common_table_meta::meta::StatisticsOfVectorColumns;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use opendal::Buffer;
use opendal::Operator;

use super::SpatialIndexBuilder;
use super::VectorIndexBuilder;
use super::WriteSettings;
use super::bloom_index_writer::BloomIndexWriteSpec;
use super::create_inverted_index_builders;
use crate::FuseTable;
use crate::io::TableMetaLocationGenerator;

/// Shared construction context for block-index writers.
#[derive(Clone)]
pub struct BlockIndexWriteContext {
    pub func_ctx: FunctionContext,
    pub physical_schema: TableSchemaRef,
    pub meta_locations: TableMetaLocationGenerator,
    pub table_meta_timestamps: TableMetaTimestamps,
    pub bloom_location: Location,
    pub operator: Operator,
    pub write_settings: WriteSettings,
}

#[derive(Debug)]
pub struct PendingIndexFile {
    /// Final object location; the payload is not uploaded until the asynchronous write-down phase.
    pub location: Location,
    /// Serialized in-memory payload owned exclusively by the writer.
    pub data: Buffer,
}

impl PendingIndexFile {
    pub fn size(&self) -> u64 {
        self.data.len() as u64
    }

    pub async fn write(self, operator: &Operator) -> Result<u64> {
        let size = self.size();
        operator.write(&self.location.0, self.data).await?;
        Ok(size)
    }
}

#[derive(Debug)]
pub struct PendingBloomIndex {
    pub file: PendingIndexFile,
    pub ngram_size: Option<u64>,
    pub column_distinct_count: HashMap<ColumnId, usize>,
}

#[derive(Debug)]
pub struct WrittenInvertedIndex {
    pub index_name: String,
    pub index_version: String,
    pub location: Location,
    /// Bundle object only; readers size their tail read from it.
    pub bundle_size: u64,
    /// Bundle plus sibling objects.
    pub total_size: u64,
}

impl WrittenInvertedIndex {
    pub fn to_block_index_meta(&self) -> BlockIndexMeta {
        BlockIndexMeta {
            index_name: self.index_name.clone(),
            location: self.location.clone(),
            size: self.bundle_size,
            index_version: self.index_version.clone(),
        }
    }
}

/// Builds the per-block metas of inverted or vector indexes in the deterministic order
/// `BlockMeta` expects.
pub fn collect_block_index_metas(
    metas: impl IntoIterator<Item = BlockIndexMeta>,
) -> Vec<BlockIndexMeta> {
    let mut metas = metas.into_iter().collect::<Vec<_>>();
    metas.sort_unstable_by(|left, right| left.index_name.cmp(&right.index_name));
    metas
}

#[derive(Debug)]
pub struct PendingVectorIndex {
    pub files: Vec<(BlockIndexMeta, PendingIndexFile)>,
    pub statistics: Option<StatisticsOfVectorColumns>,
}

#[derive(Debug)]
pub struct PendingSpatialIndex {
    pub file: Option<PendingIndexFile>,
    pub statistics: Option<StatisticsOfSpatialColumns>,
}

/// Union-all pending output produced by writers that consume complete `DataBlock`s.
#[derive(Debug, Default)]
pub struct PendingBlockIndexOutput {
    pub bloom: Option<PendingBloomIndex>,
    pub inverted: Vec<WrittenInvertedIndex>,
    pub vector: Option<PendingVectorIndex>,
    pub spatial: Option<PendingSpatialIndex>,
}

impl PendingBlockIndexOutput {
    pub fn merge(&mut self, other: Self) -> Result<()> {
        merge_singleton(&mut self.bloom, other.bloom, "pending bloom index")?;
        for output in other.inverted {
            if self
                .inverted
                .iter()
                .any(|existing| existing.index_name == output.index_name)
            {
                return Err(ErrorCode::Internal(format!(
                    "duplicate pending inverted index output {}",
                    output.index_name
                )));
            }
            self.inverted.push(output);
        }
        merge_singleton(&mut self.vector, other.vector, "pending vector index")?;
        merge_singleton(&mut self.spatial, other.spatial, "pending spatial index")?;
        Ok(())
    }
}

fn merge_singleton<T>(target: &mut Option<T>, source: Option<T>, name: &str) -> Result<()> {
    if let Some(source) = source {
        if target.replace(source).is_some() {
            return Err(ErrorCode::Internal(format!("duplicate {name} output")));
        }
    }
    Ok(())
}

pub struct BlockIndexMergeSource<'a> {
    pub num_rows: u32,
    pub indexes: &'a [BlockIndexMeta],
}

pub use databend_storages_common_index::SourceRows as BlockIndexSourceRows;

pub type BlockIndexMergeCheck = Arc<dyn Fn() -> io::Result<()> + Send + Sync>;

/// The caller verifies that the lineage and `removed_rows` cover every source row; each output
/// batch preserves source row order.
pub struct BlockIndexMergeContext {
    pub operator: Operator,
    pub locations: TableMetaLocationGenerator,
    pub table_meta_timestamps: TableMetaTimestamps,
    pub outputs: Arc<Vec<Arc<Vec<BlockIndexSourceRows>>>>,
    /// Source rows that no output keeps, such as rows a TTL deleted.
    pub removed_rows: u64,
    pub threads: usize,
    pub max_live_writer_bytes: usize,
    pub check_interrupt: BlockIndexMergeCheck,
}

#[derive(Debug, Default)]
pub struct WrittenBlockIndexOutput {
    pub inverted: Vec<WrittenInvertedIndex>,
}

/// Prepared merge capability of a block-index spec.
pub trait BlockIndexMerge: Send + Sync {
    fn index_name(&self) -> &str;

    /// Optional upfront source open / prefetch step overlapped with the data branch.
    fn prepare(
        &self,
        _operator: &Operator,
        _threads: usize,
        _check_interrupt: &BlockIndexMergeCheck,
    ) -> Result<()> {
        Ok(())
    }

    /// Checks that the sources can be merged, as opening them for the merge would, without
    /// keeping anything open.
    fn validate(
        &self,
        _operator: &Operator,
        _threads: usize,
        _check_interrupt: &BlockIndexMergeCheck,
    ) -> Result<()> {
        Ok(())
    }

    fn merge(&self, context: BlockIndexMergeContext) -> Result<Vec<WrittenBlockIndexOutput>>;

    fn apply_output(&self, block: &mut BlockMeta, output: WrittenBlockIndexOutput) -> Result<()>;
}

/// `vector_build_threshold` is the `vector_index_build_threshold` setting. `sync_only` leaves
/// out the `ASYNC` indexes.
pub fn create_block_index_specs(
    table: &FuseTable,
    schema: TableSchemaRef,
    vector_build_threshold: usize,
    sync_only: bool,
) -> Result<Vec<Arc<dyn BlockIndexSpec>>> {
    let columns = table
        .bloom_index_cols
        .bloom_index_fields(schema.clone(), BloomIndex::supported_type)?;
    let indexes = &table.table_info.meta.indexes;
    let ngram_args = FuseTable::create_ngram_index_args(indexes, &table.schema(), sync_only)?;
    let mut specs: Vec<Arc<dyn BlockIndexSpec>> =
        vec![Arc::new(BloomIndexWriteSpec::new(columns, ngram_args))];
    for builder in create_inverted_index_builders(table, sync_only)? {
        specs.push(Arc::new(builder.into_write_spec()));
    }
    if let Some(builder) = VectorIndexBuilder::try_create(indexes, schema.clone(), sync_only)? {
        specs.push(Arc::new(builder.into_write_spec(
            table.get_block_thresholds(),
            vector_build_threshold,
        )));
    }
    if let Some(builder) = SpatialIndexBuilder::try_create(indexes, schema, sync_only) {
        specs.push(Arc::new(builder.into_write_spec()));
    }
    Ok(specs)
}

/// The indexes of a column group file that a partial UPDATE writes: the ordinary Bloom filters
/// of the columns of `schema`. Partial UPDATE does not maintain the other indexes.
pub fn create_column_group_index_specs(
    table: &FuseTable,
    schema: TableSchemaRef,
) -> Result<Vec<Arc<dyn BlockIndexSpec>>> {
    let columns = table
        .bloom_index_cols
        .bloom_index_fields(schema, BloomIndex::supported_type)?;
    Ok(vec![Arc::new(BloomIndexWriteSpec::new(columns, vec![]))])
}

pub trait BlockIndexSpec: Send + Sync {
    fn index_name(&self) -> Option<&str> {
        None
    }

    /// None means rebuild; errors from a selected merge must not fall back to rebuilding.
    fn prepare_merge(
        &self,
        _sources: &[BlockIndexMergeSource<'_>],
    ) -> Result<Option<Arc<dyn BlockIndexMerge>>> {
        Ok(None)
    }

    fn new_writer(&self, context: BlockIndexWriteContext) -> Result<Box<dyn BlockIndexWriter>>;
}

pub trait BlockIndexWriter: Send {
    fn write(&mut self, block: &DataBlock) -> Result<()>;

    /// Only defer writers that need the serialized block size.
    fn needs_file_size(&self, _rows: usize, _block_size: usize) -> bool {
        false
    }

    fn finish(
        self: Box<Self>,
        block_size: usize,
        file_size: usize,
    ) -> Result<PendingBlockIndexOutput>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_non_merge_spec_is_retained_for_rebuild() {
        use std::collections::BTreeMap;

        let spec: Arc<dyn BlockIndexSpec> =
            Arc::new(BloomIndexWriteSpec::new(BTreeMap::new(), vec![]));
        let sources = [BlockIndexMergeSource {
            num_rows: 10,
            indexes: &[],
        }];
        assert!(spec.prepare_merge(&sources).unwrap().is_none());
        assert!(spec.index_name().is_none());
    }

    #[test]
    fn test_outputs_reject_duplicate_inverted_names() {
        let pending = |location: &str| WrittenInvertedIndex {
            index_name: "duplicate".to_string(),
            index_version: "v1".to_string(),
            location: (location.to_string(), 0),
            bundle_size: 0,
            total_size: 0,
        };
        let mut output = PendingBlockIndexOutput {
            inverted: vec![pending("first")],
            ..Default::default()
        };
        let error = output
            .merge(PendingBlockIndexOutput {
                inverted: vec![pending("second")],
                ..Default::default()
            })
            .unwrap_err();
        assert!(error.message().contains("duplicate pending inverted index"));
    }

    #[test]
    fn test_outputs_reject_duplicate_singletons() {
        let vector = || PendingVectorIndex {
            files: vec![(
                BlockIndexMeta {
                    index_name: "vector".to_owned(),
                    index_version: "v1".to_owned(),
                    location: ("location".to_owned(), 1),
                    size: 7,
                },
                PendingIndexFile {
                    location: ("location".to_string(), 1),
                    data: Buffer::from("payload"),
                },
            )],
            statistics: None,
        };
        let mut output = PendingBlockIndexOutput {
            vector: Some(vector()),
            ..Default::default()
        };
        assert_eq!(output.vector.as_ref().unwrap().files[0].1.size(), 7);
        assert!(
            output
                .merge(PendingBlockIndexOutput {
                    vector: Some(vector()),
                    ..Default::default()
                })
                .is_err()
        );
    }
}
