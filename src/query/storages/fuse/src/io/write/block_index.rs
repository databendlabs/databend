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

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::AbortChecker;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchemaRef;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::RowMapping;
use databend_storages_common_index::SourceRows;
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

/// Consecutive rows of one source, in the order they appear in an output.
pub type BlockIndexSourceRows = SourceRows;

/// Default size of a merge partition, in bytes of index data read for it.
pub const BLOCK_INDEX_MERGE_PARTITION_BYTES: u64 = 1 << 20;

/// What a merge needs from the table and the query.
#[derive(Clone)]
pub struct BlockIndexMergeContext {
    pub operator: Operator,
    pub locations: TableMetaLocationGenerator,
    /// Names the merged index objects, as the output blocks are named.
    pub table_meta_timestamps: TableMetaTimestamps,
    pub abort_checker: AbortChecker,
    /// Work per partition; see [`BLOCK_INDEX_MERGE_PARTITION_BYTES`].
    pub partition_bytes: u64,
}

/// The part of one partition that belongs to `output`. What it holds is the index kind's
/// business; the pipeline only routes it.
pub struct BlockIndexSlice {
    pub output: u32,
    /// Bytes the slice holds in memory.
    pub bytes: usize,
    data: Box<dyn Any + Send + Sync>,
}

impl BlockIndexSlice {
    pub fn new<T: Any + Send + Sync>(output: u32, bytes: usize, data: T) -> Self {
        Self {
            output,
            bytes,
            data: Box::new(data),
        }
    }

    pub fn downcast<T: Any>(self) -> Result<T> {
        match self.data.downcast::<T>() {
            Ok(data) => Ok(*data),
            Err(_) => Err(ErrorCode::Internal(format!(
                "block index slice is not a {}",
                std::any::type_name::<T>()
            ))),
        }
    }
}

impl fmt::Debug for BlockIndexSlice {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlockIndexSlice")
            .field("output", &self.output)
            .finish_non_exhaustive()
    }
}

/// One source of one index, being opened or opened for a merge. What it holds is the index
/// kind's business.
pub struct BlockIndexOpenedSource {
    data: Box<dyn Any + Send + Sync>,
}

impl BlockIndexOpenedSource {
    pub fn new<T: Any + Send + Sync>(data: T) -> Self {
        Self {
            data: Box::new(data),
        }
    }

    pub fn downcast<T: Any>(self) -> Result<T> {
        match self.data.downcast::<T>() {
            Ok(data) => Ok(*data),
            Err(_) => Err(ErrorCode::Internal(format!(
                "opened block index source is not a {}",
                std::any::type_name::<T>()
            ))),
        }
    }

    pub fn downcast_ref<T: Any>(&self) -> Result<&T> {
        match self.data.downcast_ref::<T>() {
            Some(data) => Ok(data),
            None => Err(ErrorCode::Internal(format!(
                "opened block index source is not a {}",
                std::any::type_name::<T>()
            ))),
        }
    }
}

impl fmt::Debug for BlockIndexOpenedSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlockIndexOpenedSource")
            .finish_non_exhaustive()
    }
}

/// A merged index of one output, written and ready to be recorded in its block metadata.
pub trait BlockIndexMerged: Send + Sync + fmt::Debug {
    fn apply(self: Box<Self>, block: &mut BlockMeta) -> Result<()>;
}

/// A merge of one index across the sources of a recluster task, with its sources open and its
/// work cut into ordered partitions. Partitions are read on several threads at once; each
/// output then replays its slices in partition order into one writer.
pub trait BlockIndexMerger: Send + Sync {
    fn num_partitions(&self) -> usize;

    /// Partition `partition` across every source, its rows mapped to their outputs: one slice
    /// per output, in output order.
    fn partition(&self, mapping: &RowMapping, partition: usize) -> Result<Vec<BlockIndexSlice>>;

    /// Whether [`Self::prepare_output`] has work to do.
    fn prepares_outputs(&self) -> bool {
        false
    }

    /// Does the part of `output` that depends on the sources and the row mapping only, ahead
    /// of its writer and on another thread, while the partitions are read. A writer that
    /// comes first does that part itself.
    fn prepare_output(&self, _mapping: &RowMapping, _output: usize) -> Result<()> {
        Ok(())
    }

    /// The writer merging `output`; it receives the output's slices in partition order.
    fn merge_writer(
        &self,
        mapping: Arc<RowMapping>,
        output: usize,
    ) -> Result<Box<dyn BlockIndexMergeWriter>>;
}

/// Writes one output of one index from its slices, appended in partition order.
pub trait BlockIndexMergeWriter: Send {
    fn append(&mut self, slice: BlockIndexSlice) -> Result<()>;

    /// Writes the index. The output's block may still be in the making, so the result is
    /// recorded in its metadata later.
    fn finish(self: Box<Self>) -> Result<Box<dyn BlockIndexMerged>>;
}

pub fn create_block_index_specs(
    table: &FuseTable,
    schema: TableSchemaRef,
) -> Result<Vec<Arc<dyn BlockIndexSpec>>> {
    let columns = table
        .bloom_index_cols
        .bloom_index_fields(schema.clone(), BloomIndex::supported_type)?;
    let indexes = &table.table_info.meta.indexes;
    let ngram_args = FuseTable::create_ngram_index_args(indexes, &table.schema(), true)?;
    let mut specs: Vec<Arc<dyn BlockIndexSpec>> =
        vec![Arc::new(BloomIndexWriteSpec::new(columns, ngram_args))];
    for builder in create_inverted_index_builders(table)? {
        specs.push(Arc::new(builder.into_write_spec()));
    }
    if let Some(builder) = VectorIndexBuilder::try_create(indexes, schema.clone(), true)? {
        specs.push(Arc::new(builder.into_write_spec()));
    }
    if let Some(builder) = SpatialIndexBuilder::try_create(indexes, schema, true) {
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

    /// Whether this index can be merged from `sources` instead of rebuilt. Metadata only;
    /// called while the pipeline is built.
    fn can_merge(&self, _sources: &[BlockIndexMergeSource<'_>]) -> Result<bool> {
        Ok(false)
    }

    /// Object and byte range that opening `source` reads first, for the pipeline to fetch off
    /// the executor threads and pass to [`Self::open_merge_source`].
    fn merge_source_prefetch(
        &self,
        _source: &BlockIndexMergeSource<'_>,
    ) -> Option<(String, Range<u64>)> {
        None
    }

    /// Starts opening one source of an index `can_merge` accepted. Sources open independently
    /// of each other, on several threads. Called while the pipeline runs: an error here, in
    /// [`Self::finish_merge_source`] or in [`Self::new_merger`] must not fall back to
    /// rebuilding.
    fn open_merge_source(
        &self,
        _source: &BlockIndexMergeSource<'_>,
        _prefetched: Option<Buffer>,
        _context: &BlockIndexMergeContext,
    ) -> Result<BlockIndexOpenedSource> {
        Err(ErrorCode::Internal("this block index kind does not merge"))
    }

    /// Objects and byte ranges the merge reads first from the source being opened, for the
    /// pipeline to fetch off the executor threads as well.
    fn merge_source_warmup(
        &self,
        _opening: &BlockIndexOpenedSource,
    ) -> Result<Vec<(String, Range<u64>)>> {
        Ok(vec![])
    }

    /// Ends opening a source with the bytes of [`Self::merge_source_warmup`], in its order.
    fn finish_merge_source(
        &self,
        opening: BlockIndexOpenedSource,
        _warmup: Vec<Buffer>,
        _context: &BlockIndexMergeContext,
    ) -> Result<BlockIndexOpenedSource> {
        Ok(opening)
    }

    /// Cuts the merge over the opened sources, given in source order, into partitions.
    fn new_merger(
        &self,
        _sources: Vec<BlockIndexOpenedSource>,
        _context: &BlockIndexMergeContext,
    ) -> Result<Arc<dyn BlockIndexMerger>> {
        Err(ErrorCode::Internal("this block index kind does not merge"))
    }

    fn new_writer(&self, context: BlockIndexWriteContext) -> Result<Box<dyn BlockIndexWriter>>;
}

pub trait BlockIndexWriter: Send {
    fn write(&mut self, block: &DataBlock) -> Result<()>;

    fn finish(self: Box<Self>) -> Result<PendingBlockIndexOutput>;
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
        assert!(!spec.can_merge(&sources).unwrap());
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
