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

//! During Compact and Recluster, keep rows covered by the directory of the
//! planned index snapshot. Only rewritten blocks participate in this semi join.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_base::runtime::GlobalPruningRuntime;
use databend_common_base::runtime::Runtime;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::table::Table;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::OPT_KEY_SECONDARY_INDEX_OF;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::secondary_index_table_name;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::AsyncAccumulatingTransform;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockDirectoryMeta;
use databend_storages_common_table_meta::meta::TableSnapshot;
use itertools::Itertools;
use opendal::Operator;
use tokio::sync::OnceCell;
use uuid::Uuid;

use crate::FuseTable;
use crate::io::FuseCaches;
use crate::io::SecondaryIndexCache;
use crate::operations::MutationLogEntry;
use crate::operations::MutationLogs;
use crate::secondary_index::directory::BlocksReader;

/// Recheck the base side before each commit attempt. The planned hidden table
/// name includes the pinned index version. DROP and REPLACE also change the
/// hidden table's seq, so a change after this read will fail the commit CAS.
pub(crate) async fn validate_index_table_binding(
    catalog: &dyn Catalog,
    table: &TableInfo,
) -> Result<()> {
    let Some(owner) = table.meta.options.get(OPT_KEY_SECONDARY_INDEX_OF) else {
        return Ok(());
    };
    let base_id = owner.parse::<u64>().map_err(|_| {
        ErrorCode::UnresolvableConflict(format!(
            "invalid base table ID for index table {}",
            table.ident.table_id
        ))
    })?;
    let base = catalog.get_table_meta_by_id(base_id).await?;
    let bound = base.is_some_and(|base| {
        base.data.drop_on.is_none()
            && base.data.indexes.values().any(|index| {
                index.index_type == TableIndexType::Secondary
                    && index.index_table_id().ok() == Some(table.ident.table_id)
                    && secondary_index_table_name(base_id, &index.version) == table.name
            })
    });
    if !bound {
        return Err(ErrorCode::UnresolvableConflict(format!(
            "index table {} is no longer bound to table {base_id}",
            table.ident.table_id
        )));
    }
    Ok(())
}

/// Directories of at most this many blocks are read into memory once per rewrite: 16 bytes
/// per block, plus the hash table, about 40 MiB at the limit, which covers about 400B rows
/// of the base table. Larger ones are looked up per data block instead.
const IN_MEMORY_DIRECTORY_BLOCKS: usize = 2_000_000;

/// The blocks the directory of the planned snapshot covers.
enum CoveredBlocks {
    /// Every `block_id` of the directory, read once.
    Loaded(HashSet<u128, ahash::RandomState>),
    /// Too large to load: the IDs of each data block are looked up.
    Lookup(BlocksReader),
}

/// The pipes of one rewrite share the covered blocks and count dropped rows together.
pub struct IndexRowFilter {
    operator: Operator,
    directory: BlockDirectoryMeta,
    covered: OnceCell<CoveredBlocks>,
    /// Looked up, not filled: a rewrite reads the whole directory once.
    cache: Option<SecondaryIndexCache>,
    block_id_offset: usize,
    filtered: AtomicU64,
    runtime: Arc<Runtime>,
}

impl IndexRowFilter {
    /// A missing directory must never be interpreted as an empty one.
    pub fn directory_of(
        table: &TableInfo,
        snapshot: &TableSnapshot,
    ) -> Result<Option<BlockDirectoryMeta>> {
        if !table.meta.is_secondary_index_table() {
            return Ok(None);
        }
        snapshot.block_directory.clone().map(Some).ok_or_else(|| {
            ErrorCode::StorageOther(format!(
                "snapshot {} of index table {} has no block directory",
                snapshot.snapshot_id, table.desc
            ))
        })
    }

    /// The filter of a rewrite of `table` planned on a snapshot with `directory`, if any.
    /// `block_id` is at the same offset in the rewritten blocks as in the table schema.
    pub fn try_create(
        table: &FuseTable,
        directory: Option<&BlockDirectoryMeta>,
    ) -> Result<Option<Arc<Self>>> {
        let Some(directory) = directory else {
            return Ok(None);
        };
        let runtime = GlobalPruningRuntime::try_instance()
            .ok_or_else(|| ErrorCode::Internal("the global pruning runtime is not set up"))?;
        Ok(Some(Arc::new(Self::new(
            table.get_operator(),
            directory.clone(),
            table.schema().index_of("block_id")?,
            Some(
                FuseCaches::instance()
                    .secondary_index
                    .with_policy(CachePolicy::READ_ONLY),
            ),
            runtime,
        ))))
    }

    fn new(
        operator: Operator,
        directory: BlockDirectoryMeta,
        block_id_offset: usize,
        cache: Option<SecondaryIndexCache>,
        runtime: Arc<Runtime>,
    ) -> Self {
        Self {
            operator,
            directory,
            covered: OnceCell::new(),
            cache,
            block_id_offset,
            filtered: AtomicU64::new(0),
            runtime,
        }
    }

    /// Filters every block of `pipeline`, if the rewrite has a directory.
    pub fn try_add(
        pipeline: &mut Pipeline,
        table: &FuseTable,
        directory: Option<&BlockDirectoryMeta>,
    ) -> Result<Option<Arc<Self>>> {
        let filter = Self::try_create(table, directory)?;
        if let Some(filter) = &filter {
            pipeline.add_async_accumulating_transformer(|| TransformIndexRowFilter(filter.clone()));
        }
        Ok(filter)
    }

    /// After all serializers finish, report the count even if no data block survived.
    pub fn add_report(self: Arc<Self>, pipeline: &mut Pipeline) -> Result<()> {
        pipeline.try_resize(1)?;
        pipeline.add_accumulating_transformer(|| ReportFilteredRows(self.clone()));
        Ok(())
    }

    /// `blocks` without the rows of blocks the directory does not cover, and without the
    /// blocks left empty. The directory read and the row work run on the pruning runtime,
    /// off IO-worker, and outstanding reads abort if the pipeline is cancelled.
    pub async fn filter_blocks(self: &Arc<Self>, blocks: Vec<DataBlock>) -> Result<Vec<DataBlock>> {
        let filter = self.clone();
        let task = self
            .runtime
            .spawn(async move { filter.filter_on_runtime(blocks).await });
        Runtime::try_join_all([task]).await?.pop().unwrap()
    }

    async fn filter_on_runtime(&self, blocks: Vec<DataBlock>) -> Result<Vec<DataBlock>> {
        let mut kept = Vec::with_capacity(blocks.len());
        for block in blocks {
            let (block, dropped) = match self.covered().await? {
                CoveredBlocks::Loaded(ids) => keep_loaded(block, self.block_id_offset, ids)?,
                CoveredBlocks::Lookup(reader) => {
                    let (ids, rows) = block_ids(&block, self.block_id_offset)?;
                    let covered = reader.contains(&ids).await?;
                    keep_covered(block, &rows, &covered)?
                }
            };
            self.filtered.fetch_add(dropped, Ordering::Relaxed);
            if !block.is_empty() {
                kept.push(block);
            }
        }
        Ok(kept)
    }

    /// Reads the directory on first use: whole if it is small enough, else only its footer.
    async fn covered(&self) -> Result<&CoveredBlocks> {
        self.covered
            .get_or_try_init(|| async {
                let reader = BlocksReader::open(
                    &self.operator,
                    &self.directory.blocks_location,
                    self.directory.blocks_footer_offset,
                    self.cache.clone(),
                )
                .await?;
                if reader.num_blocks() > IN_MEMORY_DIRECTORY_BLOCKS {
                    return Ok(CoveredBlocks::Lookup(reader));
                }
                let ids = reader.read_block_ids().await?;
                let mut set = HashSet::with_capacity_and_hasher(ids.len(), Default::default());
                set.extend(ids.iter().map(Uuid::as_u128));
                Ok(CoveredBlocks::Loaded(set))
            })
            .await
    }
}

/// `block` without the rows whose block ID `covered` does not hold, and how many those were.
fn keep_loaded(
    block: DataBlock,
    offset: usize,
    covered: &HashSet<u128, ahash::RandomState>,
) -> Result<(DataBlock, u64)> {
    let column = block.get_by_offset(offset).to_column();
    let column = column
        .as_binary()
        .ok_or_else(|| ErrorCode::Internal("index block IDs are not binary"))?;
    // Rows of one indexed block are often adjacent: test each run of equal IDs once.
    let mut last: Option<(&[u8], bool)> = None;
    let mut keep = MutableBitmap::with_capacity(block.num_rows());
    for value in column.iter() {
        let hit = match last {
            Some((id, hit)) if id == value => hit,
            _ => {
                let id = <[u8; 16]>::try_from(value).map_err(|_| {
                    ErrorCode::StorageOther(format!(
                        "invalid block ID of {} bytes in index rows",
                        value.len()
                    ))
                })?;
                let hit = covered.contains(&u128::from_be_bytes(id));
                last = Some((value, hit));
                hit
            }
        };
        keep.push(hit);
    }
    keep_bitmap(block, keep.into())
}

/// The distinct block IDs of the rows of `block`, strictly ascending, and the position among
/// them of the ID of each row.
fn block_ids(block: &DataBlock, offset: usize) -> Result<(Vec<Uuid>, Vec<u32>)> {
    let column = block.get_by_offset(offset).to_column();
    let column = column
        .as_binary()
        .ok_or_else(|| ErrorCode::Internal("index block IDs are not binary"))?;
    let mut positions = HashMap::new();
    let mut rows = Vec::with_capacity(block.num_rows());
    for value in column.iter() {
        let id = Uuid::from_slice(value)
            .map_err(|e| ErrorCode::StorageOther(format!("invalid block ID in index rows: {e}")))?;
        let next = positions.len() as u32;
        rows.push(*positions.entry(id).or_insert(next));
    }

    // The directory expects sorted IDs. Remap the original row positions only once.
    let mut ids = Vec::with_capacity(positions.len());
    let mut rank = vec![0; positions.len()];
    for (id, pos) in positions.into_iter().sorted_unstable_by_key(|(id, _)| *id) {
        rank[pos as usize] = ids.len() as u32;
        ids.push(id);
    }
    for row in &mut rows {
        *row = rank[*row as usize];
    }
    Ok((ids, rows))
}

/// `block` without the rows whose ID `covered` does not hold, and how many those were.
/// `rows[i]` is the position in `covered` of the ID of row `i`.
fn keep_covered(block: DataBlock, rows: &[u32], covered: &[bool]) -> Result<(DataBlock, u64)> {
    let keep = rows
        .iter()
        .map(|&position| covered[position as usize])
        .collect::<Bitmap>();
    keep_bitmap(block, keep)
}

fn keep_bitmap(mut block: DataBlock, keep: Bitmap) -> Result<(DataBlock, u64)> {
    let dropped = keep.null_count() as u64;
    if dropped == 0 {
        return Ok((block, 0));
    }
    let meta = block.take_meta();
    let block = block.filter_with_bitmap(&keep)?.add_meta(meta)?;
    Ok((block, dropped))
}

struct TransformIndexRowFilter(Arc<IndexRowFilter>);

#[async_trait::async_trait]
impl AsyncAccumulatingTransform for TransformIndexRowFilter {
    const NAME: &'static str = "TransformIndexRowFilter";

    async fn transform(&mut self, block: DataBlock) -> Result<Option<DataBlock>> {
        // CompactExtras carries the unchanged blocks and the removal of old segments.
        if block.is_empty() {
            return Ok(Some(block));
        }

        Ok(self.0.filter_blocks(vec![block]).await?.pop())
    }
}

struct ReportFilteredRows(Arc<IndexRowFilter>);

impl AccumulatingTransform for ReportFilteredRows {
    const NAME: &'static str = "ReportFilteredRows";

    fn transform(&mut self, data: DataBlock) -> Result<Vec<DataBlock>> {
        Ok(vec![data])
    }

    fn on_finish(&mut self, _output: bool) -> Result<Vec<DataBlock>> {
        let rows = self.0.filtered.load(Ordering::Relaxed);
        if rows == 0 {
            return Ok(vec![]);
        }
        let logs = MutationLogs {
            entries: vec![MutationLogEntry::FilteredRows { rows }],
            logical_updated_rows: 0,
            logical_deleted_rows: 0,
        };
        Ok(vec![DataBlock::empty_with_meta(Box::new(logs))])
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::BinaryType;
    use databend_common_expression::types::Int32Type;

    use super::*;
    use crate::secondary_index::directory::BlocksWriter;

    /// The rows of blocks X and Y of the example of the design: E is no longer covered.
    #[test]
    fn test_keep_covered_rows() -> Result<()> {
        let [a, b, c, d, e] = [5u128, 2, 4, 1, 3].map(Uuid::from_u128);
        let keys = Int32Type::from_opt_data(vec![
            Some(10),
            Some(42),
            Some(42),
            Some(73),
            Some(80),
            Some(42),
            None,
        ]);
        let id_column = |ids: &[Uuid]| {
            BinaryType::from_data(
                ids.iter()
                    .map(|id| id.as_bytes().as_slice())
                    .collect::<Vec<_>>(),
            )
        };
        let block = DataBlock::new_from_columns(vec![keys, id_column(&[e, a, c, b, e, d, d])]);

        let (ids, rows) = block_ids(&block, 1)?;
        assert_eq!(ids, vec![d, b, e, c, a]);
        assert_eq!(rows, vec![2, 4, 3, 1, 2, 0, 0]);
        let covered = ids.iter().map(|id| *id != e).collect::<Vec<_>>();
        let (kept, dropped) = keep_covered(block, &rows, &covered)?;
        assert_eq!(dropped, 2);
        let expected = DataBlock::new_from_columns(vec![
            Int32Type::from_opt_data(vec![Some(42), Some(42), Some(73), Some(42), None]),
            id_column(&[a, c, b, d, d]),
        ]);
        assert_eq!(kept.columns(), expected.columns());

        let invalid = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![1]),
            BinaryType::from_data(vec![[0u8; 15].as_slice()]),
        ]);
        assert!(block_ids(&invalid, 1).is_err());
        Ok(())
    }

    /// The first filtered block reads the whole directory into memory: later blocks are
    /// filtered without it, even once its file is gone, and the dropped rows add up.
    #[test]
    fn test_directory_is_read_once_into_memory() -> Result<()> {
        let runtime = Arc::new(Runtime::with_worker_threads(2, None)?);
        runtime.block_on(async {
            let op = Operator::new(opendal::services::Memory::default())?.finish();
            let live = (0..10u128)
                .map(|i| Uuid::from_u128(i * 3 + 1))
                .collect_vec();
            let stale = Uuid::from_u128(2);
            let mut writer =
                BlocksWriter::create(&op, ("t/_bd/b".to_string(), BlockDirectoryMeta::VERSION))
                    .await?
                    .with_row_group_rows(4);
            writer
                .push(&live.iter().map(|id| (*id, 0)).collect_vec())
                .await?;
            let (blocks_location, blocks_footer_offset) = writer.finish().await?;
            let directory = BlockDirectoryMeta {
                segments_location: ("t/_bd/s".to_string(), BlockDirectoryMeta::VERSION),
                blocks_location: blocks_location.clone(),
                blocks_footer_offset,
            };
            let filter = Arc::new(IndexRowFilter::new(
                op.clone(),
                directory,
                1,
                None,
                runtime.clone(),
            ));
            let rows = |keys: Vec<i32>, ids: &[Uuid]| {
                DataBlock::new_from_columns(vec![
                    Int32Type::from_data(keys),
                    BinaryType::from_data(
                        ids.iter()
                            .map(|id| id.as_bytes().as_slice())
                            .collect::<Vec<_>>(),
                    ),
                ])
            };

            let first = rows(vec![0, 1, 2, 3, 4, 5], &[
                live[9], stale, stale, live[0], live[0], live[4],
            ]);
            let kept = filter.filter_blocks(vec![first]).await?;
            let expected = rows(vec![0, 3, 4, 5], &[live[9], live[0], live[0], live[4]]);
            assert_eq!(kept.len(), 1);
            assert_eq!(kept[0].columns(), expected.columns());
            assert!(matches!(
                filter.covered.get(),
                Some(CoveredBlocks::Loaded(ids)) if ids.len() == live.len()
            ));

            op.delete(&blocks_location.0).await?;
            let all_stale = rows(vec![6, 7], &[stale, stale]);
            let mixed = rows(vec![8, 9], &[live[3], stale]);
            let kept = filter.filter_blocks(vec![all_stale, mixed]).await?;
            assert_eq!(kept.len(), 1);
            assert_eq!(kept[0].columns(), rows(vec![8], &[live[3]]).columns());
            assert_eq!(filter.filtered.load(Ordering::Relaxed), 5);

            let invalid = DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![1]),
                BinaryType::from_data(vec![[0u8; 15].as_slice()]),
            ]);
            assert!(filter.filter_blocks(vec![invalid]).await.is_err());
            Ok(())
        })
    }
}
