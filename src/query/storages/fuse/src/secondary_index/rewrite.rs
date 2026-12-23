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
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_base::runtime::GlobalPruningRuntime;
use databend_common_base::runtime::Runtime;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::table::Table;
use databend_common_column::bitmap::Bitmap;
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

/// The pipes of one rewrite share the directory footer and count dropped rows together.
pub struct IndexRowFilter {
    operator: Operator,
    directory: BlockDirectoryMeta,
    blocks: OnceCell<BlocksReader>,
    /// Looked up, not filled: a rewrite reads the whole directory once.
    cache: SecondaryIndexCache,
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

    pub fn try_add(
        pipeline: &mut Pipeline,
        table: &FuseTable,
        directory: Option<&BlockDirectoryMeta>,
    ) -> Result<Option<Arc<Self>>> {
        let Some(directory) = directory else {
            return Ok(None);
        };
        let filter = Arc::new(Self {
            operator: table.get_operator(),
            directory: directory.clone(),
            blocks: OnceCell::new(),
            cache: FuseCaches::instance()
                .secondary_index
                .with_policy(CachePolicy::READ_ONLY),
            block_id_offset: table.schema().index_of("block_id")?,
            filtered: AtomicU64::new(0),
            runtime: GlobalPruningRuntime::try_instance()
                .ok_or_else(|| ErrorCode::Internal("the global pruning runtime is not set up"))?,
        });
        pipeline.add_async_accumulating_transformer(|| TransformIndexRowFilter(filter.clone()));
        Ok(Some(filter))
    }

    /// After all serializers finish, report the count even if no data block survived.
    pub fn add_report(self: Arc<Self>, pipeline: &mut Pipeline) -> Result<()> {
        pipeline.try_resize(1)?;
        pipeline.add_accumulating_transformer(|| ReportFilteredRows(self.clone()));
        Ok(())
    }

    async fn filter(&self, block: DataBlock) -> Result<Option<DataBlock>> {
        let (ids, rows) = block_ids(&block, self.block_id_offset)?;
        let blocks = self
            .blocks
            .get_or_try_init(|| {
                BlocksReader::open(
                    &self.operator,
                    &self.directory.blocks_location,
                    self.directory.blocks_footer_offset,
                    Some(self.cache.clone()),
                )
            })
            .await?;
        let covered = blocks.contains(&ids).await?;
        let (block, dropped) = keep_covered(block, &rows, &covered)?;
        self.filtered.fetch_add(dropped, Ordering::Relaxed);
        Ok((!block.is_empty()).then_some(block))
    }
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
fn keep_covered(mut block: DataBlock, rows: &[u32], covered: &[bool]) -> Result<(DataBlock, u64)> {
    let keep = rows
        .iter()
        .map(|&position| covered[position as usize])
        .collect::<Bitmap>();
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

        // Directory lookup also decodes Parquet. Keep it and the row work off IO-worker,
        // and abort outstanding reads if the pipeline is cancelled.
        let filter = self.0.clone();
        let task = self
            .0
            .runtime
            .spawn(async move { filter.filter(block).await });
        Runtime::try_join_all([task]).await?.pop().unwrap()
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
}
