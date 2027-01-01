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

use std::any::Any;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::catalog::StorageDescription;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::DistributionLevel;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableStatistics;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::arrow::and_validities;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::UpdateStreamMetaReq;
use databend_common_meta_app::schema::UpsertTableCopiedFileReq;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sinks::Sink;
use databend_common_pipeline::sinks::Sinker;
use databend_common_pipeline::sources::SyncSource;
use databend_common_pipeline::sources::SyncSourcer;
use databend_common_storage::StorageMetrics;
use databend_storages_common_blocks::memory::IN_MEMORY_DATA;
use databend_storages_common_blocks::memory::InMemoryDataKey;
use databend_storages_common_table_meta::meta::SnapshotId;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::table::ChangeType;
use databend_storages_common_table_meta::table::OPT_KEY_TEMP_PREFIX;
use parking_lot::Mutex;
use parking_lot::RwLock;

use crate::memory_part::MemoryPartInfo;

#[derive(Clone)]
pub struct MemoryTable {
    table_info: TableInfo,
    blocks: Arc<RwLock<Vec<DataBlock>>>,

    data_metrics: Arc<StorageMetrics>,
}

impl MemoryTable {
    pub fn try_create(table_info: TableInfo) -> Result<Box<dyn Table>> {
        let table_id = table_info.ident.table_id;
        let temp_prefix = table_info.options().get(OPT_KEY_TEMP_PREFIX).cloned();
        let blocks = {
            let mut in_mem_data = IN_MEMORY_DATA.write();
            let key = InMemoryDataKey {
                temp_prefix,
                table_id,
            };
            let x = in_mem_data.get(&key);
            x.cloned().unwrap_or_else(|| {
                let blocks = Arc::new(RwLock::new(vec![]));
                in_mem_data.insert(key, blocks.clone());
                blocks
            })
        };

        let table = Self {
            table_info,
            blocks,
            data_metrics: Arc::new(StorageMetrics::default()),
        };
        Ok(Box::new(table))
    }

    pub fn description() -> StorageDescription {
        StorageDescription {
            engine_name: "MEMORY".to_string(),
            comment: "MEMORY Storage Engine".to_string(),
            ..Default::default()
        }
    }

    pub fn get_blocks(&self) -> Vec<DataBlock> {
        let data_blocks = self.blocks.read();
        data_blocks.iter().cloned().collect()
    }

    pub fn truncate(&self) {
        let mut blocks = self.blocks.write();
        blocks.clear();
    }

    pub fn update(&self, new_blocks: Vec<DataBlock>) {
        let mut blocks = self.blocks.write();
        *blocks = new_blocks;
    }

    fn get_read_data_blocks(&self) -> Arc<Mutex<VecDeque<DataBlock>>> {
        let data_blocks = self.blocks.read();
        let mut read_data_blocks = VecDeque::with_capacity(data_blocks.len());

        for data_block in data_blocks.iter() {
            read_data_blocks.push_back(data_block.clone());
        }

        Arc::new(Mutex::new(read_data_blocks))
    }
}

#[async_trait::async_trait]
impl Table for MemoryTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_table_info(&self) -> &TableInfo {
        &self.table_info
    }

    /// MemoryTable could be distributed table, yet we only insert data in one node per query
    /// Because commit_insert did not support distributed transaction
    fn distribution_level(&self) -> DistributionLevel {
        DistributionLevel::Cluster
    }

    fn support_column_projection(&self) -> bool {
        true
    }

    fn get_data_metrics(&self) -> Option<Arc<StorageMetrics>> {
        Some(self.data_metrics.clone())
    }

    #[async_backtrace::framed]
    async fn read_partitions(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        _dry_run: bool,
    ) -> Result<(PartStatistics, Partitions)> {
        let blocks = self.blocks.read();
        let mut statistics = match push_downs {
            Some(push_downs) => {
                let projection_filter: Box<dyn Fn(usize) -> bool> = match push_downs.projection {
                    Some(prj) => {
                        let col_ids = match prj {
                            Projection::Columns(indices) => indices,
                            Projection::InnerColumns(path_indices) => {
                                path_indices.values().map(|i| i[0]).collect()
                            }
                        };
                        let proj_cols = HashSet::<usize>::from_iter(col_ids);
                        Box::new(move |column_id: usize| proj_cols.contains(&column_id))
                    }
                    None => Box::new(|_: usize| true),
                };

                blocks
                    .iter()
                    .fold(PartStatistics::default(), |mut stats, block| {
                        stats.read_rows += block.num_rows();
                        stats.read_bytes += (0..block.num_columns())
                            .collect::<Vec<usize>>()
                            .iter()
                            .filter(|cid| projection_filter(**cid))
                            .map(|cid| block.get_by_offset(*cid).memory_size())
                            .sum::<usize>();
                        stats
                    })
            }
            None => {
                let rows = blocks.iter().map(|block| block.num_rows()).sum();
                let bytes = blocks.iter().map(|block| block.memory_size()).sum();

                PartStatistics::new_exact(rows, bytes, blocks.len(), blocks.len())
            }
        };

        let cluster = ctx.get_cluster();
        if !cluster.is_empty() {
            statistics.read_bytes = statistics.read_bytes.max(cluster.nodes.len());
            statistics.read_rows = statistics.read_rows.max(cluster.nodes.len());
            statistics.partitions_total = statistics.partitions_total.max(cluster.nodes.len());
            statistics.partitions_scanned = statistics.partitions_scanned.max(cluster.nodes.len());
        }

        let parts = vec![MemoryPartInfo::create()];
        return Ok((
            statistics,
            Partitions::create(PartitionsShuffleKind::BroadcastCluster, parts),
        ));
    }

    fn read_data(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        _cache_policy: CachePolicy,
    ) -> Result<()> {
        let numbers = ctx.get_settings().get_max_threads()? as usize;
        let read_data_blocks = self.get_read_data_blocks();

        // Add source pipe.
        pipeline.add_source(
            |output| {
                MemoryTableSource::create(
                    ctx.clone(),
                    output,
                    read_data_blocks.clone(),
                    plan.push_downs.clone(),
                )
            },
            numbers,
        )
    }

    fn append_data(
        &self,
        _ctx: Arc<dyn TableContext>,
        _pipeline: &mut Pipeline,
        _table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<()> {
        Ok(())
    }

    fn commit_insertion(
        &self,
        ctx: Arc<dyn TableContext>,
        pipeline: &mut Pipeline,
        _copied_files: Option<UpsertTableCopiedFileReq>,
        _update_stream_meta: Vec<UpdateStreamMetaReq>,
        overwrite: bool,
        _prev_snapshot_id: Option<SnapshotId>,
        _table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<()> {
        pipeline.try_resize(1)?;

        pipeline.add_sink(|input| {
            Ok(ProcessorPtr::create(MemoryTableSink::create(
                input,
                ctx.clone(),
                Arc::new(self.clone()),
                overwrite,
            )))
        })
    }

    #[async_backtrace::framed]
    async fn truncate(&self, _ctx: Arc<dyn TableContext>, _pipeline: &mut Pipeline) -> Result<()> {
        self.truncate();
        Ok(())
    }

    async fn table_statistics(
        &self,
        _ctx: Arc<dyn TableContext>,
        _require_fresh: bool,
        _change_type: Option<ChangeType>,
    ) -> Result<Option<TableStatistics>> {
        let blocks = self.blocks.read();
        let num_rows = blocks.iter().map(|b| b.num_rows() as u64).sum();
        let data_bytes = blocks.iter().map(|b| b.memory_size() as u64).sum();
        Ok(Some(TableStatistics {
            num_rows: Some(num_rows),
            data_size: Some(data_bytes),
            data_size_compressed: Some(data_bytes),
            index_size: None,
            bloom_index_size: None,
            ngram_index_size: None,
            inverted_index_size: None,
            vector_index_size: None,
            virtual_column_size: None,
            number_of_blocks: None,
            number_of_segments: None,
        }))
    }
}

struct MemoryTableSource {
    extras: Option<PushDownInfo>,
    data_blocks: Arc<Mutex<VecDeque<DataBlock>>>,
}

impl MemoryTableSource {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        output: Arc<OutputPort>,
        data_blocks: Arc<Mutex<VecDeque<DataBlock>>>,
        extras: Option<PushDownInfo>,
    ) -> Result<ProcessorPtr> {
        SyncSourcer::create(ctx.get_scan_progress(), output, MemoryTableSource {
            extras,
            data_blocks,
        })
    }

    fn projection(&self, data_block: DataBlock) -> Result<Option<DataBlock>> {
        if let Some(extras) = &self.extras {
            if let Some(projection) = &extras.projection {
                let num_rows = data_block.num_rows();
                let pruned_data_block = match projection {
                    Projection::Columns(indices) => {
                        let columns = indices
                            .iter()
                            .map(|idx| data_block.get_by_offset(*idx).clone())
                            .collect();
                        DataBlock::new(columns, num_rows)
                    }
                    Projection::InnerColumns(path_indices) => {
                        let mut columns = Vec::with_capacity(path_indices.len());
                        let paths: Vec<&Vec<usize>> = path_indices.values().collect();
                        for path in paths {
                            let entry = Self::traverse_paths(data_block.columns(), path)?;
                            columns.push(entry);
                        }
                        DataBlock::new(columns, num_rows)
                    }
                };
                return Ok(Some(pruned_data_block));
            }
        }

        Ok(Some(data_block))
    }

    /// The entry at `path`, taking only the fields on it. A field of a NULL tuple is NULL, as
    /// `TableSchema::inner_project` types it: the NULLs of the tuples are applied once.
    fn traverse_paths(columns: &[BlockEntry], path: &[usize]) -> Result<BlockEntry> {
        let not_found =
            || ErrorCode::BadArguments(format!("Unable to get column by paths: {:?}", path));
        let Some((first, path)) = path.split_first() else {
            return Err(ErrorCode::BadArguments("path should not be empty"));
        };
        let mut entry = columns.get(*first).ok_or_else(not_found)?.clone();
        // The NULLs of the enclosing tuples of a column, `Some` below a nullable one.
        let mut ancestors: Option<Bitmap> = None;
        for &index in path {
            let data_type = entry.data_type();
            let nullable = data_type.is_nullable();
            let DataType::Tuple(fields_type) = data_type.remove_nullable() else {
                return Err(not_found());
            };
            let field_type = fields_type.get(index).ok_or_else(not_found)?;
            entry = match entry {
                BlockEntry::Const(scalar, _, num_rows) => {
                    let value = match scalar {
                        Scalar::Tuple(mut values) => values.swap_remove(index),
                        _ => Scalar::Null,
                    };
                    let field_type = if nullable {
                        field_type.wrap_nullable()
                    } else {
                        field_type.clone()
                    };
                    BlockEntry::new_const_column(field_type, value, num_rows)
                }
                BlockEntry::Column(Column::Nullable(column)) => {
                    let validity = column.validity().clone();
                    ancestors = and_validities(ancestors, Some(validity));
                    column.column().as_tuple().unwrap()[index].clone().into()
                }
                BlockEntry::Column(column) => column.as_tuple().unwrap()[index].clone().into(),
            };
        }
        Ok(match (entry, ancestors) {
            (BlockEntry::Column(column), Some(ancestors)) => {
                column.wrap_nullable(Some(ancestors)).into()
            }
            (entry, _) => entry,
        })
    }
}

impl SyncSource for MemoryTableSource {
    const NAME: &'static str = "MemoryTable";

    fn generate(&mut self) -> Result<Option<DataBlock>> {
        let mut blocks_guard = self.data_blocks.lock();
        match blocks_guard.pop_front() {
            None => Ok(None),
            Some(data_block) => self.projection(data_block),
        }
    }
}

struct MemoryTableSink {
    table: Arc<MemoryTable>,
    write_progress: Arc<Progress>,
    operations: Vec<DataBlock>,
    overwrite: bool,
}

impl MemoryTableSink {
    pub fn create(
        input: Arc<InputPort>,
        ctx: Arc<dyn TableContext>,
        table: Arc<MemoryTable>,
        overwrite: bool,
    ) -> Box<dyn Processor> {
        Sinker::create(input, MemoryTableSink {
            table,
            write_progress: ctx.get_write_progress(),
            operations: vec![],
            overwrite,
        })
    }
}

impl Sink for MemoryTableSink {
    const NAME: &'static str = "MemoryTableSink";
    // `on_finish` publishes the consumed blocks, so a failed statement must not run it.
    const CALL_ON_FINISH_ON_ERROR: bool = false;

    fn consume(&mut self, block: DataBlock) -> Result<()> {
        self.operations.push(block);
        Ok(())
    }

    fn on_finish(&mut self) -> Result<()> {
        let operations = std::mem::take(&mut self.operations);

        let bytes: usize = operations.iter().map(|b| b.memory_size()).sum();
        let rows: usize = operations.iter().map(|b| b.num_rows()).sum();
        let progress_values = ProgressValues { rows, bytes };
        self.write_progress.incr(&progress_values);
        self.table.data_metrics.inc_write_bytes(bytes);

        let mut blocks = self.table.blocks.write();
        if self.overwrite {
            blocks.clear();
        }
        for block in operations {
            blocks.push(block);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::Bitmap;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;

    use super::MemoryTableSource;

    /// A field of a NULL tuple is NULL, also read from a constant.
    #[test]
    fn test_traverse_paths_of_nullable_tuple() {
        let int = DataType::Number(NumberDataType::Int32);
        let tuple = DataType::Tuple(vec![int.clone()]).wrap_nullable();
        let column = Column::Tuple(vec![Int32Type::from_data(vec![1, 0])])
            .wrap_nullable(Some(Bitmap::from([true, false])));

        let x = MemoryTableSource::traverse_paths(&[column.into()], &[0, 0]).unwrap();
        assert_eq!(x.data_type(), int.wrap_nullable());
        assert_eq!(
            x.index(1),
            Some(databend_common_expression::ScalarRef::Null)
        );

        let null = BlockEntry::new_const_column(tuple, Scalar::Null, 2);
        let x = MemoryTableSource::traverse_paths(&[null], &[0, 0]).unwrap();
        assert_eq!(x.data_type(), int.wrap_nullable());
        assert_eq!(
            x.index(0),
            Some(databend_common_expression::ScalarRef::Null)
        );
    }
}
