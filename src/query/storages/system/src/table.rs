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
use std::sync::Arc;

use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfo;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::DistributionLevel;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sources::AsyncSource;
use databend_common_pipeline::sources::AsyncSourcer;
use databend_common_pipeline::sources::EmptySource;
use databend_common_pipeline::sources::SyncSource;
use databend_common_pipeline::sources::SyncSourcer;

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct SystemTablePart;

#[typetag::serde(name = "system")]
impl PartInfo for SystemTablePart {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, info: &Box<dyn PartInfo>) -> bool {
        info.as_any()
            .downcast_ref::<SystemTablePart>()
            .is_some_and(|other| self == other)
    }

    fn hash(&self) -> u64 {
        0
    }
}

pub(crate) fn single_system_partition() -> (PartStatistics, Partitions) {
    (
        PartStatistics::default(),
        Partitions::create(PartitionsShuffleKind::Seq, vec![Arc::new(Box::new(
            SystemTablePart,
        ))]),
    )
}

pub(crate) fn default_const_entry(data_type: DataType, rows: usize) -> BlockEntry {
    let scalar = Scalar::default_value(&data_type);
    BlockEntry::new_const_column(data_type, scalar, rows)
}

pub(crate) fn build_count_only_block(schema: &TableSchemaRef, rows: usize) -> DataBlock {
    let entries = schema
        .fields()
        .iter()
        .map(|field| default_const_entry(field.data_type().into(), rows))
        .collect();
    DataBlock::new(entries, rows)
}

pub(crate) fn record_system_scan_block(
    schema: &TableSchemaRef,
    scan_progress: &Progress,
    block: &DataBlock,
) {
    #[cfg(debug_assertions)]
    {
        let data_types: Vec<DataType> = block.columns().iter().map(|v| v.data_type()).collect();
        let schema_types: Vec<DataType> = schema
            .fields()
            .iter()
            .map(|f| f.data_type().into())
            .collect();
        assert_eq!(
            data_types, schema_types,
            "data_types: {:?}, schema_types: {:?}",
            data_types, schema_types
        );
    }

    let bytes = block.memory_size();
    scan_progress.incr(&ProgressValues {
        rows: block.num_rows(),
        bytes,
    });
    Profile::record_usize_profile(ProfileStatisticsName::ScanBytes, bytes);
}

pub trait SyncSystemTable: Send + Sync {
    const NAME: &'static str;
    const DISTRIBUTION_LEVEL: DistributionLevel = DistributionLevel::Local;
    const BROADCAST_TRUNCATE: bool = false;
    /// Whether query results can be cached when this table is involved.
    /// Default is false for system tables. Override to true for static tables like `system.one`.
    const RESULT_CAN_BE_CACHED: bool = false;

    fn get_table_info(&self) -> &TableInfo;
    fn get_full_data(&self, ctx: Arc<dyn TableContext>) -> Result<DataBlock>;

    fn get_partitions(
        &self,
        _ctx: Arc<dyn TableContext>,
        _push_downs: Option<PushDownInfo>,
    ) -> Result<(PartStatistics, Partitions)> {
        match Self::DISTRIBUTION_LEVEL {
            DistributionLevel::Local => Ok((
                PartStatistics::default(),
                Partitions::create(PartitionsShuffleKind::Seq, vec![Arc::new(Box::new(
                    SystemTablePart,
                ))]),
            )),
            DistributionLevel::Cluster => Ok((
                PartStatistics::default(),
                Partitions::create(PartitionsShuffleKind::BroadcastCluster, vec![Arc::new(
                    Box::new(SystemTablePart),
                )]),
            )),
            DistributionLevel::Warehouse => Ok((
                PartStatistics::default(),
                Partitions::create(PartitionsShuffleKind::BroadcastWarehouse, vec![Arc::new(
                    Box::new(SystemTablePart),
                )]),
            )),
        }
    }

    fn truncate(&self, _ctx: Arc<dyn TableContext>, _pipeline: &mut Pipeline) -> Result<()> {
        Ok(())
    }
}

pub struct SyncOneBlockSystemTable<TTable: SyncSystemTable> {
    inner_table: Arc<TTable>,
}

impl<TTable: 'static + SyncSystemTable> SyncOneBlockSystemTable<TTable>
where Self: Table
{
    pub fn create(inner: TTable) -> Arc<dyn Table> {
        Arc::new(SyncOneBlockSystemTable::<TTable> {
            inner_table: Arc::new(inner),
        })
    }
}

#[async_trait::async_trait]
impl<TTable: 'static + SyncSystemTable> Table for SyncOneBlockSystemTable<TTable> {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn distribution_level(&self) -> DistributionLevel {
        // When querying a memory table, we send the partition to one node for execution. The other nodes send empty partitions.
        // For system tables, they are always non-local, which ensures that system tables can be JOIN or UNION operation with any other table.
        match TTable::DISTRIBUTION_LEVEL {
            DistributionLevel::Local => DistributionLevel::Cluster,
            DistributionLevel::Cluster => DistributionLevel::Cluster,
            DistributionLevel::Warehouse => DistributionLevel::Warehouse,
        }
    }

    fn get_table_info(&self) -> &TableInfo {
        self.inner_table.get_table_info()
    }

    #[async_backtrace::framed]
    async fn read_partitions(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        _dry_run: bool,
    ) -> Result<(PartStatistics, Partitions)> {
        self.inner_table.get_partitions(ctx, push_downs)
    }

    fn read_data(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        _cache_policy: CachePolicy,
    ) -> Result<()> {
        // avoid duplicate read in cluster mode.
        if plan.parts.partitions.is_empty() {
            pipeline.add_source(EmptySource::create, 1)?;
            return Ok(());
        }

        let inner_table = self.inner_table.clone();
        pipeline.add_source(
            |output| SystemTableSyncSource::create(ctx.clone(), output, inner_table.clone()),
            1,
        )?;

        Ok(())
    }

    #[async_backtrace::framed]
    async fn truncate(&self, ctx: Arc<dyn TableContext>, pipeline: &mut Pipeline) -> Result<()> {
        self.inner_table.truncate(ctx, pipeline)
    }

    fn broadcast_truncate_to_warehouse(&self) -> bool {
        TTable::BROADCAST_TRUNCATE
    }

    fn result_can_be_cached(&self) -> bool {
        TTable::RESULT_CAN_BE_CACHED
    }
}

struct SystemTableSyncSource<TTable: 'static + SyncSystemTable> {
    finished: bool,
    inner: Arc<TTable>,
    context: Arc<dyn TableContext>,
}

impl<TTable: 'static + SyncSystemTable> SystemTableSyncSource<TTable>
where Self: SyncSource
{
    pub fn create(
        ctx: Arc<dyn TableContext>,
        output: Arc<OutputPort>,
        inner: Arc<TTable>,
    ) -> Result<ProcessorPtr> {
        SyncSourcer::create(ctx.get_scan_progress(), output, SystemTableSyncSource::<
            TTable,
        > {
            inner,
            context: ctx,
            finished: false,
        })
    }
}

impl<TTable: 'static + SyncSystemTable> SyncSource for SystemTableSyncSource<TTable> {
    const NAME: &'static str = TTable::NAME;

    fn generate(&mut self) -> Result<Option<DataBlock>> {
        if self.finished {
            return Ok(None);
        }

        self.finished = true;
        let block = self.inner.get_full_data(self.context.clone())?;
        #[cfg(debug_assertions)]
        {
            let schema = self.inner.get_table_info().schema();
            for (field, column) in schema.fields.iter().zip(block.columns().iter()) {
                assert_eq!(
                    column.data_type(),
                    field.data_type().into(),
                    "table_schema: {:?}, block_schema: {:?}",
                    schema,
                    block.infer_schema()
                );
            }
        }

        Ok(Some(block))
    }
}

#[async_trait::async_trait]
pub trait AsyncSystemTable: Send + Sync {
    const NAME: &'static str;
    const DISTRIBUTION_LEVEL: DistributionLevel = DistributionLevel::Local;

    fn get_table_info(&self) -> &TableInfo;
    async fn get_full_data(
        &self,
        ctx: Arc<dyn TableContext>,
        _push_downs: Option<PushDownInfo>,
    ) -> Result<DataBlock>;

    /// `get_full_data` for a partition of `get_partitions`. On the other nodes of a cluster or
    /// warehouse, `ctx` belongs to the query's worker session, not to the session that runs
    /// the query: a table whose content depends on that session decides in `get_partitions`,
    /// on the planning node, and reads the decision from `part` here.
    #[async_backtrace::framed]
    async fn get_full_data_of_part(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        _part: &PartInfoPtr,
    ) -> Result<DataBlock> {
        self.get_full_data(ctx, push_downs).await
    }

    #[async_backtrace::framed]
    async fn get_partitions(
        &self,
        _ctx: Arc<dyn TableContext>,
        _push_downs: Option<PushDownInfo>,
    ) -> Result<(PartStatistics, Partitions)> {
        match Self::DISTRIBUTION_LEVEL {
            DistributionLevel::Local => Ok((
                PartStatistics::default(),
                Partitions::create(PartitionsShuffleKind::Seq, vec![Arc::new(Box::new(
                    SystemTablePart,
                ))]),
            )),
            DistributionLevel::Cluster => Ok((
                PartStatistics::default(),
                Partitions::create(PartitionsShuffleKind::BroadcastCluster, vec![Arc::new(
                    Box::new(SystemTablePart),
                )]),
            )),
            DistributionLevel::Warehouse => Ok((
                PartStatistics::default(),
                Partitions::create(PartitionsShuffleKind::BroadcastWarehouse, vec![Arc::new(
                    Box::new(SystemTablePart),
                )]),
            )),
        }
    }
}

pub struct AsyncOneBlockSystemTable<TTable: AsyncSystemTable> {
    inner_table: Arc<TTable>,
}

impl<TTable: 'static + AsyncSystemTable> AsyncOneBlockSystemTable<TTable>
where Self: Table
{
    pub fn create(inner: TTable) -> Arc<dyn Table> {
        Arc::new(AsyncOneBlockSystemTable::<TTable> {
            inner_table: Arc::new(inner),
        })
    }
}

#[async_trait::async_trait]
impl<TTable: 'static + AsyncSystemTable> Table for AsyncOneBlockSystemTable<TTable> {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn distribution_level(&self) -> DistributionLevel {
        // When querying a memory table, we send the partition to one node for execution. The other nodes send empty partitions.
        // For system tables, they are always non-local, which ensures that system tables can be JOIN or UNION operation with any other table.
        match TTable::DISTRIBUTION_LEVEL {
            DistributionLevel::Local => DistributionLevel::Cluster,
            DistributionLevel::Cluster => DistributionLevel::Cluster,
            DistributionLevel::Warehouse => DistributionLevel::Warehouse,
        }
    }

    fn get_table_info(&self) -> &TableInfo {
        self.inner_table.get_table_info()
    }

    #[async_backtrace::framed]
    async fn read_partitions(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        _dry_run: bool,
    ) -> Result<(PartStatistics, Partitions)> {
        self.inner_table.get_partitions(ctx, push_downs).await
    }

    fn read_data(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        _cache_policy: CachePolicy,
    ) -> Result<()> {
        // avoid duplicate read in cluster mode.
        if plan.parts.partitions.is_empty() {
            pipeline.add_source(EmptySource::create, 1)?;
            return Ok(());
        }

        let inner_table = self.inner_table.clone();
        let push_downs = plan.push_downs.clone();
        // Every node reads the same single partition, see `get_partitions`.
        let part = plan.parts.partitions[0].clone();
        pipeline.add_source(
            |output| {
                SystemTableAsyncSource::create(
                    output,
                    inner_table.clone(),
                    ctx.clone(),
                    push_downs.clone(),
                    part.clone(),
                )
            },
            1,
        )?;

        Ok(())
    }
}

struct SystemTableAsyncSource<TTable: 'static + AsyncSystemTable> {
    finished: bool,
    inner: Arc<TTable>,
    context: Arc<dyn TableContext>,
    push_downs: Option<PushDownInfo>,
    part: PartInfoPtr,
}

impl<TTable: 'static + AsyncSystemTable> SystemTableAsyncSource<TTable>
where Self: AsyncSource
{
    pub fn create(
        output: Arc<OutputPort>,
        inner: Arc<TTable>,
        context: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        part: PartInfoPtr,
    ) -> Result<ProcessorPtr> {
        AsyncSourcer::create(
            context.get_scan_progress(),
            output,
            SystemTableAsyncSource::<TTable> {
                inner,
                context,
                finished: false,
                push_downs,
                part,
            },
        )
    }
}

#[async_trait::async_trait]
impl<TTable: 'static + AsyncSystemTable> AsyncSource for SystemTableAsyncSource<TTable> {
    const NAME: &'static str = TTable::NAME;

    #[async_backtrace::framed]
    async fn generate(&mut self) -> Result<Option<DataBlock>> {
        if self.finished {
            return Ok(None);
        }

        self.finished = true;
        let block = self
            .inner
            .get_full_data_of_part(self.context.clone(), self.push_downs.clone(), &self.part)
            .await?;

        #[cfg(debug_assertions)]
        {
            use databend_common_expression::types::DataType;
            let table_info = self.inner.get_table_info();
            let data_types: Vec<DataType> = block.columns().iter().map(|v| v.data_type()).collect();

            let table_info_types: Vec<DataType> = table_info
                .schema()
                .fields()
                .iter()
                .map(|v| v.data_type().into())
                .collect::<Vec<DataType>>();

            assert!(
                data_types == table_info_types,
                "data_types: {:?}, table_info_types: {:?}",
                data_types,
                table_info_types
            )
        }

        Ok(Some(block))
    }
}
