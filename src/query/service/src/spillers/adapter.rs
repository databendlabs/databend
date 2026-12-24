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

use std::collections::HashMap;
use std::ops::DerefMut;
use std::sync::Arc;
use std::sync::RwLock;

use databend_common_config::GlobalConfig;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::traits::DataBlockSpill;
use databend_common_storage::DataOperator;
use databend_storages_common_cache::TempDirManager;
use opendal::Operator;

use super::Location;
use super::inner::*;
use super::serialize::Layout;
use crate::pipelines::memory_settings::MemorySettingsExt;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

impl SpillAdapter for Arc<QueryContext> {
    fn add_spill_file(&self, location: Location, layout: Layout, size: usize) {
        // Count both local and remote spills in SpillTotalStats.
        self.incr_spill_progress(1, size);
        self.as_ref().add_spill_file(location, layout);
    }

    fn get_spill_layout(&self, location: &Location) -> Option<Layout> {
        self.as_ref().get_spill_layout(location)
    }
}

/// Spiller for Hilbert recluster buffered input; spills through the query context so spilled
/// files participate in the standard query-scoped cleanup and progress accounting.
#[derive(Clone)]
pub struct ReclusterSpiller {
    inner: Arc<SpillerInner<Arc<QueryContext>>>,
    memory_settings: MemorySettings,
}

impl ReclusterSpiller {
    pub fn create(ctx: Arc<QueryContext>) -> Result<Self> {
        let settings = ctx.get_settings();
        let disk_bytes_limit = GlobalConfig::instance().spill.sort_spill_bytes_limit();
        let enable_dio = settings.get_enable_dio()?;
        let disk_spill = TempDirManager::instance()
            .get_disk_spill_dir(disk_bytes_limit, &ctx.get_exchange_query_id())
            .map(|temp_dir| SpillerDiskConfig::new(temp_dir, enable_dio))
            .transpose()?;
        let config = SpillerConfig {
            spiller_type: SpillerType::Recluster,
            location_prefix: ctx.query_id_spill_prefix(),
            disk_spill,
            use_parquet: settings.get_spilling_file_format()?.is_parquet(),
            writer_pool_bytes: settings
                .get_spill_writer_memory_pool_size_mb()?
                .saturating_mul(1024 * 1024),
        };
        let memory_settings = MemorySettings::from_sort_settings(&ctx)?;
        let inner = Arc::new(SpillerInner::new(
            ctx,
            DataOperator::instance().spill_operator(),
            config,
        )?);
        Ok(Self {
            inner,
            memory_settings,
        })
    }

    pub fn memory_settings(&self) -> &MemorySettings {
        &self.memory_settings
    }
}

#[async_trait::async_trait]
impl DataBlockSpill for ReclusterSpiller {
    async fn merge_and_spill(&self, data_block: Vec<DataBlock>) -> Result<Location> {
        self.inner.spill(data_block).await
    }

    async fn restore(&self, location: &Location) -> Result<DataBlock> {
        self.inner.read_spilled_file(location).await
    }
}

#[derive(Clone, Default)]
pub struct LiteAdapter {
    files: Arc<RwLock<HashMap<Location, Layout>>>,
}

impl SpillAdapter for LiteAdapter {
    fn add_spill_file(&self, location: Location, layout: Layout, _: usize) {
        self.files.write().unwrap().insert(location, layout);
    }

    fn get_spill_layout(&self, location: &Location) -> Option<Layout> {
        self.files.read().unwrap().get(location).cloned()
    }
}

#[derive(Clone)]
pub struct LiteSpiller(Arc<SpillerInner<LiteAdapter>>);

impl LiteSpiller {
    pub fn new(operator: Operator, config: SpillerConfig) -> Result<LiteSpiller> {
        Ok(LiteSpiller(Arc::new(SpillerInner::new(
            Default::default(),
            operator,
            config,
        )?)))
    }

    pub async fn cleanup(self) -> Result<()> {
        let files = std::mem::take(self.0.adapter.files.write().unwrap().deref_mut());
        let files: Vec<_> = files
            .into_keys()
            .filter_map(|location| match location {
                Location::Remote(path) => Some(path),
                Location::Local(_) => None,
            })
            .collect();
        self.0.operator.delete_iter(files).await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl DataBlockSpill for LiteSpiller {
    async fn merge_and_spill(&self, data_block: Vec<DataBlock>) -> Result<Location> {
        self.0.spill(data_block).await
    }

    async fn restore(&self, location: &Location) -> Result<DataBlock> {
        self.0.read_spilled_file(location).await
    }
}
