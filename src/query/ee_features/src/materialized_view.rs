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

use databend_common_base::base::GlobalInstance;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_meta_app::schema::MVDefinition;
use databend_common_meta_app::tenant::Tenant;
use databend_meta_client::types::SeqV;

#[async_trait::async_trait]
pub trait MaterializedViewHandler: Sync + Send + 'static {
    async fn get_mv_definition(
        &self,
        catalog: &dyn Catalog,
        tenant: &Tenant,
        mv_table_id: u64,
    ) -> Result<Option<SeqV<MVDefinition>>>;

    async fn do_refresh_materialized_view(
        &self,
        ctx: Arc<dyn Any + Send + Sync>,
        table: Arc<dyn Table>,
        catalog: &str,
        database: &str,
        view_name: &str,
        max_batch_size: Option<u64>,
    ) -> Result<()>;
}

pub fn set_materialized_view_handler(handler: Arc<dyn MaterializedViewHandler>) {
    GlobalInstance::set(handler);
}

pub fn get_materialized_view_handler() -> Arc<dyn MaterializedViewHandler> {
    GlobalInstance::get()
}
