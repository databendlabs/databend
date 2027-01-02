// Copyright 2023 Databend Cloud
//
// Licensed under the Elastic License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use databend_common_config::GlobalConfig;
use databend_common_exception::Result;
use databend_common_meta_app::schema::DatabaseType;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::tenant::Tenant;
use databend_enterprise_features::data_sharing::ShareTableContext;

use super::storage::resolve_share_storage_params;

pub(super) async fn get_shared_table_info(
    database: &str,
    context: ShareTableContext,
) -> Result<TableInfo> {
    let (name, id, mut seq_meta) = context.provider_table.unpack();
    let provider_storage = context
        .storage_params
        .or_else(|| seq_meta.data.storage_params.take())
        .unwrap_or_else(|| GlobalConfig::instance().storage.params.clone());
    let storage = resolve_share_storage_params(
        &Tenant::new_literal(&context.binding.provider_tenant),
        &context.connection,
        provider_storage,
    )
    .await?;
    seq_meta.data.storage_params = Some(storage);
    Ok(TableInfo {
        ident: TableIdent {
            table_id: id.table_id,
            seq: seq_meta.seq,
        },
        desc: format!("'{}'.'{}'", database, name.table_name),
        name: name.table_name,
        meta: seq_meta.data,
        db_type: DatabaseType::SharedDB,
        catalog_info: Default::default(),
    })
}
