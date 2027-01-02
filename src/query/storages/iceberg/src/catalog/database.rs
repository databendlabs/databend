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
use std::sync::Arc;

use async_trait::async_trait;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::catalog::StagedExternalCtas;
use databend_common_catalog::database::Database;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::CatalogOption;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::schema::CreateTableReply;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::DatabaseId;
use databend_common_meta_app::schema::DatabaseInfo;
use databend_common_meta_app::schema::DatabaseMeta;
use databend_common_meta_app::schema::DropTableByIdReq;
use databend_common_meta_app::schema::DropTableReply;
use databend_common_meta_app::schema::IcebergCatalogOption;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_meta_client::types::SeqV;
use educe::Educe;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
use iceberg::TableIdent;
use iceberg::TableRequirement;
use iceberg::TableUpdate;

use super::aws_commit::create_glue_table;
use super::commit_client::CatalogInfoCommitBackend;
use super::commit_client::IcebergCommitBackend;
use super::credential::with_refreshing_credentials;
use super::mutable_catalog::IcebergMutableCatalog;
use super::staged_ctas::stage_iceberg_ctas;
use crate::IcebergTable;
use crate::meta::cache::current_cache_mutation_epoch;
use crate::meta::cache::evict_database_cache_cluster;
use crate::meta::cache::evict_table_cache_cluster;
use crate::meta::cache::invalidate_table_statistics;
use crate::meta::cache::table_cache_key;
use crate::meta::cache::try_iceberg_table_cache_reader;
use crate::meta::lineage::resolve_create_format_version;
use crate::meta::schema::build_table_creation_option;
use crate::meta::schema::convert_table_schema;
use crate::write::rolling_writer::build_parquet_writer_properties;

const TABLE_LOAD_CONCURRENCY: usize = 16;

#[derive(Clone, Educe)]
#[educe(Debug)]
pub struct IcebergDatabase {
    ctl: IcebergMutableCatalog,
    info: DatabaseInfo,
    ident: iceberg::NamespaceIdent,
}

impl IcebergDatabase {
    pub fn create(ctl: IcebergMutableCatalog, name: &str) -> Self {
        let ident = iceberg::NamespaceIdent::new(name.to_string());
        let info = DatabaseInfo {
            database_id: DatabaseId::new(0),
            name_ident: DatabaseNameIdent::new(Tenant::new_literal("dummy"), name),
            meta: SeqV::new(0, DatabaseMeta {
                engine: "iceberg".to_string(),
                created_on: chrono::Utc::now(),
                updated_on: chrono::Utc::now(),
                ..Default::default()
            }),
        };

        Self { ctl, info, ident }
    }
    pub(crate) async fn stage_ctas(&self, req: CreateTableReq) -> Result<StagedExternalCtas> {
        let catalog = self.ctl.iceberg_catalog()?;
        let catalog_info = self.ctl.info();
        stage_iceberg_ctas(catalog, catalog_info, &self.ident, self.name(), req).await
    }
}

#[async_trait]
impl Database for IcebergDatabase {
    fn name(&self) -> &str {
        self.info.name_ident.database_name()
    }

    fn get_db_info(&self) -> &DatabaseInfo {
        &self.info
    }

    #[async_backtrace::framed]
    async fn get_table(&self, table_name: &str) -> Result<Arc<dyn Table>> {
        let catalog = self.ctl.iceberg_catalog()?;
        let info = self.ctl.info();
        if let Some(reader) = try_iceberg_table_cache_reader(catalog.clone(), info.clone()) {
            let cache_key = table_cache_key(&info, self.name(), table_name);
            let epoch_before = current_cache_mutation_epoch();
            let table = reader.read(&cache_key).await.map(|v| v.table())?;
            if current_cache_mutation_epoch() != epoch_before {
                reader.remove(&cache_key);
            }
            return Ok(table);
        }
        let table =
            IcebergTable::try_create_from_iceberg_catalog(catalog, info, self.name(), table_name)
                .await?;
        Ok(Arc::new(table))
    }

    #[async_backtrace::framed]
    async fn trigger_use(&self) -> Result<()> {
        // `get_database` already verified namespace existence; never eagerly load all tables on `USE`
        // so `USE <db>` runs in O(1) with 0 S3 `metadata.json` reads even on 100K–1M table schemas.
        Ok(())
    }

    #[async_backtrace::framed]
    async fn refresh_table(&self, table_name: &str) -> Result<()> {
        let catalog = self.ctl.iceberg_catalog()?;
        let info = self.ctl.info();
        let table =
            IcebergTable::load_iceberg_table(catalog.clone(), self.name(), table_name).await?;
        invalidate_table_statistics(table.metadata().uuid());
        evict_table_cache_cluster(&info, self.name(), table_name).await;
        if let Some(reader) = try_iceberg_table_cache_reader(catalog, info.clone()) {
            let cache_key = table_cache_key(&info, self.name(), table_name);
            reader.refresh(&cache_key).await?;
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn refresh_database(&self) -> Result<()> {
        let info = self.ctl.info();
        evict_database_cache_cluster(&info, self.name()).await;
        Ok(())
    }

    #[async_backtrace::framed]
    async fn list_tables(&self) -> Result<Vec<Arc<dyn Table>>> {
        let table_names = self
            .ctl
            .iceberg_catalog()?
            .list_tables(&self.ident)
            .await
            .map_err(|err| {
                ErrorCode::UnknownException(format!("Iceberg list tables failed: {err:?}"))
            })?;

        let concurrency = TABLE_LOAD_CONCURRENCY.min(table_names.len()).max(1);
        stream::iter(table_names.into_iter().enumerate())
            .map(|(idx, table_ident)| async move {
                let table = self.get_table(&table_ident.name).await?;
                Ok::<_, ErrorCode>((idx, table))
            })
            .buffer_unordered(concurrency)
            .try_collect::<Vec<_>>()
            .await
            .map(|mut indexed| {
                indexed.sort_unstable_by_key(|(idx, _)| *idx);
                indexed.into_iter().map(|(_, table)| table).collect()
            })
    }

    #[async_backtrace::framed]
    async fn mget_tables(&self, table_names: &[String]) -> Result<Vec<Arc<dyn Table>>> {
        let names = table_names.to_vec();
        let concurrency = TABLE_LOAD_CONCURRENCY.min(names.len()).max(1);
        let mut loaded: Vec<(usize, Arc<dyn Table>)> = stream::iter(names.into_iter().enumerate())
            .map(|(idx, table_name)| async move {
                self.get_table(&table_name)
                    .await
                    .ok()
                    .map(|table| (idx, table))
            })
            .buffer_unordered(concurrency)
            .filter_map(futures::future::ready)
            .collect()
            .await;
        loaded.sort_unstable_by_key(|(idx, _)| *idx);
        Ok(loaded.into_iter().map(|(_, table)| table).collect())
    }

    #[async_backtrace::framed]
    async fn list_tables_names(&self) -> Result<Vec<String>> {
        let table_names = self
            .ctl
            .iceberg_catalog()?
            .list_tables(&self.ident)
            .await
            .map_err(|err| {
                ErrorCode::UnknownException(format!("Iceberg list tables failed: {err:?}"))
            })?;

        if table_names.len() > 2048 {
            databend_common_base::runtime::GlobalQueryRuntime::run(
                "IcebergDatabase::extract_table_names",
                async move { Ok(table_names.into_iter().map(|t| t.name).collect()) },
            )
            .await
        } else {
            Ok(table_names
                .into_iter()
                .map(|table_name| table_name.name)
                .collect())
        }
    }

    #[async_backtrace::framed]
    async fn create_table(&self, req: CreateTableReq) -> Result<CreateTableReply> {
        let table_name = TableIdent::new(self.ident.clone(), req.table_name().to_string());

        match req.create_option {
            CreateOption::Create => {}
            CreateOption::CreateIfNotExists => {
                // `Catalog::table_exists` asks the REST catalog with a HEAD request, which older
                // REST servers (iceberg-rest 0.10 answers 400 to any HEAD) reject, so the table
                // is looked up instead: a GET works everywhere, and a failed lookup means there
                // is nothing to do.
                if self
                    .ctl
                    .iceberg_catalog()?
                    .load_table(&table_name)
                    .await
                    .is_ok()
                {
                    return Ok(CreateTableReply {
                        table_id: 0,
                        table_id_seq: Some(0),
                        db_id: 0,
                        new_table: false,
                        prev_table_id: None,
                        orphan_table_name: None,
                    });
                }
            }
            CreateOption::CreateOrReplace => {
                self.drop_table_by_id(DropTableByIdReq {
                    if_exists: true,
                    tenant: req.tenant().clone(),
                    tb_id: 0,
                    table_name: req.table_name().to_string(),
                    db_id: 0,
                    db_name: req.db_name().to_string(),
                    engine: req.table_meta.engine.to_string(),
                    temp_prefix: "".to_string(),
                })
                .await?;
            }
        }

        let schema = convert_table_schema(
            req.table_meta.schema.as_ref(),
            req.db_name(),
            req.table_name(),
        )?;

        let mut properties: HashMap<String, String> = req
            .table_properties
            .as_ref()
            .map(|p| {
                p.iter()
                    .map(|(k, v)| (k.trim().trim_matches(['"', '`']).to_string(), v.clone()))
                    .collect()
            })
            .unwrap_or_default();

        let catalog_info = self.ctl.info();
        let is_rest_catalog = matches!(
            &catalog_info.meta.catalog_option,
            CatalogOption::Iceberg(IcebergCatalogOption::Rest(_))
        );
        let format_version =
            resolve_create_format_version(&mut properties, &schema, is_rest_catalog)?;
        let _ = build_parquet_writer_properties(&properties)?;
        let table_create_option =
            build_table_creation_option(&req, properties, schema, format_version)?;

        let catalog = self.ctl.iceberg_catalog()?;
        let created = match &catalog_info.meta.catalog_option {
            CatalogOption::Iceberg(IcebergCatalogOption::Glue(glue)) => create_glue_table(
                catalog.as_ref(),
                &catalog_info,
                glue,
                &self.ident,
                table_create_option,
            )
            .await
            .map_err(|err| {
                ErrorCode::Internal(format!(
                    "Iceberg create table {}.{} failed: {}",
                    req.db_name(),
                    req.table_name(),
                    err.message()
                ))
            })?,
            _ => catalog
                .create_table(&self.ident, table_create_option)
                .await
                .map_err(|err| {
                    ErrorCode::Internal(format!(
                        "Iceberg create table {}.{} failed: {err:?}",
                        req.db_name(),
                        req.table_name()
                    ))
                })?,
        };
        if created.metadata().format_version() < format_version {
            let refreshed = with_refreshing_credentials(catalog, created)?;
            let committer = CatalogInfoCommitBackend(catalog_info.clone());
            committer
                .commit_updates(
                    &refreshed,
                    vec![TableRequirement::UuidMatch {
                        uuid: refreshed.metadata().uuid(),
                    }],
                    vec![TableUpdate::UpgradeFormatVersion { format_version }],
                )
                .await?;
        }
        evict_table_cache_cluster(&catalog_info, self.name(), req.table_name()).await;
        Ok(CreateTableReply {
            table_id: 0,
            table_id_seq: Some(0),
            db_id: 0,
            new_table: true,
            prev_table_id: None,
            orphan_table_name: None,
        })
    }

    #[async_backtrace::framed]
    async fn drop_table_by_id(&self, req: DropTableByIdReq) -> Result<DropTableReply> {
        let table_name = TableIdent::new(self.ident.clone(), req.table_name.to_string());
        let catalog = self.ctl.iceberg_catalog()?;

        let info = self.ctl.info();
        if let Err(err) = catalog.drop_table(&table_name).await.map_err(|err| {
            ErrorCode::Internal(format!(
                "Iceberg drop table {}.{} failed: {err:?}",
                req.db_name, req.table_name
            ))
        }) {
            if req.if_exists {
                evict_table_cache_cluster(&info, self.name(), &req.table_name).await;
                Ok(DropTableReply {})
            } else {
                Err(err)
            }
        } else {
            evict_table_cache_cluster(&info, self.name(), &req.table_name).await;
            Ok(DropTableReply {})
        }
    }
}
