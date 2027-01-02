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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fmt::Write;

use chrono::Utc;
use databend_common_ast::ast::CreateCatalogStmt;
use databend_common_ast::ast::DropCatalogStmt;
use databend_common_ast::ast::ShowCatalogsStmt;
use databend_common_ast::ast::ShowCreateCatalogStmt;
use databend_common_ast::ast::ShowLimit;
use databend_common_ast::ast::quote::QuotedIdent;
use databend_common_ast::ast::quote::QuotedString;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::CatalogMeta;
use databend_common_meta_app::schema::CatalogOption;
use databend_common_meta_app::schema::CatalogType;
use databend_common_meta_app::schema::IcebergCatalogOption;
use databend_common_meta_app::schema::IcebergGlueCatalogOption;
use databend_common_meta_app::schema::IcebergHmsCatalogOption;
use databend_common_meta_app::schema::IcebergRestCatalogOption;
use databend_common_meta_app::schema::IcebergStorageCatalogOption;
use databend_common_meta_app::schema::PaimonCatalogOption;

use crate::BindContext;
use crate::Binder;
use crate::normalize_identifier;
use crate::plans::CreateCatalogPlan;
use crate::plans::DropCatalogPlan;
use crate::plans::Plan;
use crate::plans::RewriteKind;
use crate::plans::ShowCreateCatalogPlan;

impl Binder {
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_catalogs(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &ShowCatalogsStmt,
    ) -> Result<Plan> {
        let ShowCatalogsStmt { limit } = stmt;
        let mut query = String::new();
        let default_catalog = self.ctx.get_current_catalog();
        write!(
            query,
            "SELECT name AS Catalogs FROM {}.system.catalogs",
            QuotedIdent(&default_catalog, '`')
        )
        .unwrap();
        match limit {
            Some(ShowLimit::Like { pattern }) => {
                write!(query, " WHERE name LIKE {}", QuotedString(pattern, '\'')).unwrap();
            }
            Some(ShowLimit::Where { selection }) => {
                write!(query, " WHERE {selection}").unwrap();
            }
            None => (),
        }
        write!(query, " ORDER BY name").unwrap();

        self.bind_rewrite_to_query(bind_context, query.as_str(), RewriteKind::ShowCatalogs)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_create_catalogs(
        &self,
        stmt: &ShowCreateCatalogStmt,
    ) -> Result<Plan> {
        let ShowCreateCatalogStmt { catalog } = stmt;
        let catalog = normalize_identifier(catalog, &self.name_resolution_ctx).name;
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("Catalog", DataType::String),
            DataField::new("Type", DataType::String),
            DataField::new("Option", DataType::String),
        ]);
        Ok(Plan::ShowCreateCatalog(Box::new(ShowCreateCatalogPlan {
            catalog,
            schema,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_create_catalog(
        &self,
        stmt: &CreateCatalogStmt,
    ) -> Result<Plan> {
        let CreateCatalogStmt {
            if_not_exists,
            catalog_name: catalog,
            catalog_type,
            catalog_options: options,
        } = stmt;

        let tenant = self.ctx.get_tenant();

        let meta = self
            .try_create_meta_from_options(catalog_type.clone().into(), options)
            .await?;

        Ok(Plan::CreateCatalog(Box::new(CreateCatalogPlan {
            if_not_exists: *if_not_exists,
            tenant,
            catalog: catalog.to_string(),
            meta,
        })))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_drop_catalog(
        &self,
        stmt: &DropCatalogStmt,
    ) -> Result<Plan> {
        let DropCatalogStmt { if_exists, catalog } = stmt;
        let tenant = self.ctx.get_tenant();
        let catalog = normalize_identifier(catalog, &self.name_resolution_ctx).name;
        Ok(Plan::DropCatalog(Box::new(DropCatalogPlan {
            if_exists: *if_exists,
            tenant,
            catalog,
        })))
    }

    async fn try_create_meta_from_options(
        &self,
        catalog_type: CatalogType,
        options: &BTreeMap<String, String>,
    ) -> Result<CatalogMeta> {
        // get catalog options from options
        let catalog_option = match catalog_type {
            // creating default catalog type is not supported
            CatalogType::Default => {
                return Err(ErrorCode::CatalogNotSupported(
                    "Creating default catalog is not allowed!",
                ));
            }
            CatalogType::Hive => {
                return Err(ErrorCode::CatalogNotSupported(
                    "Creating Hive catalog is not supported!",
                ));
            }
            CatalogType::Iceberg => {
                let opt = parse_iceberg_rest_catalog(options.clone())?;
                CatalogOption::Iceberg(opt)
            }
            CatalogType::Paimon => {
                let opt = parse_paimon_catalog(options.clone())?;
                CatalogOption::Paimon(opt)
            }
        };

        Ok(CatalogMeta {
            catalog_option,
            created_on: Utc::now(),
        })
    }
}

fn remove_catalog_opt(options: &mut BTreeMap<String, String>, target: &str) -> Option<String> {
    if let Some(val) = options.remove(target) {
        return Some(val);
    }
    let matched_key = options
        .keys()
        .find(|k| {
            k.trim()
                .trim_matches(['"', '`'])
                .eq_ignore_ascii_case(target)
        })
        .cloned()?;
    options.remove(&matched_key)
}

fn parse_iceberg_rest_catalog(
    mut options: BTreeMap<String, String>,
) -> Result<IcebergCatalogOption> {
    let typ = remove_catalog_opt(&mut options, "type")
        .ok_or_else(|| ErrorCode::InvalidArgument("type for iceberg catalog is not specified"))?
        .to_lowercase();

    let address = remove_catalog_opt(&mut options, "address")
        .or_else(|| remove_catalog_opt(&mut options, "uri"))
        .ok_or_else(|| {
            ErrorCode::InvalidArgument("address for iceberg catalog is not specified")
        })?;

    // only storage catalog don't need warehouse param
    let mut warehouse = String::new();
    if typ != "storage" {
        warehouse = remove_catalog_opt(&mut options, "warehouse").ok_or_else(|| {
            ErrorCode::InvalidArgument("warehouse for iceberg catalog is not specified")
        })?;
        reject_local_warehouse("iceberg", &warehouse, false)?;
    }

    let option = match typ.as_str() {
        "rest" => IcebergCatalogOption::Rest(IcebergRestCatalogOption {
            uri: address,
            warehouse,
            props: HashMap::from_iter(options),
        }),
        "hive" => IcebergCatalogOption::Hms(IcebergHmsCatalogOption {
            address,
            warehouse,
            props: HashMap::from_iter(options),
        }),
        "glue" => IcebergCatalogOption::Glue(IcebergGlueCatalogOption {
            address,
            warehouse,
            props: HashMap::from_iter(options),
        }),
        "storage" => {
            let table_bucket_arn = remove_catalog_opt(&mut options, "table_bucket_arn")
                .ok_or_else(|| {
                    ErrorCode::InvalidArgument(
                        "table_bucket_arn for iceberg catalog is not specified",
                    )
                })?;

            IcebergCatalogOption::Storage(IcebergStorageCatalogOption {
                address,
                table_bucket_arn,
                props: HashMap::from_iter(options),
            })
        }
        v => {
            return Err(ErrorCode::InvalidArgument(format!(
                "iceberg catalog with type {v} is not supported"
            )));
        }
    };

    Ok(option)
}

fn parse_paimon_catalog(mut options: BTreeMap<String, String>) -> Result<PaimonCatalogOption> {
    let metastore = options
        .remove("metastore")
        .unwrap_or_else(|| "filesystem".to_string())
        .to_lowercase();
    if !matches!(metastore.as_str(), "filesystem" | "rest") {
        return Err(ErrorCode::InvalidArgument(format!(
            "paimon catalog metastore {metastore} is not supported"
        )));
    }
    let warehouse = options.remove("warehouse").ok_or_else(|| {
        ErrorCode::InvalidArgument("warehouse for paimon catalog is not specified")
    })?;
    reject_local_warehouse("paimon", &warehouse, metastore == "filesystem")?;
    if metastore == "rest" && !options.contains_key("uri") {
        return Err(ErrorCode::InvalidArgument(
            "uri for paimon rest catalog is not specified",
        ));
    }
    options.insert("metastore".to_string(), metastore);
    options.insert("warehouse".to_string(), warehouse);
    Ok(PaimonCatalogOption {
        options: options.into_iter().collect(),
    })
}

fn reject_local_warehouse(catalog: &str, warehouse: &str, path_only: bool) -> Result<()> {
    let local = warehouse.starts_with('/')
        || warehouse.starts_with("file:")
        || warehouse.starts_with("fs:")
        || (path_only && !warehouse.contains("://"));
    if local {
        return Err(ErrorCode::StorageUnsupported(format!(
            "{catalog} catalog warehouse {warehouse:?} is on the local filesystem, which is not supported; use an object storage location such as s3://bucket/path/"
        )));
    }
    Ok(())
}
