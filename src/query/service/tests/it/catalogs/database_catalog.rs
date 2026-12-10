// Copyright 2022 Datafuse Labs.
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

use std::sync::Arc;

use chrono::Utc;
use databend_common_exception::ErrorCode;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::schema::CreateDatabaseReq;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::DatabaseMeta;
use databend_common_meta_app::schema::DropDatabaseReq;
use databend_common_meta_app::schema::DropTableByIdReq;
use databend_common_meta_app::schema::RenameDatabaseReq;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::TableNameIdent;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_query::catalogs::Catalog;

use crate::tests::create_catalog;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_catalogs_get_database() -> anyhow::Result<()> {
    let tenant_name = "test";
    let tenant = Tenant::new_literal(tenant_name);
    let catalog = create_catalog().await?;

    // get system database
    let database = catalog.get_database(&tenant, "system").await?;
    assert_eq!(database.name(), "system");

    let db_list = catalog.list_databases(&tenant).await?;
    assert_eq!(db_list.len(), 3);

    // get default database
    let db_2 = catalog.get_database(&tenant, "default").await?;
    assert_eq!(db_2.name(), "default");

    // get non-exist database
    let db_3 = catalog.get_database(&tenant, "test").await;
    assert!(db_3.is_err());

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_catalogs_database() -> anyhow::Result<()> {
    let tenant_name = "admin";
    let tenant = Tenant::new_literal(tenant_name);
    let catalog = create_catalog().await?;

    let db_list = catalog.list_databases(&tenant).await?;
    let db_count = db_list.len();

    // Create.
    {
        let req = CreateDatabaseReq {
            override_existing: false,
            catalog_name: None,
            name_ident: DatabaseNameIdent::new(&tenant, "db1"),
            meta: DatabaseMeta {
                engine: "".to_string(),
                ..Default::default()
            },
        };
        let res = catalog.create_database(req.clone()).await;
        assert!(res.is_ok());

        let db_list_1 = catalog.list_databases(&tenant).await?;
        assert_eq!(db_list_1.len(), db_count + 1);
    }

    // Rename.
    {
        let req = RenameDatabaseReq {
            if_exists: false,
            name_ident: DatabaseNameIdent::new(&tenant, "db1"),
            new_db_name: "db2".to_string(),
        };
        let res = catalog.rename_database(req.clone()).await;
        assert!(res.is_ok());

        let db_list_1 = catalog.list_databases(&tenant).await?;
        assert_eq!(db_list_1.len(), db_count + 1);
    }

    // Drop old db.
    {
        let req = DropDatabaseReq {
            if_exists: false,
            name_ident: DatabaseNameIdent::new(&tenant, "db1"),
        };
        let res = catalog.drop_database(req.clone()).await;
        assert!(res.is_err());
    }

    // Drop renamed db.
    {
        let req = DropDatabaseReq {
            if_exists: false,
            name_ident: DatabaseNameIdent::new(&tenant, "db2"),
        };
        let res = catalog.drop_database(req.clone()).await;
        assert!(res.is_ok());

        let db_list_drop = catalog.list_databases(&tenant).await?;
        assert_eq!(db_list_drop.len(), db_count);
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_catalogs_table() -> anyhow::Result<()> {
    let tenant_name = "test";
    let tenant = Tenant::new_literal(tenant_name);
    let catalog = create_catalog().await?;

    // Check system/default.
    {
        let table_list = catalog.list_tables(&tenant, "system").await?;
        assert!(!table_list.is_empty());

        let table_list_1 = catalog.list_tables(&tenant, "default").await?;
        assert!(table_list_1.is_empty());
    }

    // Create.
    {
        // Table schema with metadata(due to serde issue).
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "number",
            TableDataType::Number(NumberDataType::UInt64),
        )]));

        let options = maplit::btreemap! {"opt‐1".into() => "val-1".into()};
        let created_on = Utc::now();

        let req = CreateTableReq {
            create_option: CreateOption::Create,
            catalog_name: None,
            name_ident: TableNameIdent {
                tenant: tenant.clone(),
                db_name: "default".to_string(),
                table_name: "test_table".to_string(),
            },
            table_meta: TableMeta {
                schema: schema.clone(),
                engine: "MEMORY".to_string(),
                options: options.clone(),
                created_on,
                ..TableMeta::default()
            },
            source_table_option: None,
            as_dropped: false,
            clone: None,
            materialized_view: None,
            table_properties: None,
            table_partition: None,
        };
        let res = catalog.create_table(req.clone()).await;
        assert!(res.is_ok());

        // list tables
        let table_list_3 = catalog.list_tables(&tenant, "default").await?;
        assert_eq!(table_list_3.len(), 1);
        let table = catalog.get_table(&tenant, "default", "test_table").await?;
        assert_eq!(table.name(), "test_table");
        let table = catalog.get_table_by_info(table.get_table_info())?;
        assert_eq!(table.name(), "test_table");
    }

    // Drop.
    {
        let tbl = catalog.get_table(&tenant, "default", "test_table").await?;
        let db = catalog.get_database(&tenant, "default").await?;
        let res = catalog
            .drop_table_by_id(DropTableByIdReq {
                if_exists: false,
                tenant: tenant.clone(),
                table_name: "test_table".to_string(),
                tb_id: tbl.get_table_info().ident.table_id,
                db_id: db.get_db_info().database_id.db_id,
                db_name: db.name().to_string(),
                engine: tbl.engine().to_string(),
                temp_prefix: "".to_string(),
            })
            .await;
        assert!(res.is_ok());
        let table_list_4 = catalog.list_tables(&tenant, "default").await?;
        assert!(table_list_4.is_empty());
    }

    Ok(())
}

/// A table read from a mutable database comes with the id `get_database` returns for it; one of
/// an immutable (system) database does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_catalogs_get_table_with_db_id() -> anyhow::Result<()> {
    let tenant = Tenant::new_literal("test");
    let catalog = create_catalog().await?;

    let req = CreateTableReq {
        create_option: CreateOption::Create,
        catalog_name: None,
        name_ident: TableNameIdent {
            tenant: tenant.clone(),
            db_name: "default".to_string(),
            table_name: "t_with_db_id".to_string(),
        },
        table_meta: TableMeta {
            schema: Arc::new(TableSchema::new(vec![TableField::new(
                "number",
                TableDataType::Number(NumberDataType::UInt64),
            )])),
            engine: "MEMORY".to_string(),
            created_on: Utc::now(),
            ..TableMeta::default()
        },
        source_table_option: None,
        as_dropped: false,
        clone: None,
        materialized_view: None,
        table_properties: None,
        table_partition: None,
    };
    catalog.create_table(req).await?;

    let (table, db_id) = catalog
        .get_table_with_db_id(&tenant, "default", "t_with_db_id")
        .await?;
    let db = catalog.get_database(&tenant, "default").await?;
    assert_eq!(table.name(), "t_with_db_id");
    assert_eq!(db_id, Some(db.get_db_info().database_id.db_id));

    let (table, db_id) = catalog
        .get_table_with_db_id(&tenant, "system", "databases")
        .await?;
    assert_eq!(table.name(), "databases");
    assert_eq!(db_id, None);

    let missing = catalog
        .get_table_with_db_id(&tenant, "default", "no_such_table")
        .await;
    assert!(missing.is_err());
    Ok(())
}

/// A name read again resolves to the current table after the table or its database changes: the
/// ids it resolved to before are only a hint.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_catalogs_get_table_after_replace() -> anyhow::Result<()> {
    let tenant = Tenant::new_literal("test");
    let catalog = create_catalog().await?;
    catalog
        .create_database(CreateDatabaseReq {
            override_existing: false,
            catalog_name: None,
            name_ident: DatabaseNameIdent::new(&tenant, "db_hint"),
            meta: DatabaseMeta::default(),
        })
        .await?;
    let create_table = async || {
        catalog
            .create_table(CreateTableReq {
                create_option: CreateOption::Create,
                catalog_name: None,
                name_ident: TableNameIdent::new(&tenant, "db_hint", "t"),
                table_meta: TableMeta {
                    schema: Arc::new(TableSchema::new(vec![TableField::new(
                        "number",
                        TableDataType::Number(NumberDataType::UInt64),
                    )])),
                    engine: "MEMORY".to_string(),
                    created_on: Utc::now(),
                    ..TableMeta::default()
                },
                source_table_option: None,
                as_dropped: false,
                clone: None,
                materialized_view: None,
                table_properties: None,
                table_partition: None,
            })
            .await
            .map(|reply| reply.table_id)
    };
    let table_id = async |db_name: &str| {
        catalog
            .get_table(&tenant, db_name, "t")
            .await
            .map(|table| table.get_id())
    };

    let first = create_table().await?;
    assert_eq!(table_id("db_hint").await?, first);
    assert_eq!(table_id("db_hint").await?, first);

    let (table, db_id) = catalog
        .get_table_with_db_id(&tenant, "db_hint", "t")
        .await?;
    catalog
        .drop_table_by_id(DropTableByIdReq {
            if_exists: false,
            tenant: tenant.clone(),
            table_name: "t".to_string(),
            tb_id: first,
            db_id: db_id.unwrap(),
            db_name: "db_hint".to_string(),
            engine: table.engine().to_string(),
            temp_prefix: "".to_string(),
        })
        .await?;
    let err = table_id("db_hint").await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::UNKNOWN_TABLE);

    let second = create_table().await?;
    assert_ne!(second, first);
    assert_eq!(table_id("db_hint").await?, second);

    catalog
        .rename_database(RenameDatabaseReq {
            if_exists: false,
            name_ident: DatabaseNameIdent::new(&tenant, "db_hint"),
            new_db_name: "db_hint_renamed".to_string(),
        })
        .await?;
    let err = table_id("db_hint").await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::UNKNOWN_DATABASE);
    assert_eq!(table_id("db_hint_renamed").await?, second);
    Ok(())
}
