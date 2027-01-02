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

//! AWS Glue and AWS S3 Tables atomic metadata CAS commits and Glue v2/v3 table creation.

use std::collections::HashMap;
use std::sync::Arc;

use aws_config::BehaviorVersion;
use aws_config::Region;
use aws_config::SdkConfig;
use aws_sdk_glue::config::Credentials;
use aws_sdk_glue::config::SharedHttpClient;
use aws_sdk_glue::types::Column as GlueColumn;
use aws_sdk_glue::types::StorageDescriptor;
use aws_sdk_glue::types::TableInput;
use aws_smithy_http_client::Builder as SmithyClientBuilder;
use aws_smithy_http_client::ConnectorBuilder;
use aws_smithy_http_client::proxy::ProxyConfig;
use aws_smithy_http_client::tls::Provider;
use aws_smithy_http_client::tls::rustls_provider::CryptoMode;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_meta_app::schema::IcebergCatalogOption;
use databend_common_meta_app::schema::IcebergGlueCatalogOption;
use databend_common_storage::StorageSecurityRegistry;
use iceberg::MetadataLocation;
use iceberg::NamespaceIdent;
use iceberg::TableCreation;
use iceberg::TableIdent;
use iceberg::TableRequirement;
use iceberg::TableUpdate;
use iceberg::io::FileIO;
use iceberg::spec::PrimitiveType;
use iceberg::spec::TableMetadata;
use iceberg::spec::TableMetadataBuilder;
use iceberg::spec::Type as IcebergType;

use super::builder::catalog_props;
use super::builder::ensure_secure_catalog_option;
use super::builder::glue_file_io_props;
use super::commit_client::apply_table_updates;

fn ring_https_client() -> SharedHttpClient {
    SmithyClientBuilder::new().build_with_connector_fn(|settings, runtime_components| {
        let mut conn_builder =
            ConnectorBuilder::default().tls_provider(Provider::Rustls(CryptoMode::Ring));
        conn_builder.set_connector_settings(settings.cloned());
        if let Some(components) = runtime_components {
            conn_builder.set_sleep_impl(components.sleep_impl());
        }
        conn_builder.set_proxy_config(Some(ProxyConfig::from_env()));
        conn_builder.build()
    })
}

async fn create_aws_sdk_config(props: &HashMap<String, String>, endpoint_uri: &str) -> SdkConfig {
    let mut config =
        aws_config::defaults(BehaviorVersion::latest()).http_client(ring_https_client());
    if !endpoint_uri.trim().is_empty() {
        config = config.endpoint_url(endpoint_uri);
    }
    if let (Some(ak), Some(sk)) = (
        props.get("aws_access_key_id"),
        props.get("aws_secret_access_key"),
    ) {
        let token = props.get("aws_session_token").cloned();
        config = config.credentials_provider(Credentials::new(ak, sk, token, None, "properties"));
    }
    if let Some(profile) = props.get("profile_name") {
        config = config.profile_name(profile);
    }
    if let Some(region) = props
        .get("region_name")
        .or_else(|| props.get("aws_region"))
        .or_else(|| props.get("s3.region"))
    {
        config = config.region(Region::new(region.clone()));
    }
    config.load().await
}

pub(super) async fn commit_glue_table(
    table: &iceberg::table::Table,
    endpoint_uri: &str,
    props: &HashMap<String, String>,
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
) -> Result<iceberg::table::Table> {
    let sdk_cfg = create_aws_sdk_config(props, endpoint_uri).await;
    let client = aws_sdk_glue::Client::new(&sdk_cfg);
    let db_name = table.identifier().namespace().to_url_string();
    let tbl_name = table.identifier().name();
    let catalog_id = props.get("catalog_id").cloned();

    let mut get_req = client.get_table().database_name(&db_name).name(tbl_name);
    if let Some(cid) = &catalog_id {
        get_req = get_req.catalog_id(cid);
    }
    let get_out = get_req
        .send()
        .await
        .map_err(|e| ErrorCode::Internal(format!("Glue get_table failed: {e:?}")))?;
    let glue_tbl = get_out.table().ok_or_else(|| {
        ErrorCode::UnknownTable(format!("Glue table '{db_name}.{tbl_name}' missing"))
    })?;
    let version_id = require_glue_version_id(&db_name, tbl_name, glue_tbl.version_id())?;
    let prev_loc = glue_tbl
        .parameters()
        .and_then(|p| p.get("metadata_location"))
        .cloned()
        .ok_or_else(|| ErrorCode::Internal("Glue table missing metadata_location".to_string()))?;
    if table.metadata_location() != Some(prev_loc.as_str()) {
        return Err(ErrorCode::Internal(format!(
            "Glue table '{db_name}.{tbl_name}' changed concurrently (expected {prev_loc}, bound {:?})",
            table.metadata_location()
        )));
    }

    let staged = apply_table_updates(table, &requirements, updates)?;
    let glue_cols = build_glue_columns(staged.metadata())?;
    let new_loc = staged
        .metadata_location()
        .ok_or_else(|| ErrorCode::Internal("Staged Glue table missing metadata_location"))?;
    staged
        .metadata()
        .write_to(staged.file_io(), new_loc)
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to write Glue metadata JSON: {e:?}")))?;

    let mut params = glue_tbl.parameters().cloned().unwrap_or_default();
    params.insert("table_type".to_string(), "ICEBERG".to_string());
    params.insert("metadata_location".to_string(), new_loc.to_string());
    params.insert("previous_metadata_location".to_string(), prev_loc);

    let mut sd = glue_tbl.storage_descriptor().cloned().unwrap_or_else(|| {
        StorageDescriptor::builder()
            .location(staged.metadata().location().to_string())
            .build()
    });
    sd.columns = Some(glue_cols);
    let mut input_builder = TableInput::builder()
        .name(tbl_name)
        .set_parameters(Some(params))
        .storage_descriptor(sd)
        .table_type(glue_tbl.table_type().unwrap_or("EXTERNAL_TABLE"));
    if let Some(desc) = glue_tbl.description() {
        input_builder = input_builder.description(desc);
    }
    let table_input = input_builder
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build Glue TableInput: {e:?}")))?;

    let mut upd_req = client
        .update_table()
        .database_name(&db_name)
        .set_skip_archive(Some(true))
        .version_id(version_id)
        .table_input(table_input);
    if let Some(cid) = &catalog_id {
        upd_req = upd_req.catalog_id(cid);
    }
    upd_req
        .send()
        .await
        .map_err(|e| ErrorCode::Internal(format!("Glue update_table commit failed: {e:?}")))?;
    Ok(staged)
}

pub(super) async fn commit_s3tables_table(
    table: &iceberg::table::Table,
    endpoint_uri: &str,
    table_bucket_arn: &str,
    props: &HashMap<String, String>,
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
) -> Result<iceberg::table::Table> {
    let sdk_cfg = create_aws_sdk_config(props, endpoint_uri).await;
    let client = aws_sdk_s3tables::Client::new(&sdk_cfg);
    let ns = table.identifier().namespace().to_url_string();
    let tbl_name = table.identifier().name();

    let get_out = client
        .get_table()
        .table_bucket_arn(table_bucket_arn)
        .namespace(&ns)
        .name(tbl_name)
        .send()
        .await
        .map_err(|e| ErrorCode::Internal(format!("S3Tables get_table failed: {e:?}")))?;
    if get_out.metadata_location() != table.metadata_location() {
        return Err(ErrorCode::Internal(format!(
            "S3Tables table '{ns}.{tbl_name}' changed concurrently"
        )));
    }

    let staged = apply_table_updates(table, &requirements, updates)?;
    let new_loc = staged
        .metadata_location()
        .ok_or_else(|| ErrorCode::Internal("Staged S3Tables table missing metadata_location"))?;
    staged
        .metadata()
        .write_to(staged.file_io(), new_loc)
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to write S3Tables metadata: {e:?}")))?;

    client
        .update_table_metadata_location()
        .table_bucket_arn(table_bucket_arn)
        .namespace(&ns)
        .name(tbl_name)
        .version_token(get_out.version_token())
        .metadata_location(new_loc)
        .send()
        .await
        .map_err(|e| ErrorCode::Internal(format!("S3Tables commit failed: {e:?}")))?;
    Ok(staged)
}

fn require_glue_version_id(
    db_name: &str,
    tbl_name: &str,
    version_id: Option<&str>,
) -> Result<String> {
    version_id
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            ErrorCode::Internal(format!(
                "Glue table '{db_name}.{tbl_name}' missing VersionId required for atomic CAS commit"
            ))
        })
}

fn build_glue_columns(metadata: &TableMetadata) -> Result<Vec<GlueColumn>> {
    let fields = metadata.current_schema().as_struct().fields();
    let mut glue_cols = Vec::with_capacity(fields.len());
    for field in fields {
        let col_params = HashMap::from([
            ("iceberg.field.id".to_string(), field.id.to_string()),
            (
                "iceberg.field.optional".to_string(),
                (!field.required).to_string(),
            ),
            ("iceberg.field.current".to_string(), "true".to_string()),
        ]);
        let mut col_builder = GlueColumn::builder()
            .name(&field.name)
            .r#type(iceberg_type_to_glue_hive_type(&field.field_type))
            .set_parameters(Some(col_params));
        if let Some(doc) = &field.doc {
            col_builder = col_builder.comment(doc);
        }
        glue_cols.push(
            col_builder
                .build()
                .map_err(|e| ErrorCode::Internal(format!("Invalid Glue column: {e:?}")))?,
        );
    }
    Ok(glue_cols)
}

fn iceberg_type_to_glue_hive_type(ty: &IcebergType) -> String {
    match ty {
        IcebergType::Primitive(prim) => match prim {
            PrimitiveType::Boolean => "boolean".to_string(),
            PrimitiveType::Int => "int".to_string(),
            PrimitiveType::Long => "bigint".to_string(),
            PrimitiveType::Float => "float".to_string(),
            PrimitiveType::Double => "double".to_string(),
            PrimitiveType::Date => "date".to_string(),
            PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestamptzNs => "timestamp".to_string(),
            PrimitiveType::TimestampNs => "timestamp_ns".to_string(),
            PrimitiveType::Time
            | PrimitiveType::String
            | PrimitiveType::Uuid
            | PrimitiveType::Variant => "string".to_string(),
            PrimitiveType::Binary | PrimitiveType::Fixed(_) => "binary".to_string(),
            PrimitiveType::Decimal { precision, scale } => {
                format!("decimal({precision},{scale})")
            }
        },
        IcebergType::Struct(st) => {
            let inner: Vec<String> = st
                .fields()
                .iter()
                .map(|f| {
                    format!(
                        "{}:{}",
                        f.name,
                        iceberg_type_to_glue_hive_type(&f.field_type)
                    )
                })
                .collect();
            format!("struct<{}>", inner.join(", "))
        }
        IcebergType::List(list) => {
            format!(
                "array<{}>",
                iceberg_type_to_glue_hive_type(&list.element_field.field_type)
            )
        }
        IcebergType::Map(map) => {
            format!(
                "map<{},{}>",
                iceberg_type_to_glue_hive_type(&map.key_field.field_type),
                iceberg_type_to_glue_hive_type(&map.value_field.field_type)
            )
        }
    }
}

/// Prepares a staged AWS Glue Iceberg `Table` (`TableMetadata`, `metadata_location`, and `FileIO`)
/// without writing `metadata.json` or calling Glue `create_table` yet.
pub(crate) async fn prepare_glue_table_creation(
    catalog: &dyn iceberg::Catalog,
    info: &CatalogInfo,
    glue: &IcebergGlueCatalogOption,
    namespace: &NamespaceIdent,
    mut creation: TableCreation,
) -> Result<(iceberg::table::Table, HashMap<String, String>)> {
    let opt = IcebergCatalogOption::Glue(glue.clone());
    let allow_insecure = StorageSecurityRegistry::allow_insecure();
    ensure_secure_catalog_option(&opt, allow_insecure).map_err(|err| {
        ErrorCode::StorageInsecure(format!(
            "iceberg catalog `{}`: {}",
            info.name_ident.catalog_name,
            err.message()
        ))
    })?;
    let props = catalog_props(&opt, allow_insecure)?;

    let db_name = namespace.to_url_string();
    let table_name = creation.name.clone();
    let location = match &creation.location {
        Some(loc) => loc.clone(),
        None => {
            let ns = catalog.get_namespace(namespace).await.map_err(|e| {
                ErrorCode::UnknownDatabase(format!("Glue database '{db_name}' not found: {e:?}"))
            })?;
            let loc = match ns.properties().get("location") {
                Some(ns_loc) => format!("{}/{table_name}", ns_loc.trim_end_matches('/')),
                None => format!(
                    "{}/{db_name}.db/{table_name}",
                    glue.warehouse.trim_end_matches('/')
                ),
            };
            creation.location = Some(loc.clone());
            loc
        }
    };

    let metadata = TableMetadataBuilder::from_table_creation(creation)
        .map_err(|e| ErrorCode::Internal(format!("Invalid Iceberg table metadata: {e:?}")))?
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build Iceberg metadata: {e:?}")))?
        .metadata;
    let metadata_location = MetadataLocation::new_with_table_location(location).to_string();

    let file_io = FileIO::from_path(&glue.warehouse)
        .map_err(|e| ErrorCode::BadArguments(format!("Invalid Glue warehouse URI: {e:?}")))?
        .with_props(glue_file_io_props(&glue.address, &props))
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build Glue FileIO: {e:?}")))?;

    let ident = TableIdent::new(NamespaceIdent::new(db_name), table_name);
    let staged = iceberg::table::Table::builder()
        .identifier(ident)
        .metadata(Arc::new(metadata))
        .metadata_location(metadata_location)
        .file_io(file_io)
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build staged Glue table: {e:?}")))?;
    Ok((staged, props))
}

/// Writes `staged`'s metadata JSON to object storage and registers the table in AWS Glue.
pub(crate) async fn publish_glue_created_table(
    catalog: &dyn iceberg::Catalog,
    glue: &IcebergGlueCatalogOption,
    props: &HashMap<String, String>,
    staged: &iceberg::table::Table,
) -> Result<iceberg::table::Table> {
    let metadata = staged.metadata();
    let metadata_location = staged
        .metadata_location()
        .ok_or_else(|| ErrorCode::Internal("Staged Glue table missing metadata_location"))?
        .to_string();
    metadata
        .write_to(staged.file_io(), &metadata_location)
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to write Glue metadata JSON: {e:?}")))?;

    let glue_cols = build_glue_columns(metadata)?;
    let mut params = metadata.properties().clone();
    let description = params.remove("comment");
    params.insert("table_type".to_string(), "ICEBERG".to_string());
    params.insert("metadata_location".to_string(), metadata_location);

    let sd = StorageDescriptor::builder()
        .location(metadata.location().to_string())
        .set_columns(Some(glue_cols))
        .build();
    let db_name = staged.identifier().namespace().to_url_string();
    let table_name = staged.identifier().name();
    let mut table_input_builder = TableInput::builder()
        .name(table_name)
        .table_type("EXTERNAL_TABLE")
        .storage_descriptor(sd)
        .set_parameters(Some(params));
    if let Some(desc) = description {
        table_input_builder = table_input_builder.description(desc);
    }
    let table_input = table_input_builder
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build Glue TableInput: {e:?}")))?;

    let sdk_cfg = create_aws_sdk_config(props, &glue.address).await;
    let client = aws_sdk_glue::Client::new(&sdk_cfg);
    let mut create_req = client
        .create_table()
        .database_name(&db_name)
        .table_input(table_input);
    if let Some(cid) = props.get("catalog_id") {
        create_req = create_req.catalog_id(cid);
    }
    create_req
        .send()
        .await
        .map_err(|e| ErrorCode::Internal(format!("Glue create_table failed: {e:?}")))?;

    catalog
        .load_table(staged.identifier())
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to load created Glue table: {e:?}")))
}

/// Creates an Iceberg v2/v3 table in AWS Glue Catalog (supporting `PrimitiveType::Variant` and
/// `Timestamptz` / `TimestamptzNs`, which `iceberg-catalog-glue` 0.8 rejects during Hive
/// `StorageDescriptor` column synthesis).
pub(super) async fn create_glue_table(
    catalog: &dyn iceberg::Catalog,
    info: &CatalogInfo,
    glue: &IcebergGlueCatalogOption,
    namespace: &NamespaceIdent,
    creation: TableCreation,
) -> Result<iceberg::table::Table> {
    let (staged, props) =
        prepare_glue_table_creation(catalog, info, glue, namespace, creation).await?;
    publish_glue_created_table(catalog, glue, &props, &staged).await
}

#[cfg(test)]
mod tests {
    use iceberg::spec::FormatVersion;
    use iceberg::spec::NestedField;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::Schema;
    use iceberg::spec::SortOrder;

    use super::*;

    #[test]
    fn test_require_glue_version_id_fails_closed_when_missing_or_blank() {
        assert!(require_glue_version_id("db", "tbl", None).is_err());
        assert!(require_glue_version_id("db", "tbl", Some("")).is_err());
        assert!(require_glue_version_id("db", "tbl", Some("   ")).is_err());
        assert_eq!(
            require_glue_version_id("db", "tbl", Some("42")).unwrap(),
            "42"
        );
    }

    #[test]
    fn test_build_glue_columns_tracks_evolved_iceberg_schema() {
        let schema_v0 = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", IcebergType::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "old_tag", IcebergType::Primitive(PrimitiveType::String))
                    .into(),
                NestedField::optional(3, "doc", IcebergType::Primitive(PrimitiveType::Variant))
                    .into(),
            ])
            .build()
            .unwrap();
        // Evolve: widen `id` Int -> Long, drop `old_tag`, rename `doc` -> `payload`, add `ts_ns`.
        let schema_v1 = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "id", IcebergType::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(3, "payload", IcebergType::Primitive(PrimitiveType::Variant))
                    .with_doc("event payload")
                    .into(),
                NestedField::optional(
                    4,
                    "ts_ns",
                    IcebergType::Primitive(PrimitiveType::TimestamptzNs),
                )
                .into(),
            ])
            .build()
            .unwrap();

        let metadata = TableMetadataBuilder::new(
            schema_v0,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "s3://b/wh/t".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .add_schema(schema_v1)
        .unwrap()
        .set_current_schema(-1)
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let cols = build_glue_columns(&metadata).unwrap();
        type GlueColSummary<'a> = (
            &'a str,
            Option<&'a str>,
            Option<&'a str>,
            Option<&'a str>,
            Option<&'a str>,
        );
        let summary: Vec<GlueColSummary<'_>> = cols
            .iter()
            .map(|c| {
                let p = c.parameters();
                (
                    c.name(),
                    c.r#type(),
                    p.and_then(|m| m.get("iceberg.field.id"))
                        .map(String::as_str),
                    p.and_then(|m| m.get("iceberg.field.optional"))
                        .map(String::as_str),
                    c.comment(),
                )
            })
            .collect();
        assert_eq!(summary, vec![
            ("id", Some("bigint"), Some("1"), Some("false"), None),
            (
                "payload",
                Some("string"),
                Some("3"),
                Some("true"),
                Some("event payload")
            ),
            ("ts_ns", Some("timestamp"), Some("4"), Some("true"), None),
        ]);
    }
}
