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

use databend_common_ast::ast::UriLocation;
use databend_common_exception::Result;
use databend_common_meta_app::storage::StorageParams;
use databend_common_sql::binder::parse_history_log_uri_location;
use opendal::Scheme;
use opendal::raw::normalize_root;

/// Storage params of the history log stage and tables, as resolved from
/// `log.history.storage`.
#[derive(Debug)]
pub struct HistoryLogStorageParams {
    pub stage: StorageParams,
    pub tables: HashMap<String, StorageParams>,
}

#[derive(Debug)]
pub struct ExternalStorageConnection {
    pub uri: String,
    pub params: BTreeMap<String, String>,
}

impl ExternalStorageConnection {
    pub fn new(params: BTreeMap<String, String>) -> Self {
        Self {
            uri: "".to_string(),
            params,
        }
    }

    pub fn set_value(&mut self, key: String, value: String) {
        if value.is_empty() {
            return;
        }
        self.params.insert(key, value);
    }

    pub fn set_uri(&mut self, typ: String, bucket: String, root: String) {
        let normalized_root = normalize_root(&root);

        self.uri = format!("{}://{}{}", typ, bucket, normalized_root);
    }

    /// Generate CONNECTION clause for CREATE STAGE statement
    pub fn to_connection_string(&self) -> String {
        let mut connection_params = Vec::new();
        for (key, value) in &self.params {
            if !value.is_empty() {
                connection_params.push(format!("{} = '{}'", key.to_uppercase(), value));
            }
        }
        connection_params.join(" ")
    }

    fn stage_uri(&self, stage_name: &str) -> String {
        format!("{}stage/internal/{}/", self.uri, stage_name)
    }

    fn table_uri(&self, table_name: &str) -> String {
        format!("{}{}/", self.uri, table_name)
    }

    pub fn to_create_stage_sql(&self, stage_name: &str) -> String {
        self.create_stage_sql("CREATE STAGE IF NOT EXISTS", stage_name)
    }

    pub fn to_create_or_replace_stage_sql(&self, stage_name: &str) -> String {
        self.create_stage_sql("CREATE OR REPLACE STAGE", stage_name)
    }

    fn create_stage_sql(&self, create: &str, stage_name: &str) -> String {
        let uri = self.stage_uri(stage_name);
        let connection_str = self.to_connection_string();
        format!(
            "{} {} URL='{}' CONNECTION = ({})",
            create, stage_name, uri, connection_str
        )
    }

    /// Resolves the storage params of the stage created by
    /// `to_create_stage_sql` and of the tables created by
    /// `to_create_table_sql`.
    ///
    /// The root location is parsed once, so S3 region detection runs once.
    /// The stage and the tables only differ from it in their root.
    pub async fn resolve_storage_params(
        &self,
        stage_name: &str,
        table_names: impl IntoIterator<Item = String>,
    ) -> Result<HistoryLogStorageParams> {
        let mut location = UriLocation::from_uri(self.uri.clone(), self.params.clone())?;
        let (root, _) = parse_history_log_uri_location(&mut location).await?;
        let sub_dir = |dir: &str| {
            let dir = dir.to_string();
            root.clone()
                .map_root(move |root| normalize_root(&format!("{root}{dir}/")))
        };
        Ok(HistoryLogStorageParams {
            stage: sub_dir(&format!("stage/internal/{stage_name}")),
            tables: table_names
                .into_iter()
                .map(|name| {
                    let params = sub_dir(&name);
                    (name, params)
                })
                .collect(),
        })
    }

    pub fn to_create_table_sql(&self, table_definition: &str, table_name: &str) -> String {
        let connection_str = self.to_connection_string();
        let uri = self.table_uri(table_name);

        // Check if table_definition contains CLUSTER BY clause
        // `CREATE TABLE ... CLUSTER BY () ... URI CONNECTION = (...)` is not valid
        // We expect `CREATE TABLE ... URI CONNECTION = (...) CLUSTER BY ()`
        if let Some(cluster_pos) = table_definition.to_uppercase().find(" CLUSTER BY ") {
            let table_part = table_definition[..cluster_pos].trim();
            let cluster_part = table_definition[cluster_pos..].trim();
            format!(
                "{} '{}' CONNECTION = ({}) {}",
                table_part, uri, connection_str, cluster_part
            )
        } else {
            format!(
                "{} '{}' CONNECTION = ({})",
                table_definition, uri, connection_str
            )
        }
    }
}

pub fn get_external_storage_connection(
    storage_params: &StorageParams,
) -> ExternalStorageConnection {
    let mut info = ExternalStorageConnection::new(BTreeMap::new());
    match storage_params {
        StorageParams::S3(config) => {
            info.set_uri(
                Scheme::S3.to_string(),
                config.bucket.clone(),
                config.root.clone(),
            );

            info.set_value("endpoint_url".to_string(), config.endpoint_url.clone());
            info.set_value("region".to_string(), config.region.clone());
            info.set_value("access_key_id".to_string(), config.access_key_id.clone());
            info.set_value(
                "secret_access_key".to_string(),
                config.secret_access_key.clone(),
            );
            info.set_value("security_token".to_string(), config.security_token.clone());
            info.set_value("master_key".to_string(), config.master_key.clone());
            info.set_value(
                "enable_virtual_host_style".to_string(),
                config.enable_virtual_host_style.to_string(),
            );
            info.set_value("role_arn".to_string(), config.role_arn.clone());
            info.set_value("external_id".to_string(), config.external_id.clone());
        }
        StorageParams::Azblob(config) => {
            info.set_uri(
                Scheme::Azblob.to_string(),
                config.container.clone(),
                config.root.clone(),
            );

            info.set_value("endpoint_url".to_string(), config.endpoint_url.clone());
            info.set_value("account_name".to_string(), config.account_name.clone());
            info.set_value("account_key".to_string(), config.account_key.clone());
        }
        StorageParams::Gcs(config) => {
            info.set_uri(
                Scheme::Gcs.to_string(),
                config.bucket.clone(),
                config.root.clone(),
            );

            info.set_value("endpoint_url".to_string(), config.endpoint_url.clone());
            info.set_value("credential".to_string(), config.credential.clone());
        }
        StorageParams::Oss(config) => {
            info.set_uri(
                Scheme::Oss.to_string(),
                config.bucket.clone(),
                config.root.clone(),
            );

            info.set_value("endpoint_url".to_string(), config.endpoint_url.clone());
            info.set_value(
                "presign_endpoint_url".to_string(),
                config.presign_endpoint_url.clone(),
            );
            info.set_value("access_key_id".to_string(), config.access_key_id.clone());
            info.set_value(
                "access_key_secret".to_string(),
                config.access_key_secret.clone(),
            );
            info.set_value(
                "server_side_encryption".to_string(),
                config.server_side_encryption.to_string(),
            );
            info.set_value(
                "server_side_encryption_key_id".to_string(),
                config.server_side_encryption_key_id.clone(),
            );
        }
        StorageParams::Cos(config) => {
            info.set_uri(
                Scheme::Cos.to_string(),
                config.bucket.clone(),
                config.root.clone(),
            );

            info.set_value("secret_id".to_string(), config.secret_id.clone());
            info.set_value("secret_key".to_string(), config.secret_key.clone());
            info.set_value("endpoint_url".to_string(), config.endpoint_url.clone());
        }
        StorageParams::Obs(config) => {
            info.set_uri(
                Scheme::Obs.to_string(),
                config.bucket.clone(),
                config.root.clone(),
            );

            info.set_value("endpoint_url".to_string(), config.endpoint_url.clone());
            info.set_value("access_key_id".to_string(), config.access_key_id.clone());
            info.set_value(
                "secret_access_key".to_string(),
                config.secret_access_key.clone(),
            );
        }
        StorageParams::Fs(config) => {
            info.uri = format!("fs://{}", normalize_root(&config.root));
        }
        _ => unimplemented!("Not implemented for storage type: {:?}", storage_params),
    }
    info
}

#[cfg(test)]
mod tests {
    use databend_common_base::runtime::CaptureLogSettings;
    use databend_common_base::runtime::ThreadTracker;
    use databend_common_base::runtime::TrackingPayloadExt;
    use databend_common_meta_app::storage::StorageFsConfig;
    use databend_common_meta_app::storage::StorageS3Config;
    use databend_common_storage::HistoryLogStorage;
    use databend_common_users::UserApiProvider;

    use super::*;
    use crate::test_kits::TestFixture;

    #[test]
    fn test_to_create_stage_sql() {
        let mut connection = ExternalStorageConnection::new(BTreeMap::new());
        connection.set_uri(
            "s3".to_string(),
            "test-bucket".to_string(),
            "test".to_string(),
        );
        connection.set_value("access_key_id".to_string(), "test_key".to_string());

        let stage_name = "log_1f93b76af0bd4b1d8e018667865fbc65";
        let result = connection.to_create_stage_sql(stage_name);

        assert_eq!(
            result,
            "CREATE STAGE IF NOT EXISTS log_1f93b76af0bd4b1d8e018667865fbc65 URL='s3://test-bucket/test/stage/internal/log_1f93b76af0bd4b1d8e018667865fbc65/' CONNECTION = (ACCESS_KEY_ID = 'test_key')"
        );
    }

    #[test]
    fn test_to_create_table_sql_with_cluster_by() {
        let mut connection = ExternalStorageConnection::new(BTreeMap::new());
        connection.set_uri(
            "s3".to_string(),
            "test-bucket".to_string(),
            "test".to_string(),
        );
        connection.set_value("access_key_id".to_string(), "test_key".to_string());

        let table_definition = "CREATE TABLE system_history.log_history (timestamp TIMESTAMP, level STRING, message STRING) CLUSTER BY (timestamp, level)";
        let table_name = "log_history";
        let result = connection.to_create_table_sql(table_definition, table_name);

        assert_eq!(
            result,
            "CREATE TABLE system_history.log_history (timestamp TIMESTAMP, level STRING, message STRING) 's3://test-bucket/test/log_history/' CONNECTION = (ACCESS_KEY_ID = 'test_key') CLUSTER BY (timestamp, level)"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_resolved_storage_params_match_created_objects() -> Result<()> {
        let fixture = TestFixture::setup_with_history_log().await?;
        let dir = tempfile::tempdir()?;
        let s3 = |access_key_id: &str, secret_access_key: &str| {
            StorageParams::S3(StorageS3Config {
                endpoint_url: "https://127.0.0.1:9900".to_string(),
                region: "us-east-1".to_string(),
                bucket: "history".to_string(),
                root: "/logs/".to_string(),
                access_key_id: access_key_id.to_string(),
                secret_access_key: secret_access_key.to_string(),
                ..Default::default()
            })
        };
        let cases = [
            ("s3_static_keys", s3("access_key_id", "secret_access_key")),
            // Deployments relying on the ambient credential chain.
            ("s3_credential_chain", s3("", "")),
            (
                "fs",
                StorageParams::Fs(StorageFsConfig {
                    root: format!("{}/", dir.path().display()),
                }),
            ),
            (
                "fs_root",
                StorageParams::Fs(StorageFsConfig {
                    root: "/".to_string(),
                }),
            ),
        ];

        let expected_storage = HistoryLogStorage::init();
        for (stage_name, history_storage) in cases {
            let connection = get_external_storage_connection(&history_storage);
            let table_names = ["log_history".to_string(), "query_history".to_string()];
            let expected = connection
                .resolve_storage_params(stage_name, table_names.clone())
                .await?;

            // Derived from the root location, the same as parsing the full
            // location of each object.
            let parse = |uri: String| async {
                let mut location = UriLocation::from_uri(uri, connection.params.clone())?;
                parse_history_log_uri_location(&mut location)
                    .await
                    .map(|(params, _)| params)
            };
            assert_eq!(
                expected.stage,
                parse(connection.stage_uri(stage_name)).await?,
                "{stage_name}"
            );
            for name in &table_names {
                assert_eq!(
                    expected.tables[name],
                    parse(connection.table_uri(name)).await?,
                    "{stage_name}: {name}"
                );
            }

            if stage_name == "fs_root" {
                continue;
            }
            expected_storage.set_stage(stage_name.to_string(), expected.stage);
            let mut payload = ThreadTracker::new_tracking_payload();
            payload.capture_log_settings = Some(CaptureLogSettings::capture_off());
            payload
                .tracking(fixture.execute_command(&connection.to_create_stage_sql(stage_name)))
                .await?;

            let stage = UserApiProvider::instance()
                .get_stage(&fixture.default_tenant(), stage_name)
                .await?;
            assert!(
                expected_storage.matches_stage(&stage),
                "{stage_name}: {stage:?}"
            );
        }
        Ok(())
    }
}
