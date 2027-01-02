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
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use anyhow::anyhow;
use async_trait::async_trait;
use chrono::DateTime;
use chrono::Utc;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use iceberg::TableIdent;
use iceberg::io::AwsCredential;
use iceberg::io::AwsCredentialLoad;
use iceberg::io::CustomAwsCredentialLoader;
use iceberg::io::FileIOBuilder;
use reqwest::Client;
use tokio::sync::Mutex;

use crate::io::IcebergFileIO;
use crate::io::IcebergPropsExpiry;
use crate::io::IcebergPropsRefresher;

const CREDENTIAL_REFRESH_MARGIN: Duration = Duration::from_secs(300);
const CREDENTIAL_REFRESH_RETRY_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct VendedExpiry {
    refresh_at: Instant,
    expires_at: Instant,
}

impl VendedExpiry {
    fn from_props(
        props: &HashMap<String, String>,
        now_system: SystemTime,
        now_instant: Instant,
    ) -> Option<Self> {
        let expires_raw = expiry_property(props)?;
        let expires_at_ms = expires_raw.parse::<u64>().ok()?;
        let expires_at_system = UNIX_EPOCH.checked_add(Duration::from_millis(expires_at_ms))?;
        let remaining = expires_at_system
            .duration_since(now_system)
            .unwrap_or_default();
        let margin = CREDENTIAL_REFRESH_MARGIN.min(remaining / 10);

        Some(Self {
            refresh_at: now_instant.checked_add(remaining.saturating_sub(margin))?,
            expires_at: now_instant.checked_add(remaining)?,
        })
    }
}

#[derive(Clone)]
struct VendedAwsCredential {
    credential: AwsCredential,
    expiry: VendedExpiry,
}

impl VendedAwsCredential {
    fn from_table(table: &iceberg::table::Table) -> Option<Self> {
        let (_, props, _) = table.file_io().clone().into_builder().into_parts();
        Self::from_props(&props, SystemTime::now(), Instant::now())
    }

    fn from_props(
        props: &HashMap<String, String>,
        now_system: SystemTime,
        now_instant: Instant,
    ) -> Option<Self> {
        let expiry = VendedExpiry::from_props(props, now_system, now_instant)?;
        let expires_at_ms = property(props, "expires-at-ms")
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(DateTime::<Utc>::from_timestamp_millis);

        Some(Self {
            credential: AwsCredential {
                access_key_id: props.get("s3.access-key-id")?.clone(),
                secret_access_key: props.get("s3.secret-access-key")?.clone(),
                session_token: props.get("s3.session-token").cloned(),
                expires_in: expires_at_ms,
            },
            expiry,
        })
    }
}

fn has_vended_gcs_credential(props: &HashMap<String, String>) -> bool {
    (props.contains_key("gcs.oauth2.token") || props.contains_key("gcs.token"))
        && expiry_property(props).is_some()
}

fn has_vended_azure_credential(props: &HashMap<String, String>) -> bool {
    let has_sas = props.iter().any(|(k, v)| {
        !v.is_empty()
            && (k == "adls.sas-token"
                || k == "azure.sas-token"
                || k.starts_with("adls.sas-token.")
                || k.starts_with("azure.sas-token."))
    });
    has_sas && expiry_property(props).is_some()
}

fn expiry_property(props: &HashMap<String, String>) -> Option<&str> {
    property(props, "expires-at-ms")
        .or_else(|| property(props, "oauth2.token-expires-at"))
        .or_else(|| property(props, "expiration-time"))
        .or_else(|| {
            props
                .iter()
                .find(|(key, val)| {
                    !val.is_empty()
                        && (key.starts_with("adls.sas-token-expires-at-ms.")
                            || key.starts_with("azure.sas-token-expires-at-ms."))
                })
                .map(|(_, value)| value.as_str())
        })
}

fn property<'a>(props: &'a HashMap<String, String>, suffix: &str) -> Option<&'a str> {
    props
        .get(suffix)
        .or_else(|| {
            props
                .iter()
                .find(|(key, _)| key.ends_with(suffix))
                .map(|(_, value)| value)
        })
        .map(String::as_str)
}

#[async_trait]
trait VendedCredentialProvider: Send + Sync {
    async fn load_aws(&self) -> anyhow::Result<VendedAwsCredential>;
    async fn load_props(
        &self,
    ) -> anyhow::Result<(HashMap<String, String>, Option<IcebergPropsExpiry>)>;
}

struct CatalogCredentialProvider {
    catalog: Arc<dyn iceberg::Catalog>,
    table_ident: TableIdent,
}

#[async_trait]
impl VendedCredentialProvider for CatalogCredentialProvider {
    async fn load_aws(&self) -> anyhow::Result<VendedAwsCredential> {
        let table = self
            .catalog
            .load_table(&self.table_ident)
            .await
            .map_err(|error| anyhow!("failed to refresh Iceberg table credentials: {error:?}"))?;
        VendedAwsCredential::from_table(&table).ok_or_else(|| {
            anyhow!("Iceberg load_table response did not contain vended AWS credentials")
        })
    }

    async fn load_props(
        &self,
    ) -> anyhow::Result<(HashMap<String, String>, Option<IcebergPropsExpiry>)> {
        let table = self
            .catalog
            .load_table(&self.table_ident)
            .await
            .map_err(|error| anyhow!("failed to refresh Iceberg table credentials: {error:?}"))?;
        let (_, props, _) = table.file_io().clone().into_builder().into_parts();
        let expiry = VendedExpiry::from_props(&props, SystemTime::now(), Instant::now()).map(|e| {
            IcebergPropsExpiry {
                refresh_at: e.refresh_at,
                expires_at: e.expires_at,
            }
        });
        Ok((props, expiry))
    }
}

struct CatalogFileIORefresher {
    provider: Arc<dyn VendedCredentialProvider>,
}

#[async_trait]
impl IcebergPropsRefresher for CatalogFileIORefresher {
    async fn refresh_props(
        &self,
    ) -> std::io::Result<(HashMap<String, String>, Option<IcebergPropsExpiry>)> {
        self.provider
            .load_props()
            .await
            .map_err(std::io::Error::other)
    }
}

struct RefreshingAwsCredentialLoader {
    provider: Arc<dyn VendedCredentialProvider>,
    current: Mutex<VendedAwsCredential>,
}

impl RefreshingAwsCredentialLoader {
    fn new(provider: Arc<dyn VendedCredentialProvider>, current: VendedAwsCredential) -> Self {
        Self {
            provider,
            current: Mutex::new(current),
        }
    }
}

#[async_trait]
impl AwsCredentialLoad for RefreshingAwsCredentialLoader {
    async fn load_credential(&self, _client: Client) -> anyhow::Result<Option<AwsCredential>> {
        let mut current = self.current.lock().await;
        let now = Instant::now();
        if now < current.expiry.refresh_at {
            return Ok(Some(current.credential.clone()));
        }

        match self.provider.load_aws().await {
            Ok(refreshed) => {
                let credential = refreshed.credential.clone();
                *current = refreshed;
                Ok(Some(credential))
            }
            Err(error) if now < current.expiry.expires_at => {
                log::warn!("failed to refresh Iceberg vended credentials early: {error}");
                current.expiry.refresh_at = current
                    .expiry
                    .expires_at
                    .min(now + CREDENTIAL_REFRESH_RETRY_INTERVAL);
                Ok(Some(current.credential.clone()))
            }
            Err(error) => Err(error),
        }
    }
}

/// Builds a Databend [`IcebergFileIO`] wired with automatic vended-credential refreshing
/// (for both AWS STS session tokens and GCS OAuth2 tokens) when the table carries expiring tokens.
pub(crate) fn build_iceberg_file_io(
    catalog: Arc<dyn iceberg::Catalog>,
    table: &iceberg::table::Table,
) -> IcebergFileIO {
    let base = IcebergFileIO::new(table.file_io().clone(), table.metadata().location());
    let (_, props, _) = table.file_io().clone().into_builder().into_parts();
    let now_sys = SystemTime::now();
    let now_inst = Instant::now();
    let has_vended = VendedAwsCredential::from_props(&props, now_sys, now_inst).is_some()
        || has_vended_gcs_credential(&props)
        || has_vended_azure_credential(&props);
    if !has_vended {
        return base;
    }
    let expiry = VendedExpiry::from_props(&props, now_sys, now_inst).map(|e| IcebergPropsExpiry {
        refresh_at: e.refresh_at,
        expires_at: e.expires_at,
    });
    let provider = Arc::new(CatalogCredentialProvider {
        catalog,
        table_ident: table.identifier().clone(),
    });
    base.with_props_refresher(expiry, Arc::new(CatalogFileIORefresher { provider }))
}

/// Computes the monotonic deadline at which `table`'s vended storage credentials (AWS STS or GCS
/// OAuth2) must be refreshed instead of serving cached `FileIO` properties to new queries.
pub(crate) fn vended_credential_refresh_at(table: &iceberg::table::Table) -> Option<Instant> {
    let (_, props, _) = table.file_io().clone().into_builder().into_parts();
    VendedExpiry::from_props(&props, SystemTime::now(), Instant::now()).map(|e| e.refresh_at)
}

pub(crate) fn with_refreshing_credentials(
    catalog: Arc<dyn iceberg::Catalog>,
    table: iceberg::table::Table,
) -> Result<iceberg::table::Table> {
    const OBJECT_CACHE_BYTES: u64 = 128 * 1024 * 1024;
    let Some(credential) = VendedAwsCredential::from_table(&table) else {
        return Ok(table);
    };

    let table_ident = table.identifier().clone();
    let provider = Arc::new(CatalogCredentialProvider {
        catalog,
        table_ident: table_ident.clone(),
    });
    let loader = CustomAwsCredentialLoader::new(Arc::new(RefreshingAwsCredentialLoader::new(
        provider, credential,
    )));
    let (scheme, props, extensions) = table.file_io().clone().into_builder().into_parts();
    let file_io = FileIOBuilder::new(scheme)
        .with_props(props)
        .with_extensions(extensions)
        .with_extension(loader)
        .build()
        .map_err(|error| {
            ErrorCode::ReadTableDataError(format!(
                "Rebuild Iceberg table with refreshing credentials failed: {error:?}"
            ))
        })?;

    let builder = iceberg::table::Table::builder()
        .identifier(table_ident)
        .metadata(table.metadata_ref())
        .file_io(file_io)
        .readonly(table.readonly())
        .cache_size_bytes(OBJECT_CACHE_BYTES);
    let builder = match table.metadata_location() {
        Some(metadata_location) => builder.metadata_location(metadata_location),
        None => builder,
    };
    builder.build().map_err(|error| {
        ErrorCode::ReadTableDataError(format!(
            "Rebuild Iceberg table with refreshing credentials failed: {error:?}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;

    struct StaticProvider {
        calls: AtomicUsize,
        credential: VendedAwsCredential,
    }

    #[async_trait]
    impl VendedCredentialProvider for StaticProvider {
        async fn load_aws(&self) -> anyhow::Result<VendedAwsCredential> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.credential.clone())
        }

        async fn load_props(
            &self,
        ) -> anyhow::Result<(HashMap<String, String>, Option<IcebergPropsExpiry>)> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok((
                HashMap::new(),
                Some(IcebergPropsExpiry {
                    refresh_at: self.credential.expiry.refresh_at,
                    expires_at: self.credential.expiry.expires_at,
                }),
            ))
        }
    }

    fn test_credential(
        access_key_id: &str,
        refresh_at: Instant,
        expires_at: Instant,
    ) -> VendedAwsCredential {
        VendedAwsCredential {
            credential: AwsCredential {
                access_key_id: access_key_id.to_string(),
                secret_access_key: "secret".to_string(),
                session_token: Some("token".to_string()),
                expires_in: None,
            },
            expiry: VendedExpiry {
                refresh_at,
                expires_at,
            },
        }
    }

    #[test]
    fn test_vended_credential_uses_safety_margin_for_aws_and_gcs() {
        let now_system = UNIX_EPOCH + Duration::from_secs(1_000);
        let now_instant = Instant::now();
        let props = HashMap::from([
            ("s3.access-key-id".to_string(), "access".to_string()),
            ("s3.secret-access-key".to_string(), "secret".to_string()),
            ("s3.session-token".to_string(), "token".to_string()),
            (
                "s3.session-token-expires-at-ms".to_string(),
                "4600000".to_string(),
            ),
        ]);
        let credential = VendedAwsCredential::from_props(&props, now_system, now_instant).unwrap();

        assert_eq!(
            credential.expiry.refresh_at.duration_since(now_instant),
            Duration::from_secs(3_300)
        );
        assert_eq!(
            credential.expiry.expires_at.duration_since(now_instant),
            Duration::from_secs(3_600)
        );

        let gcs_props = HashMap::from([
            ("gcs.oauth2.token".to_string(), "ya29.token".to_string()),
            (
                "gcs.oauth2.token-expires-at".to_string(),
                "4600000".to_string(),
            ),
        ]);
        assert!(has_vended_gcs_credential(&gcs_props));
        let gcs_expiry = VendedExpiry::from_props(&gcs_props, now_system, now_instant).unwrap();
        assert_eq!(
            gcs_expiry.refresh_at.duration_since(now_instant),
            Duration::from_secs(3_300)
        );

        let adls_props = HashMap::from([
            (
                "adls.sas-token.myaccount.dfs.core.windows.net".to_string(),
                "sv=2022-11-02&sig=xyz".to_string(),
            ),
            (
                "adls.sas-token-expires-at-ms.myaccount.dfs.core.windows.net".to_string(),
                "4600000".to_string(),
            ),
        ]);
        assert!(has_vended_azure_credential(&adls_props));
        let adls_expiry = VendedExpiry::from_props(&adls_props, now_system, now_instant).unwrap();
        assert_eq!(
            adls_expiry.refresh_at.duration_since(now_instant),
            Duration::from_secs(3_300)
        );
    }

    #[tokio::test]
    async fn test_loader_refreshes_credentials_during_query() {
        let now = Instant::now();
        let provider = Arc::new(StaticProvider {
            calls: AtomicUsize::new(0),
            credential: test_credential(
                "refreshed",
                now + Duration::from_secs(600),
                now + Duration::from_secs(900),
            ),
        });
        let loader = RefreshingAwsCredentialLoader::new(
            provider.clone(),
            test_credential("expired", now, now),
        );

        let credential = loader
            .load_credential(Client::new())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(credential.access_key_id, "refreshed");
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
    }
}
