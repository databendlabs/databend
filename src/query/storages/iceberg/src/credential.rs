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
use std::fmt;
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
use iceberg::io::CustomGcsTokenLoader;
use iceberg::io::FileIOBuilder;
use iceberg::io::GCS_TOKEN;
use iceberg::io::GoogleToken;
use iceberg::io::GoogleTokenLoad;
use reqwest::Client;
use tokio::sync::Mutex;

const CREDENTIAL_REFRESH_MARGIN: Duration = Duration::from_secs(300);
const CREDENTIAL_REFRESH_RETRY_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct VendedCredential<T> {
    credential: T,
    refresh_at: Instant,
    expires_at: Instant,
}

trait Credential: Clone + Send + Sync + 'static {
    fn expires_at_ms(props: &HashMap<String, String>) -> Option<u64>;
    fn from_props(props: &HashMap<String, String>, expires_at_ms: u64) -> Option<Self>;
}

impl Credential for AwsCredential {
    fn expires_at_ms(props: &HashMap<String, String>) -> Option<u64> {
        property(props, "expires-at-ms")?.parse().ok()
    }

    fn from_props(props: &HashMap<String, String>, expires_at_ms: u64) -> Option<Self> {
        Some(Self {
            access_key_id: props.get("s3.access-key-id")?.clone(),
            secret_access_key: props.get("s3.secret-access-key")?.clone(),
            session_token: props.get("s3.session-token").cloned(),
            expires_in: Some(DateTime::<Utc>::from_timestamp_millis(
                expires_at_ms.try_into().ok()?,
            )?),
        })
    }
}

#[derive(Clone)]
struct GcsToken(String);

impl Credential for GcsToken {
    fn expires_at_ms(props: &HashMap<String, String>) -> Option<u64> {
        // Iceberg's GCS expiration is a Unix timestamp in milliseconds.
        props.get("gcs.oauth2.token-expires-at")?.parse().ok()
    }

    fn from_props(props: &HashMap<String, String>, _: u64) -> Option<Self> {
        let token = props.get(GCS_TOKEN)?;
        (!token.is_empty()).then(|| Self(token.clone()))
    }
}

impl<T: Credential> VendedCredential<T> {
    fn from_table(table: &iceberg::table::Table) -> Option<Self> {
        let (_, props, _) = table.file_io().clone().into_builder().into_parts();
        Self::from_props(&props, SystemTime::now(), Instant::now())
    }

    fn from_props(
        props: &HashMap<String, String>,
        now_system: SystemTime,
        now_instant: Instant,
    ) -> Option<Self> {
        let expires_at_ms = T::expires_at_ms(props)?;
        let expires_at_system = UNIX_EPOCH.checked_add(Duration::from_millis(expires_at_ms))?;
        let remaining = expires_at_system
            .duration_since(now_system)
            .unwrap_or_default();
        let margin = CREDENTIAL_REFRESH_MARGIN.min(remaining / 10);

        Some(Self {
            credential: T::from_props(props, expires_at_ms)?,
            refresh_at: now_instant.checked_add(remaining.saturating_sub(margin))?,
            expires_at: now_instant.checked_add(remaining)?,
        })
    }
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
trait VendedCredentialProvider<T>: Send + Sync {
    async fn load(&self) -> anyhow::Result<VendedCredential<T>>;
}

struct CatalogCredentialProvider {
    catalog: Arc<dyn iceberg::Catalog>,
    table_ident: TableIdent,
}

#[async_trait]
impl<T: Credential> VendedCredentialProvider<T> for CatalogCredentialProvider {
    async fn load(&self) -> anyhow::Result<VendedCredential<T>> {
        let table = self
            .catalog
            .load_table(&self.table_ident)
            .await
            .map_err(|error| anyhow!("failed to refresh Iceberg table credentials: {error:?}"))?;
        VendedCredential::from_table(&table).ok_or_else(|| {
            anyhow!("Iceberg load_table response did not contain vended credentials")
        })
    }
}

struct RefreshingCredentialLoader<T> {
    provider: Arc<dyn VendedCredentialProvider<T>>,
    current: Mutex<VendedCredential<T>>,
}

impl<T: Credential> RefreshingCredentialLoader<T> {
    fn new(provider: Arc<dyn VendedCredentialProvider<T>>, current: VendedCredential<T>) -> Self {
        Self {
            provider,
            current: Mutex::new(current),
        }
    }

    async fn refresh(&self) -> anyhow::Result<VendedCredential<T>> {
        let mut current = self.current.lock().await;
        let now = Instant::now();
        if now < current.refresh_at {
            return Ok(current.clone());
        }

        match self.provider.load().await {
            Ok(refreshed) if Instant::now() < refreshed.expires_at => {
                *current = refreshed;
                Ok(current.clone())
            }
            result if Instant::now() < current.expires_at => {
                let error = result
                    .err()
                    .unwrap_or_else(|| anyhow!("catalog returned an expired credential"));
                log::warn!("failed to refresh Iceberg vended credentials early: {error}");
                current.refresh_at = current
                    .expires_at
                    .min(now + CREDENTIAL_REFRESH_RETRY_INTERVAL);
                Ok(current.clone())
            }
            Err(error) => Err(error),
            Ok(_) => Err(anyhow!("catalog returned an expired credential")),
        }
    }
}

#[async_trait]
impl AwsCredentialLoad for RefreshingCredentialLoader<AwsCredential> {
    async fn load_credential(&self, _client: Client) -> anyhow::Result<Option<AwsCredential>> {
        Ok(Some(self.refresh().await?.credential))
    }
}

impl fmt::Debug for RefreshingCredentialLoader<GcsToken> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RefreshingGcsTokenLoader")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl GoogleTokenLoad for RefreshingCredentialLoader<GcsToken> {
    async fn load(&self, _client: Client) -> anyhow::Result<Option<GoogleToken>> {
        let token = self.refresh().await?;
        // reqsign caches this token; bound the cache lifetime to the next refresh.
        let ttl = token
            .refresh_at
            .saturating_duration_since(Instant::now())
            .as_secs();
        Ok(Some(GoogleToken::new(
            &token.credential.0,
            ttl as usize,
            "",
        )))
    }
}

pub(crate) fn credential_refresh_at(table: &iceberg::table::Table) -> Option<Instant> {
    let (scheme, props, _) = table.file_io().clone().into_builder().into_parts();
    let now = SystemTime::now();
    let instant = Instant::now();
    match scheme.as_str() {
        "s3" | "s3a" => VendedCredential::<AwsCredential>::from_props(&props, now, instant)
            .map(|c| c.refresh_at),
        "gs" | "gcs" => {
            VendedCredential::<GcsToken>::from_props(&props, now, instant).map(|c| c.refresh_at)
        }
        _ => None,
    }
}

pub(crate) fn with_refreshing_credentials(
    catalog: Arc<dyn iceberg::Catalog>,
    table: iceberg::table::Table,
) -> Result<iceberg::table::Table> {
    let table_ident = table.identifier().clone();
    let provider = Arc::new(CatalogCredentialProvider {
        catalog,
        table_ident: table_ident.clone(),
    });
    let (scheme, props, mut extensions) = table.file_io().clone().into_builder().into_parts();
    let now = SystemTime::now();
    let instant = Instant::now();
    match scheme.as_str() {
        "s3" | "s3a" => {
            let Some(credential) =
                VendedCredential::<AwsCredential>::from_props(&props, now, instant)
            else {
                return Ok(table);
            };
            extensions.add(CustomAwsCredentialLoader::new(Arc::new(
                RefreshingCredentialLoader::new(provider, credential),
            )));
        }
        "gs" | "gcs" => {
            let Some(credential) = VendedCredential::<GcsToken>::from_props(&props, now, instant)
            else {
                return Ok(table);
            };
            extensions.add(CustomGcsTokenLoader::new(Arc::new(
                RefreshingCredentialLoader::new(provider, credential),
            )));
        }
        _ => return Ok(table),
    }
    let file_io = FileIOBuilder::new(scheme)
        .with_props(props)
        .with_extensions(extensions)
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
        .readonly(table.readonly());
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

    struct StaticProvider<T> {
        calls: AtomicUsize,
        credential: VendedCredential<T>,
    }

    #[async_trait]
    impl<T: Credential> VendedCredentialProvider<T> for StaticProvider<T> {
        async fn load(&self) -> anyhow::Result<VendedCredential<T>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.credential.clone())
        }
    }

    fn test_credential(
        access_key_id: &str,
        refresh_at: Instant,
        expires_at: Instant,
    ) -> VendedCredential<AwsCredential> {
        VendedCredential {
            credential: AwsCredential {
                access_key_id: access_key_id.to_string(),
                secret_access_key: "secret".to_string(),
                session_token: Some("token".to_string()),
                expires_in: None,
            },
            refresh_at,
            expires_at,
        }
    }

    #[test]
    fn test_vended_credential_uses_safety_margin() {
        let now_system = UNIX_EPOCH + Duration::from_secs(1_000);
        let now_instant = Instant::now();
        let props = HashMap::from([
            ("s3.access-key-id".to_string(), "access".to_string()),
            ("s3.secret-access-key".to_string(), "secret".to_string()),
            ("s3.session-token".to_string(), "token".to_string()),
            ("expires-at-ms".to_string(), "4600000".to_string()),
        ]);
        let credential =
            VendedCredential::<AwsCredential>::from_props(&props, now_system, now_instant).unwrap();

        assert_eq!(
            credential.refresh_at.duration_since(now_instant),
            Duration::from_secs(3_300)
        );
        assert_eq!(
            credential.expires_at.duration_since(now_instant),
            Duration::from_secs(3_600)
        );
    }

    #[tokio::test]
    async fn test_gcs_token_refreshes_at_expiry() {
        let now = Instant::now();
        let props = HashMap::from([
            (GCS_TOKEN.to_string(), "test-token".to_string()),
            (
                "gcs.oauth2.token-expires-at".to_string(),
                "4600000".to_string(),
            ),
        ]);
        let initial = VendedCredential::<GcsToken>::from_props(
            &props,
            UNIX_EPOCH + Duration::from_secs(1000),
            now,
        )
        .unwrap();
        assert_eq!(initial.refresh_at - now, Duration::from_secs(3300));
        assert_eq!(initial.expires_at - now, Duration::from_secs(3600));

        let provider = Arc::new(StaticProvider {
            calls: AtomicUsize::new(0),
            credential: VendedCredential {
                credential: GcsToken("refreshed-token".into()),
                refresh_at: now + Duration::from_secs(600),
                expires_at: now + Duration::from_secs(900),
            },
        });
        let loader = RefreshingCredentialLoader::new(provider.clone(), VendedCredential {
            credential: initial.credential,
            refresh_at: now,
            expires_at: now,
        });
        let credential = loader.refresh().await.unwrap();
        assert_eq!(credential.credential.0, "refreshed-token");
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
        assert!(loader.load(Client::new()).await.unwrap().is_some());
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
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
        let loader =
            RefreshingCredentialLoader::new(provider.clone(), test_credential("expired", now, now));

        let credential = loader
            .load_credential(Client::new())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(credential.access_key_id, "refreshed");
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
    }
}
