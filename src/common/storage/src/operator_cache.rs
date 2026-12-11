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

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex;

use databend_common_base::runtime::metrics::Counter;
use databend_common_base::runtime::metrics::Gauge;
use databend_common_base::runtime::metrics::register_counter;
use databend_common_base::runtime::metrics::register_gauge;
use databend_common_exception::Result as DatabendResult;
use databend_common_meta_app::storage::StorageParams;
use databend_common_meta_app::storage::StorageS3Config;
use log::debug;
use log::info;
use lru::LruCache;
use opendal::Operator;
use tokio::sync::Semaphore;

use crate::EndpointPolicyScope;
use crate::operator::init_operator_uncached_with_semaphore;
use crate::s3_multipart::S3MultipartClient;

// Internal metrics for monitoring cache effectiveness
static CACHE_HIT_COUNT: LazyLock<Counter> =
    LazyLock::new(|| register_counter("storage_operator_cache_hit"));
static CACHE_MISS_COUNT: LazyLock<Counter> =
    LazyLock::new(|| register_counter("storage_operator_cache_miss"));
static CACHE_SIZE: LazyLock<Gauge> =
    LazyLock::new(|| register_gauge("storage_operator_cache_size"));

const DEFAULT_CACHE_SIZE: usize = 1024;

struct OperatorEntry {
    operator: Operator,
    io_semaphore: Option<Arc<Semaphore>>,
    s3_multipart: Mutex<Option<Option<Arc<S3MultipartClient>>>>,
}

/// Shared handle to a cached storage operator entry.
///
/// Retaining this handle guarantees that any lazily created [`S3MultipartClient`]
/// shares the exact same IO concurrency semaphore and credential loader as the
/// operator even if the entry is later evicted from the global LRU cache.
#[derive(Clone)]
pub struct OperatorHandle {
    inner: Arc<OperatorEntry>,
}

impl OperatorHandle {
    pub fn operator(&self) -> Operator {
        self.inner.operator.clone()
    }

    /// Lazily initializes (once per entry) and returns the [`S3MultipartClient`] sharing
    /// this operator's IO semaphore.
    pub fn get_or_init_s3_multipart(
        &self,
        cfg: &StorageS3Config,
        endpoint_policy_scope: EndpointPolicyScope,
    ) -> DatabendResult<Option<Arc<S3MultipartClient>>> {
        let mut guard = self.inner.s3_multipart.lock().unwrap();
        if let Some(cached) = &*guard {
            return Ok(cached.clone());
        }
        let client = S3MultipartClient::try_from_config_with_semaphore(
            cfg,
            endpoint_policy_scope,
            self.inner.io_semaphore.clone(),
        )?
        .map(Arc::new);
        *guard = Some(client.clone());
        Ok(client)
    }
}

/// OperatorCache provides caching for storage operators to avoid
/// frequent recreation and token refresh operations.
pub(crate) struct OperatorCache {
    cache: Arc<Mutex<LruCache<OperatorCacheKey, Arc<OperatorEntry>>>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct OperatorCacheKey {
    params: StorageParams,
    endpoint_policy_scope: EndpointPolicyScope,
}

impl OperatorCache {
    pub(crate) fn new() -> Self {
        let cache_size = std::env::var("DATABEND_OPERATOR_CACHE_SIZE")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(DEFAULT_CACHE_SIZE);

        info!("Initializing operator cache with size: {}", cache_size);

        Self::with_capacity(cache_size)
    }

    fn with_capacity(cache_size: usize) -> Self {
        Self {
            cache: Arc::new(Mutex::new(LruCache::new(
                NonZeroUsize::new(cache_size).expect("cache size must be greater than 0"),
            ))),
        }
    }

    /// Get or create a shared handle to a cached operator entry.
    pub(crate) fn get_or_create_handle(
        &self,
        params: &StorageParams,
        endpoint_policy_scope: EndpointPolicyScope,
    ) -> DatabendResult<OperatorHandle> {
        let key = OperatorCacheKey {
            params: params.clone(),
            endpoint_policy_scope,
        };

        // Check if we have a cached operator
        {
            let mut cache = self.cache.lock().unwrap();
            if let Some(entry) = cache.get(&key) {
                debug!(
                    "Operator cache hit for params: {:?}, endpoint_policy_scope: {:?}",
                    params, endpoint_policy_scope
                );
                CACHE_HIT_COUNT.inc();
                return Ok(OperatorHandle {
                    inner: entry.clone(),
                });
            }
        }

        // Cache miss, create new operator
        debug!(
            "Operator cache miss for params: {:?}, endpoint_policy_scope: {:?}",
            params, endpoint_policy_scope
        );
        CACHE_MISS_COUNT.inc();

        let (operator, io_semaphore) =
            init_operator_uncached_with_semaphore(params, endpoint_policy_scope)?;

        // Re-check under the lock so concurrent cold misses share one entry and semaphore.
        let entry = {
            let mut cache = self.cache.lock().unwrap();
            if let Some(existing) = cache.get(&key) {
                existing.clone()
            } else {
                let entry = Arc::new(OperatorEntry {
                    operator,
                    io_semaphore,
                    s3_multipart: Mutex::new(None),
                });
                cache.put(key, entry.clone());
                CACHE_SIZE.set(cache.len() as i64);
                entry
            }
        };

        Ok(OperatorHandle { inner: entry })
    }

    /// Get or create an operator from cache
    pub(crate) fn get_or_create(
        &self,
        params: &StorageParams,
        endpoint_policy_scope: EndpointPolicyScope,
    ) -> DatabendResult<Operator> {
        self.get_or_create_handle(params, endpoint_policy_scope)
            .map(|h| h.operator())
    }
}

impl Default for OperatorCache {
    fn default() -> Self {
        Self::new()
    }
}

/// Global operator cache instance
pub(crate) fn get_operator_cache() -> Arc<OperatorCache> {
    static INSTANCE: LazyLock<Arc<OperatorCache>> =
        LazyLock::new(|| Arc::new(OperatorCache::new()));
    INSTANCE.clone()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use databend_common_meta_app::storage::StorageNetworkParams;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    use super::*;
    use crate::s3_multipart::MultipartUploader;

    fn init_test_runtime() {
        let thread = std::thread::current();
        databend_common_base::base::GlobalInstance::init_testing(thread.name().unwrap());
        databend_common_base::runtime::GlobalIORuntime::init(2).unwrap();
    }

    #[tokio::test]
    async fn test_handle_retains_shared_semaphore_after_lru_eviction() {
        init_test_runtime();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = hits.clone();
        let server = databend_common_base::runtime::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            hits_bg.fetch_add(1, Ordering::SeqCst);
            let mut tmp = [0u8; 2048];
            let _ = stream.read(&mut tmp).await;
            let xml = "<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                xml.len(),
                xml
            );
            let _ = stream.write_all(resp.as_bytes()).await;
            let _ = stream.shutdown().await;
        });

        let cache = Arc::new(OperatorCache::with_capacity(1));
        let cfg_a = StorageS3Config {
            endpoint_url: format!("http://{addr}"),
            bucket: "bucket-a".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: "ak".to_string(),
            secret_access_key: "sk".to_string(),
            allow_credential_chain: Some(false),
            network_config: Some(StorageNetworkParams {
                max_concurrent_io_requests: 1,
                ..Default::default()
            }),
            ..Default::default()
        };
        let cfg_b = StorageS3Config {
            bucket: "bucket-b".to_string(),
            ..cfg_a.clone()
        };

        // Concurrent cold misses on separate threads must converge on the same entry/semaphore.
        let (handle_a, handle_a2) = std::thread::scope(|s| {
            let c1 = cache.clone();
            let p1 = StorageParams::S3(cfg_a.clone());
            let t1 = std::thread::Builder::new()
                .name("operator_cache_cold_1".to_string())
                .spawn_scoped(s, move || {
                    init_test_runtime();
                    c1.get_or_create_handle(&p1, EndpointPolicyScope::Trusted)
                        .unwrap()
                })
                .unwrap();
            let c2 = cache.clone();
            let p2 = StorageParams::S3(cfg_a.clone());
            let t2 = std::thread::Builder::new()
                .name("operator_cache_cold_2".to_string())
                .spawn_scoped(s, move || {
                    init_test_runtime();
                    c2.get_or_create_handle(&p2, EndpointPolicyScope::Trusted)
                        .unwrap()
                })
                .unwrap();
            (t1.join().unwrap(), t2.join().unwrap())
        });
        assert!(Arc::ptr_eq(&handle_a.inner, &handle_a2.inner));

        // Evict A from the capacity-1 LRU cache by inserting B.
        let _handle_b = cache
            .get_or_create_handle(&StorageParams::S3(cfg_b), EndpointPolicyScope::Trusted)
            .unwrap();

        // Initializing S3MultipartClient on the retained handle_a must still reuse A's exact
        // semaphore and return the exact same Arc across repeated/concurrent calls.
        let client1 = handle_a
            .get_or_init_s3_multipart(&cfg_a, EndpointPolicyScope::Trusted)
            .unwrap()
            .unwrap();
        let client2 = handle_a2
            .get_or_init_s3_multipart(&cfg_a, EndpointPolicyScope::Trusted)
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&client1, &client2));
        let sem_entry = handle_a.inner.io_semaphore.as_ref().unwrap();
        let sem_client = client1.io_semaphore().unwrap();
        assert!(Arc::ptr_eq(sem_entry, sem_client));

        // Occupy A's sole operator IO permit and confirm A's multipart request waits until release.
        let permit = sem_entry.clone().acquire_owned().await.unwrap();
        let req_task = databend_common_base::runtime::spawn({
            let client = client1.clone();
            async move { client.create_multipart_upload("blocks/b.parquet").await }
        });
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "multipart request must wait while A's shared operator permit is held"
        );
        drop(permit);
        let upload_id = tokio::time::timeout(Duration::from_secs(2), req_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(upload_id, "u1");
        server.await.unwrap();
    }
}
