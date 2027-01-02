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
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::metrics::Counter;
use databend_common_base::runtime::metrics::Gauge;
use databend_common_base::runtime::metrics::register_counter;
use databend_common_base::runtime::metrics::register_gauge;
use databend_common_exception::Result as DatabendResult;
use databend_common_meta_app::storage::StorageParams;
use log::debug;
use log::info;
use lru::LruCache;
use opendal::Operator;

use crate::EndpointPolicyScope;
use crate::operator::init_operator_uncached;

// Internal metrics for monitoring cache effectiveness
static CACHE_HIT_COUNT: LazyLock<Counter> =
    LazyLock::new(|| register_counter("storage_operator_cache_hit"));
static CACHE_MISS_COUNT: LazyLock<Counter> =
    LazyLock::new(|| register_counter("storage_operator_cache_miss"));
static CACHE_SIZE: LazyLock<Gauge> =
    LazyLock::new(|| register_gauge("storage_operator_cache_size"));

const DEFAULT_CACHE_SIZE: usize = 1024;

/// OperatorCache provides caching for storage operators to avoid
/// frequent recreation and token refresh operations.
pub(crate) struct OperatorCache {
    cache: Arc<Mutex<LruCache<OperatorCacheKey, Operator>>>,
    raw_cache: Arc<Mutex<LruCache<RawOperatorCacheKey, Operator>>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct OperatorCacheKey {
    params: StorageParams,
    endpoint_policy_scope: EndpointPolicyScope,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RawOperatorCacheKey {
    scheme: &'static str,
    endpoint_policy_scope: EndpointPolicyScope,
    has_io_runtime: bool,
    config: BTreeMap<String, String>,
}

impl OperatorCache {
    pub(crate) fn new() -> Self {
        let cache_size = std::env::var("DATABEND_OPERATOR_CACHE_SIZE")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(DEFAULT_CACHE_SIZE);

        info!("Initializing operator cache with size: {}", cache_size);
        let cap = NonZeroUsize::new(cache_size).expect("cache size must be greater than 0");

        Self {
            cache: Arc::new(Mutex::new(LruCache::new(cap))),
            raw_cache: Arc::new(Mutex::new(LruCache::new(cap))),
        }
    }

    /// Get or create an operator from cache
    pub(crate) fn get_or_create(
        &self,
        params: &StorageParams,
        endpoint_policy_scope: EndpointPolicyScope,
    ) -> DatabendResult<Operator> {
        let key = OperatorCacheKey {
            params: params.clone(),
            endpoint_policy_scope,
        };

        // Check if we have a cached operator
        {
            let mut cache = self.cache.lock().unwrap();
            if let Some(operator) = cache.get(&key) {
                debug!(
                    "Operator cache hit for params: {:?}, endpoint_policy_scope: {:?}",
                    params, endpoint_policy_scope
                );
                CACHE_HIT_COUNT.inc();
                return Ok(operator.clone());
            }
        }

        // Cache miss, create new operator
        debug!(
            "Operator cache miss for params: {:?}, endpoint_policy_scope: {:?}",
            params, endpoint_policy_scope
        );
        CACHE_MISS_COUNT.inc();

        let operator = init_operator_uncached(params, endpoint_policy_scope)?;

        // Insert into cache
        {
            let mut cache = self.cache.lock().unwrap();
            cache.put(key, operator.clone());
            CACHE_SIZE.set(cache.len() as i64);
        }

        Ok(operator)
    }

    /// Reuses layered [`Operator`]s built from dynamic scheme/option maps (such as external
    /// catalog FileIO adapters) across scans and queries so repeated accesses do not recreate
    /// credential loaders or re-run STS/OIDC token exchanges. In-memory operators are never shared
    /// globally.
    pub(crate) fn get_or_create_via_iter(
        &self,
        scheme: opendal::Scheme,
        endpoint_policy_scope: EndpointPolicyScope,
        config: HashMap<String, String>,
        build: impl FnOnce(opendal::Scheme, HashMap<String, String>) -> std::io::Result<Operator>,
    ) -> std::io::Result<Operator> {
        if scheme == opendal::Scheme::Memory {
            return build(scheme, config);
        }
        let key = RawOperatorCacheKey {
            scheme: scheme.into_static(),
            endpoint_policy_scope,
            has_io_runtime: GlobalIORuntime::try_instance().is_some(),
            config: config.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        };
        {
            let mut cache = self.raw_cache.lock().unwrap();
            if let Some(operator) = cache.get(&key) {
                CACHE_HIT_COUNT.inc();
                return Ok(operator.clone());
            }
        }

        CACHE_MISS_COUNT.inc();
        let operator = build(scheme, config)?;
        {
            let mut cache = self.raw_cache.lock().unwrap();
            if let Some(existing) = cache.get(&key) {
                return Ok(existing.clone());
            }
            cache.put(key, operator.clone());
        }
        Ok(operator)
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
