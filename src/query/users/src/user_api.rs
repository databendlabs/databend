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

use databend_common_base::base::GlobalInstance;
use databend_common_config::CacheConfig;
use databend_common_config::GlobalConfig;
use databend_common_config::MetaServiceCache;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_management::ClientSessionMgr;
use databend_common_management::ConnectionMgr;
use databend_common_management::FileFormatMgr;
use databend_common_management::NetworkPolicyMgr;
use databend_common_management::PasswordPolicyMgr;
use databend_common_management::ProcedureMgr;
use databend_common_management::QuotaApi;
use databend_common_management::QuotaMgr;
use databend_common_management::RoleMgr;
use databend_common_management::SettingMgr;
use databend_common_management::StageApi;
use databend_common_management::StageMgr;
use databend_common_management::UserMgr;
use databend_common_management::errors::meta_service_error;
use databend_common_management::task::TaskMgr;
use databend_common_management::udf::UdfMgr;
use databend_common_meta_api::crud::CrudMgr;
use databend_common_meta_api::fetch_id;
use databend_common_meta_app::KeyWithTenant;
use databend_common_meta_app::id_generator::IdGenerator;
use databend_common_meta_app::principal::AuthInfo;
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::principal::UserDefinedFunction;
use databend_common_meta_app::principal::UserSetting;
use databend_common_meta_app::principal::external_access_integration_ident::Resource as ExternalAccessIntegrationResource;
use databend_common_meta_app::principal::network_rule_ident::Resource as NetworkRuleResource;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::tenant::Tenant;
use databend_common_meta_app::tenant::TenantQuota;
use databend_common_meta_app::tenant_key::ident::TIdent;
use databend_common_meta_app::tenant_key::resource::TenantResource;
use databend_common_meta_store::MetaStore;
use databend_common_meta_store::MetaStoreProvider;
use databend_meta_client::RpcClientConf;
use databend_meta_client::kvapi;
use databend_meta_client::kvapi::KvApiExt;
use databend_meta_client::types::MatchSeq;
use databend_meta_client::types::MetaError;
use databend_meta_client::types::SeqV;
use databend_meta_plugin_cache::Cache;
use log::debug;

use crate::BUILTIN_ROLE_PUBLIC;
use crate::builtin::BuiltIn;

#[cfg(test)]
#[path = "user_api_external_access_tests.rs"]
mod external_access_tests;

pub struct UserApiProvider {
    meta: MetaStore,
    client: Arc<dyn kvapi::KVApi<Error = MetaError> + Send + Sync>,

    /// Optional cache for ownership information for all keys [`TenantOwnershipObjectIdent`] in meta-service.
    ///
    /// All the key-values under "__fd_object_owners/" will be cached.
    /// This instance is shared between all `role_api()` return values.
    ///
    /// When UserApiProvider is created, the cache will be created and initialized.
    /// The `Cache` instance internally stores the status about if databend-meta service supports cache.
    /// If not, every access returns [`Unsupported`] error.
    ownership_cache: Option<Arc<Cache>>,

    external_access_cache_tenant: Tenant,
    pub(crate) network_rule_cache: Option<Cache>,
    pub(crate) external_access_integration_cache: Option<Cache>,

    /// The watched users and global settings of the node tenant.
    watched: Watched,

    builtin: BuiltIn,
}

/// The watched copies of one tenant, the tenant of this node. A copy is `None` when its name is
/// not in `cache.meta_service_caches`.
struct Watched {
    tenant: Tenant,
    /// By [`MetaServiceCache::User`].
    users: Option<Arc<Cache>>,
    /// By [`MetaServiceCache::Setting`].
    settings: Option<Arc<Cache>>,
}

impl UserApiProvider {
    #[async_backtrace::framed]
    pub async fn init(
        conf: RpcClientConf,
        cache_config: &CacheConfig,
        builtin: BuiltIn,
        tenant: &Tenant,
        quota: Option<TenantQuota>,
    ) -> Result<()> {
        GlobalInstance::set(Self::try_create(conf, cache_config, builtin, tenant).await?);
        let user_mgr = UserApiProvider::instance();

        if let Some(q) = quota {
            let i = user_mgr.tenant_quota_api(tenant);
            let res = i.get_quota(MatchSeq::GE(0)).await?;
            i.set_quota(&q, MatchSeq::Exact(res.seq)).await?;
        }
        Ok(())
    }

    #[async_backtrace::framed]
    pub async fn try_create(
        conf: RpcClientConf,
        cache_config: &CacheConfig,
        builtin: BuiltIn,
        tenant: &Tenant,
    ) -> Result<Arc<UserApiProvider>> {
        let meta_store = MetaStoreProvider::new(conf)
            .create_default_meta_store()
            .await
            .map_err(|e| {
                ErrorCode::MetaServiceError(e.to_string())
                    .add_message_back("(while create meta store)")
            })?;

        let client = meta_store.inner().clone();

        let cache = if cache_config.is_meta_service_cache_enabled(MetaServiceCache::Ownership) {
            let cache = RoleMgr::new_cache(client.clone()).await;
            let cache = Arc::new(cache);
            Some(cache)
        } else {
            None
        };

        let users = if cache_config.is_meta_service_cache_enabled(MetaServiceCache::User) {
            Some(UserMgr::watch(client.clone(), tenant).await)
        } else {
            None
        };
        let settings = if cache_config.is_meta_service_cache_enabled(MetaServiceCache::Setting) {
            Some(SettingMgr::watch(client.clone(), tenant).await)
        } else {
            None
        };
        let watched = Watched {
            tenant: tenant.clone(),
            users,
            settings,
        };

        let (network_rule_cache, external_access_integration_cache) =
            if GlobalConfig::instance().query.common.enable_udf_server {
                let rules = Cache::new(
                    client.clone(),
                    TIdent::<NetworkRuleResource>::new(tenant, "").tenant_dir(),
                    NetworkRuleResource::TYPE,
                )
                .await;
                let integrations = Cache::new(
                    client,
                    TIdent::<ExternalAccessIntegrationResource>::new(tenant, "").tenant_dir(),
                    ExternalAccessIntegrationResource::TYPE,
                )
                .await;
                (Some(rules), Some(integrations))
            } else {
                (None, None)
            };

        let user_mgr = UserApiProvider {
            meta: meta_store.clone(),
            client: meta_store.arc(),
            ownership_cache: cache,
            external_access_cache_tenant: tenant.clone(),
            network_rule_cache,
            external_access_integration_cache,
            watched,
            builtin,
        };

        // init built-in role
        // Currently we have two builtin roles:
        // 1. ACCOUNT_ADMIN, which has the equivalent privileges of `GRANT ALL ON *.* TO ROLE account_admin`,
        //    it also contains all roles. ACCOUNT_ADMIN can access the data objects which owned by any role.
        // 2. PUBLIC, on the other side only includes the public accessible privileges, but every role
        //    contains the PUBLIC role. The data objects which owned by PUBLIC can be accessed by any role.
        // But we only can set PUBLIC role into meta.
        // Because the previous deserialization using from_bits caused forward compatibility issues after adding new privilege type
        // Until we can confirm all product use https://github.com/datafuselabs/databend/releases/tag/v1.2.321-nightly or later,
        // We can add account_admin into meta.
        {
            let public = RoleInfo::new(BUILTIN_ROLE_PUBLIC, None);
            user_mgr
                .create_role(tenant, public, &CreateOption::CreateIfNotExists)
                .await?;
        }

        Ok(Arc::new(user_mgr))
    }

    #[async_backtrace::framed]
    pub async fn try_create_simple(
        conf: RpcClientConf,
        tenant: &Tenant,
    ) -> Result<Arc<UserApiProvider>> {
        Self::try_create(conf, &CacheConfig::default(), BuiltIn::default(), tenant).await
    }

    pub fn instance() -> Arc<UserApiProvider> {
        GlobalInstance::get()
    }

    /// Cache reads must not queue behind initialization, reconnect, or another
    /// reader. Fetch all misses together using the ordinary KV client and its
    /// configured RPC timeout.
    pub(crate) async fn external_access_values(
        &self,
        tenant: &Tenant,
        cache: &Option<Cache>,
        keys: impl Iterator<Item = String>,
    ) -> Result<Vec<Option<SeqV>>> {
        let mut values = Vec::with_capacity(keys.size_hint().0);
        let mut missing_keys = Vec::new();
        let cache = cache
            .as_ref()
            .filter(|_| tenant == &self.external_access_cache_tenant);
        for key in keys {
            let value = cache.and_then(|cache| cache.try_get_ready(&key));
            if value.is_none() {
                missing_keys.push(key);
            }
            values.push(value);
        }
        if !missing_keys.is_empty() {
            let fetched = self
                .client
                .mget_kv(&missing_keys)
                .await
                .map_err(|e| ErrorCode::MetaServiceError(e.to_string()))?;
            for (value, fetched) in values
                .iter_mut()
                .filter(|value| value.is_none())
                .zip(fetched)
            {
                *value = fetched;
            }
        }
        Ok(values)
    }

    /// The global settings of `tenant` for a new session: from the watched copy if it is enabled
    /// and ready, so they may lag a change by the watch delay. Read them by `setting_api` where a
    /// change must be seen at once.
    #[async_backtrace::framed]
    pub async fn get_session_settings(&self, tenant: &Tenant) -> Result<Vec<UserSetting>> {
        self.setting_api(tenant).get_watched_settings().await
    }

    /// The watched copies of `tenant`, if it is the tenant they watch.
    fn watched(&self, tenant: &Tenant) -> Option<&Watched> {
        (&self.watched.tenant == tenant).then_some(&self.watched)
    }

    /// Whether the users of `tenant` are watched, see `UserMgr::get_watched_user`.
    pub(crate) fn watches_users(&self, tenant: &Tenant) -> bool {
        self.watched(tenant).is_some_and(|w| w.users.is_some())
    }

    pub(crate) async fn allocate_stage_id(&self) -> Result<u64> {
        fetch_id(self.client.as_ref(), IdGenerator::stage_id())
            .await
            .map_err(meta_service_error)
    }

    pub fn udf_api(&self, tenant: &Tenant) -> UdfMgr {
        UdfMgr::create(self.client.clone(), tenant)
    }

    pub fn task_api(&self, tenant: &Tenant) -> TaskMgr {
        TaskMgr::create(self.client.clone(), tenant)
    }

    /// The users of `tenant`, read by `UserMgr::get_watched_user` from the watched copy if the
    /// users of the tenant are watched.
    pub fn user_api(&self, tenant: &Tenant) -> Arc<UserMgr> {
        let user_mgr = UserMgr::create(self.client.clone(), tenant);
        let user_mgr = match self.watched(tenant).and_then(|w| w.users.clone()) {
            Some(users) => user_mgr.with_watched(users),
            None => user_mgr,
        };
        Arc::new(user_mgr)
    }

    pub fn role_api(&self, tenant: &Tenant) -> RoleMgr {
        let role_mgr = RoleMgr::create(
            self.client.clone(),
            tenant,
            GlobalConfig::instance().query.upgrade_to_pb,
            self.ownership_cache.clone(),
        );
        debug!("RoleMgr created");
        role_mgr
    }

    pub fn stage_api(&self, tenant: &Tenant) -> Arc<dyn StageApi> {
        Arc::new(StageMgr::create(self.client.clone(), tenant))
    }

    pub fn file_format_api(&self, tenant: &Tenant) -> FileFormatMgr {
        FileFormatMgr::create(self.client.clone(), tenant)
    }

    pub fn network_rule_api(&self, tenant: &Tenant) -> CrudMgr<NetworkRuleResource> {
        CrudMgr::create(self.client.clone(), tenant)
    }

    pub fn external_access_integration_api(
        &self,
        tenant: &Tenant,
    ) -> CrudMgr<ExternalAccessIntegrationResource> {
        CrudMgr::create(self.client.clone(), tenant)
    }

    pub fn connection_api(&self, tenant: &Tenant) -> ConnectionMgr {
        ConnectionMgr::create(self.client.clone(), tenant)
    }

    pub fn tenant_quota_api(&self, tenant: &Tenant) -> Arc<dyn QuotaApi> {
        const WRITE_PB: bool = false;
        Arc::new(QuotaMgr::<WRITE_PB>::create(self.client.clone(), tenant))
    }

    /// The global settings of `tenant`, read by `SettingMgr::get_watched_settings` from the
    /// watched copy if the global settings of the tenant are watched.
    pub fn setting_api(&self, tenant: &Tenant) -> SettingMgr {
        let setting_mgr = SettingMgr::create(self.client.clone(), tenant);
        match self.watched(tenant).and_then(|w| w.settings.clone()) {
            Some(settings) => setting_mgr.with_watched(settings),
            None => setting_mgr,
        }
    }
    pub fn procedure_api(&self, tenant: &Tenant) -> ProcedureMgr {
        ProcedureMgr::create(self.client.clone(), tenant)
    }

    pub fn network_policy_api(&self, tenant: &Tenant) -> NetworkPolicyMgr {
        NetworkPolicyMgr::create(self.client.clone(), tenant)
    }

    pub fn password_policy_api(&self, tenant: &Tenant) -> PasswordPolicyMgr {
        PasswordPolicyMgr::create(self.client.clone(), tenant)
    }

    pub fn client_session_api(&self, tenant: &Tenant) -> ClientSessionMgr {
        ClientSessionMgr::create(self.client.clone(), tenant)
    }

    pub fn get_meta_store_client(&self) -> Arc<MetaStore> {
        Arc::new(self.meta.clone())
    }

    pub fn get_configured_user(&self, user_name: &str) -> Option<&AuthInfo> {
        self.builtin.users.get(user_name)
    }

    pub fn get_configured_users(&self) -> HashMap<String, AuthInfo> {
        self.builtin.users.clone()
    }

    pub fn get_configured_udf(&self, udf_name: &str) -> Option<UserDefinedFunction> {
        self.builtin.udfs.get(udf_name).cloned()
    }

    pub fn get_configured_udfs(&self) -> HashMap<String, UserDefinedFunction> {
        self.builtin.udfs.clone()
    }
}
