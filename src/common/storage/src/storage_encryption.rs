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

use std::sync::Arc;

use databend_common_base::base::GlobalInstance;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

/// StorageEncryptionHandler defines whether storage encryption is licensed and supported.
#[async_trait::async_trait]
pub trait StorageEncryptionHandler: Sync + Send + 'static {
    /// Check if storage encryption is enabled.
    async fn check_license(&self) -> Result<()>;
}

#[async_trait::async_trait]
impl StorageEncryptionHandler for () {
    async fn check_license(&self) -> Result<()> {
        Err(ErrorCode::LicenseKeyInvalid(
            "Storage encryption feature needs commercial license".to_string(),
        ))
    }
}

pub fn set_storage_encryption_handler(handler: Arc<dyn StorageEncryptionHandler>) {
    GlobalInstance::set::<Arc<dyn StorageEncryptionHandler>>(handler);
}

/// Fetch the global `StorageEncryptionHandler`, falling back to the OSS disabled handler.
pub fn get_storage_encryption_handler() -> Arc<dyn StorageEncryptionHandler> {
    GlobalInstance::try_get::<Arc<dyn StorageEncryptionHandler>>().unwrap_or_else(|| Arc::new(()))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct LicensedHandler;

    #[async_trait::async_trait]
    impl StorageEncryptionHandler for LicensedHandler {
        async fn check_license(&self) -> Result<()> {
            Ok(())
        }
    }

    #[cfg(debug_assertions)]
    #[tokio::test]
    async fn storage_encryption_handler_falls_back_then_resolves_registered_trait_object() {
        let thread_name = "test_storage_encryption_handler_lookup";
        let handle = std::thread::Builder::new()
            .name(thread_name.to_string())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                GlobalInstance::init_testing(thread_name);
                let uninit_err = rt
                    .block_on(get_storage_encryption_handler().check_license())
                    .unwrap_err();
                assert_eq!(uninit_err.code(), ErrorCode::LICENSE_KEY_INVALID);

                set_storage_encryption_handler(Arc::new(LicensedHandler));
                rt.block_on(get_storage_encryption_handler().check_license())
                    .unwrap();
                GlobalInstance::drop_testing(thread_name);
            })
            .unwrap();
        handle.join().unwrap();
    }
}
