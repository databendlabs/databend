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
    GlobalInstance::set(handler);
}

/// Fetch the global `StorageEncryptionHandler`, falling back to the OSS disabled handler.
pub fn get_storage_encryption_handler() -> Arc<dyn StorageEncryptionHandler> {
    GlobalInstance::try_get().unwrap_or_else(|| Arc::new(()))
}
