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

use std::time::Duration;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::StageInfo;
use opendal::Operator;
use opendal::raw::PresignedRequest;

use crate::AzblobPresignOp;
use crate::azblob_user_delegation_presign;
use crate::azblob_user_delegation_presign_config;
use crate::internal_stage_storage_params;

pub const DEFAULT_PRESIGN_EXPIRE_SECS: u64 = 3600;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StagePresignOp {
    Download,
    Upload { content_type: Option<String> },
}

/// Validates presign enablement and resolves the effective expiration duration.
pub fn resolve_presign_expire(
    enabled: bool,
    max_expire_secs: u64,
    action_label: &str,
    requested: Option<Duration>,
) -> Result<Duration> {
    if !enabled {
        return Err(ErrorCode::PermissionDenied(format!(
            "PRESIGN {action_label} is disabled by server configuration"
        )));
    }
    if max_expire_secs == 0 {
        return Ok(requested.unwrap_or(Duration::from_secs(DEFAULT_PRESIGN_EXPIRE_SECS)));
    }
    let max = Duration::from_secs(max_expire_secs);
    Ok(requested.unwrap_or(max).min(max))
}

/// Generates a presigned HTTP request for an object inside `stage`, falling back
/// to Azure Workload Identity user delegation SAS when the operator itself
/// cannot presign.
pub async fn presign_stage_object(
    stage: &StageInfo,
    op: &Operator,
    path: &str,
    presign_op: StagePresignOp,
    expire: Duration,
) -> Result<PresignedRequest> {
    if op.info().full_capability().presign {
        return Ok(match presign_op {
            StagePresignOp::Download => op.presign_read(path, expire).await?,
            StagePresignOp::Upload { content_type } => {
                let mut fut = op.presign_write_with(path, expire);
                if let Some(content_type) = content_type.as_deref() {
                    fut = fut.content_type(content_type);
                }
                fut.await?
            }
        });
    }

    if let Some(cfg) = azblob_user_delegation_presign_config(internal_stage_storage_params(stage)?)
    {
        // Workload Identity deployments have no static credential to
        // presign with; mint a short-lived user delegation SAS.
        let az_op = match presign_op {
            StagePresignOp::Download => AzblobPresignOp::Read,
            StagePresignOp::Upload { ref content_type } => AzblobPresignOp::Write {
                content_type: content_type.as_deref(),
            },
        };
        return azblob_user_delegation_presign(&cfg, path, az_op, expire).await;
    }

    Err(ErrorCode::StorageUnsupported(
        "storage doesn't support presign operation",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_presign_expire() {
        let hour = Duration::from_secs(3600);
        let two_hours = Duration::from_secs(7200);

        assert_eq!(
            resolve_presign_expire(true, 0, "Download", None).unwrap(),
            hour
        );
        assert_eq!(
            resolve_presign_expire(true, 0, "Upload", Some(two_hours)).unwrap(),
            two_hours
        );

        assert_eq!(
            resolve_presign_expire(true, 60, "Upload", None).unwrap(),
            Duration::from_secs(60)
        );
        assert_eq!(
            resolve_presign_expire(true, 60, "Upload", Some(Duration::from_secs(15))).unwrap(),
            Duration::from_secs(15)
        );
        assert_eq!(
            resolve_presign_expire(true, 60, "Upload", Some(two_hours)).unwrap(),
            Duration::from_secs(60)
        );

        let err = resolve_presign_expire(false, 3600, "Download", None).unwrap_err();
        assert_eq!(err.code(), ErrorCode::PERMISSION_DENIED);
        assert_eq!(
            err.message(),
            "PRESIGN Download is disabled by server configuration"
        );
    }
}
