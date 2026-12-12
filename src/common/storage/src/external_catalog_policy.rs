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

//! Storage checks for external catalogs (Iceberg, Paimon), whose storage
//! options come from SQL or from the catalog server instead of server config.
//!
//! Callers skip them when `storage.allow_insecure` is set, as stages do with
//! `ensure_secure_storage_params`. Like stages, which turn off the credential
//! chain for user locations, the node's default credentials are only used with
//! the official endpoints of a cloud service.

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use crate::operator::is_official_azure_endpoint;
use crate::operator::is_valid_s3_region;
use crate::operator::sanitize_gcs_service_account;

/// A cloud service that the node's default credentials may be sent to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloudService {
    /// S3, Glue and S3 Tables.
    Aws,
    Gcs,
    Oss,
    Azure,
    /// Microsoft Entra ID, which issues Azure tokens.
    AzureAuthority,
    /// Alibaba Cloud DLF, the REST catalog service of Paimon.
    Dlf,
}

/// Rejects a storage `scheme` that is not in `allowed`, ignoring case.
pub fn ensure_catalog_scheme(what: &str, scheme: &str, allowed: &[&str]) -> Result<()> {
    if allowed.iter().any(|s| s.eq_ignore_ascii_case(scheme)) {
        return Ok(());
    }
    Err(insecure(format!("{what} `{scheme}`")))
}

/// Rejects an endpoint over plain http.
pub fn ensure_catalog_https(what: &str, endpoint: &str) -> Result<()> {
    if endpoint
        .trim_start()
        .to_ascii_lowercase()
        .starts_with("http://")
    {
        return Err(insecure(format!("{what} over http")));
    }
    Ok(())
}

/// Rejects an S3 region that is not a single DNS label: without an endpoint,
/// the S3 host is built from it.
pub fn ensure_catalog_region(what: &str, region: &str) -> Result<()> {
    if is_valid_s3_region(region) {
        return Ok(());
    }
    Err(insecure(format!("{what} {region:?}")))
}

/// Rejects an endpoint that would get the node's default credentials unless
/// it is an official endpoint of `service`.
pub fn ensure_default_credentials_endpoint(
    what: &str,
    service: CloudService,
    endpoint: &str,
) -> Result<()> {
    if is_official_endpoint(service, endpoint) {
        return Ok(());
    }
    Err(ErrorCode::StorageInsecure(format!(
        "{what} `{endpoint}` without explicit credentials is not allowed, set the credentials in the catalog options or set storage.allow_insecure to enable it"
    )))
}

/// Rejects a GCS credential that is not a base64 encoded service account key,
/// as stages do, and returns the key with only the fields signing needs.
pub fn sanitize_catalog_gcs_credential(what: &str, credential: &str) -> Result<String> {
    sanitize_gcs_service_account(credential)
        .map_err(|err| ErrorCode::StorageInsecure(format!("{what}: {err}")))
}

/// Whether `endpoint`, a URL or a bare host, is an official endpoint of
/// `service`: the host that the storage client of `service` sends requests
/// to is one of the service's own hosts.
pub fn is_official_endpoint(service: CloudService, endpoint: &str) -> bool {
    let Some(host) = endpoint_host(service, endpoint) else {
        return false;
    };
    match service {
        CloudService::Aws => is_official_aws_host(&host),
        CloudService::Gcs => host == "storage.googleapis.com",
        CloudService::Oss => host
            .strip_suffix(".aliyuncs.com")
            .is_some_and(|label| !label.contains('.') && label.starts_with("oss-")),
        CloudService::Azure => is_official_azure_endpoint(&host) || is_onelake_host(&host),
        CloudService::AzureAuthority => matches!(
            host.as_str(),
            "login.microsoftonline.com"
                | "login.microsoftonline.us"
                | "login.chinacloudapi.cn"
                | "login.partner.microsoftonline.cn"
        ),
        CloudService::Dlf => is_official_dlf_host(&host),
    }
}

/// Alibaba Cloud DLF endpoints, public or VPC:
/// `<region>[-vpc].dlf.aliyuncs.com` (Paimon REST) and
/// `{dlf,dlfnext}[-vpc].<region>.aliyuncs.com` (DLF API).
fn is_official_dlf_host(host: &str) -> bool {
    let Some(rest) = host.strip_suffix(".aliyuncs.com") else {
        return false;
    };
    let is_region = |label: &str| {
        // `cn-hangzhou`, `ap-southeast-1`.
        let bytes = label.as_bytes();
        bytes.len() > 3
            && bytes[..2].iter().all(u8::is_ascii_lowercase)
            && bytes[2] == b'-'
            && bytes[3..]
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
            && !label.ends_with('-')
    };
    match rest.split('.').collect::<Vec<_>>()[..] {
        [region, "dlf"] => is_region(region.strip_suffix("-vpc").unwrap_or(region)),
        [service, region] => {
            matches!(service, "dlf" | "dlf-vpc" | "dlfnext" | "dlfnext-vpc") && is_region(region)
        }
        _ => false,
    }
}

fn insecure(what: String) -> ErrorCode {
    ErrorCode::StorageInsecure(format!(
        "insecure storage {what} is not allowed, set storage.allow_insecure to enable it"
    ))
}

/// The lower-cased host that requests to `endpoint` go to, completing the
/// endpoint as the storage client of `service` does. `None` if the endpoint
/// is not an HTTP(S) URL or a bare `host[:port]`.
fn endpoint_host(service: CloudService, endpoint: &str) -> Option<String> {
    let host = match service {
        // OpenDAL's S3 service keeps an endpoint that starts with `http`
        // as is, and adds `https://` to any other.
        CloudService::Aws => {
            let url = if endpoint.starts_with("http") {
                endpoint.to_string()
            } else {
                format!("https://{endpoint}")
            };
            http_url_host(&url, &[])?
        }
        // OpenDAL's OSS service parses the endpoint as an HTTP URI and
        // adds `https://` without a scheme.
        CloudService::Oss => {
            let uri = endpoint.trim().parse::<http::Uri>().ok()?;
            if !matches!(uri.scheme_str(), None | Some("http") | Some("https")) {
                return None;
            }
            uri.host()?.to_string()
        }
        // Azure locations name the storage host with their own schemes.
        CloudService::Azure => http_url_host(endpoint.trim(), &["abfs", "abfss", "wasb", "wasbs"])?,
        CloudService::Gcs | CloudService::AzureAuthority | CloudService::Dlf => {
            let endpoint = endpoint.trim();
            if endpoint.contains("://") {
                http_url_host(endpoint, &[])?
            } else {
                http_url_host(&format!("https://{endpoint}"), &[])?
            }
        }
    };
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    (!host.is_empty()).then_some(host)
}

/// The host of an `http`, `https` or `other_schemes` URL.
fn http_url_host(url: &str, other_schemes: &[&str]) -> Option<String> {
    let url = url::Url::parse(url).ok()?;
    let scheme = url.scheme();
    if scheme != "http" && scheme != "https" && !other_schemes.contains(&scheme) {
        return None;
    }
    url.host_str().map(str::to_string)
}

/// `<service>[.dualstack][.<region>].amazonaws.com[.cn]` for S3, Glue and S3
/// Tables, including the FIPS and legacy `s3-<region>` forms.
fn is_official_aws_host(host: &str) -> bool {
    let Some(rest) = host
        .strip_suffix(".amazonaws.com")
        .or_else(|| host.strip_suffix(".amazonaws.com.cn"))
    else {
        return false;
    };
    let labels: Vec<&str> = rest.split('.').collect();
    let Some((service, tail)) = labels.split_first() else {
        return false;
    };
    let service = service.strip_suffix("-fips").unwrap_or(service);
    let known_service = matches!(service, "s3" | "glue" | "s3tables") || service.starts_with("s3-");
    let known_tail = match tail {
        [] => true,
        [region] | ["dualstack", region] => is_valid_s3_region(region) && !region.is_empty(),
        _ => false,
    };
    known_service && known_tail
}

/// Microsoft Fabric OneLake: `[<region>-]onelake.{dfs,blob}.fabric.microsoft.com`.
fn is_onelake_host(host: &str) -> bool {
    [".dfs.fabric.microsoft.com", ".blob.fabric.microsoft.com"]
        .iter()
        .any(|suffix| {
            host.strip_suffix(suffix)
                .is_some_and(|name| !name.contains('.') && name.ends_with("onelake"))
        })
}
