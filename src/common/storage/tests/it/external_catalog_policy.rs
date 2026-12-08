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

use databend_common_exception::ErrorCode;
use databend_common_storage::external_catalog_policy::CloudService;
use databend_common_storage::external_catalog_policy::ensure_catalog_https;
use databend_common_storage::external_catalog_policy::ensure_catalog_region;
use databend_common_storage::external_catalog_policy::ensure_catalog_scheme;
use databend_common_storage::external_catalog_policy::ensure_default_credentials_endpoint;
use databend_common_storage::external_catalog_policy::is_official_endpoint;

#[test]
fn test_catalog_scheme_allowlist_ignores_case() {
    let allowed = ["s3", "abfss"];
    for scheme in ["s3", "S3", "ABFSS"] {
        ensure_catalog_scheme("location scheme", scheme, &allowed).unwrap();
    }
    for scheme in ["fs", "FS", "file", "", "s3n", "abfs"] {
        let err = ensure_catalog_scheme("location scheme", scheme, &allowed).unwrap_err();
        assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE);
        assert!(
            err.message()
                .contains(&format!("insecure storage location scheme `{scheme}`")),
            "{err}"
        );
    }
}

#[test]
fn test_catalog_https_and_region() {
    ensure_catalog_https("endpoint", "https://s3.amazonaws.com").unwrap();
    ensure_catalog_https("endpoint", "s3.amazonaws.com").unwrap();
    let err = ensure_catalog_https("endpoint", " HTTP://127.0.0.1").unwrap_err();
    assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE);

    for region in ["", "us-east-1", "cn-north-1"] {
        ensure_catalog_region("region", region).unwrap();
    }
    for region in ["example.com/", "us-east-1.example.com", "a b"] {
        let err = ensure_catalog_region("region", region).unwrap_err();
        assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{region}");
    }
}

#[test]
fn test_official_endpoints() {
    let cases = [
        (CloudService::Aws, "https://s3.amazonaws.com", true),
        (
            CloudService::Aws,
            "https://s3.us-east-1.amazonaws.com",
            true,
        ),
        (
            CloudService::Aws,
            "https://s3-us-west-2.amazonaws.com",
            true,
        ),
        (
            CloudService::Aws,
            "https://s3-fips.us-east-1.amazonaws.com",
            true,
        ),
        (
            CloudService::Aws,
            "https://s3.dualstack.us-east-1.amazonaws.com",
            true,
        ),
        (
            CloudService::Aws,
            "https://s3.cn-north-1.amazonaws.com.cn",
            true,
        ),
        (
            CloudService::Aws,
            "https://glue.us-east-1.amazonaws.com",
            true,
        ),
        (
            CloudService::Aws,
            "https://s3tables.us-east-1.amazonaws.com",
            true,
        ),
        (CloudService::Aws, "s3.us-east-1.amazonaws.com:443", true),
        (
            CloudService::Aws,
            "https://abc123.execute-api.us-east-1.amazonaws.com",
            false,
        ),
        (
            CloudService::Aws,
            "https://bucket.s3.us-east-1.amazonaws.com",
            false,
        ),
        (
            CloudService::Aws,
            "https://s3.amazonaws.com.example.com",
            false,
        ),
        (
            CloudService::Aws,
            "https://s3.amazonaws.com@example.com",
            false,
        ),
        (CloudService::Aws, "https://minio.example.com", false),
        (CloudService::Aws, "", false),
        (CloudService::Gcs, "https://storage.googleapis.com", true),
        (
            CloudService::Gcs,
            "https://storage.googleapis.com.example.com",
            false,
        ),
        (CloudService::Gcs, "https://example.com", false),
        (
            CloudService::Oss,
            "https://oss-cn-hangzhou.aliyuncs.com",
            true,
        ),
        (
            CloudService::Oss,
            "https://oss-cn-hangzhou-internal.aliyuncs.com",
            true,
        ),
        (
            CloudService::Oss,
            "https://123.cn-hangzhou.fc.aliyuncs.com",
            false,
        ),
        (CloudService::Oss, "https://oss.example.com", false),
        (
            CloudService::Azure,
            "abfss://fs@acct.dfs.core.windows.net/t",
            true,
        ),
        (
            CloudService::Azure,
            "https://acct.blob.core.chinacloudapi.cn",
            true,
        ),
        (
            CloudService::Azure,
            "https://onelake.dfs.fabric.microsoft.com",
            true,
        ),
        (
            CloudService::Azure,
            "abfss://fs@acct.dfs.example.com/t",
            false,
        ),
        (
            CloudService::Azure,
            "abfss://fs@dfs.core.windows.net/t",
            false,
        ),
        (
            CloudService::Dlf,
            "https://cn-hangzhou-vpc.dlf.aliyuncs.com",
            true,
        ),
        (
            CloudService::Dlf,
            "https://cn-hangzhou.dlf.aliyuncs.com",
            true,
        ),
        (
            CloudService::Dlf,
            "https://dlfnext.ap-southeast-1.aliyuncs.com",
            true,
        ),
        (
            CloudService::Dlf,
            "https://dlfnext-vpc.cn-shanghai.aliyuncs.com",
            true,
        ),
        (
            CloudService::Dlf,
            "https://dlf-vpc.cn-beijing.aliyuncs.com",
            true,
        ),
        (CloudService::Dlf, "https://dlf.example.com", false),
        (CloudService::Dlf, "https://dlf.aliyuncs.com", false),
        (
            CloudService::Dlf,
            "https://dlfx.cn-hangzhou.aliyuncs.com",
            false,
        ),
        (CloudService::Dlf, "https://dlf.dlf.aliyuncs.com", false),
        (CloudService::Dlf, "https://x.dlf-vpc.aliyuncs.com", false),
        (
            CloudService::Dlf,
            "https://bucket.cn-hangzhou-vpc.dlf.aliyuncs.com",
            false,
        ),
        (
            CloudService::Dlf,
            "https://dlf-bucket.oss-cn-hangzhou.aliyuncs.com",
            false,
        ),
        (
            CloudService::AzureAuthority,
            "https://login.microsoftonline.com/",
            true,
        ),
        (
            CloudService::AzureAuthority,
            "https://login.example.com",
            false,
        ),
        (
            CloudService::Dlf,
            "https://123.cn-hangzhou.fc.aliyuncs.com",
            false,
        ),
    ];
    check_official_endpoints(&cases);
}

fn check_official_endpoints(cases: &[(CloudService, &str, bool)]) {
    for &(service, endpoint, official) in cases {
        assert_eq!(
            is_official_endpoint(service, endpoint),
            official,
            "{service:?} {endpoint}"
        );
        let res = ensure_default_credentials_endpoint("endpoint", service, endpoint);
        assert_eq!(res.is_ok(), official, "{service:?} {endpoint}");
        if let Err(err) = res {
            assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE);
            assert!(
                err.message().contains("without explicit credentials"),
                "{err}"
            );
        }
    }
}

/// The host is the one the storage client sends requests to, after it
/// completes the endpoint: OpenDAL's S3 service adds `https://` to an
/// endpoint that does not start with `http`.
#[test]
fn test_official_endpoints_use_the_request_host() {
    use CloudService::*;
    check_official_endpoints(&[
        (Aws, "x.example://s3.amazonaws.com", false),
        (Aws, "s3x://s3.amazonaws.com", false),
        (Aws, "httpx.example://s3.amazonaws.com", false),
        (Aws, "HTTPS://s3.amazonaws.com", false),
        (Aws, " https://s3.amazonaws.com", false),
        (Aws, "https://s3.amazonaws.com@x.example", false),
        (Aws, "https://x.example/s3.amazonaws.com", false),
        (Aws, "https://x.example#@s3.amazonaws.com", false),
        (Aws, "https://x.example\\@s3.amazonaws.com", false),
        (Aws, "https://s3.amazonaws.com.", true),
        (Aws, "https://S3.US-EAST-1.AMAZONAWS.COM", true),
        (Aws, "http://s3.amazonaws.com", true),
        (Aws, "s3.amazonaws.com/path", true),
        (Gcs, "x.example://storage.googleapis.com", false),
        (Gcs, "https://storage.googleapis.com@x.example", false),
        (Gcs, "https://x.example/storage.googleapis.com", false),
        (Gcs, "HTTPS://STORAGE.GOOGLEAPIS.COM", true),
        (Gcs, "https://storage.googleapis.com.", true),
        (Oss, "x.example://oss-cn-hangzhou.aliyuncs.com", false),
        (Oss, "https://oss-cn-hangzhou.aliyuncs.com@x.example", false),
        (Oss, "https://x.example/oss-cn-hangzhou.aliyuncs.com", false),
        (Oss, "oss-cn-hangzhou.aliyuncs.com", true),
        (Oss, "HTTPS://OSS-CN-HANGZHOU.ALIYUNCS.COM", true),
        (Azure, "x.example://fs@acct.dfs.core.windows.net/t", false),
        (
            Azure,
            "abfss://acct.dfs.core.windows.net@x.example/t",
            false,
        ),
        (Azure, "ABFSS://fs@ACCT.DFS.CORE.WINDOWS.NET/t", true),
        (
            AzureAuthority,
            "x.example://login.microsoftonline.com",
            false,
        ),
        (
            AzureAuthority,
            "https://login.microsoftonline.com@x.example",
            false,
        ),
        (Dlf, "x.example://cn-hangzhou.dlf.aliyuncs.com", false),
        (Dlf, "https://x.example/cn-hangzhou.dlf.aliyuncs.com", false),
    ]);
}
