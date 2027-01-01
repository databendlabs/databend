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

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use clap::Parser;
use databend_common_config::Config;
use databend_common_config::InnerConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

#[derive(Parser)]
struct Args {
    #[clap(flatten)]
    config: Config,
}

fn from_args(arguments: &[&str]) -> Result<InnerConfig> {
    let mut args = vec!["databend-query", "--storage-type=memory"];
    args.extend_from_slice(arguments);
    Args::try_parse_from(args).unwrap().config.try_into()
}

/// Loads the config the way the server does: file, then env, then args.
fn from_file(storage: &str) -> Result<InnerConfig> {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "external_storage_policy_{}_{}.toml",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(&path, format!("[storage]\ntype = 'memory'\n{storage}\n")).unwrap();
    let args = Args::try_parse_from(["databend-query"]).unwrap();
    let config = args.config.merge(path.to_str().unwrap());
    std::fs::remove_file(&path).unwrap();
    config?.try_into()
}

#[test]
fn test_external_storage_policy_defaults_keep_behavior() -> Result<()> {
    for config in [InnerConfig::default(), from_args(&[])?, from_file("")?] {
        assert!(!config.storage.external_credential_chain);
        assert_eq!(config.storage.allowed_external_schemes, None);
        assert_eq!(config.storage.inline_location_roles, None);
    }
    Ok(())
}

#[test]
fn test_external_storage_policy_from_file() -> Result<()> {
    let config = from_file(
        "allow_insecure = false\n\
        external_credential_chain = true\n\
        allowed_external_schemes = ['S3', 's3', 'https']\n\
        inline_location_roles = ['account_admin', 'inline_location_user']",
    )?;
    assert!(config.storage.external_credential_chain);
    assert_eq!(
        config.storage.allowed_external_schemes,
        Some(vec!["https".to_string(), "s3".to_string()])
    );
    assert_eq!(
        config.storage.inline_location_roles,
        Some(vec![
            "account_admin".to_string(),
            "inline_location_user".to_string()
        ])
    );

    // An empty list is a restriction, unlike an unset one.
    let config = from_file("allowed_external_schemes = []\ninline_location_roles = []")?;
    assert_eq!(config.storage.allowed_external_schemes, Some(vec![]));
    assert_eq!(config.storage.inline_location_roles, Some(vec![]));

    for scheme in ["s4", "fs", "file", " FS "] {
        let err = from_file(&format!("allowed_external_schemes = ['s3', '{scheme}']")).unwrap_err();
        assert_eq!(err.code(), ErrorCode::INVALID_CONFIG, "{scheme:?}");
    }
    Ok(())
}

#[test]
fn test_external_storage_policy_from_args() -> Result<()> {
    let config = from_args(&[
        "--storage-external-credential-chain",
        "--storage-allowed-external-schemes",
        "s3",
        "--storage-inline-location-roles",
    ])?;
    assert!(config.storage.external_credential_chain);
    assert_eq!(
        config.storage.allowed_external_schemes,
        Some(vec!["s3".to_string()])
    );
    assert_eq!(config.storage.inline_location_roles, Some(vec![]));

    let err = from_args(&["--storage-allowed-external-schemes", "fs"]).unwrap_err();
    assert_eq!(err.code(), ErrorCode::INVALID_CONFIG);
    Ok(())
}
