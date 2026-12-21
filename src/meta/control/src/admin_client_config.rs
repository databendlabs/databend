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

use anyhow::bail;
use clap::Args;
use databend_meta::Secret;
use serde::Deserialize;
use serde::Serialize;

use crate::admin_token::AdminTokenArgs;

/// Connection settings of the admin HTTP client: the bearer token and, when
/// TLS is enabled, the server root CA and domain name.
#[derive(Clone, Debug, Default)]
pub struct AdminClientConfig {
    /// `None` sends no token.
    pub token: Option<Secret>,
    /// `None` connects in plaintext.
    pub tls: Option<AdminClientTlsConfig>,
}

/// How the admin HTTP client checks the server certificate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminClientTlsConfig {
    /// PEM file with the root CA that signed the admin server certificate.
    /// It is the only CA the client trusts.
    pub ca_cert: String,
    /// Domain name the admin server certificate must be valid for. The client
    /// still connects to the address it is given.
    pub domain_name: String,
}

// Command-line inputs for `AdminClientConfig`. Not a doc comment: clap applies
// a flattened `Args` struct's doc comment as the binary's `about` text.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq, Args)]
#[serde(default)]
pub struct AdminClientConfigArgs {
    #[clap(flatten)]
    token: AdminTokenArgs,

    /// PEM file with the root CA that signed the admin HTTP server certificate.
    /// Set together with --admin-tls-domain-name to connect over TLS.
    #[clap(long, value_name = "PATH", global = true)]
    admin_tls_ca_cert: Option<String>,

    /// Domain name the admin HTTP server certificate must be valid for.
    /// Set together with --admin-tls-ca-cert to connect over TLS.
    #[clap(long, value_name = "DOMAIN", global = true)]
    admin_tls_domain_name: Option<String>,
}

impl AdminClientConfigArgs {
    /// Loads and validates the effective admin HTTP client settings.
    pub fn load(&self) -> anyhow::Result<AdminClientConfig> {
        let token = self.token.load()?;
        let tls = self.load_tls()?;
        Ok(AdminClientConfig { token, tls })
    }

    fn load_tls(&self) -> anyhow::Result<Option<AdminClientTlsConfig>> {
        let ca_cert = self.admin_tls_ca_cert.as_deref();
        let domain_name = self.admin_tls_domain_name.as_deref();
        let (ca_cert, domain_name) = match (ca_cert, domain_name) {
            (None, None) => return Ok(None),
            (Some(ca_cert), Some(domain_name)) => (ca_cert, domain_name),
            _ => bail!("--admin-tls-ca-cert and --admin-tls-domain-name must be set together"),
        };
        if ca_cert.is_empty() {
            bail!("admin TLS CA certificate path must not be empty");
        }
        if domain_name.is_empty() {
            bail!("admin TLS domain name must not be empty");
        }
        Ok(Some(AdminClientTlsConfig {
            ca_cert: ca_cert.to_string(),
            domain_name: domain_name.to_string(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::AdminClientConfig;
    use super::AdminClientConfigArgs;

    /// A command line that flattens the admin client options, as metactl does.
    #[derive(Parser)]
    struct TestCli {
        #[clap(flatten)]
        admin: AdminClientConfigArgs,
    }

    fn load(args: &[&str]) -> anyhow::Result<AdminClientConfig> {
        let mut argv = vec!["metactl"];
        argv.extend_from_slice(args);
        let cli = TestCli::try_parse_from(argv)?;
        cli.admin.load()
    }

    #[test]
    fn test_default_connects_in_plaintext_without_a_token() -> anyhow::Result<()> {
        let config = load(&[])?;

        assert!(config.token.is_none());
        assert!(config.tls.is_none());
        Ok(())
    }

    #[test]
    fn test_ca_cert_and_domain_name_enable_tls() -> anyhow::Result<()> {
        let config = load(&[
            "--admin-tls-ca-cert",
            "ca.pem",
            "--admin-tls-domain-name",
            "meta.internal",
        ])?;

        let tls = config.tls.unwrap();
        assert_eq!(tls.ca_cert, "ca.pem");
        assert_eq!(tls.domain_name, "meta.internal");
        Ok(())
    }

    #[test]
    fn test_reject_one_tls_setting_without_the_other() {
        let want = "--admin-tls-ca-cert and --admin-tls-domain-name must be set together";
        for args in [
            &["--admin-tls-ca-cert", "ca.pem"][..],
            &["--admin-tls-domain-name", "meta.internal"][..],
        ] {
            let error = load(args).unwrap_err();
            assert_eq!(error.to_string(), want, "{args:?}");
        }
    }

    #[test]
    fn test_reject_empty_tls_settings() {
        let cases = [
            (
                ["--admin-tls-ca-cert", "", "--admin-tls-domain-name", "x"],
                "admin TLS CA certificate path must not be empty",
            ),
            (
                [
                    "--admin-tls-ca-cert",
                    "ca.pem",
                    "--admin-tls-domain-name",
                    "",
                ],
                "admin TLS domain name must not be empty",
            ),
        ];
        for (args, want) in cases {
            let error = load(&args).unwrap_err();
            assert_eq!(error.to_string(), want, "{args:?}");
        }
    }
}
