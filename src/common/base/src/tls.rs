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

//! The rustls crypto provider used by every TLS endpoint of a databend process.
//!
//! The provider is aws-lc-rs, restricted to the key exchange groups and the minimum
//! protocol version of a [`TlsPolicy`]. The default policy offers the hybrid
//! post-quantum group `X25519MLKEM768` first.
//!
//! The same TLS stack is reached in two ways:
//!
//! - Configs built by databend itself (the HTTP and MySQL listeners) take the provider
//!   from [`crypto_provider`].
//! - Configs built inside dependencies (tonic, reqwest, mysql_async, ...) take rustls'
//!   process-wide default provider. [`install_crypto_provider`] sets it, and binaries must
//!   call it before anything opens a TLS connection.
//!
//! Note on group order: the order matters only when this process is the TLS client. A
//! rustls server picks the first group in the *client's* list that it supports, so on the
//! server side the list only decides which groups are accepted.

use std::sync::Arc;
use std::sync::OnceLock;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use rustls::ProtocolVersion;
use rustls::SupportedCipherSuite;
use rustls::crypto::CryptoProvider;
use rustls::crypto::SupportedKxGroup;
use rustls::crypto::aws_lc_rs;
use rustls::crypto::aws_lc_rs::kx_group;

/// Key exchange groups in client preference order.
///
/// The hybrid post-quantum group comes first, P-384 is the only classical fallback. The
/// 256-bit curves (X25519, P-256) are left out on purpose:
///
/// - If X25519 were listed, a rustls client would also send the X25519 component of the
///   hybrid key share, and a peer without post-quantum support that picks from the offered
///   key shares (OpenSSL 3.4 and earlier) would choose X25519 over P-384.
/// - As a server, a classical client that only sent an X25519 key share is asked for P-384
///   with a HelloRetryRequest instead.
pub const DEFAULT_KEY_EXCHANGE_GROUPS: [&str; 2] = ["X25519MLKEM768", "secp384r1"];

pub const DEFAULT_MIN_PROTOCOL_VERSION: &str = "1.2";

static PROVIDER: OnceLock<Arc<CryptoProvider>> = OnceLock::new();

/// Which key exchange groups and protocol versions TLS connections may use.
#[derive(Clone, Debug)]
pub struct TlsPolicy {
    kx_groups: Vec<&'static dyn SupportedKxGroup>,
    tls13_only: bool,
}

impl TlsPolicy {
    /// Builds a policy from group names and a minimum protocol version (`1.2` or `1.3`).
    ///
    /// Group names are case-insensitive: `X25519MLKEM768`, `secp256r1MLKEM768`,
    /// `MLKEM768`, `MLKEM1024`, `X25519`, `secp256r1` (or `P-256`), `secp384r1` (or `P-384`).
    pub fn try_create(groups: &[impl AsRef<str>], min_protocol_version: &str) -> Result<Self> {
        let tls13_only = match min_protocol_version.trim() {
            "1.2" => false,
            "1.3" => true,
            other => {
                return Err(ErrorCode::TLSConfigurationFailure(format!(
                    "invalid TLS minimum protocol version {other:?}, expected \"1.2\" or \"1.3\""
                )));
            }
        };

        let mut kx_groups: Vec<&'static dyn SupportedKxGroup> = Vec::with_capacity(groups.len());
        for name in groups {
            let name = name.as_ref().trim();
            let group = lookup_kx_group(name).ok_or_else(|| {
                ErrorCode::TLSConfigurationFailure(format!(
                    "unsupported TLS key exchange group {name:?}, supported groups are: \
                     X25519MLKEM768, secp256r1MLKEM768, MLKEM768, MLKEM1024, X25519, \
                     secp256r1 (P-256), secp384r1 (P-384)"
                ))
            })?;
            if kx_groups.iter().any(|g| g.name() == group.name()) {
                return Err(ErrorCode::TLSConfigurationFailure(format!(
                    "TLS key exchange group {name:?} is listed more than once"
                )));
            }
            kx_groups.push(group);
        }

        if kx_groups.is_empty() {
            return Err(ErrorCode::TLSConfigurationFailure(
                "the list of TLS key exchange groups is empty",
            ));
        }

        // The post-quantum groups exist only in TLS 1.3. Without a classical group a
        // TLS 1.2 handshake can never succeed, so say so instead of failing at runtime.
        if !tls13_only
            && !kx_groups
                .iter()
                .any(|g| g.usable_for_version(ProtocolVersion::TLSv1_2))
        {
            return Err(ErrorCode::TLSConfigurationFailure(
                "none of the TLS key exchange groups can be used with TLS 1.2: \
                 set the minimum protocol version to \"1.3\" or add a classical group",
            ));
        }

        Ok(TlsPolicy {
            kx_groups,
            tls13_only,
        })
    }

    /// An aws-lc-rs provider limited to this policy.
    pub fn crypto_provider(&self) -> CryptoProvider {
        let base = aws_lc_rs::default_provider();
        let cipher_suites = base
            .cipher_suites
            .into_iter()
            .filter(|suite| !self.tls13_only || matches!(suite, SupportedCipherSuite::Tls13(_)))
            .collect();
        CryptoProvider {
            cipher_suites,
            kx_groups: self.kx_groups.clone(),
            ..base
        }
    }
}

impl Default for TlsPolicy {
    fn default() -> Self {
        TlsPolicy::try_create(&DEFAULT_KEY_EXCHANGE_GROUPS, DEFAULT_MIN_PROTOCOL_VERSION)
            .expect("the default TLS policy is valid")
    }
}

fn lookup_kx_group(name: &str) -> Option<&'static dyn SupportedKxGroup> {
    let group = match name.to_ascii_lowercase().as_str() {
        "x25519mlkem768" => kx_group::X25519MLKEM768,
        "secp256r1mlkem768" => kx_group::SECP256R1MLKEM768,
        "mlkem768" => kx_group::MLKEM768,
        "mlkem1024" => kx_group::MLKEM1024,
        "x25519" => kx_group::X25519,
        "secp256r1" | "p-256" => kx_group::SECP256R1,
        "secp384r1" | "p-384" => kx_group::SECP384R1,
        _ => return None,
    };
    Some(group)
}

/// Makes `policy` the provider of this process, including rustls' process-wide default.
///
/// Call it once at startup, before anything opens a TLS connection. It fails if a provider
/// is already in place, because the policy would then not apply to every connection.
pub fn install_crypto_provider(policy: &TlsPolicy) -> Result<()> {
    if PROVIDER.get().is_some() {
        return Err(already_initialized());
    }
    policy.crypto_provider().install_default().map_err(|_| {
        ErrorCode::TLSConfigurationFailure(
            "another rustls crypto provider is already installed as the process default",
        )
    })?;
    let installed = CryptoProvider::get_default()
        .expect("the process default provider was just installed")
        .clone();
    PROVIDER.set(installed).map_err(|_| already_initialized())
}

fn already_initialized() -> ErrorCode {
    ErrorCode::TLSConfigurationFailure(
        "the TLS crypto provider is already initialized; it must be installed before any TLS connection is made",
    )
}

/// The provider of this process.
///
/// If [`install_crypto_provider`] has not been called (tests, embedded use), the default
/// policy is used and installed as rustls' process-wide default as well.
pub fn crypto_provider() -> Arc<CryptoProvider> {
    PROVIDER
        .get_or_init(|| {
            let provider = TlsPolicy::default().crypto_provider();
            match provider.clone().install_default() {
                Ok(()) => CryptoProvider::get_default()
                    .expect("the process default provider was just installed")
                    .clone(),
                Err(_) => {
                    log::warn!(
                        "another rustls crypto provider is already the process default; \
                         TLS configs built by dependencies will use it instead of the databend policy"
                    );
                    Arc::new(provider)
                }
            }
        })
        .clone()
}

/// Makes sure rustls has a process-wide default provider before a dependency builds a TLS
/// config from it (tonic endpoints and servers, reqwest clients).
pub fn ensure_crypto_provider() {
    let _ = crypto_provider();
}
