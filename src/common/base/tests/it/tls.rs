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

use databend_common_base::tls::DEFAULT_KEY_EXCHANGE_GROUPS;
use databend_common_base::tls::TlsPolicy;
use databend_common_base::tls::crypto_provider;
use rustls::ClientConfig;
use rustls::ClientConnection;
use rustls::HandshakeKind;
use rustls::NamedGroup;
use rustls::ProtocolVersion;
use rustls::RootCertStore;
use rustls::ServerConfig;
use rustls::ServerConnection;
use rustls::SupportedProtocolVersion;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::PrivateKeyDer;
use rustls::pki_types::ServerName;
use rustls::pki_types::pem::PemObject;

const CA_CERT: &[u8] = include_bytes!("../../../../../tests/certs/ca.pem");
const SERVER_CERT: &[u8] = include_bytes!("../../../../../tests/certs/server.pem");
const SERVER_KEY: &[u8] = include_bytes!("../../../../../tests/certs/server.key");

fn policy(groups: &[&str], min_version: &str) -> TlsPolicy {
    TlsPolicy::try_create(groups, min_version).unwrap()
}

fn server_config(policy: &TlsPolicy) -> ServerConfig {
    let certs = CertificateDer::pem_slice_iter(SERVER_CERT)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(SERVER_KEY).unwrap();
    ServerConfig::builder_with_provider(Arc::new(policy.crypto_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap()
}

fn client_config(
    policy: &TlsPolicy,
    versions: &[&'static SupportedProtocolVersion],
) -> ClientConfig {
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(CA_CERT) {
        roots.add(cert.unwrap()).unwrap();
    }
    ClientConfig::builder_with_provider(Arc::new(policy.crypto_provider()))
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth()
}

/// Runs a handshake in memory and returns the server side of the connection.
fn handshake(client: ClientConfig, server: ServerConfig) -> Result<ServerConnection, String> {
    let name = ServerName::try_from("localhost").unwrap();
    let mut client = ClientConnection::new(Arc::new(client), name).map_err(|e| e.to_string())?;
    let mut server = ServerConnection::new(Arc::new(server)).map_err(|e| e.to_string())?;

    while client.is_handshaking() || server.is_handshaking() {
        let mut progressed = false;
        while client.wants_write() {
            let mut buf = Vec::new();
            client.write_tls(&mut buf).unwrap();
            server.read_tls(&mut buf.as_slice()).unwrap();
            server.process_new_packets().map_err(|e| e.to_string())?;
            progressed = true;
        }
        while server.wants_write() {
            let mut buf = Vec::new();
            server.write_tls(&mut buf).unwrap();
            client.read_tls(&mut buf.as_slice()).unwrap();
            client.process_new_packets().map_err(|e| e.to_string())?;
            progressed = true;
        }
        if !progressed {
            return Err("handshake stalled".to_string());
        }
    }
    Ok(server)
}

fn negotiated(server: &ServerConnection) -> (NamedGroup, ProtocolVersion, HandshakeKind) {
    (
        server.negotiated_key_exchange_group().unwrap().name(),
        server.protocol_version().unwrap(),
        server.handshake_kind().unwrap(),
    )
}

const BOTH: &[&SupportedProtocolVersion] = &[&rustls::version::TLS13, &rustls::version::TLS12];

#[test]
fn test_default_policy_negotiates_hybrid_post_quantum() {
    let default = TlsPolicy::default();
    let server = handshake(client_config(&default, BOTH), server_config(&default)).unwrap();
    assert_eq!(
        negotiated(&server),
        (
            NamedGroup::X25519MLKEM768,
            ProtocolVersion::TLSv1_3,
            HandshakeKind::Full
        )
    );
}

#[test]
fn test_default_classical_fallback_keeps_ring_groups() {
    // Peers without post-quantum support that could connect to the ring provider still
    // connect with the default policy.
    let classical_server = policy(&["X25519", "secp256r1", "secp384r1"], "1.2");
    let server = handshake(
        client_config(&TlsPolicy::default(), BOTH),
        server_config(&classical_server),
    )
    .unwrap();
    assert_eq!(negotiated(&server).0, NamedGroup::X25519);

    let p256_only = policy(&["secp256r1"], "1.2");
    let server = handshake(
        client_config(&TlsPolicy::default(), BOTH),
        server_config(&p256_only),
    )
    .unwrap();
    assert_eq!(negotiated(&server).0, NamedGroup::secp256r1);
}

#[test]
fn test_strict_policy_falls_back_to_p384_only() {
    // Without the 256-bit curves, a peer without post-quantum support gets P-384.
    let strict = policy(&["X25519MLKEM768", "secp384r1"], "1.2");
    let classical_server = policy(&["X25519", "secp256r1", "secp384r1"], "1.2");
    let server = handshake(
        client_config(&strict, BOTH),
        server_config(&classical_server),
    )
    .unwrap();
    assert_eq!(negotiated(&server).0, NamedGroup::secp384r1);

    // A peer with neither post-quantum support nor P-384 is refused.
    let x25519_only = policy(&["X25519", "secp256r1"], "1.2");
    assert!(handshake(client_config(&strict, BOTH), server_config(&x25519_only)).is_err());
}

#[test]
fn test_server_follows_client_order() {
    // The server lists P-384 first, the client X25519: the client's order wins.
    let server_policy = policy(&["secp384r1", "X25519"], "1.2");
    let client_policy = policy(&["X25519", "secp384r1"], "1.2");
    let server = handshake(
        client_config(&client_policy, BOTH),
        server_config(&server_policy),
    )
    .unwrap();
    assert_eq!(negotiated(&server).0, NamedGroup::X25519);
}

#[test]
fn test_server_retries_x25519_client_with_p384_without_x25519() {
    // A classical client that prefers X25519 and sends only an X25519 key share.
    let client_policy = policy(&["X25519", "secp384r1"], "1.2");

    // The default server accepts it as is.
    let server = handshake(
        client_config(&client_policy, BOTH),
        server_config(&TlsPolicy::default()),
    )
    .unwrap();
    assert_eq!(
        negotiated(&server),
        (
            NamedGroup::X25519,
            ProtocolVersion::TLSv1_3,
            HandshakeKind::Full
        )
    );

    // A server without X25519 asks for P-384 with a HelloRetryRequest.
    let strict = policy(&["X25519MLKEM768", "secp384r1"], "1.2");
    let server = handshake(client_config(&client_policy, BOTH), server_config(&strict)).unwrap();
    assert_eq!(
        negotiated(&server),
        (
            NamedGroup::secp384r1,
            ProtocolVersion::TLSv1_3,
            HandshakeKind::FullWithHelloRetryRequest
        )
    );
}

#[test]
fn test_pure_post_quantum_mlkem1024() {
    let pq_only = policy(&["MLKEM1024"], "1.3");
    let server = handshake(client_config(&pq_only, BOTH), server_config(&pq_only)).unwrap();
    assert_eq!(
        negotiated(&server),
        (
            NamedGroup::MLKEM1024,
            ProtocolVersion::TLSv1_3,
            HandshakeKind::Full
        )
    );

    // A client without ML-KEM cannot connect.
    let classical = policy(&["X25519", "secp384r1"], "1.2");
    assert!(handshake(client_config(&classical, BOTH), server_config(&pq_only)).is_err());
}

#[test]
fn test_tls12() {
    let default = TlsPolicy::default();
    let tls12 = &[&rustls::version::TLS12];

    let server = handshake(client_config(&default, tls12), server_config(&default)).unwrap();
    assert_eq!(
        negotiated(&server).1,
        ProtocolVersion::TLSv1_2,
        "TLS 1.2 is accepted by default"
    );
    assert_eq!(negotiated(&server).0, NamedGroup::X25519);

    let tls13_only = policy(&DEFAULT_KEY_EXCHANGE_GROUPS, "1.3");
    assert!(handshake(client_config(&default, tls12), server_config(&tls13_only)).is_err());
}

#[test]
fn test_invalid_policies() {
    let cases: &[(&[&str], &str, &str)] = &[
        (&[], "1.2", "empty"),
        (&["X448"], "1.2", "unsupported TLS key exchange group"),
        (&["X25519", "x25519"], "1.2", "more than once"),
        (&["P-384", "secp384r1"], "1.2", "more than once"),
        (&["X25519MLKEM768"], "1.2", "TLS 1.2"),
        (&["X25519"], "1.1", "minimum protocol version"),
    ];
    for (groups, min_version, expected) in cases {
        let err = TlsPolicy::try_create(groups, min_version).unwrap_err();
        assert!(
            err.message().contains(expected),
            "{groups:?} {min_version}: {}",
            err.message()
        );
    }

    let aliases = policy(&["p-256", "SECP384R1", "x25519mlkem768"], "1.2");
    let names: Vec<_> = aliases
        .crypto_provider()
        .kx_groups
        .iter()
        .map(|g| g.name())
        .collect();
    assert_eq!(names, vec![
        NamedGroup::secp256r1,
        NamedGroup::secp384r1,
        NamedGroup::X25519MLKEM768
    ]);
}

#[test]
fn test_crypto_provider_installs_process_default() {
    let provider = crypto_provider();
    assert_eq!(provider.kx_groups[0].name(), NamedGroup::X25519MLKEM768);

    let process_default = CryptoProvider::get_default().unwrap();
    assert!(Arc::ptr_eq(&provider, process_default));
}
