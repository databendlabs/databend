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

use std::net::SocketAddr;
use std::sync::Arc;

use databend_common_base::tls::crypto_provider;
use rustls::ClientConfig;
use rustls::NamedGroup;
use rustls::ProtocolVersion;
use rustls::RootCertStore;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::ServerName;
use rustls::pki_types::pem::PemObject;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::tests::tls_constants::TEST_CA_CERT;
use crate::tests::tls_constants::TEST_CN_NAME;

/// Completes a TLS handshake with `addr` using the databend crypto provider and returns the
/// negotiated key exchange group and protocol version.
pub async fn probe_tls(addr: SocketAddr) -> anyhow::Result<(NamedGroup, ProtocolVersion)> {
    handshake(TcpStream::connect(addr).await?, TEST_CA_CERT).await
}

/// Like [`probe_tls`], for a MySQL listener: TLS starts after the server greeting and an
/// SSLRequest packet.
pub async fn probe_mysql_tls(
    addr: SocketAddr,
    ca_cert: &str,
) -> anyhow::Result<(NamedGroup, ProtocolVersion)> {
    const CLIENT_PROTOCOL_41: u32 = 0x0200;
    const CLIENT_SSL: u32 = 0x0800;
    const CLIENT_SECURE_CONNECTION: u32 = 0x8000;
    const MAX_PACKET_SIZE: u32 = 1 << 24;
    const UTF8MB4: u8 = 45;

    let mut tcp = TcpStream::connect(addr).await?;

    // Packet header: 3 bytes payload length, 1 byte sequence id.
    let mut header = [0; 4];
    tcp.read_exact(&mut header).await?;
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]);
    tcp.read_exact(&mut vec![0; len as usize]).await?;

    let mut ssl_request = vec![32, 0, 0, 1];
    ssl_request.extend((CLIENT_PROTOCOL_41 | CLIENT_SSL | CLIENT_SECURE_CONNECTION).to_le_bytes());
    ssl_request.extend(MAX_PACKET_SIZE.to_le_bytes());
    ssl_request.push(UTF8MB4);
    ssl_request.extend([0; 23]);
    tcp.write_all(&ssl_request).await?;

    handshake(tcp, ca_cert).await
}

async fn handshake(tcp: TcpStream, ca_cert: &str) -> anyhow::Result<(NamedGroup, ProtocolVersion)> {
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(ca_cert)? {
        roots.add(cert?)?;
    }
    let config = ClientConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();

    let tls = TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from(TEST_CN_NAME)?, tcp)
        .await?;
    let (_, conn) = tls.get_ref();
    Ok((
        conn.negotiated_key_exchange_group()
            .map(|group| group.name())
            .ok_or_else(|| anyhow::anyhow!("no key exchange group negotiated"))?,
        conn.protocol_version()
            .ok_or_else(|| anyhow::anyhow!("no protocol version negotiated"))?,
    ))
}
