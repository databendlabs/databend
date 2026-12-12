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

use databend_common_base::tls::crypto_provider;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use rustls::ServerConfig;
use rustls_pki_types::CertificateDer;
use rustls_pki_types::PrivateKeyDer;
use rustls_pki_types::pem::PemObject;

#[derive(Default)]
pub struct MySQLTlsConfig {
    cert_path: String,
    key_path: String,
}

impl MySQLTlsConfig {
    pub fn new(cert_path: String, key_path: String) -> Self {
        Self {
            cert_path,
            key_path,
        }
    }

    fn enabled(&self) -> bool {
        !self.cert_path.is_empty() && !self.key_path.is_empty()
    }

    pub fn setup(&self) -> Result<Option<ServerConfig>> {
        if !self.enabled() {
            return Ok(None);
        }

        let certs = CertificateDer::pem_file_iter(&self.cert_path)
            .and_then(|iter| iter.collect::<std::result::Result<Vec<_>, _>>())
            .map_err(|err| {
                ErrorCode::TLSConfigurationFailure(format!("{}: {err}", self.cert_path))
            })?;
        if certs.is_empty() {
            return Err(ErrorCode::TLSConfigurationFailure(format!(
                "no certificate found in {}",
                self.cert_path
            )));
        }

        // PKCS#1, PKCS#8 and SEC1 keys.
        let key = PrivateKeyDer::from_pem_file(&self.key_path).map_err(|err| {
            ErrorCode::TLSConfigurationFailure(format!("{}: {err}", self.key_path))
        })?;

        let config = ServerConfig::builder_with_provider(crypto_provider())
            .with_safe_default_protocol_versions()
            .map_err(|err| ErrorCode::TLSConfigurationFailure(err.to_string()))?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|err| ErrorCode::TLSConfigurationFailure(err.to_string()))?;

        Ok(Some(config))
    }
}
