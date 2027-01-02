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

pub const TEST_CA_CERT: &str = "../../../tests/certs/ca.pem";
pub const TEST_SERVER_CERT: &str = "../../../tests/certs/server.pem";
pub const TEST_SERVER_KEY: &str = "../../../tests/certs/server.key";
pub const TEST_CN_NAME: &str = "localhost";

/// Self-signed ECDSA P-384 certificate for "localhost", with its key in SEC1 format as written
/// by `openssl ecparam -name secp384r1 -genkey`.
pub const TEST_EC_SERVER_CERT: &str = "../../../tests/certs/server-ec-sec1.pem";
pub const TEST_EC_SERVER_SEC1_KEY: &str = "../../../tests/certs/server-ec-sec1.key";
