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

pub use semver::Version;

pub type BuildInfoRef = &'static BuildInfo;

/// What identifies a build. It changes with every commit, so the binaries pass it to the services at
/// startup: a library crate that depends on `databend-common-version` is compiled again each time.
#[derive(Debug, Clone)]
pub struct BuildInfo {
    pub semantic: Version,
    pub commit_detail: String,
    pub embedded_license: String,
    pub license_public_key: &'static str,
    pub commit_authors: &'static str,
    pub credits_names: &'static str,
    pub credits_versions: &'static str,
    pub credits_licenses: &'static str,
    pub target_features: &'static str,
    pub build_profile: &'static str,
    pub opt_level: &'static str,
    pub telemetry_endpoint: &'static str,
    pub telemetry_api_key: &'static str,
    pub telemetry_source: &'static str,
}

impl BuildInfo {
    pub fn semver(&self) -> Version {
        self.semantic.clone()
    }

    pub fn udf_client_user_agent(&self) -> String {
        format!("databend-query/{}", self.semantic)
    }
}
