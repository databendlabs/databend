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

// Logs from this module will show up as "[HTTP-SESSION] ...".
databend_common_tracing::register_module_tag!("[HTTP-SESSION]");

mod client_session_manager;
pub mod login_handler;
pub(crate) mod logout_handler;

use std::collections::BTreeMap;

pub use client_session_manager::ClientSessionManager;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_settings::Settings;
use log::warn;

pub(super) fn apply_session_settings(
    settings: &Settings,
    values: &BTreeMap<String, String>,
) -> Result<()> {
    for (name, value) in values {
        if let Err(err) = settings.set_setting(name.clone(), value.clone()) {
            if err.code() != ErrorCode::UNKNOWN_VARIABLE {
                return Err(err);
            }
            warn!("Unknown session setting ignored: {name}");
        }
    }
    Ok(())
}
