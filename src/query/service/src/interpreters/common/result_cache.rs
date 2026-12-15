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

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_settings::Settings;
use databend_common_storages_basic::gen_result_cache_key;
use sha2::Digest;
use sha2::Sha256;

/// The query result cache key of a query, from `formatted_ast`, its SQL, the key extras that
/// binding and planning added, and the settings of the query.
///
/// Settings change what functions compute, e.g. the time zone of a timestamp cast to a string
/// or the rounding of a decimal cast, so a result is reused only under the same settings. They
/// are read now, as the query runs, so that a cached plan, which skips binding, and a setting
/// changed by another session or globally key the result as it is computed.
pub fn result_cache_key(ctx: &dyn TableContext, formatted_ast: &str) -> Result<String> {
    let extras = ctx.result_cache_state().cache_key_extras();
    let settings = settings_digest(&ctx.get_settings());
    let key_source = if extras.is_empty() {
        format!("{formatted_ast}|settings:{settings}")
    } else {
        format!("{formatted_ast}|{}|settings:{settings}", extras.join("|"))
    };
    Ok(gen_result_cache_key(&key_source))
}

/// A digest of the value of every setting, except those of the query result cache itself:
/// `query_result_cache_allow_inconsistent`, for one, asks to read a result cached under other
/// settings.
fn settings_digest(settings: &Settings) -> String {
    let mut hasher = Sha256::new();
    for item in settings {
        if item.name == "enable_query_result_cache" || item.name.starts_with("query_result_cache_")
        {
            continue;
        }
        hasher.update(item.name.as_bytes());
        hasher.update(b"=");
        hasher.update(format!("{:?}", item.user_value).as_bytes());
        hasher.update(b"\n");
    }
    format!("{:x}", hasher.finalize())
}
