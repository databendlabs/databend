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

use databend_common_catalog::table::NavigationPoint;
use databend_common_catalog::table::QualifiedTableId;
use databend_common_exception::ErrorCode;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::tenant::Tenant;

#[derive(Clone, Debug)]
pub struct CreateStreamPlan {
    pub create_option: CreateOption,
    pub tenant: Tenant,
    pub catalog: String,
    pub database: String,
    pub stream_name: String,
    pub table_database: String,
    pub table_name: String,
    pub navigation: Option<NavigationPoint>,
    pub append_only: bool,
    pub comment: Option<String>,
}

#[derive(Clone, Debug)]
pub struct DropStreamPlan {
    pub if_exists: bool,
    pub tenant: Tenant,
    pub catalog: String,
    pub database: String,
    pub stream_name: String,
    /// The stream that the binder resolved, which the access check and the drop both use, so
    /// that a stream replaced in between is not dropped instead. `None` if IF EXISTS found none.
    pub stream: Option<QualifiedTableId>,
}

impl DropStreamPlan {
    pub fn unknown_stream(&self) -> ErrorCode {
        ErrorCode::UnknownStream(format!(
            "unknown stream `{}`.`{}` in catalog '{}'",
            self.database, self.stream_name, self.catalog
        ))
    }
}
