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

mod aws_commit;
mod builder;
pub(crate) mod commit_client;
pub(crate) mod credential;
mod database;
mod mutable_catalog;
mod policy;
mod properties;
mod rest_catalog;
mod rest_session;
mod schema_evolution;
pub(crate) mod staged_ctas;

pub use mutable_catalog::ICEBERG_CATALOG;
pub use mutable_catalog::IcebergMutableCatalog;
pub use mutable_catalog::IcebergMutableCreator;
pub use schema_evolution::IcebergAddColumnPosition;
