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

//! Apache Iceberg storage engine and external catalog integration for Databend.

#![allow(clippy::collapsible_if, clippy::diverging_sub_expression)]

mod catalog;
mod io;
mod meta;
mod read;
mod system;
pub mod table;
mod write;

pub use catalog::ICEBERG_CATALOG;
pub use catalog::IcebergAddColumnPosition;
pub use catalog::IcebergMutableCatalog;
pub use catalog::IcebergMutableCreator;
pub use meta::IcebergCacheEviction;
pub use meta::IcebergCacheEvictionBroadcaster;
pub use meta::append_iceberg_row_id_write_field;
pub use meta::apply_local_iceberg_cache_eviction;
pub use system::IcebergInspectTable;
pub use system::IcebergRowLineageTable;
pub use table::ICEBERG_ENGINE;
pub use table::IcebergTable;
pub use write::IcebergAnalyzeColumnSpec;
pub use write::IcebergCompactionCommitSink;
pub use write::IcebergCompactionPlan;
pub use write::IcebergRowDeleteMeta;
pub use write::IcebergRowDeltaSink;
pub use write::TransformIcebergRowIdPack;
pub use write::TransformIcebergWriteRoute;
