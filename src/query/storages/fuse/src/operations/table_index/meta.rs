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

//! Table-index definitions and per-block built artifact payloads.

use databend_common_expression::ColumnId;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::TableIndex;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::StatisticsOfSpatialColumns;
use databend_storages_common_table_meta::meta::StatisticsOfVectorColumns;

use crate::io::BloomIndexState;
use crate::io::SpatialIndexResult;
use crate::io::SpatialIndexState;
use crate::io::block_index::PendingVectorIndex;
use crate::operations::table_index::inverted_index::RefreshInvertedIndex;

/// One index's definition, table-schema positions, and optional prepared builder state.
pub(crate) struct IndexSpec {
    pub index: TableIndex,
    pub fields: Vec<usize>,
    pub schema: TableSchemaRef,
    pub inverted: Option<RefreshInvertedIndex>,
}

pub(crate) struct PendingInvertedIndex {
    pub index_name: String,
    pub index_version: String,
    pub location: Location,
    pub data: Vec<u8>,
    pub bundle_size: u64,
    pub total_size: u64,
}

pub(crate) struct BuiltSpatialIndex {
    pub columns: SpatialIndexResult,
    pub stats: Option<StatisticsOfSpatialColumns>,
    pub ids: Vec<ColumnId>,
    pub name: String,
}

pub(crate) struct WrittenVectorIndex {
    pub metas: Vec<BlockIndexMeta>,
    pub statistics: Option<StatisticsOfVectorColumns>,
}

pub(crate) struct PreparedBloomIndex {
    pub state: BloomIndexState,
    pub old_filter_keys: Vec<String>,
}

pub(crate) struct PreparedSpatialIndex {
    pub state: Option<SpatialIndexState>,
    pub stats: Option<StatisticsOfSpatialColumns>,
}

pub(crate) enum IndexArtifact {
    PendingInverted(PendingInvertedIndex),
    PendingVector(PendingVectorIndex),
    Bloom(BloomIndex),
    PreparedBloom(PreparedBloomIndex),
    Spatial(BuiltSpatialIndex),
    PreparedSpatial(PreparedSpatialIndex),
}
