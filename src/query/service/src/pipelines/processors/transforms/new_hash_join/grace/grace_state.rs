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

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use databend_common_exception::Result;
use databend_common_expression::DataSchemaRef;
use databend_common_storage::DataOperator;
use databend_common_storages_parquet::ReadSettings;
use parquet::file::metadata::RowGroupMetaData;

use crate::pipelines::processors::transforms::new_hash_join::common::CStyleCell;
use crate::sessions::QueryContext;
use crate::spillers::SpillTarget;
use crate::spillers::SpillsBufferPool;
use crate::spillers::SpillsDataReader;

#[derive(Clone, Debug)]
pub struct SpillMetadata {
    pub path: String,
    pub row_groups: Vec<RowGroupMetaData>,
}

impl SpillMetadata {
    /// Reads the row groups in order, one block each.
    pub fn reader(self, schema: DataSchemaRef, settings: ReadSettings) -> Result<SpillsDataReader> {
        let data_operator = DataOperator::instance();
        SpillsBufferPool::instance().reader(
            data_operator.spill_operator(),
            self.path,
            schema,
            self.row_groups,
            SpillTarget::from_storage_params(data_operator.spill_params()),
            settings,
        )
    }
}

pub struct GraceHashJoinState {
    pub mutex: Mutex<()>,
    pub ctx: Arc<QueryContext>,
    pub finished: CStyleCell<bool>,
    pub restore_partition: CStyleCell<Option<usize>>,
    pub restore_build_queue: CStyleCell<VecDeque<SpillMetadata>>,
    pub restore_probe_queue: CStyleCell<VecDeque<SpillMetadata>>,
    pub build_row_groups: CStyleCell<BTreeMap<usize, Vec<SpillMetadata>>>,
    pub probe_row_groups: CStyleCell<BTreeMap<usize, Vec<SpillMetadata>>>,
}

impl GraceHashJoinState {
    pub fn create(ctx: Arc<QueryContext>) -> Arc<GraceHashJoinState> {
        Arc::from(GraceHashJoinState {
            ctx,
            mutex: Mutex::new(()),
            finished: CStyleCell::new(false),
            build_row_groups: CStyleCell::new(BTreeMap::new()),
            probe_row_groups: CStyleCell::new(BTreeMap::new()),
            restore_build_queue: CStyleCell::new(VecDeque::new()),
            restore_probe_queue: CStyleCell::new(VecDeque::new()),
            restore_partition: CStyleCell::new(None),
        })
    }

    /// The `index`-th spilled build file. The files stay listed until the probe input is finished.
    pub fn build_file(&self, index: usize) -> Option<SpillMetadata> {
        let locked = self.mutex.lock();
        let _locked = locked.unwrap_or_else(PoisonError::into_inner);
        self.build_row_groups.values().flatten().nth(index).cloned()
    }
}
