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

use databend_common_exception::Result;
use databend_common_expression::DataBlock;

use crate::MemorySettings;

/// A prefetched spill block, decoded on the consuming processor's thread.
pub trait SpillReader: Send {
    fn read(self) -> Result<DataBlock>;
}

pub trait SortSpiller: Clone + Send + Sync + 'static {
    type Reader: SpillReader;

    /// Writes `blocks` as one block, and returns the path to read it from.
    fn spill(&self, blocks: Vec<DataBlock>) -> Result<String>;
    fn reader(&self, location: &str) -> Result<Self::Reader>;
    fn memory_settings(&self) -> &MemorySettings;
}
