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

use std::collections::HashMap;
use std::sync::RwLock;

use databend_storages_common_table_meta::meta::Location;

#[derive(Default)]
pub struct SegmentLocationsState {
    locations: RwLock<HashMap<u64, Vec<Location>>>,
}

impl SegmentLocationsState {
    pub fn extend(&self, table_id: u64, locations: impl IntoIterator<Item = Location>) {
        self.locations
            .write()
            .unwrap()
            .entry(table_id)
            .or_default()
            .extend(locations);
    }

    pub fn get(&self, table_id: u64) -> Vec<Location> {
        self.locations
            .read()
            .unwrap()
            .get(&table_id)
            .cloned()
            .unwrap_or_default()
    }
}
