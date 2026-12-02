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

use std::sync::RwLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use databend_common_expression::types::date::date_to_string;

pub struct ResultCacheState {
    partitions_shas: RwLock<Vec<String>>,
    cache_key_extras: RwLock<Vec<String>>,
    /// The date the query started on, as days since the epoch, when the result depends on it.
    current_date: RwLock<Option<i32>>,
    cacheable: AtomicBool,
}

impl Default for ResultCacheState {
    fn default() -> Self {
        Self {
            partitions_shas: Default::default(),
            cache_key_extras: Default::default(),
            current_date: Default::default(),
            cacheable: AtomicBool::new(true),
        }
    }
}

impl ResultCacheState {
    pub fn add_partitions_sha(&self, sha: String) {
        let mut shas = self.partitions_shas.write().unwrap();
        if !shas.contains(&sha) {
            shas.push(sha);
        }
    }

    pub fn partitions_shas(&self) -> Vec<String> {
        let mut shas = self.partitions_shas.read().unwrap().clone();
        shas.sort();
        shas
    }

    pub fn add_cache_key_extra(&self, extra: String) {
        let mut extras = self.cache_key_extras.write().unwrap();
        if !extras.contains(&extra) {
            extras.push(extra);
        }
    }

    pub fn cache_key_extras(&self) -> Vec<String> {
        let mut extras = self.cache_key_extras.read().unwrap().clone();
        if let Some(date) = self.current_date() {
            extras.push(format!("current_date:{}", date_to_string(date)));
        }
        extras.sort();
        extras
    }

    /// Records that the result depends on `today`, the date the query started on in the session
    /// time zone, e.g. through `today()`. The date becomes part of the cache key, so the result
    /// is reused only by the queries that start on the same date.
    pub fn set_current_date(&self, today: i32) {
        *self.current_date.write().unwrap() = Some(today);
    }

    pub fn current_date(&self) -> Option<i32> {
        *self.current_date.read().unwrap()
    }

    pub fn cacheable(&self) -> bool {
        self.cacheable.load(Ordering::Acquire)
    }

    pub fn set_cacheable(&self, cacheable: bool) {
        self.cacheable.store(cacheable, Ordering::Release);
    }
}
