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

use std::sync::Arc;
use std::time::Duration;

use databend_common_base::runtime::PerfEvent;
use databend_common_exception::Result;

use crate::sessions::TableContext;

#[derive(Clone)]
pub struct ExecutorSettings {
    pub query_id: Arc<String>,
    pub max_threads: u64,
    /// Run on dedicated low-priority workers, never on the foreground pool.
    pub lowest_cpu_priority: bool,
    pub max_execute_time_in_seconds: Duration,
    pub executor_node_id: String,
    pub perf_event_groups: Vec<Vec<PerfEvent>>,
}

impl ExecutorSettings {
    pub fn new(query_id: impl Into<String>, max_threads: u64) -> Self {
        Self {
            query_id: Arc::new(query_id.into()),
            max_threads,
            lowest_cpu_priority: false,
            max_execute_time_in_seconds: Duration::ZERO,
            executor_node_id: String::new(),
            perf_event_groups: Vec::new(),
        }
    }

    pub fn try_create(ctx: Arc<dyn TableContext>) -> Result<Self> {
        let settings = ctx.get_settings();
        Ok(Self {
            lowest_cpu_priority: ctx.is_automatic_maintenance(),
            max_execute_time_in_seconds: Duration::from_secs(
                settings.get_max_execute_time_in_seconds()?,
            ),
            executor_node_id: ctx.get_cluster().local_id.clone(),
            perf_event_groups: ctx.get_perf_config().event_groups,
            ..Self::new(ctx.get_id(), settings.get_max_threads()?)
        })
    }
}
