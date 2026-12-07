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

use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sources::SyncSource;
use databend_common_pipeline::sources::SyncSourcer;
use parking_lot::Mutex;

use crate::SegmentLocation;
use crate::pruning_pipeline::LazySegmentMeta;

/// Shared work-stealing queue of materialized lazy segment locations.
///
/// Feeding segments synchronously avoids allocating an async channel and
/// scheduling every segment pull through the global IO runtime.
pub struct LazySegmentQueue {
    segments: Mutex<std::vec::IntoIter<SegmentLocation>>,
}

impl LazySegmentQueue {
    pub fn new(segments: Vec<SegmentLocation>) -> Arc<Self> {
        Arc::new(Self {
            segments: Mutex::new(segments.into_iter()),
        })
    }

    fn next(&self) -> Option<SegmentLocation> {
        self.segments.lock().next()
    }
}

pub struct LazySegmentReceiverSource {
    segments: Arc<LazySegmentQueue>,
    runtime_scan_filters: RuntimeScanFilters,
}

impl LazySegmentReceiverSource {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        segments: Arc<LazySegmentQueue>,
        output_port: Arc<OutputPort>,
    ) -> Result<ProcessorPtr> {
        Self::create_with_runtime_filters(ctx, segments, output_port, RuntimeScanFilters::default())
    }

    pub fn create_with_runtime_filters(
        ctx: Arc<dyn TableContext>,
        segments: Arc<LazySegmentQueue>,
        output_port: Arc<OutputPort>,
        runtime_scan_filters: RuntimeScanFilters,
    ) -> Result<ProcessorPtr> {
        SyncSourcer::create(ctx.get_scan_progress(), output_port, Self {
            segments,
            runtime_scan_filters,
        })
    }
}

impl SyncSource for LazySegmentReceiverSource {
    const NAME: &'static str = "LazySegmentReceiverSource";
    const RECORD_SCAN_PROGRESS: bool = false;

    fn generate(&mut self) -> Result<Option<DataBlock>> {
        if self.runtime_scan_filters.is_finished() {
            return Ok(None);
        }
        match self.segments.next() {
            Some(segment) => Ok(Some(DataBlock::empty_with_meta(LazySegmentMeta::create(
                segment,
            )))),
            None => Ok(None),
        }
    }
}
