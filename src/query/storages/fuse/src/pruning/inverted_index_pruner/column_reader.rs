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
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_catalog::plan::Projection;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_search_milliseconds;
use databend_storages_common_io::ReadSettings;
use log::warn;
use tokio::sync::Semaphore;

use super::InvertedIndexPruner;
use super::matcher::TextMatcher;
use crate::io::BlockReader;
use crate::io::create_text_analyzer;
use crate::io::read::InvertedIndexFilterResult;
use crate::operations::recluster::base::current_node_memory_budget;
use crate::pruning::PruningContext;

/// Shared only by the blocks of this search that need the original text.
/// Both pruning paths run their block tasks on the pruning runtime, not IO workers.
pub(super) struct InvertedColumnReader {
    reader: Option<Arc<BlockReader>>,
    matcher: TextMatcher,
    settings: ReadSettings,
    top_k: Option<usize>,
    index_name: String,
    blocks: AtomicU64,
    rows: AtomicU64,
    budget: Semaphore,
    permits: u32,
    bytes_per_permit: u64,
}

impl InvertedColumnReader {
    pub fn try_create(
        ctx: &PruningContext,
        pruner: &InvertedIndexPruner,
        block_location: &str,
    ) -> Result<Box<Self>> {
        let matcher = TextMatcher::compile(
            pruner.query.as_ref(),
            &pruner.index_schema,
            &pruner.query_fields,
            |name| create_text_analyzer(name, &pruner.index_options, pruner.user_dictionary.clone()),
            pruner.has_score,
        )
        .ok_or_else(|| {
            ErrorCode::RefreshIndexError(format!(
                "inverted index `{}` is missing or outdated on block {block_location}; this query requires a current index",
                pruner.index_name
            ))
        })?;
        let projection = matcher
            .fields()
            .map(|field| pruner.index_schema.get_field_name(field))
            .map(|name| pruner.table_schema.index_of(name))
            .collect::<Result<Vec<_>>>()?;
        let reader = if projection.is_empty() {
            None // AllQuery and EmptyQuery do not need a physical column.
        } else {
            Some(BlockReader::create(
                ctx.ctx.clone(),
                ctx.file_owner.clone(),
                ctx.dal.clone(),
                pruner.table_schema.clone(),
                Projection::Columns(projection),
                ctx.ctx.cache_policy(),
            )?)
        };
        // A text scan can consume much more memory than a postings lookup. Limit
        // concurrent decodes by both CPU parallelism and estimated uncompressed
        // size, reserving half the query budget for the rest of the pipeline.
        let settings = ctx.ctx.get_settings();
        let permits = settings.get_max_threads()?.max(1) as u32;
        let memory = current_node_memory_budget(&ctx.ctx, 100, 1)? as u64;
        let bytes_per_permit = (memory / 2 / u64::from(permits)).max(1);
        Ok(Box::new(Self {
            reader,
            matcher,
            settings: pruner.read_settings,
            top_k: pruner.top_k,
            index_name: pruner.index_name.clone(),
            blocks: AtomicU64::default(),
            rows: AtomicU64::default(),
            budget: Semaphore::new(permits as usize),
            permits,
            bytes_per_permit,
        }))
    }

    pub async fn search(
        &self,
        ctx: &PruningContext,
        row_count: u64,
        block_size: u64,
        read: impl AsyncFnOnce(&BlockReader, &ReadSettings) -> Result<DataBlock>,
    ) -> Result<InvertedIndexFilterResult> {
        let rows = u32::try_from(row_count)
            .map_err(|_| ErrorCode::StorageOther("Invalid full-text block row count"))?;
        // A single oversized block runs alone rather than waiting for more
        // permits than the semaphore owns. The query tracker enforces hard limits.
        let decode_bytes = if self.reader.is_some() { block_size } else { 0 };
        let permits = decode_bytes
            .saturating_add(self.matcher.match_bytes(rows))
            .div_ceil(self.bytes_per_permit)
            .clamp(1, u64::from(self.permits));
        let _permit = self
            .budget
            .acquire_many(permits as u32)
            .await
            .expect("reader never closes its semaphore");
        ctx.check_aborting()?;
        let block = match &self.reader {
            Some(reader) => read(reader, &self.settings).await?,
            None => DataBlock::empty_with_rows(rows as usize),
        };
        if block.num_rows() != rows as usize || block.num_columns() != self.matcher.fields().len() {
            return Err(ErrorCode::StorageOther("Invalid full-text column read"));
        }
        let start = Instant::now();
        let matches = self
            .matcher
            .search(&block, self.top_k, || ctx.check_aborting())?;
        metrics_inc_block_inverted_index_search_milliseconds(start.elapsed().as_millis() as u64);
        self.blocks.fetch_add(1, Ordering::Relaxed);
        self.rows.fetch_add(row_count, Ordering::Relaxed);
        Ok(matches)
    }
}

impl Drop for InvertedColumnReader {
    fn drop(&mut self) {
        let blocks = self.blocks.load(Ordering::Relaxed);
        if blocks == 0 {
            return;
        }
        warn!(
            "Inverted index {}: evaluated {blocks} blocks ({} rows) without an index",
            self.index_name,
            self.rows.load(Ordering::Relaxed)
        );
    }
}
