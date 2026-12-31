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
use databend_common_expression::BlockThresholds;
use databend_common_expression::DataBlock;
use databend_common_expression::types::DataType;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_search_milliseconds;
use databend_storages_common_io::ReadSettings;
use log::debug;
use log::warn;
use tantivy::IndexBuilder;
use tantivy::IndexSettings;
use tantivy::ReloadPolicy;
use tantivy::SingleSegmentIndexWriter;
use tantivy::query::Query;
use tantivy::query::QueryClone;
use tantivy::schema::Field;
use tantivy::schema::Schema;
use tantivy::tokenizer::TokenizerManager;
use tokio::sync::Semaphore;

use super::InvertedIndexPruner;
use super::matcher::TextMatcher;
use crate::io::BlockReader;
use crate::io::INDEX_WRITER_TABLE_SIZING_HINT;
use crate::io::create_text_analyzer;
use crate::io::create_tokenizer_manager;
use crate::io::read::InvertedIndexFilterResult;
use crate::io::read::InvertedIndexReader;
use crate::io::write_block_documents;
use crate::operations::recluster::base::current_node_memory_budget;
use crate::pruning::PruningContext;

/// Minimum sizing hint for in-RAM single-segment indexing (well above Tantivy's 2^10 table floor).
const EPHEMERAL_INDEX_MIN_BUDGET: usize = 256 * 1024;

enum FallbackMatcher {
    /// Zero-index streaming matcher for simple text Boolean and single-term BM25 queries.
    Text(TextMatcher),
    /// General in-RAM Tantivy single-segment index for phrases, fuzzy, boosts, ranges,
    /// multi-term BM25, and `Variant` JSON queries.
    Tantivy(EphemeralTantivySearcher),
}

impl FallbackMatcher {
    fn num_fields(&self) -> usize {
        match self {
            Self::Text(matcher) => matcher.fields().len(),
            Self::Tantivy(searcher) => searcher.projected_fields.len(),
        }
    }

    fn mode_name(&self) -> &'static str {
        match self {
            Self::Text(_) => "text scan",
            Self::Tantivy(_) => "in-memory index",
        }
    }

    fn match_bytes(&self, rows: u32, block_size: u64) -> u64 {
        match self {
            Self::Text(matcher) => matcher.match_bytes(rows),
            // In-RAM indexing holds the Tantivy arena (postings/positions/fieldnorms) alongside
            // the serialized MemoryDirectory segment during finalize; combined with `decode_bytes`
            // (`block_size`), reserve ~3x uncompressed block size plus the term-table sizing hint.
            Self::Tantivy(_) => block_size
                .saturating_mul(2)
                .saturating_add(EphemeralTantivySearcher::table_budget(block_size) as u64),
        }
    }

    fn search(
        &self,
        block: &DataBlock,
        block_size: u64,
        top_k: Option<usize>,
        check_abort: impl Fn() -> Result<()>,
    ) -> Result<InvertedIndexFilterResult> {
        match self {
            Self::Text(matcher) => matcher.search(block, top_k, check_abort),
            Self::Tantivy(searcher) => searcher.search(block, block_size, check_abort),
        }
    }
}

struct EphemeralTantivySearcher {
    index_schema: Schema,
    /// `(tantivy_field, projected_column_offset, non_null_data_type)` in `BlockReader` projection order.
    projected_fields: Vec<(Field, usize, DataType)>,
    tokenizers: TokenizerManager,
    query: Box<dyn Query>,
    reader: InvertedIndexReader,
    has_score: bool,
    top_k: Option<usize>,
}

impl EphemeralTantivySearcher {
    fn table_budget(block_size: u64) -> usize {
        usize::try_from(block_size)
            .unwrap_or(INDEX_WRITER_TABLE_SIZING_HINT)
            .clamp(EPHEMERAL_INDEX_MIN_BUDGET, INDEX_WRITER_TABLE_SIZING_HINT)
    }

    fn try_create(pruner: &InvertedIndexPruner) -> Result<(Self, Vec<usize>)> {
        let mut projection = Vec::with_capacity(pruner.referenced_fields.len());
        let mut projected_fields = Vec::with_capacity(pruner.referenced_fields.len());
        for &field in &pruner.referenced_fields {
            let name = pruner.index_schema.get_field_name(field);
            let index_col = pruner.index_data_schema.index_of(name)?;
            let ty = pruner
                .index_data_schema
                .field(index_col)
                .data_type()
                .remove_nullable();
            let table_col = pruner.table_schema.index_of(name)?;
            let offset = projected_fields.len();
            projection.push(table_col);
            projected_fields.push((field, offset, ty));
        }
        let tokenizers =
            create_tokenizer_manager(&pruner.index_options, pruner.user_dictionary.clone());
        Ok((
            Self {
                index_schema: pruner.index_schema.clone(),
                projected_fields,
                tokenizers,
                query: pruner.query.box_clone(),
                reader: pruner.reader.clone(),
                has_score: pruner.has_score,
                top_k: pruner.top_k,
            },
            projection,
        ))
    }

    fn search(
        &self,
        block: &DataBlock,
        block_size: u64,
        check_abort: impl Fn() -> Result<()>,
    ) -> Result<InvertedIndexFilterResult> {
        if block.is_empty() || (self.has_score && self.top_k == Some(0)) {
            return Ok(None);
        }
        check_abort()?;
        let index_settings = IndexSettings {
            docstore_compress_dedicated_thread: false,
            ..Default::default()
        };
        let index = IndexBuilder::new()
            .settings(index_settings)
            .schema(self.index_schema.clone())
            .tokenizers(self.tokenizers.clone())
            .create_in_ram()?;
        let mut index_writer =
            SingleSegmentIndexWriter::new(index, Self::table_budget(block_size))?;
        write_block_documents(
            &mut index_writer,
            &self.projected_fields,
            block,
            &check_abort,
        )?;
        check_abort()?;
        let index = index_writer.finalize()?;
        check_abort()?;
        let index_reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;
        let searcher = index_reader.searcher();
        self.reader.collect_search(
            &searcher,
            &searcher,
            self.query.box_clone(),
            block.num_rows() as u64,
        )
    }
}

/// Shared only by the blocks of this search that need the original text.
/// Both pruning paths run their block tasks on the pruning runtime, not IO workers.
pub(super) struct InvertedColumnReader {
    reader: Option<Arc<BlockReader>>,
    matcher: FallbackMatcher,
    settings: ReadSettings,
    top_k: Option<usize>,
    index_name: String,
    build_threshold: usize,
    block_thresholds: BlockThresholds,
    blocks: AtomicU64,
    rows: AtomicU64,
    unbuilt_blocks: AtomicU64,
    budget: Semaphore,
    permits: u32,
    bytes_per_permit: u64,
}

impl InvertedColumnReader {
    pub fn try_create(ctx: &PruningContext, pruner: &InvertedIndexPruner) -> Result<Box<Self>> {
        let (matcher, projection) = if let Some(text_matcher) = TextMatcher::compile(
            pruner.query.as_ref(),
            &pruner.index_schema,
            &pruner.query_fields,
            |name| {
                create_text_analyzer(name, &pruner.index_options, pruner.user_dictionary.clone())
            },
            pruner.has_score,
        ) {
            let projection = text_matcher
                .fields()
                .map(|field| pruner.index_schema.get_field_name(field))
                .map(|name| pruner.table_schema.index_of(name))
                .collect::<Result<Vec<_>>>()?;
            (FallbackMatcher::Text(text_matcher), projection)
        } else {
            let (tantivy_searcher, projection) = EphemeralTantivySearcher::try_create(pruner)?;
            (FallbackMatcher::Tantivy(tantivy_searcher), projection)
        };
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
            build_threshold: pruner.build_threshold,
            block_thresholds: pruner.block_thresholds(),
            blocks: AtomicU64::default(),
            rows: AtomicU64::default(),
            unbuilt_blocks: AtomicU64::default(),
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
        file_size: u64,
        read: impl AsyncFnOnce(&BlockReader, &ReadSettings) -> Result<DataBlock>,
    ) -> Result<InvertedIndexFilterResult> {
        let rows = u32::try_from(row_count)
            .map_err(|_| ErrorCode::StorageOther("Invalid full-text block row count"))?;
        // A single oversized block runs alone rather than waiting for more
        // permits than the semaphore owns. The query tracker enforces hard limits.
        let decode_bytes = if self.reader.is_some() { block_size } else { 0 };
        let permits = decode_bytes
            .saturating_add(self.matcher.match_bytes(rows, block_size))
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
        if block.num_rows() != rows as usize || block.num_columns() != self.matcher.num_fields() {
            return Err(ErrorCode::StorageOther("Invalid full-text column read"));
        }
        let eligible_for_refresh = self.block_thresholds.should_build_index(
            self.build_threshold,
            row_count as usize,
            block_size as usize,
            file_size as usize,
        );
        if eligible_for_refresh
            && self.unbuilt_blocks.fetch_add(1, Ordering::Relaxed) == 0
            && matches!(self.matcher, FallbackMatcher::Tantivy(_))
        {
            warn!(
                "Inverted index {}: building in-memory fallback index for unindexed block ({row_count} rows, {block_size} bytes); REFRESH INVERTED INDEX would materialize it",
                self.index_name
            );
        }
        let start = Instant::now();
        let matches = self
            .matcher
            .search(&block, block_size, self.top_k, || ctx.check_aborting())?;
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
        let rows = self.rows.load(Ordering::Relaxed);
        let unbuilt = self.unbuilt_blocks.load(Ordering::Relaxed);
        let mode = self.matcher.mode_name();
        if unbuilt > 0 {
            warn!(
                "Inverted index {}: evaluated {blocks} blocks ({rows} rows, {unbuilt} eligible for REFRESH INVERTED INDEX) without an index using {mode}",
                self.index_name
            );
        } else {
            debug!(
                "Inverted index {}: evaluated {blocks} small blocks ({rows} rows) without an index using {mode}",
                self.index_name
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use databend_common_catalog::plan::InvertedIndexInfo;
    use databend_common_catalog::plan::InvertedIndexOption;
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchema;
    use databend_common_expression::FromData;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::VariantType;
    use databend_storages_common_cache::CachePolicy;
    use jsonb::parse_value;
    use opendal::Operator;
    use opendal::services::Memory;

    use super::*;
    use crate::io::read::InvertedIndexWarmupInfo;
    use crate::pruning::create_inverted_index_query;

    fn make_ephemeral(
        index_schema: DataSchema,
        query_fields: Vec<(String, Option<databend_common_expression::types::F32>)>,
        query_text: &str,
        fuzziness: Option<u8>,
        has_score: bool,
        top_k: Option<usize>,
    ) -> Result<EphemeralTantivySearcher> {
        let options = BTreeMap::from([
            ("tokenizer".to_string(), "english".to_string()),
            (
                "filters".to_string(),
                "english_stop,english_stemmer".to_string(),
            ),
        ]);
        let info = InvertedIndexInfo {
            index_name: "ft".to_string(),
            index_version: "v1".to_string(),
            index_schema: index_schema.clone(),
            index_options: options.clone(),
            query_text: query_text.to_string(),
            query_fields,
            inverted_index_option: fuzziness.map(|f| InvertedIndexOption {
                fuzziness: Some(f),
                operator: false,
                lenient: false,
            }),
            has_score,
        };
        let prepared = create_inverted_index_query(&info, None)?;
        let referenced_fields = prepared.warmup.referenced_fields();
        let mut projected_fields = Vec::with_capacity(referenced_fields.len());
        for (offset, field) in referenced_fields.into_iter().enumerate() {
            let name = prepared.schema.get_field_name(field);
            let idx = index_schema.index_of(name)?;
            let ty = index_schema.field(idx).data_type().remove_nullable();
            projected_fields.push((field, offset, ty));
        }
        let operator = Operator::new(Memory::default())?.finish();
        let reader = InvertedIndexReader::create(
            operator,
            CachePolicy::DEFAULT,
            has_score,
            InvertedIndexWarmupInfo::default(),
        )
        .with_top_k(top_k);
        Ok(EphemeralTantivySearcher {
            index_schema: prepared.schema,
            projected_fields,
            tokenizers: create_tokenizer_manager(&options, None),
            query: prepared.query,
            reader,
            has_score,
            top_k,
        })
    }

    #[test]
    fn test_ephemeral_tantivy_phrase_fuzzy_multiterm_score_and_variant() -> Result<()> {
        let text_schema = DataSchema::new(vec![
            DataField::new("title", DataType::String),
            DataField::new("body", DataType::String),
        ]);
        let body_block = DataBlock::new_from_columns(vec![StringType::from_data([
            "run run run blue",
            "running fast",
            "run blue fast",
            "red yellow",
        ])]);

        // Phrase query projects only `body`.
        let phrase = make_ephemeral(
            text_schema.clone(),
            vec![("body".to_string(), None)],
            "\"run blue\"",
            None,
            false,
            None,
        )?;
        assert_eq!(phrase.projected_fields.len(), 1);
        let (mut rows, scores) = phrase
            .search(&body_block, 1024, || Ok(()))?
            .expect("phrase matches");
        rows.sort_unstable();
        assert_eq!(rows, vec![0, 2]);
        assert!(scores.is_none());

        // Fuzzy query matches typo "runing" / "blu".
        let fuzzy = make_ephemeral(
            text_schema.clone(),
            vec![("body".to_string(), None)],
            "blu",
            Some(1),
            false,
            None,
        )?;
        let (mut rows, _) = fuzzy
            .search(&body_block, 1024, || Ok(()))?
            .expect("fuzzy matches");
        rows.sort_unstable();
        assert_eq!(rows, vec![0, 2]);

        // Multi-term BM25 TopK returns finite scores in descending order.
        let scored = make_ephemeral(
            text_schema,
            vec![("body".to_string(), None)],
            "run blue",
            None,
            true,
            Some(2),
        )?;
        let (rows, scores) = scored
            .search(&body_block, 1024, || Ok(()))?
            .expect("scored matches");
        let scores = scores.expect("scores present");
        assert_eq!(rows.len(), 2);
        assert_eq!(scores.len(), 2);
        assert!(scores[0] >= scores[1]);

        // Variant JSON object query.
        let variant_schema = DataSchema::new(vec![DataField::new("body", DataType::Variant)]);
        let json_rows = [
            parse_value(r#"{"name":"foo","count":1}"#.as_bytes())
                .unwrap()
                .to_vec()
                .unwrap(),
            parse_value(r#"{"name":"bar","count":2}"#.as_bytes())
                .unwrap()
                .to_vec()
                .unwrap(),
        ];
        let variant_block = DataBlock::new_from_columns(vec![VariantType::from_data(json_rows)]);
        let variant_query = make_ephemeral(
            variant_schema,
            vec![("body".to_string(), None)],
            "body.name:foo",
            None,
            false,
            None,
        )?;
        let (rows, _) = variant_query
            .search(&variant_block, 512, || Ok(()))?
            .expect("variant match");
        assert_eq!(rows, vec![0]);

        // Abort callback stops before indexing.
        let aborted = variant_query.search(&variant_block, 512, || {
            Err(ErrorCode::AbortedQuery("aborted"))
        });
        assert!(aborted.is_err());
        Ok(())
    }
}
