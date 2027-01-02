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

mod column_reader;
mod matcher;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::OnceLock;

use databend_common_catalog::plan::InvertedIndexInfo;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::RemoteExpr;
use databend_common_expression::SEARCH_MATCHED_COL_NAME;
use databend_common_expression::TableSchemaRef;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::INVERTED_INDEX_FILE_FORMAT_VERSION;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_pruner::IndexMatches;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use lindera::dictionary::UserDictionary;
use opendal::Operator;
use tantivy::query::Query;
use tantivy::query::QueryClone;
use tantivy::query::QueryParser;
use tantivy::query::QueryParserError;
use tantivy::query_grammar::parse_query_lenient;
use tantivy::schema::Field;
use tantivy::schema::Schema;

use self::column_reader::InvertedColumnReader;
use crate::io::BlockReader;
use crate::io::create_index_schema;
use crate::io::create_tokenizer_manager;
use crate::io::read::InvertedIndexReader;
use crate::io::read::InvertedIndexWarmupInfo;
use crate::io::resolve_inverted_index_user_dictionary_blocking;
use crate::pruning::PruningContext;

/// Both block readers share the resolved query and the writer's field mapping.
pub struct PreparedInvertedIndexQuery {
    pub query: Box<dyn Query>,
    pub warmup: InvertedIndexWarmupInfo,
    schema: Schema,
    query_fields: Vec<Field>,
}

pub struct InvertedIndexPruner {
    index_name: String,
    index_version: String,
    reader: InvertedIndexReader,
    query: Box<dyn Query>,
    table_schema: TableSchemaRef,
    index_data_schema: DataSchema,
    index_schema: Schema,
    query_fields: Vec<Field>,
    referenced_fields: Vec<Field>,
    // Keep the shared dictionary, not Lindera's private copy in the query parser.
    index_options: BTreeMap<String, String>,
    user_dictionary: Option<Arc<UserDictionary>>,
    read_settings: ReadSettings,
    top_k: Option<usize>,
    /// Only used to distinguish intentionally skipped small blocks from blocks REFRESH would build.
    build_threshold: usize,
    block_thresholds: OnceLock<BlockThresholds>,
    column_reader: OnceLock<Result<Box<InvertedColumnReader>>>,
    /// The filter of the query is the index match alone: the rows the index did
    /// not match fail it, so the scan outputs only the matched rows.
    rows_only: bool,
    /// The filter requires the index match, as a conjunct: a block without
    /// matches has no output row.
    /// Otherwise (`NOT MATCH(...)`, `MATCH(...) OR id = 1`) the block is kept.
    drop_unmatched: bool,
    has_score: bool,
}

impl InvertedIndexPruner {
    pub fn try_create(
        dal: Operator,
        read_settings: ReadSettings,
        cache_policy: CachePolicy,
        push_down: &Option<PushDownInfo>,
        table_schema: TableSchemaRef,
        build_threshold: usize,
    ) -> Result<Option<Arc<InvertedIndexPruner>>> {
        let inverted_index_info = push_down.as_ref().and_then(|p| p.inverted_index.as_ref());
        if let Some(inverted_index_info) = inverted_index_info {
            let user_dictionary = resolve_inverted_index_user_dictionary_blocking(
                &dal,
                &inverted_index_info.index_options,
            )?;
            let prepared =
                create_inverted_index_query(inverted_index_info, user_dictionary.clone())?;
            let referenced_fields = prepared.warmup.referenced_fields();
            let has_score = inverted_index_info.has_score;
            let index_name = inverted_index_info.index_name.clone();
            let index_version = inverted_index_info.index_version.clone();
            let top_k = push_down
                .as_ref()
                .and_then(PushDownInfo::inverted_index_top_k);
            let reader = InvertedIndexReader::create(dal, cache_policy, has_score, prepared.warmup)
                .with_read_settings(read_settings)
                .with_top_k(top_k);

            let rows_only = push_down
                .as_ref()
                .is_some_and(PushDownInfo::filter_only_use_index);
            let drop_unmatched = push_down
                .as_ref()
                .and_then(|push_down| push_down.filters.as_ref())
                .is_some_and(|filters| requires_match(&filters.filter));

            return Ok(Some(Arc::new(InvertedIndexPruner {
                index_name,
                index_version,
                reader,
                query: prepared.query,
                table_schema,
                index_data_schema: inverted_index_info.index_schema.clone(),
                index_schema: prepared.schema,
                query_fields: prepared.query_fields,
                referenced_fields,
                index_options: inverted_index_info.index_options.clone(),
                user_dictionary,
                read_settings,
                top_k,
                build_threshold,
                block_thresholds: OnceLock::new(),
                column_reader: OnceLock::new(),
                rows_only,
                drop_unmatched,
                has_score,
            })));
        }
        Ok(None)
    }

    pub(crate) fn set_block_thresholds(&self, thresholds: BlockThresholds) {
        let _ = self.block_thresholds.set(thresholds);
    }

    pub(crate) fn block_thresholds(&self) -> BlockThresholds {
        self.block_thresholds.get().copied().unwrap_or_default()
    }

    #[async_backtrace::framed]
    pub async fn should_keep(
        &self,
        ctx: &PruningContext,
        inverted_index_metas: Option<&[BlockIndexMeta]>,
        row_count: u64,
        block_size: u64,
        file_size: u64,
        read: impl AsyncFnOnce(&BlockReader, &ReadSettings) -> Result<DataBlock>,
    ) -> Result<Option<IndexMatches>> {
        let index_meta = inverted_index_metas.and_then(|index_metas| {
            index_metas
                .binary_search_by(|meta| meta.index_name.as_str().cmp(&self.index_name))
                .ok()
                .and_then(|index| index_metas.get(index))
        });
        let matches = if let Some(index_meta) = index_meta.filter(|meta| {
            !meta.location.0.is_empty()
                && meta.index_version == self.index_version
                && meta.location.1 == INVERTED_INDEX_FILE_FORMAT_VERSION
        }) {
            // A published index must be readable. Never mask I/O or corruption errors.
            self.reader
                .do_filter(
                    self.query.box_clone(),
                    &index_meta.location.0,
                    index_meta.location.1,
                    index_meta.size,
                    row_count,
                )
                .await?
        } else {
            let reader = self
                .column_reader
                .get_or_init(|| InvertedColumnReader::try_create(ctx, self))
                .as_ref()
                .map_err(Clone::clone)?;
            // Keep the projected block read future out of every indexed block task.
            Box::pin(reader.search(ctx, row_count, block_size, file_size, read)).await?
        };
        let result = match matches {
            Some((rows, scores)) => Some(IndexMatches {
                rows,
                scores,
                rows_only: self.rows_only,
            }),
            None if self.drop_unmatched => None,
            // The filter may pass the rows the index did not match.
            None => Some(IndexMatches {
                rows: Vec::new(),
                scores: self.has_score.then(Vec::new),
                rows_only: self.rows_only,
            }),
        };
        Ok(result)
    }
}

/// Whether `filter` is a conjunction with the index match among its conjuncts.
fn requires_match(filter: &RemoteExpr<String>) -> bool {
    match filter {
        RemoteExpr::ColumnRef { id, .. } => id == SEARCH_MATCHED_COL_NAME,
        RemoteExpr::FunctionCall { id, args, .. } => {
            matches!(id.name().as_ref(), "and" | "and_filters") && args.iter().any(requires_match)
        }
        _ => false,
    }
}

// create tantivy query for inverted index.
pub fn create_inverted_index_query(
    inverted_index_info: &InvertedIndexInfo,
    user_dictionary: Option<Arc<UserDictionary>>,
) -> Result<PreparedInvertedIndexQuery> {
    // Rebuild the tantivy schema the writer used; it hands back the tantivy field for each
    // index column, so the reader never has to assume how field ids were assigned.
    let (index_schema, index_fields) = create_index_schema(
        Arc::new(inverted_index_info.index_schema.clone()),
        &inverted_index_info.index_options,
    )?;

    // collect query fields and optional boosts
    let mut query_fields = Vec::with_capacity(inverted_index_info.query_fields.len());
    let mut query_field_boosts = Vec::with_capacity(inverted_index_info.query_fields.len());
    for (field_name, boost) in &inverted_index_info.query_fields {
        let i = inverted_index_info.index_schema.index_of(field_name)?;
        let field = index_fields[i];
        query_fields.push(field);
        if let Some(boost) = boost {
            query_field_boosts.push((field, boost.0));
        }
    }

    // parse query text to check whether has phrase terms need position file.
    let tokenizer_manager =
        create_tokenizer_manager(&inverted_index_info.index_options, user_dictionary);
    let mut query_parser = QueryParser::new(
        index_schema.clone(),
        query_fields.clone(),
        tokenizer_manager,
    );

    // set optional boost value for the field
    for (field, boost) in query_field_boosts {
        query_parser.set_field_boost(field, boost);
    }
    let fuzziness = inverted_index_info
        .inverted_index_option
        .as_ref()
        .and_then(|o| o.fuzziness);
    if let Some(fuzziness) = fuzziness {
        // Fuzzy query matches rows containing a specific term that is within Levenshtein distance.
        for field in &query_fields {
            query_parser.set_field_fuzzy(*field, false, fuzziness, true);
        }
    }
    let operator = inverted_index_info
        .inverted_index_option
        .as_ref()
        .map(|o| o.operator)
        .unwrap_or_default();
    if operator {
        // Operator if TRUE means operator is `AND`,
        // set compose queries to a conjunction.
        query_parser.set_conjunction_by_default();
    }
    let lenient = inverted_index_info
        .inverted_index_option
        .as_ref()
        .map(|o| o.lenient)
        .unwrap_or_default();
    // Parsed with the lenient grammar, whose time is linear: the strict one doubles its time
    // with every nested group. The two differ on a few inputs, as `a OR\nb`.
    let (ast, errors) = parse_query_lenient(&inverted_index_info.query_text);
    let query = if lenient {
        // If lenient is TRUE, invalid query text will not report an error.
        query_parser
            .build_query_from_user_input_ast_lenient(ast.clone())
            .0
    } else {
        if !errors.is_empty() {
            let query_text = inverted_index_info.query_text.clone();
            return Err(QueryParserError::SyntaxError(query_text).into());
        }
        query_parser.build_query_from_user_input_ast(ast.clone())?
    };
    let warmup = InvertedIndexWarmupInfo::try_create(
        query.as_ref(),
        &ast,
        &index_schema,
        &query_fields,
        fuzziness,
    )?;
    Ok(PreparedInvertedIndexQuery {
        query,
        warmup,
        schema: index_schema,
        query_fields,
    })
}
