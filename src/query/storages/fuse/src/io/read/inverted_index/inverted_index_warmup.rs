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
use std::collections::HashSet;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_storages_common_cache::MemCache;
use databend_storages_common_index::InvertedIndexSearcher;
use databend_storages_common_index::InvertedIndexTermInfo;
use futures_util::future;
use tantivy::Directory;
use tantivy::Searcher;
use tantivy::Term;
use tantivy::index::SegmentComponent;
use tantivy::postings::TermInfo;
use tantivy::query::Bm25StatisticsProvider;
use tantivy::query::Query;
use tantivy::query_grammar::UserInputAst;
use tantivy::query_grammar::UserInputLeaf;
use tantivy::schema::Field;
use tantivy::schema::Schema;

use crate::io::read::inverted_index::query_filter::collect_surviving_phrases;
use crate::io::read::inverted_index::query_filter::is_pure_positive_exact_ast;
use crate::io::read::inverted_index::query_filter::is_query_definitely_empty;
use crate::io::read::inverted_index::query_filter::phrase_has_cooccurring_doc;

/// Outcome of multi-stage async bundle warmup for a query on one block.
pub(crate) enum WarmupOutcome<'a> {
    /// Dictionary lookup or `.idx` DocID intersection proved 0 matching rows on this block.
    Empty,
    /// All slices required by synchronous Tantivy execution are pinned.
    Ready(SearchStatistics<'a>),
}

/// The ranges to pin before Tantivy's synchronous search. The executable query supplies exact
/// terms; the input AST supplements operations whose terms `query_terms()` cannot enumerate.
#[derive(Clone, Default)]
pub struct InvertedIndexWarmupInfo {
    exact_postings: HashMap<Term, bool>,
    full_posting_fields: HashMap<Field, bool>,
    dictionary_fields: HashSet<Field>,
    fast_fields: HashSet<Field>,
    pure_positive_exact: bool,
}

impl InvertedIndexWarmupInfo {
    pub fn try_create(
        query: &dyn Query,
        ast: &UserInputAst,
        schema: &Schema,
        fallback_fields: &[Field],
        fuzziness: Option<u8>,
    ) -> Result<Self> {
        let mut plan = Self {
            pure_positive_exact: is_pure_positive_exact_ast(ast, fuzziness),
            ..Self::default()
        };
        plan.collect_exact_terms(query);
        plan.collect_ast_requirements(ast, schema, fallback_fields, fuzziness);
        plan.normalize();
        Ok(plan)
    }

    fn collect_exact_terms(&mut self, query: &dyn Query) {
        query.query_terms(&mut |term, with_positions| {
            *self.exact_postings.entry(term.clone()).or_default() |= with_positions;
        });
    }

    fn collect_ast_requirements(
        &mut self,
        ast: &UserInputAst,
        schema: &Schema,
        fallback_fields: &[Field],
        fuzziness: Option<u8>,
    ) {
        match ast {
            UserInputAst::Clause(clauses) => {
                for (_, child) in clauses {
                    self.collect_ast_requirements(child, schema, fallback_fields, fuzziness);
                }
            }
            UserInputAst::Boost(child, _) => {
                self.collect_ast_requirements(child, schema, fallback_fields, fuzziness);
            }
            UserInputAst::Leaf(leaf) => match leaf.as_ref() {
                UserInputLeaf::Literal(literal) if literal.prefix || fuzziness.is_some() => {
                    // A phrase prefix requires positions for both fixed and expanded terms.
                    self.for_fields(
                        schema,
                        literal.field_name.as_deref(),
                        fallback_fields,
                        |plan, field| {
                            if schema.get_field_entry(field).is_indexed() {
                                plan.add_full(field, literal.prefix);
                            }
                        },
                    );
                }
                UserInputLeaf::Regex { field, .. } => {
                    self.for_fields(schema, field.as_deref(), fallback_fields, |plan, field| {
                        if schema.get_field_entry(field).is_indexed() {
                            plan.add_full(field, false);
                        }
                    });
                }
                UserInputLeaf::Range { field, .. } => {
                    self.for_fields(schema, field.as_deref(), fallback_fields, |plan, field| {
                        let entry = schema.get_field_entry(field);
                        if entry.is_fast() {
                            plan.fast_fields.insert(field);
                        } else if entry.is_indexed() {
                            plan.add_full(field, false);
                        }
                    });
                }
                UserInputLeaf::Set { field, .. } => {
                    // TermSetQuery reports its terms but also scans the dictionary with an FST.
                    self.for_fields(schema, field.as_deref(), fallback_fields, |plan, field| {
                        if schema.get_field_entry(field).is_indexed() {
                            plan.dictionary_fields.insert(field);
                        }
                    });
                }
                UserInputLeaf::Exists { field } => {
                    // Depending on the field, ExistsQuery may need indexed terms or fast fields.
                    self.for_fields(schema, Some(field), fallback_fields, |plan, field| {
                        let entry = schema.get_field_entry(field);
                        if entry.is_indexed() {
                            plan.add_full(field, false);
                        }
                        if entry.is_fast() {
                            plan.fast_fields.insert(field);
                        }
                    });
                }
                UserInputLeaf::Literal(_) | UserInputLeaf::All => {}
            },
        }
    }

    /// Resolve an explicit field (including JSON paths); an unknown name may resolve to a JSON
    /// path on a default field, so fall back to every indexed/fast field rather than guessing.
    fn for_fields(
        &mut self,
        schema: &Schema,
        name: Option<&str>,
        fallback_fields: &[Field],
        mut visit: impl FnMut(&mut Self, Field),
    ) {
        if let Some(name) = name {
            if let Some((field, _)) = schema.find_field(name) {
                visit(self, field);
                return;
            }
            for (field, entry) in schema.fields() {
                if entry.is_indexed() || entry.is_fast() {
                    visit(self, field);
                }
            }
        } else {
            for &field in fallback_fields {
                visit(self, field);
            }
        }
    }

    fn add_full(&mut self, field: Field, with_positions: bool) {
        *self.full_posting_fields.entry(field).or_default() |= with_positions;
    }

    fn normalize(&mut self) {
        // Propagate position requirements onto full-component fields while retaining exact terms
        // in `exact_postings`: Stage 1 looks up exact terms in `.term` first so absent required
        // terms short-circuit the block before any full `.idx` / `.pos` component is downloaded.
        for (term, with_positions) in &self.exact_postings {
            if let Some(full_positions) = self.full_posting_fields.get_mut(&term.field()) {
                *full_positions |= *with_positions;
            }
        }
        self.dictionary_fields
            .retain(|field| !self.full_posting_fields.contains_key(field));
    }

    /// Multi-stage warmup:
    /// 1. Look up exact `TermInfo`s in `.term`. If `query` is provably unsatisfiable on this
    ///    block, return `WarmupOutcome::Empty` before reading `.idx`, `.pos`, `.fieldnorm`, or
    ///    `.fast`.
    /// 2. If `query` has no surviving multi-term `PhraseQuery`, warm `.idx`, `.pos`, and
    ///    metadata (`.fieldnorm`, `.fast`, remaining `.term` dictionaries) concurrently in one
    ///    wave. Otherwise, warm `.idx` first and check `IndexRecordOption::Basic` DocID
    ///    co-occurrence so disjoint phrases skip `.pos` and `.fieldnorm`.
    pub(crate) async fn warm_searcher<'a>(
        &'a self,
        searcher: &'a InvertedIndexSearcher,
        term_infos: &MemCache<InvertedIndexTermInfo>,
        query: &dyn Query,
        has_score: bool,
    ) -> Result<WarmupOutcome<'a>> {
        let reader = searcher.segment_reader();
        let schema = searcher.searcher().schema();

        // Stage 1: exact dictionary lookups in `.term` (or `term_infos` cache).
        let looked_up = future::try_join_all(self.exact_postings.keys().map(|term| async move {
            let info = lookup_term_info(searcher, term_infos, term).await?;
            Ok::<_, ErrorCode>((term, info))
        }))
        .await?;

        let mut term_info_map: HashMap<Term, Option<TermInfo>> =
            HashMap::with_capacity(looked_up.len());
        let mut doc_freqs: HashMap<&Term, u64> = HashMap::with_capacity(looked_up.len());
        for (term, info) in looked_up {
            let freq = info.as_ref().map_or(0, |i| u64::from(i.doc_freq));
            doc_freqs.insert(term, freq);
            term_info_map.insert(term.clone(), info);
        }

        if is_query_definitely_empty(
            query,
            schema,
            &term_info_map,
            &HashSet::new(),
            self.pure_positive_exact,
        ) {
            return Ok(WarmupOutcome::Empty);
        }

        let mut surviving_phrases = Vec::new();
        collect_surviving_phrases(query, schema, &term_info_map, &mut surviving_phrases);

        if surviving_phrases.is_empty() {
            tokio::try_join!(
                self.warm_idx_postings(searcher, &term_info_map),
                self.warm_pos_slices(searcher, &term_info_map),
                self.warm_metadata(searcher, has_score),
            )?;
        } else {
            // Stage 2a: warm `.idx` postings and verify phrase DocID co-occurrence before `.pos`.
            self.warm_idx_postings(searcher, &term_info_map).await?;
            let mut empty_phrases = HashSet::new();
            for (field, phrase_terms) in surviving_phrases {
                if !phrase_has_cooccurring_doc(reader, field, &phrase_terms, &term_info_map)? {
                    empty_phrases.insert(phrase_terms);
                }
            }
            if !empty_phrases.is_empty()
                && is_query_definitely_empty(
                    query,
                    schema,
                    &term_info_map,
                    &empty_phrases,
                    self.pure_positive_exact,
                )
            {
                return Ok(WarmupOutcome::Empty);
            }

            // Stage 2b: warm `.pos` slices and remaining metadata concurrently.
            tokio::try_join!(
                self.warm_pos_slices(searcher, &term_info_map),
                self.warm_metadata(searcher, has_score),
            )?;
        }

        Ok(WarmupOutcome::Ready(SearchStatistics {
            searcher: searcher.searcher(),
            doc_freqs,
        }))
    }

    async fn warm_idx_postings(
        &self,
        searcher: &InvertedIndexSearcher,
        term_info_map: &HashMap<Term, Option<TermInfo>>,
    ) -> Result<()> {
        if !self.full_posting_fields.is_empty() {
            searcher
                .directory()
                .open_read(&searcher.segment().relative_path(SegmentComponent::Postings))?
                .read_bytes_async()
                .await?;
            return Ok(());
        }
        let exact_idx_reads = self.exact_postings.keys().filter_map(|term| {
            let info = term_info_map.get(term)?.as_ref()?;
            let range = info.postings_range.clone();
            let field = term.field();
            Some(async move {
                searcher
                    .field_postings(field)?
                    .postings
                    .read_bytes_slice_async(range)
                    .await?;
                Ok::<(), ErrorCode>(())
            })
        });
        future::try_join_all(exact_idx_reads).await?;
        Ok(())
    }

    async fn warm_pos_slices(
        &self,
        searcher: &InvertedIndexSearcher,
        term_info_map: &HashMap<Term, Option<TermInfo>>,
    ) -> Result<()> {
        if self.full_posting_fields.values().any(|&pos| pos) {
            searcher
                .directory()
                .open_read(
                    &searcher
                        .segment()
                        .relative_path(SegmentComponent::Positions),
                )?
                .read_bytes_async()
                .await?;
            return Ok(());
        }
        let reader = searcher.segment_reader();
        let pos_reads = self
            .exact_postings
            .iter()
            .filter(|(_, with_pos)| **with_pos)
            .filter_map(|(term, _)| {
                let info = term_info_map.get(term)?.as_ref()?.clone();
                Some(async move {
                    let slices = searcher.field_postings(term.field())?;
                    match &slices.positions {
                        Some(positions) => {
                            positions
                                .read_bytes_slice_async(info.positions_range)
                                .await?;
                        }
                        None => {
                            reader
                                .inverted_index(term.field())?
                                .warm_postings(term, true)
                                .await?;
                        }
                    }
                    Ok::<(), ErrorCode>(())
                })
            });
        future::try_join_all(pos_reads).await?;
        Ok(())
    }

    async fn warm_metadata(&self, searcher: &InvertedIndexSearcher, has_score: bool) -> Result<()> {
        let reader = searcher.segment_reader();
        let warm_dictionaries = async {
            let fields = self
                .dictionary_fields
                .iter()
                .chain(self.full_posting_fields.keys())
                .copied()
                .collect::<HashSet<_>>();
            let warmups = fields.into_iter().map(|field| async move {
                reader
                    .inverted_index(field)?
                    .terms()
                    .warm_up_dictionary()
                    .await?;
                Ok::<(), ErrorCode>(())
            });
            future::try_join_all(warmups).await?;
            Ok::<(), ErrorCode>(())
        };

        let warm_fieldnorms = async {
            if has_score {
                let fields = self
                    .full_posting_fields
                    .keys()
                    .copied()
                    .chain(self.exact_postings.keys().map(Term::field))
                    .collect::<HashSet<_>>();
                let fieldnorms = reader.fieldnorms_readers().get_inner_file();
                let warmups = fields
                    .into_iter()
                    .filter_map(|field| fieldnorms.open_read(field))
                    .map(|file| async move {
                        file.read_bytes_async().await?;
                        Ok::<(), ErrorCode>(())
                    });
                future::try_join_all(warmups).await?;
            }
            Ok::<(), ErrorCode>(())
        };

        let warm_fast_fields = async {
            let schema = searcher.searcher().schema();
            if self
                .fast_fields
                .iter()
                .any(|field| schema.get_field_entry(*field).is_fast())
            {
                searcher
                    .segment()
                    .open_read(SegmentComponent::FastFields)?
                    .read_bytes_async()
                    .await?;
            }
            Ok::<(), ErrorCode>(())
        };

        tokio::try_join!(warm_dictionaries, warm_fieldnorms, warm_fast_fields)?;
        Ok(())
    }
}

/// Looks up `term` in `.term` (or `term_infos` cache), pinning its dictionary block on miss.
async fn lookup_term_info(
    searcher: &InvertedIndexSearcher,
    term_infos: &MemCache<InvertedIndexTermInfo>,
    term: &Term,
) -> Result<Option<TermInfo>> {
    let key = searcher.term_key(term);
    if let Some(cached) = term_infos.lookup(&key) {
        return Ok(cached.info.clone());
    }
    let info = searcher
        .segment_reader()
        .inverted_index(term.field())?
        .terms()
        .get_async(term.serialized_value_bytes())
        .await?;
    let key_len = key.len();
    term_infos.fill(&key, InvertedIndexTermInfo {
        info: info.clone(),
        key_len,
    });
    Ok(info)
}

/// The BM25 statistics of a search. Its warmup looked its exact terms up: their document
/// frequencies are not looked up in the dictionary again.
pub(crate) struct SearchStatistics<'a> {
    searcher: &'a Searcher,
    doc_freqs: HashMap<&'a Term, u64>,
}

impl Bm25StatisticsProvider for SearchStatistics<'_> {
    fn total_num_tokens(&self, field: Field) -> tantivy::Result<u64> {
        self.searcher.total_num_tokens(field)
    }

    fn total_num_docs(&self) -> tantivy::Result<u64> {
        self.searcher.total_num_docs()
    }

    fn doc_freq(&self, term: &Term) -> tantivy::Result<u64> {
        match self.doc_freqs.get(term) {
            // One segment: the frequency in it is the frequency in the index.
            Some(doc_freq) => Ok(*doc_freq),
            None => self.searcher.doc_freq(term),
        }
    }
}

#[cfg(test)]
mod tests {
    use tantivy::query::QueryParser;
    use tantivy::query_grammar::parse_query;
    use tantivy::schema::FAST;
    use tantivy::schema::JsonObjectOptions;
    use tantivy::schema::Schema;
    use tantivy::schema::TEXT;
    use tantivy::schema::TextFieldIndexing;
    use tantivy::tokenizer::TokenizerManager;

    use super::*;

    fn plan(text: &str, fuzziness: Option<u8>) -> (InvertedIndexWarmupInfo, Field) {
        let mut builder = Schema::builder();
        let field = builder.add_text_field("body", TEXT);
        let schema = builder.build();
        let tokenizers = TokenizerManager::default();
        let mut parser = QueryParser::new(schema.clone(), vec![field], tokenizers);
        parser.allow_regexes();
        if let Some(distance) = fuzziness {
            parser.set_field_fuzzy(field, false, distance, true);
        }
        let query = parser.parse_query(text).unwrap();
        let ast = parse_query(text).unwrap();
        let plan =
            InvertedIndexWarmupInfo::try_create(query.as_ref(), &ast, &schema, &[field], fuzziness)
                .unwrap();
        (plan, field)
    }

    #[test]
    fn exact_queries_use_terms_and_set_dictionary() {
        for text in [
            "body:alpha",
            "body:alpha^2",
            "body:\"alpha beta\"~1",
            "body: IN [alpha beta]",
        ] {
            let (plan, field) = plan(text, None);
            assert!(plan.full_posting_fields.is_empty());
            assert_eq!(
                plan.exact_postings.len(),
                if text.contains("beta") { 2 } else { 1 }
            );
            assert!(
                plan.exact_postings
                    .values()
                    .all(|&positions| positions == text.contains('"'))
            );
            assert_eq!(
                plan.dictionary_fields.contains(&field),
                text.contains(" IN ")
            );
            assert!(plan.fast_fields.is_empty());
            assert!(plan.pure_positive_exact);
        }
    }

    #[test]
    fn expansion_queries_plan_full_postings_and_retain_exact_terms_for_short_circuit() {
        for (text, fuzziness, with_positions, retained_exact) in [
            ("body:alpha", Some(1), false, 0),
            ("body:/alp.*/", None, false, 0),
            ("body:[alpha TO delta]", None, false, 0),
            ("body:\"alpha bet\"*", None, true, 1),
            ("body:\"alpha beta\" OR body:/alp.*/", None, true, 2),
        ] {
            let (plan, field) = plan(text, fuzziness);
            assert_eq!(
                plan.full_posting_fields.get(&field),
                Some(&with_positions),
                "{text}"
            );
            assert_eq!(plan.exact_postings.len(), retained_exact, "{text}");
            assert!(plan.dictionary_fields.is_empty(), "{text}");
            assert!(plan.fast_fields.is_empty(), "{text}");
        }
    }

    #[test]
    fn fast_ranges_do_not_warm_postings() {
        let mut builder = Schema::builder();
        let meta = builder.add_json_field(
            "meta",
            JsonObjectOptions::default()
                .set_indexing_options(TextFieldIndexing::default())
                .set_fast(None),
        );
        let num = builder.add_u64_field("num", FAST);
        let schema = builder.build();
        let parser = QueryParser::new(schema.clone(), vec![meta], TokenizerManager::default());
        for (text, field) in [("meta.n:[1 TO 9]", meta), ("num:[1 TO 9]", num)] {
            let query = parser.parse_query(text).unwrap();
            let ast = parse_query(text).unwrap();
            let plan =
                InvertedIndexWarmupInfo::try_create(query.as_ref(), &ast, &schema, &[meta], None)
                    .unwrap();
            assert_eq!(plan.fast_fields, HashSet::from([field]));
            assert!(plan.exact_postings.is_empty());
            assert!(plan.full_posting_fields.is_empty());
            assert!(plan.dictionary_fields.is_empty());
        }
    }

    #[test]
    fn unknown_field_does_not_skip_json_path_fallback() {
        let mut builder = Schema::builder();
        let body = builder.add_text_field("body", TEXT);
        let meta = builder.add_json_field(
            "meta",
            JsonObjectOptions::default()
                .set_indexing_options(TextFieldIndexing::default())
                .set_fast(None),
        );
        let fast_only = builder.add_u64_field("num", FAST);
        let schema = builder.build();
        let ast = parse_query("unknown:/alp.*/").unwrap();
        let plan = InvertedIndexWarmupInfo::try_create(
            &tantivy::query::AllQuery,
            &ast,
            &schema,
            &[body],
            None,
        )
        .unwrap();
        assert!(plan.full_posting_fields.contains_key(&body));
        assert!(plan.full_posting_fields.contains_key(&meta));
        assert!(!plan.full_posting_fields.contains_key(&fast_only));
    }
}
