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
use tantivy::query::Bm25StatisticsProvider;
use tantivy::query::Query;
use tantivy::query_grammar::UserInputAst;
use tantivy::query_grammar::UserInputLeaf;
use tantivy::schema::Field;
use tantivy::schema::Schema;

/// The ranges to pin before Tantivy's synchronous search. The executable query supplies exact
/// terms; the input AST only identifies operations whose terms `query_terms()` cannot enumerate.
#[derive(Clone, Default)]
pub struct InvertedIndexWarmupInfo {
    exact_postings: HashMap<Term, bool>,
    full_posting_fields: HashMap<Field, bool>,
    dictionary_fields: HashSet<Field>,
    fast_fields: HashSet<Field>,
}

impl InvertedIndexWarmupInfo {
    pub fn try_create(
        query: &dyn Query,
        ast: &UserInputAst,
        schema: &Schema,
        fallback_fields: &[Field],
        fuzziness: Option<u8>,
    ) -> Result<Self> {
        let mut plan = Self::default();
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

    /// Returns the distinct Tantivy fields referenced by the query, sorted by field id.
    pub(crate) fn referenced_fields(&self) -> Vec<Field> {
        let mut fields: Vec<Field> = self
            .exact_postings
            .keys()
            .map(Term::field)
            .chain(self.full_posting_fields.keys().copied())
            .chain(self.dictionary_fields.iter().copied())
            .chain(self.fast_fields.iter().copied())
            .collect();
        fields.sort_unstable_by_key(|field| field.field_id());
        fields.dedup();
        fields
    }

    fn normalize(&mut self) {
        for (term, with_positions) in &self.exact_postings {
            if let Some(full_positions) = self.full_posting_fields.get_mut(&term.field()) {
                *full_positions |= *with_positions;
            }
        }
        self.exact_postings
            .retain(|term, _| !self.full_posting_fields.contains_key(&term.field()));
        self.dictionary_fields
            .retain(|field| !self.full_posting_fields.contains_key(field));
    }

    /// Pins what the synchronous search needs, and returns the statistics to score it with.
    /// Run it in the `with_search_scope` of the search: the postings and positions it warms are
    /// pinned for that search only. Term infos are cached in `term_infos` as its policy allows.
    pub(crate) async fn warm_searcher<'a>(
        &'a self,
        searcher: &'a InvertedIndexSearcher,
        term_infos: &MemCache<InvertedIndexTermInfo>,
        has_score: bool,
    ) -> Result<SearchStatistics<'a>> {
        let (_, doc_freqs) = tokio::try_join!(
            self.warm_metadata(searcher, has_score),
            self.warm_payload(searcher, term_infos),
        )?;
        Ok(SearchStatistics {
            searcher: searcher.searcher(),
            doc_freqs,
        })
    }

    /// Dictionary, fieldnorm, and fast-field reads do not depend on payload downloads.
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
                // Footer open-slices already cover synchronous inverted-index setup.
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
                // Pin the complete managed .fast component, irrespective of the JSON path.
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

    /// Pins full components before warming exact terms on other fields, and returns the
    /// document frequencies of the exact terms.
    async fn warm_payload(
        &self,
        searcher: &InvertedIndexSearcher,
        term_infos: &MemCache<InvertedIndexTermInfo>,
    ) -> Result<HashMap<&Term, u64>> {
        if !self.full_posting_fields.is_empty() {
            let with_positions = self
                .full_posting_fields
                .values()
                .any(|positions| *positions);
            // Field slices exclude managed/composite footers and the .idx token-count header.
            // Read physical components through the raw directory to populate the full pool.
            let components = [SegmentComponent::Postings, SegmentComponent::Positions];
            let count = if with_positions { 2 } else { 1 };
            let full_reads = components[..count].iter().map(|&component| async move {
                searcher
                    .directory()
                    .open_read(&searcher.segment().relative_path(component))?
                    .read_bytes_async()
                    .await?;
                Ok::<(), ErrorCode>(())
            });
            future::try_join_all(full_reads).await?;
        }

        // Do not overlap exact page reads with a full read of the same component.
        let term_reads = self
            .exact_postings
            .iter()
            .map(|(term, &positions)| async move {
                let doc_freq = warm_term(searcher, term_infos, term, positions).await?;
                Ok::<_, ErrorCode>((term, doc_freq))
            });
        Ok(future::try_join_all(term_reads)
            .await?
            .into_iter()
            .collect())
    }
}

/// Pins the postings of `term`, and its positions if asked, as `warm_postings` does, and returns
/// its document frequency. Its term info is looked up once per searcher: `term_infos` keeps it
/// for the later searches of the searcher, which read neither its dictionary block nor, to
/// score it, the dictionary again. Only this lookup puts term infos: through the shared pin of
/// the searcher, it pins the dictionary block that the synchronous search reads.
async fn warm_term(
    searcher: &InvertedIndexSearcher,
    term_infos: &MemCache<InvertedIndexTermInfo>,
    term: &Term,
    with_positions: bool,
) -> Result<u64> {
    let key = searcher.term_key(term);
    let info = match term_infos.lookup(&key) {
        Some(cached) => cached.info.clone(),
        None => {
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
            info
        }
    };
    let Some(info) = info else {
        return Ok(0);
    };
    let slices = searcher.field_postings(term.field())?;
    let postings = slices
        .postings
        .read_bytes_slice_async(info.postings_range.clone());
    match (with_positions, &slices.positions) {
        (false, _) => {
            postings.await?;
        }
        (true, Some(positions)) => {
            let positions = positions.read_bytes_slice_async(info.positions_range.clone());
            future::try_join(postings, positions).await?;
        }
        (true, None) => {
            searcher
                .segment_reader()
                .inverted_index(term.field())?
                .warm_postings(term, true)
                .await?;
        }
    }
    Ok(u64::from(info.doc_freq))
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
        }
    }

    #[test]
    fn expansion_queries_warm_full_postings() {
        for (text, fuzziness, with_positions) in [
            ("body:alpha", Some(1), false),
            ("body:/alp.*/", None, false),
            ("body:[alpha TO delta]", None, false),
            ("body:\"alpha bet\"*", None, true),
            ("body:\"alpha beta\" OR body:/alp.*/", None, true),
        ] {
            let (plan, field) = plan(text, fuzziness);
            assert_eq!(
                plan.full_posting_fields.get(&field),
                Some(&with_positions),
                "{text}"
            );
            assert!(plan.exact_postings.is_empty(), "{text}");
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
