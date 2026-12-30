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

use std::cmp::Reverse;

use ahash::AHashMap;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::F32;
use parking_lot::Mutex;
use tantivy::fieldnorm::FieldNormReader;
use tantivy::query::AllQuery;
use tantivy::query::Bm25Weight;
use tantivy::query::BooleanQuery;
use tantivy::query::EmptyQuery;
use tantivy::query::Occur;
use tantivy::query::Query;
use tantivy::query::TermQuery;
use tantivy::schema::Field;
use tantivy::schema::FieldType;
use tantivy::schema::Schema;
use tantivy::tokenizer::MAX_TOKEN_LEN;
use tantivy::tokenizer::TextAnalyzer;

use crate::io::read::InvertedIndexFilterResult;

/// Compile the *resolved* Tantivy tree, never the SQL text or a flat list of
/// query_terms (which loses negation, phrase positions, boosts, etc.).
enum Predicate {
    Constant(bool),
    Term(usize),
    Boolean {
        clauses: Vec<(Occur, Predicate)>,
        min_should: usize,
    },
}

struct TextField {
    name: String,
    terms: AHashMap<String, usize>,
}

impl Predicate {
    fn compile(
        query: &dyn Query,
        schema: &Schema,
        fields: &mut Vec<TextField>,
        count: &mut usize,
    ) -> Option<Self> {
        if let Some(q) = query.downcast_ref::<TermQuery>() {
            let term = q.term();
            let entry = schema.get_field_entry(term.field());
            if !matches!(entry.field_type(), FieldType::Str(_)) {
                return None;
            }
            let text = term.value().as_str()?.to_owned();
            let pos = fields
                .iter()
                .position(|f| f.name == entry.name())
                .unwrap_or_else(|| {
                    fields.push(TextField {
                        name: entry.name().to_owned(),
                        terms: AHashMap::new(),
                    });
                    fields.len() - 1
                });
            let slot = fields[pos].terms.entry(text).or_insert_with(|| {
                let slot = *count;
                *count += 1;
                slot
            });
            return Some(Self::Term(*slot));
        }
        if query.is::<EmptyQuery>() || query.is::<AllQuery>() {
            return Some(Self::Constant(query.is::<AllQuery>()));
        }
        let q = query.downcast_ref::<BooleanQuery>()?;
        let mut clauses = Vec::with_capacity(q.clauses().len());
        let mut has_must = false;
        for (occur, child) in q.clauses() {
            has_must |= *occur == Occur::Must;
            clauses.push((
                *occur,
                Self::compile(child.as_ref(), schema, fields, count)?,
            ));
        }
        // Without a required positive clause, at least one SHOULD must hit,
        // even when the parser set minimum_should_match to zero for MUST_NOT.
        let min_should = q
            .get_minimum_number_should_match()
            .max(usize::from(!has_must));
        Some(Self::Boolean {
            clauses,
            min_should,
        })
    }

    fn matches(&self, hits: &[bool]) -> bool {
        match self {
            Self::Constant(value) => *value,
            Self::Term(slot) => hits[*slot],
            Self::Boolean {
                clauses,
                min_should,
            } => {
                let mut should = 0;
                for (occur, child) in clauses {
                    match occur {
                        Occur::Must if !child.matches(hits) => return false,
                        Occur::MustNot if child.matches(hits) => return false,
                        Occur::Should if should < *min_should => {
                            should += usize::from(child.matches(hits))
                        }
                        _ => (),
                    }
                }
                should >= *min_should
            }
        }
    }
}

struct TermHit {
    row: u32,
    freq: u32,
    norm: u8,
}

const ABORT_CHECK_BYTES: usize = 64 * 1024;
const ABORT_CHECK_TOKENS: usize = 4096;

pub(super) struct TextMatcher {
    fields: Vec<TextField>,
    predicate: Predicate,
    term_count: usize,
    // No term slots means the entire predicate is independent of the row.
    analyzer: Option<TextAnalyzer>,
    // Lindera clones its user dictionary by value. Only keep copies for this
    // query, bounded by the number of concurrently admitted block searches.
    idle_analyzers: Option<Mutex<Vec<TextAnalyzer>>>,
    /// Only a single exact term can be scored. Basic postings have implicit TF=1.
    score_with_freqs: Option<bool>,
}

impl TextMatcher {
    pub fn compile(
        query: &dyn Query,
        schema: &Schema,
        query_fields: &[Field],
        create_analyzer: impl FnOnce(&str) -> TextAnalyzer,
        score: bool,
    ) -> Option<Self> {
        if score && !query.is::<TermQuery>() {
            return None;
        }
        let mut fields = Vec::new();
        let mut term_count = 0;
        let predicate = Predicate::compile(query, schema, &mut fields, &mut term_count)?;
        // AllQuery and EmptyQuery no longer carry their target fields. Validate
        // the original search targets too, not unrelated columns in the index.
        let mut options = None;
        for &field in query_fields {
            let FieldType::Str(text) = schema.get_field_entry(field).field_type() else {
                return None;
            };
            // The writer uses the same analyzer and record option for all text fields.
            options = text.get_indexing_options();
        }
        let options = options?;
        let analyzer = (term_count != 0).then(|| create_analyzer(options.tokenizer()));
        Some(Self {
            fields,
            predicate,
            term_count,
            analyzer,
            idle_analyzers: (term_count != 0 && options.tokenizer() == "japanese")
                .then(Mutex::default),
            score_with_freqs: score.then(|| options.index_option().has_freq()),
        })
    }

    pub fn columns(&self) -> impl Iterator<Item = &str> {
        self.fields.iter().map(|field| field.name.as_str())
    }

    /// Estimate peak scratch for an all-hit block, including growing Vec capacity.
    /// Even LIMIT 1 needs the complete block's TFs until BM25 statistics are known.
    pub fn match_bytes(&self, rows: u32) -> u64 {
        let capacity = u64::from(rows).next_power_of_two();
        if self.score_with_freqs.is_some() {
            capacity * size_of::<TermHit>() as u64
                + u64::from(rows) * size_of::<(F32, u32)>() as u64
        } else {
            capacity * size_of::<u32>() as u64
        }
    }

    pub fn search(
        &self,
        block: &DataBlock,
        top_k: Option<usize>,
        check_abort: impl Fn() -> Result<()>,
    ) -> Result<InvertedIndexFilterResult> {
        if self.score_with_freqs.is_some() && top_k == Some(0) {
            return Ok(None);
        }
        check_abort()?;
        let Some(prototype) = &self.analyzer else {
            // The reader already checked the block row count fits a doc id.
            return Ok((!block.is_empty() && self.predicate.matches(&[]))
                .then(|| ((0..block.num_rows() as u32).collect(), None)));
        };
        // Release the lock before cloning or tokenizing. No guard spans I/O.
        let mut analyzer = self
            .idle_analyzers
            .as_ref()
            .and_then(|idle| idle.lock().pop())
            .unwrap_or_else(|| prototype.clone());
        let result = self.search_text(block, top_k, &mut analyzer, check_abort);
        if let Some(idle) = &self.idle_analyzers {
            idle.lock().push(analyzer);
        }
        result
    }

    fn search_text(
        &self,
        block: &DataBlock,
        top_k: Option<usize>,
        analyzer: &mut TextAnalyzer,
        check_abort: impl Fn() -> Result<()>,
    ) -> Result<InvertedIndexFilterResult> {
        let mut hits = vec![false; self.term_count];
        let mut rows = Vec::new();
        let mut term_hits = Vec::new();
        let mut total_tokens = 0u64;
        let mut bytes_since_check = 0usize;
        let mut tokens_since_check = 0usize;
        for row in 0..block.num_rows() {
            if row != 0 && row % 1024 == 0 {
                check_abort()?;
            }
            hits.fill(false);
            let mut length = 0u32;
            let mut freq = 0u32;
            for (entry, field) in block.columns().iter().zip(&self.fields) {
                let text = match entry.index(row) {
                    Some(ScalarRef::String(text)) => text,
                    Some(ScalarRef::Null) => "",
                    _ => {
                        return Err(ErrorCode::StorageOther(
                            "Invalid inverted index text column",
                        ));
                    }
                };
                bytes_since_check = bytes_since_check.saturating_add(text.len());
                if bytes_since_check >= ABORT_CHECK_BYTES {
                    check_abort()?;
                    bytes_since_check = 0;
                }
                // Jieba and Lindera tokenize eagerly. Keep the text intact and
                // recheck after a large call, even when it produces no tokens.
                let mut stream = analyzer.token_stream(text);
                if text.len() >= ABORT_CHECK_BYTES {
                    check_abort()?;
                }
                while stream.advance() {
                    tokens_since_check += 1;
                    if tokens_since_check == ABORT_CHECK_TOKENS {
                        check_abort()?;
                        tokens_since_check = 0;
                    }
                    let token = &stream.token().text;
                    // The postings writer discards these before counting field length.
                    if token.len() > MAX_TOKEN_LEN {
                        continue;
                    }
                    length += 1;
                    if let Some(&slot) = field.terms.get(token) {
                        hits[slot] = true;
                        if self.score_with_freqs.is_none() && field.terms.len() == 1 {
                            break;
                        }
                        freq += 1;
                    }
                }
                if text.len() >= ABORT_CHECK_BYTES {
                    check_abort()?;
                }
            }
            total_tokens += u64::from(length);
            if self.predicate.matches(&hits) {
                if let Some(with_freqs) = self.score_with_freqs {
                    term_hits.push(TermHit {
                        row: row as u32,
                        freq: if with_freqs { freq } else { 1 },
                        norm: FieldNormReader::fieldnorm_to_id(length),
                    });
                } else {
                    rows.push(row as u32);
                }
            }
        }
        if term_hits.is_empty() {
            return Ok((!rows.is_empty()).then_some((rows, None)));
        }
        // Statistics cover the complete physical block, before any residual
        // filter. Only hits need their fieldnorm and TF retained until now.
        let weight = Bm25Weight::for_one_term_without_explain(
            term_hits.len() as u64,
            block.num_rows() as u64,
            total_tokens as f32 / block.num_rows() as f32,
        );
        let mut scored = term_hits
            .into_iter()
            .map(|hit| {
                (
                    Reverse(F32::from(weight.score(hit.norm, hit.freq))),
                    hit.row,
                )
            })
            .collect::<Vec<_>>();
        if let Some(k) = top_k
            && k < scored.len()
        {
            scored.select_nth_unstable(k);
            scored.truncate(k);
        }
        scored.sort_unstable();
        let (scores, rows) = scored
            .into_iter()
            .map(|(Reverse(score), row)| (score, row))
            .unzip();
        Ok(Some((rows, Some(scores))))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_expression::FromData;
    use databend_common_expression::types::StringType;
    use tantivy::Term;
    use tantivy::schema::IndexRecordOption;
    use tantivy::schema::STRING;
    use tantivy::schema::TEXT;
    use tantivy::schema::TextFieldIndexing;
    use tantivy::schema::TextOptions;
    use tantivy::tokenizer::SimpleTokenizer;
    use tantivy::tokenizer::Tokenizer;
    use tantivy::tokenizer::TokenizerManager;

    use super::*;

    struct CountingTokenizer(Arc<AtomicUsize>, SimpleTokenizer);

    impl Clone for CountingTokenizer {
        fn clone(&self) -> Self {
            self.0.fetch_add(1, Ordering::Relaxed);
            Self(self.0.clone(), self.1.clone())
        }
    }

    impl Tokenizer for CountingTokenizer {
        type TokenStream<'a> = <SimpleTokenizer as Tokenizer>::TokenStream<'a>;

        fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
            self.1.token_stream(text)
        }
    }

    #[test]
    fn reuse_analyzer_after_cancellation_and_overlapping_searches() {
        let copies = Arc::new(AtomicUsize::new(0));
        let mut schema = Schema::builder();
        let options = TextOptions::default()
            .set_indexing_options(TextFieldIndexing::default().set_tokenizer("japanese"));
        let field = schema.add_text_field("body", options);
        let query = TermQuery::new(
            Term::from_field_text(field, "hit"),
            IndexRecordOption::Basic,
        );
        let matcher = TextMatcher::compile(
            &query,
            &schema.build(),
            &[field],
            |name| {
                assert_eq!(name, "japanese");
                CountingTokenizer(copies.clone(), SimpleTokenizer::default()).into()
            },
            false,
        )
        .unwrap();
        let short = DataBlock::new_from_columns(vec![StringType::from_data(vec!["hit", "miss"])]);
        let search_short = || {
            assert_eq!(
                matcher.search(&short, None, || Ok(())).unwrap(),
                Some((vec![0], None))
            );
        };
        // Below the byte threshold and just one row: only a token checkpoint
        // can interrupt the scan. A nested search needs its own mutable analyzer.
        let long = DataBlock::new_from_columns(vec![StringType::from_data(vec![
            "x ".repeat(ABORT_CHECK_TOKENS + 1),
        ])]);
        let checks = Cell::new(0);
        let result = matcher.search(&long, None, || {
            if checks.replace(checks.get() + 1) == 0 {
                return Ok(());
            }
            search_short();
            Err(ErrorCode::aborting())
        });
        assert_eq!(result.unwrap_err().code(), ErrorCode::aborting().code());
        assert_eq!(matcher.idle_analyzers.as_ref().unwrap().lock().len(), 2);
        for _ in 0..32 {
            search_short();
        }
        assert_eq!(copies.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn check_abort_by_input_bytes_even_without_tokens() {
        let mut schema = Schema::builder();
        let field = schema.add_text_field("body", TEXT);
        let query = TermQuery::new(
            Term::from_field_text(field, "hit"),
            IndexRecordOption::Basic,
        );
        let matcher = TextMatcher::compile(
            &query,
            &schema.build(),
            &[field],
            |name| TokenizerManager::default().get(name).unwrap(),
            false,
        )
        .unwrap();
        for (texts, stop_at) in [
            (vec![" ".repeat(ABORT_CHECK_BYTES / 2); 2], 2),
            (vec![" ".repeat(ABORT_CHECK_BYTES)], 3),
        ] {
            let block = DataBlock::new_from_columns(vec![StringType::from_data(texts)]);
            let calls = Cell::new(0);
            let result = matcher.search(&block, None, || {
                calls.set(calls.get() + 1);
                if calls.get() == stop_at {
                    return Err(ErrorCode::aborting());
                }
                Ok(())
            });
            assert_eq!(result.unwrap_err().code(), ErrorCode::aborting().code());
        }
    }

    #[test]
    fn constant_queries_need_no_analyzer_or_columns() {
        let mut schema = Schema::builder();
        let field = schema.add_text_field("body", TEXT);
        let schema = schema.build();
        let compile = |query: &dyn Query| {
            TextMatcher::compile(
                query,
                &schema,
                &[field],
                |_| panic!("unexpected analyzer"),
                false,
            )
            .unwrap()
        };
        let block = DataBlock::empty_with_rows(3);
        let all = compile(&AllQuery);
        assert_eq!(
            all.search(&block, None, || Ok(())).unwrap(),
            Some((vec![0, 1, 2], None))
        );
        assert_eq!(
            all.search(&DataBlock::empty(), None, || Ok(())).unwrap(),
            None
        );
        assert_eq!(
            compile(&EmptyQuery)
                .search(&block, None, || Ok(()))
                .unwrap(),
            None
        );
        assert!(
            all.search(&block, None, || Err(ErrorCode::aborting()))
                .is_err()
        );
    }

    #[test]
    fn minimum_should_match_counts_clauses_not_token_occurrences() {
        let mut schema = Schema::builder();
        let field = schema.add_text_field("body", TEXT);
        let terms = ["quick", "brown", "fox"].map(|text| {
            Box::new(TermQuery::new(
                Term::from_field_text(field, text),
                IndexRecordOption::Basic,
            )) as Box<dyn Query>
        });
        let query = BooleanQuery::union_with_minimum_required_clauses(terms.into(), 2);
        let matcher = TextMatcher::compile(
            &query,
            &schema.build(),
            &[field],
            |name| TokenizerManager::default().get(name).unwrap(),
            false,
        )
        .unwrap();
        let block = DataBlock::new_from_columns(vec![StringType::from_data(vec![
            "quick quick",
            "brown fox",
            "fox",
            "quick brown fox",
        ])]);
        assert_eq!(
            matcher.search(&block, None, || Ok(())).unwrap(),
            Some((vec![1, 3], None))
        );
    }

    #[test]
    fn token_limit_is_in_bytes_and_inclusive() {
        let mut schema = Schema::builder();
        let field = schema.add_text_field("body", STRING);
        let schema = schema.build();
        for size in [MAX_TOKEN_LEN, MAX_TOKEN_LEN + 1] {
            let text = "x".repeat(size);
            let query = TermQuery::new(
                Term::from_field_text(field, &text),
                IndexRecordOption::Basic,
            );
            let matcher = TextMatcher::compile(
                &query,
                &schema,
                &[field],
                |name| TokenizerManager::default().get(name).unwrap(),
                true,
            )
            .unwrap();
            let block =
                DataBlock::new_from_columns(vec![StringType::from_data(vec![text.clone(), text])]);
            let result = matcher.search(&block, Some(1), || Ok(())).unwrap();
            assert_eq!(
                result.map(|(rows, _)| rows),
                (size == MAX_TOKEN_LEN).then_some(vec![0])
            );
            assert!(
                matcher
                    .search(&block, Some(0), || Ok(()))
                    .unwrap()
                    .is_none()
            );
        }
    }
}
