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

use databend_common_exception::Result;
use tantivy::DocSet;
use tantivy::SegmentReader;
use tantivy::TERMINATED;
use tantivy::Term;
use tantivy::postings::TermInfo;
use tantivy::query::BooleanQuery;
use tantivy::query::EmptyQuery;
use tantivy::query::Occur;
use tantivy::query::PhrasePrefixQuery;
use tantivy::query::PhraseQuery;
use tantivy::query::Query;
use tantivy::query::RegexQuery;
use tantivy::query::TermQuery;
use tantivy::query::TermSetQuery;
use tantivy::query_grammar::Occur as AstOccur;
use tantivy::query_grammar::UserInputAst;
use tantivy::query_grammar::UserInputLeaf;
use tantivy::schema::Field;
use tantivy::schema::IndexRecordOption;
use tantivy::schema::Schema;

/// Returns `true` when `ast` contains only positive exact-term / phrase / term-set leaves and
/// boosts (no `MustNot`, `All`, `Regex`, `Range`, `Exists`, prefix, or fuzziness).
///
/// Under this structural invariant, any opaque `Query` wrapper (such as `BoostQuery`) whose
/// visited `query_terms` are non-empty and all absent from the segment dictionary is guaranteed
/// to match zero documents.
pub(crate) fn is_pure_positive_exact_ast(ast: &UserInputAst, fuzziness: Option<u8>) -> bool {
    if fuzziness.is_some() {
        return false;
    }
    match ast {
        UserInputAst::Boost(child, _) => is_pure_positive_exact_ast(child, None),
        UserInputAst::Clause(clauses) => {
            !clauses.is_empty()
                && clauses.iter().all(|(occur, child)| {
                    *occur != Some(AstOccur::MustNot) && is_pure_positive_exact_ast(child, None)
                })
        }
        UserInputAst::Leaf(leaf) => match leaf.as_ref() {
            UserInputLeaf::Literal(literal) => !literal.prefix,
            UserInputLeaf::Set { .. } => true,
            UserInputLeaf::All
            | UserInputLeaf::Range { .. }
            | UserInputLeaf::Regex { .. }
            | UserInputLeaf::Exists { .. } => false,
        },
    }
}

/// Evaluates whether `query` is provably unsatisfiable (`0` matching documents) on the current
/// single-segment bundle given the dictionary `term_infos` already looked up, any phrases proven
/// disjoint by `.idx` DocID intersection, and whether all regex expansions produced zero terms.
///
/// Conservative by construction: any unknown or fast-field fallback query returns `false`
/// (`may match`), preserving exact Tantivy semantics and schema-error reporting.
pub(crate) fn is_query_definitely_empty(
    query: &dyn Query,
    schema: &Schema,
    term_infos: &HashMap<Term, Option<TermInfo>>,
    empty_phrases: &HashSet<Vec<Term>>,
    all_regexes_empty: bool,
    pure_positive_exact: bool,
) -> bool {
    if query.downcast_ref::<EmptyQuery>().is_some() {
        return true;
    }

    if let Some(term_query) = query.downcast_ref::<TermQuery>() {
        let term = term_query.term();
        if !schema.get_field_entry(term.field()).is_indexed() {
            // Unindexed fast fields fall back to a fast-field scan in Tantivy.
            return false;
        }
        return matches!(term_infos.get(term), Some(None));
    }

    if let Some(phrase_query) = query.downcast_ref::<PhraseQuery>() {
        if !field_has_positions(schema, phrase_query.field()) {
            return false;
        }
        let terms = phrase_query.phrase_terms();
        return terms
            .iter()
            .any(|term| matches!(term_infos.get(term), Some(None)))
            || empty_phrases.contains(&terms);
    }

    if let Some(prefix_query) = query.downcast_ref::<PhrasePrefixQuery>() {
        let field = prefix_query.field();
        if !schema.get_field_entry(field).is_indexed() {
            return false;
        }
        let fixed_terms = prefix_query.phrase_terms();
        if !fixed_terms.is_empty() && !field_has_positions(schema, field) {
            return false;
        }
        return fixed_terms
            .iter()
            .any(|term| matches!(term_infos.get(term), Some(None)));
    }

    if let Some(set_query) = query.downcast_ref::<TermSetQuery>() {
        let mut terms = Vec::new();
        set_query.query_terms(&mut |term, _| terms.push(term));
        if terms
            .iter()
            .any(|term| !schema.get_field_entry(term.field()).is_indexed())
        {
            return false;
        }
        return terms
            .iter()
            .all(|term| matches!(term_infos.get(*term), Some(None)));
    }

    if query.downcast_ref::<RegexQuery>().is_some() {
        return all_regexes_empty;
    }

    if let Some(boolean_query) = query.downcast_ref::<BooleanQuery>() {
        let mut must_count = 0usize;
        let mut possible_should_count = 0usize;
        for (occur, subquery) in boolean_query.clauses() {
            match occur {
                Occur::Must => {
                    must_count += 1;
                    if is_query_definitely_empty(
                        subquery.as_ref(),
                        schema,
                        term_infos,
                        empty_phrases,
                        all_regexes_empty,
                        pure_positive_exact,
                    ) {
                        return true;
                    }
                }
                Occur::Should => {
                    if !is_query_definitely_empty(
                        subquery.as_ref(),
                        schema,
                        term_infos,
                        empty_phrases,
                        all_regexes_empty,
                        pure_positive_exact,
                    ) {
                        possible_should_count += 1;
                    }
                }
                Occur::MustNot => {}
            }
        }
        if possible_should_count < boolean_query.get_minimum_number_should_match() {
            return true;
        }
        return must_count == 0 && possible_should_count == 0;
    }

    if pure_positive_exact {
        let mut has_terms = false;
        let mut all_absent = true;
        query.query_terms(&mut |term, _| {
            has_terms = true;
            if !schema.get_field_entry(term.field()).is_indexed()
                || !matches!(term_infos.get(term), Some(None))
            {
                all_absent = false;
            }
        });
        if has_terms && all_absent {
            return true;
        }
    }

    false
}

/// Collects every positive `PhraseQuery` in `query` whose terms all exist in `term_infos`.
///
/// Only phrases outside `MustNot` are collected: proving a positive phrase has zero co-occurring
/// documents can make the enclosing query unsatisfiable and avoid fetching `.pos` from storage.
pub(crate) fn collect_surviving_phrases(
    query: &dyn Query,
    schema: &Schema,
    term_infos: &HashMap<Term, Option<TermInfo>>,
    out: &mut Vec<(Field, Vec<Term>)>,
) {
    if let Some(phrase_query) = query.downcast_ref::<PhraseQuery>() {
        let field = phrase_query.field();
        if !field_has_positions(schema, field) {
            return;
        }
        let terms = phrase_query.phrase_terms();
        if terms
            .iter()
            .all(|term| matches!(term_infos.get(term), Some(Some(_))))
        {
            out.push((field, terms));
        }
        return;
    }

    if let Some(boolean_query) = query.downcast_ref::<BooleanQuery>() {
        for (occur, subquery) in boolean_query.clauses() {
            if matches!(occur, Occur::Must | Occur::Should) {
                collect_surviving_phrases(subquery.as_ref(), schema, term_infos, out);
            }
        }
    }
}

/// Checks whether at least one live document in `reader` contains all `terms` using only `.idx`
/// (`IndexRecordOption::Basic`), without reading `.pos`.
///
/// All `.idx` `postings_range` slices for `terms` must already be pinned in the search scope.
pub(crate) fn phrase_has_cooccurring_doc(
    reader: &SegmentReader,
    field: Field,
    terms: &[Term],
    term_infos: &HashMap<Term, Option<TermInfo>>,
) -> Result<bool> {
    let mut infos: Vec<(&Term, &TermInfo)> = Vec::with_capacity(terms.len());
    for term in terms {
        let Some(Some(info)) = term_infos.get(term) else {
            return Ok(false);
        };
        if !infos.iter().any(|(existing, _)| *existing == term) {
            infos.push((term, info));
        }
    }
    if infos.is_empty() {
        return Ok(false);
    }
    // Drive galloping intersection from the rarest term first.
    infos.sort_unstable_by_key(|(_, info)| info.doc_freq);

    let inverted_index = reader.inverted_index(field)?;
    let mut cursors = Vec::with_capacity(infos.len());
    for (_, info) in infos {
        let postings =
            inverted_index.read_postings_from_terminfo(info, IndexRecordOption::Basic)?;
        if postings.doc() == TERMINATED {
            return Ok(false);
        }
        cursors.push(postings);
    }

    let alive = reader.alive_bitset();
    if cursors.len() == 1 {
        let mut doc = cursors[0].doc();
        while doc != TERMINATED {
            if alive.is_none_or(|bitset| bitset.is_alive(doc)) {
                return Ok(true);
            }
            doc = cursors[0].advance();
        }
        return Ok(false);
    }

    let mut target = cursors[0].doc();
    'search: loop {
        for cursor in &mut cursors[1..] {
            let doc = if cursor.doc() < target {
                cursor.seek(target)
            } else {
                cursor.doc()
            };
            if doc == TERMINATED {
                return Ok(false);
            }
            if doc > target {
                target = cursors[0].seek(doc);
                if target == TERMINATED {
                    return Ok(false);
                }
                continue 'search;
            }
        }
        if alive.is_none_or(|bitset| bitset.is_alive(target)) {
            return Ok(true);
        }
        target = cursors[0].advance();
        if target == TERMINATED {
            return Ok(false);
        }
    }
}

fn field_has_positions(schema: &Schema, field: Field) -> bool {
    let entry = schema.get_field_entry(field);
    entry.is_indexed()
        && entry
            .field_type()
            .get_index_record_option()
            .is_some_and(IndexRecordOption::has_positions)
}
