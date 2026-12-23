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

mod engine;
mod fast_fields;
mod fast_postings;
mod output;
mod plan;
mod source;
mod sstable;
mod streaming_file;
mod window;

pub use engine::MergeOptions;
pub use engine::MergeOutput;
pub use engine::estimate_index_merge_resident_bytes;
pub use engine::estimate_index_merge_working_bytes;
pub use engine::estimate_index_merge_writer_bytes;
pub use engine::merge_in_process;
pub use engine::merge_sources_parallel;
pub use output::MergeInterruptCheck;
pub use plan::TERM_WINDOW_BYTES;
pub use source::INVERTED_INDEX_MERGE_SCHEMA_MISMATCH;
pub use source::MergeSource;
pub use source::MergeSourceDirectory;
pub use source::MergeSourceReader;
pub use source::SOURCE_OPEN_TAIL_READ_SIZE;
pub use source::StreamHead;
pub use source::check_schema;
pub use source::merge_source_tail_range;
pub use source::open_merge_source;
pub use source::open_merge_source_with_tail;
pub use source::streaming_chunk_size;

pub(super) use crate::index_common::invalid_input as invalid;

#[cfg(test)]
pub(crate) mod test_util {
    use tantivy::DocSet;
    use tantivy::Index;
    use tantivy::TERMINATED;
    use tantivy::postings::Postings;
    use tantivy::schema::FieldType;
    use tantivy::schema::IndexRecordOption;

    use super::source::json_term_record_option;

    pub type Posting = (u32, u32, Vec<u32>);

    pub fn walk(index: &Index) -> Vec<(Vec<u8>, Vec<Posting>)> {
        let searcher = index.reader().unwrap().searcher();
        let segment = searcher.segment_reader(0);
        let mut terms = Vec::new();
        for (field, entry) in index.schema().fields() {
            let inverted = segment.inverted_index(field).unwrap();
            let mut stream = inverted.terms().stream().unwrap();
            while stream.advance() {
                let term_info = stream.value().clone();
                let field_option = entry
                    .field_type()
                    .get_index_record_option()
                    .unwrap_or(IndexRecordOption::Basic);
                let option = match entry.field_type() {
                    FieldType::JsonObject(_) => json_term_record_option(field_option, stream.key()),
                    _ => field_option,
                };
                let mut postings = inverted
                    .read_postings_from_terminfo(&term_info, option)
                    .unwrap();
                let mut docs = Vec::new();
                let mut positions = Vec::new();
                while postings.doc() != TERMINATED {
                    let freq = match option {
                        IndexRecordOption::Basic => 1,
                        _ => postings.term_freq(),
                    };
                    positions.clear();
                    if option == IndexRecordOption::WithFreqsAndPositions {
                        postings.positions(&mut positions);
                    }
                    docs.push((postings.doc(), freq, positions.clone()));
                    postings.advance();
                }
                terms.push((stream.key().to_vec(), docs));
            }
        }
        terms
    }
}
