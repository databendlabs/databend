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

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_generate_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_write_bytes;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_write_milliseconds;
use databend_common_metrics::storage::metrics_inc_block_inverted_index_write_nums;
use databend_storages_common_index::BundleSizes;
use databend_storages_common_index::INVERTED_INDEX_FILE_FORMAT_VERSION;
use databend_storages_common_index::InvertedIndexBundleBuilder;
use databend_storages_common_index::InvertedIndexOutputDirectory;
use databend_storages_common_io::BLOCKING_WRITE_MAX_CHUNKS;
use databend_storages_common_io::BlockingWrite;
use databend_storages_common_io::create_blocking_write;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_FILTERS;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_INDEX_RECORD;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_MODE;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_TOKENIZER;
use jsonb::RawJsonb;
use jsonb::from_raw_jsonb;
use lindera::dictionary::UserDictionary;
use lindera::mode::Mode;
use lindera::mode::Penalty;
use lindera::segmenter::Segmenter;
use lindera_analysis::token_filter::BoxTokenFilter;
use lindera_analysis::token_filter::japanese_base_form::JapaneseBaseFormTokenFilter;
use lindera_analysis::token_filter::japanese_stop_tags::JapaneseStopTagsTokenFilter;
use lindera_tantivy::tokenizer::LinderaTokenizer;
use log::debug;
use opendal::Operator;
use tantivy::IndexBuilder;
use tantivy::IndexSettings;
use tantivy::SingleSegmentIndexWriter;
use tantivy::schema::Field;
use tantivy::schema::IndexRecordOption;
use tantivy::schema::JsonObjectOptions;
use tantivy::schema::OwnedValue;
use tantivy::schema::Schema;
use tantivy::schema::TantivyDocument;
use tantivy::schema::TextFieldIndexing;
use tantivy::schema::TextOptions;
use tantivy::tokenizer::Language;
use tantivy::tokenizer::LowerCaser;
use tantivy::tokenizer::SimpleTokenizer;
use tantivy::tokenizer::Stemmer;
use tantivy::tokenizer::StopWordFilter;
use tantivy::tokenizer::TextAnalyzer;
use tantivy::tokenizer::TokenizerManager;
use tantivy::tokenizer::WhitespaceTokenizer;
use tantivy_jieba::JiebaTokenizer;

use crate::FuseTable;
use crate::io::TableMetaLocationGenerator;
use crate::io::inverted_index_user_dictionary::JAPANESE_DICTIONARY;
use crate::io::resolve_inverted_index_user_dictionary_blocking;
use crate::io::write::block_index::BlockIndexMerge;
use crate::io::write::block_index::BlockIndexMergeSource;
use crate::io::write::block_index::BlockIndexSpec;
use crate::io::write::block_index::BlockIndexWriteContext;
use crate::io::write::block_index::BlockIndexWriter;
use crate::io::write::block_index::PendingBlockIndexOutput;
use crate::io::write::block_index::WrittenInvertedIndex;
use crate::io::write::inverted_index_merge::InvertedIndexMerge;

#[derive(Clone)]
pub struct InvertedIndexBuilder {
    pub(crate) name: String,
    pub(crate) version: String,
    pub(crate) schema: DataSchema,
    pub(crate) options: BTreeMap<String, String>,
    pub(crate) user_dictionary: Option<Arc<UserDictionary>>,
}

impl InvertedIndexBuilder {
    pub fn gen_inverted_index_location(
        &self,
        location_generator: &TableMetaLocationGenerator,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> String {
        location_generator.gen_inverted_index_v2_location(&self.version, table_meta_timestamps)
    }

    pub(crate) fn into_write_spec(
        self,
        thresholds: BlockThresholds,
        build_threshold: usize,
    ) -> InvertedIndexWriteSpec {
        InvertedIndexWriteSpec {
            builder: self,
            thresholds,
            build_threshold,
        }
    }
}

pub(crate) struct InvertedIndexWriteSpec {
    builder: InvertedIndexBuilder,
    thresholds: BlockThresholds,
    build_threshold: usize,
}

impl BlockIndexSpec for InvertedIndexWriteSpec {
    fn index_name(&self) -> Option<&str> {
        Some(&self.builder.name)
    }

    fn prepare_merge(
        &self,
        sources: &[BlockIndexMergeSource<'_>],
    ) -> Result<Option<Arc<dyn BlockIndexMerge>>> {
        InvertedIndexMerge::try_create(&self.builder, sources)
    }

    fn new_writer(&self, context: BlockIndexWriteContext) -> Result<Box<dyn BlockIndexWriter>> {
        let location = (
            self.builder.gen_inverted_index_location(
                &context.meta_locations,
                context.table_meta_timestamps,
            ),
            INVERTED_INDEX_FILE_FORMAT_VERSION,
        );
        let writer = LazyInvertedIndexWriter::try_create(
            self.builder.clone(),
            context.operator,
            location,
            &context.physical_schema,
            self.thresholds,
            self.build_threshold,
        )?;
        Ok(Box::new(InvertedIndexBlockWriter { writer }))
    }
}

struct InvertedIndexBlockWriter {
    writer: LazyInvertedIndexWriter,
}

impl BlockIndexWriter for InvertedIndexBlockWriter {
    fn write(&mut self, block: &DataBlock) -> Result<()> {
        self.writer.add_block(block)
    }

    fn needs_file_size(&self, rows: usize, block_size: usize) -> bool {
        self.writer.needs_file_size(rows, block_size)
    }

    fn finish(
        self: Box<Self>,
        block_size: usize,
        file_size: usize,
    ) -> Result<PendingBlockIndexOutput> {
        let inverted = self
            .writer
            .finish(block_size, file_size)?
            .into_iter()
            .collect();
        Ok(PendingBlockIndexOutput {
            inverted,
            ..Default::default()
        })
    }
}

/// Defers creating the Tantivy writer until the block crosses the inverted-index threshold
/// (or is full for compaction), so small blocks pay no tokenization or storage write cost while
/// large streaming blocks still switch eagerly to streaming Tantivy spill.
pub(crate) struct LazyInvertedIndexWriter {
    builder: InvertedIndexBuilder,
    operator: Operator,
    location: Location,
    /// `(source_column_offset, non_null_data_type)` in `builder.schema` field order.
    source_fields: Vec<(usize, DataType)>,
    thresholds: BlockThresholds,
    build_threshold: usize,
    rows: usize,
    estimated_bytes: usize,
    state: LazyInvertedState,
}

enum LazyInvertedState {
    Buffering(Vec<DataBlock>),
    Building(InvertedIndexWriter),
}

impl LazyInvertedIndexWriter {
    pub(crate) fn try_create(
        builder: InvertedIndexBuilder,
        operator: Operator,
        location: Location,
        source_schema: &TableSchemaRef,
        thresholds: BlockThresholds,
        build_threshold: usize,
    ) -> Result<Self> {
        let mut source_fields = Vec::with_capacity(builder.schema.num_fields());
        for field in builder.schema.fields() {
            let offset = source_schema.index_of(field.name().as_str())?;
            source_fields.push((offset, field.data_type().remove_nullable()));
        }
        let state = if build_threshold == 0 {
            LazyInvertedState::Building(InvertedIndexWriter::try_create(
                Arc::new(builder.schema.clone()),
                &builder.options,
                operator.clone(),
                location.0.clone(),
                builder.user_dictionary.clone(),
            )?)
        } else {
            LazyInvertedState::Buffering(Vec::new())
        };
        Ok(Self {
            builder,
            operator,
            location,
            source_fields,
            thresholds,
            build_threshold,
            rows: 0,
            estimated_bytes: 0,
            state,
        })
    }

    pub(crate) fn add_block(&mut self, block: &DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        self.rows += block.num_rows();
        self.estimated_bytes += block.estimate_block_size(block.num_columns());
        match &mut self.state {
            LazyInvertedState::Building(writer) => {
                writer.add_block_with_offsets(&self.source_fields, block)
            }
            LazyInvertedState::Buffering(buffered) => {
                if self.thresholds.should_build_index(
                    self.build_threshold,
                    self.rows,
                    self.estimated_bytes,
                    0,
                ) {
                    let mut writer =
                        create_inverted_writer(&self.builder, &self.operator, &self.location.0)?;
                    for pending in buffered.drain(..) {
                        writer.add_projected_block(&pending)?;
                    }
                    writer.add_block_with_offsets(&self.source_fields, block)?;
                    self.state = LazyInvertedState::Building(writer);
                } else {
                    buffered.push(project_block(&self.source_fields, block));
                }
                Ok(())
            }
        }
    }

    pub(crate) fn needs_file_size(&self, rows: usize, block_size: usize) -> bool {
        matches!(self.state, LazyInvertedState::Buffering(_))
            && !self
                .thresholds
                .should_build_index(self.build_threshold, rows, block_size, 0)
    }

    pub(crate) fn finish(
        self,
        block_size: usize,
        file_size: usize,
    ) -> Result<Option<WrittenInvertedIndex>> {
        let writer = match self.state {
            LazyInvertedState::Building(writer) => writer,
            LazyInvertedState::Buffering(buffered) => {
                if !self.thresholds.should_build_index(
                    self.build_threshold,
                    self.rows,
                    block_size,
                    file_size,
                ) {
                    return Ok(None);
                }
                let mut writer =
                    create_inverted_writer(&self.builder, &self.operator, &self.location.0)?;
                for pending in buffered {
                    writer.add_projected_block(&pending)?;
                }
                writer
            }
        };
        let start = Instant::now();
        let sizes = writer.finalize()?;
        let elapsed_ms = start.elapsed().as_millis() as u64;
        let total_size = sizes.bundle + sizes.siblings;
        metrics_inc_block_inverted_index_generate_milliseconds(elapsed_ms);
        metrics_inc_block_inverted_index_write_nums(1);
        metrics_inc_block_inverted_index_write_bytes(total_size);
        metrics_inc_block_inverted_index_write_milliseconds(elapsed_ms);
        debug!(
            "Finish build inverted index: location={}, bundle={} bytes, siblings={} bytes in {} ms",
            self.location.0, sizes.bundle, sizes.siblings, elapsed_ms
        );
        Ok(Some(WrittenInvertedIndex {
            index_name: self.builder.name,
            index_version: self.builder.version,
            location: self.location,
            bundle_size: sizes.bundle,
            total_size,
        }))
    }
}

fn create_inverted_writer(
    builder: &InvertedIndexBuilder,
    operator: &Operator,
    location: &str,
) -> Result<InvertedIndexWriter> {
    InvertedIndexWriter::try_create(
        Arc::new(builder.schema.clone()),
        &builder.options,
        operator.clone(),
        location.to_string(),
        builder.user_dictionary.clone(),
    )
}

fn project_block(source_fields: &[(usize, DataType)], block: &DataBlock) -> DataBlock {
    let entries = source_fields
        .iter()
        .map(|(offset, _)| block.get_by_offset(*offset).clone())
        .collect();
    DataBlock::new(entries, block.num_rows())
}

pub fn create_inverted_index_builders(
    table: &FuseTable,
    sync_only: bool,
) -> Result<Vec<InvertedIndexBuilder>> {
    let table_meta = &table.table_info.meta;
    let mut inverted_index_builders = Vec::with_capacity(table_meta.indexes.len());
    for index in table_meta.indexes.values() {
        if !matches!(index.index_type, TableIndexType::Inverted) {
            continue;
        }
        if sync_only && !index.sync_creation {
            continue;
        }
        let mut index_fields = Vec::with_capacity(index.column_ids.len());
        for column_id in &index.column_ids {
            for field in &table_meta.schema.fields {
                if field.column_id() == *column_id {
                    index_fields.push(DataField::from(field));
                    break;
                }
            }
        }
        // ignore invalid index
        if index_fields.len() != index.column_ids.len() {
            debug!(
                "Ignoring invalid inverted index: {}, missing columns",
                index.name
            );
            continue;
        }
        let index_schema = DataSchema::new(index_fields);
        let user_dictionary = resolve_inverted_index_user_dictionary_blocking(
            table.get_operator_ref(),
            &index.options,
        )?;

        let inverted_index_builder = InvertedIndexBuilder {
            name: index.name.clone(),
            version: index.version.clone(),
            schema: index_schema,
            options: index.options.clone(),
            user_dictionary,
        };
        inverted_index_builders.push(inverted_index_builder);
    }
    Ok(inverted_index_builders)
}

/// `SingleSegmentIndexWriter` uses its budget only to size the initial term hash table, capped at
/// 2^19 entries (4 MiB); anything above ~12 MiB reaches that cap. The arena itself grows on demand.
pub(crate) const INDEX_WRITER_TABLE_SIZING_HINT: usize = 16 * 1024 * 1024;

const ABORT_CHECK_ROW_STRIDE: usize = 1024;
const ABORT_CHECK_BYTES: usize = 64 * 1024;

pub struct InvertedIndexWriter {
    schema: DataSchemaRef,
    /// Tantivy fields in `schema` order, as assigned by `create_index_schema`.
    index_fields: Vec<Field>,
    operator: Operator,
    location: String,
    directory: InvertedIndexOutputDirectory,
    /// Indexes on the calling thread into exactly one segment: no worker or merge threads, and
    /// no memory-triggered segment split, which matters because Databend reads Tantivy doc ids
    /// as block row numbers.
    index_writer: SingleSegmentIndexWriter,
}

impl InvertedIndexWriter {
    pub fn try_create(
        schema: DataSchemaRef,
        index_options: &BTreeMap<String, String>,
        operator: Operator,
        location: String,
        user_dictionary: Option<Arc<UserDictionary>>,
    ) -> Result<InvertedIndexWriter> {
        let directory = InvertedIndexOutputDirectory::new(operator.clone(), location.clone());
        Self::try_create_into(
            schema,
            index_options,
            operator,
            location,
            directory,
            user_dictionary,
        )
    }

    #[cfg(test)]
    pub(crate) fn try_create_with_stream_threshold(
        schema: DataSchemaRef,
        index_options: &BTreeMap<String, String>,
        operator: Operator,
        location: String,
        stream_threshold: usize,
        user_dictionary: Option<Arc<UserDictionary>>,
    ) -> Result<InvertedIndexWriter> {
        let directory = InvertedIndexOutputDirectory::with_stream_threshold(
            operator.clone(),
            location.clone(),
            stream_threshold,
        );
        Self::try_create_into(
            schema,
            index_options,
            operator,
            location,
            directory,
            user_dictionary,
        )
    }

    fn try_create_into(
        schema: DataSchemaRef,
        index_options: &BTreeMap<String, String>,
        operator: Operator,
        location: String,
        directory: InvertedIndexOutputDirectory,
        user_dictionary: Option<Arc<UserDictionary>>,
    ) -> Result<InvertedIndexWriter> {
        let (index_schema, index_fields) = create_index_schema(schema.clone(), index_options)?;

        // No field is stored, so the doc store only holds empty documents; compressing them
        // inline is negligible and avoids one compression thread per block index.
        let index_settings = IndexSettings {
            docstore_compress_dedicated_thread: false,
            ..Default::default()
        };

        let tokenizer_manager = create_tokenizer_manager(index_options, user_dictionary);

        let index_builder = IndexBuilder::new()
            .settings(index_settings)
            .schema(index_schema)
            .tokenizers(tokenizer_manager);

        let index = index_builder.open_or_create(directory.clone())?;
        let index_writer = SingleSegmentIndexWriter::new(index, INDEX_WRITER_TABLE_SIZING_HINT)?;

        Ok(Self {
            schema,
            index_fields,
            operator,
            location,
            directory,
            index_writer,
        })
    }

    pub fn add_block(&mut self, source_schema: &TableSchemaRef, block: &DataBlock) -> Result<()> {
        let mut field_indexes = Vec::with_capacity(self.schema.num_fields());
        for (field, schema_field) in self.index_fields.iter().zip(self.schema.fields()) {
            let ty = schema_field.data_type().remove_nullable();
            let field_index = source_schema.index_of(schema_field.name().as_str())?;
            field_indexes.push((*field, field_index, ty));
        }
        write_block_documents(&mut self.index_writer, &field_indexes, block, || Ok(()))
    }

    pub(crate) fn add_block_with_offsets(
        &mut self,
        source_fields: &[(usize, DataType)],
        block: &DataBlock,
    ) -> Result<()> {
        let field_indexes: Vec<_> = self
            .index_fields
            .iter()
            .zip(source_fields)
            .map(|(&field, (offset, ty))| (field, *offset, ty.clone()))
            .collect();
        write_block_documents(&mut self.index_writer, &field_indexes, block, || Ok(()))
    }

    pub(crate) fn add_projected_block(&mut self, block: &DataBlock) -> Result<()> {
        let field_indexes: Vec<_> = self
            .index_fields
            .iter()
            .zip(self.schema.fields())
            .enumerate()
            .map(|(offset, (&field, schema_field))| {
                (field, offset, schema_field.data_type().remove_nullable())
            })
            .collect();
        write_block_documents(&mut self.index_writer, &field_indexes, block, || Ok(()))
    }

    #[async_backtrace::framed]
    pub fn finalize(self) -> Result<BundleSizes> {
        let index = self.index_writer.finalize()?;
        let external_files = self.directory.external_files();
        let builder =
            InvertedIndexBundleBuilder::try_create(self.directory, index, external_files)?;
        let mut sink =
            create_blocking_write(self.operator, self.location, BLOCKING_WRITE_MAX_CHUNKS);
        let sizes = builder.write_to(&mut sink)?;
        sink.close()?;
        Ok(sizes)
    }

    /// Finalizes the Tantivy segment and serializes the inline bundle into memory
    /// so an async pipeline stage can upload it without blocking a CPU worker thread.
    pub fn finalize_to_bytes(self) -> Result<(Vec<u8>, BundleSizes)> {
        let index = self.index_writer.finalize()?;
        let external_files = self.directory.external_files();
        let builder =
            InvertedIndexBundleBuilder::try_create(self.directory, index, external_files)?;
        let mut data = Vec::new();
        let sizes = builder.write_to(&mut data)?;
        Ok((data, sizes))
    }
}

/// Indexes the specified `(tantivy_field, block_column_offset, non_null_type)` entries of `block`
/// into `index_writer`, invoking `check_abort` periodically for query cancellation responsiveness.
pub(crate) fn write_block_documents(
    index_writer: &mut SingleSegmentIndexWriter,
    fields: &[(Field, usize, DataType)],
    block: &DataBlock,
    mut check_abort: impl FnMut() -> Result<()>,
) -> Result<()> {
    let mut bytes_since_check = 0usize;
    for row in 0..block.num_rows() {
        if row != 0 && row.is_multiple_of(ABORT_CHECK_ROW_STRIDE) {
            check_abort()?;
        }
        let mut doc = TantivyDocument::new();
        for &(field, col_offset, ref ty) in fields {
            let column = block.get_by_offset(col_offset);
            match column.index(row) {
                Some(ScalarRef::String(text)) => {
                    bytes_since_check = bytes_since_check.saturating_add(text.len());
                    doc.add_text(field, text);
                }
                Some(ScalarRef::Variant(jsonb_val)) => {
                    bytes_since_check = bytes_since_check.saturating_add(jsonb_val.len());
                    let raw_jsonb = RawJsonb::new(jsonb_val);
                    if let Ok(value) = from_raw_jsonb::<serde_json::Value>(&raw_jsonb) {
                        if value.is_object() {
                            let owned_value = OwnedValue::from(value);
                            doc.add_field_value(field, &owned_value);
                        } else {
                            // tantivy only support object JSON,
                            // convert other JSON to object with an empty key.
                            let owned_value = OwnedValue::from(value);
                            let mut wrap_owned_value = BTreeMap::new();
                            wrap_owned_value.insert("".to_string(), owned_value);
                            doc.add_object(field, wrap_owned_value);
                        }
                    } else {
                        doc.add_object(field, BTreeMap::new());
                    }
                }
                _ => {
                    if *ty == DataType::Variant {
                        doc.add_object(field, BTreeMap::new());
                    } else {
                        doc.add_text(field, "");
                    }
                }
            }
        }
        index_writer.add_document(doc)?;
        if bytes_since_check >= ABORT_CHECK_BYTES {
            check_abort()?;
            bytes_since_check = 0;
        }
    }
    Ok(())
}

pub(crate) fn create_tokenizer_manager(
    index_options: &BTreeMap<String, String>,
    user_dictionary: Option<Arc<UserDictionary>>,
) -> TokenizerManager {
    let tokenizer = index_options
        .get(INVERTED_INDEX_OPT_TOKENIZER)
        .map(String::as_str)
        .unwrap_or("english");
    let manager = TokenizerManager::new();
    manager.register(
        tokenizer,
        create_text_analyzer(tokenizer, index_options, user_dictionary),
    );
    manager
}

/// Build the same analyzer for indexing and raw text matching. Construct it
/// directly for the latter: `TokenizerManager::get` clones the user dictionary.
pub(crate) fn create_text_analyzer(
    tokenizer: &str,
    index_options: &BTreeMap<String, String>,
    user_dictionary: Option<Arc<UserDictionary>>,
) -> TextAnalyzer {
    let filters = index_options
        .get(INVERTED_INDEX_OPT_FILTERS)
        .map(|filters| filters.split(',').collect::<HashSet<_>>())
        .unwrap_or_default();
    match tokenizer {
        "english" => create_english_analyzer(&filters),
        "chinese" => create_chinese_analyzer(&filters),
        "whitespace" => create_whitespace_analyzer(&filters),
        "japanese" => {
            // Validated by the binder; anything else falls back to the default.
            let mode = match index_options
                .get(INVERTED_INDEX_OPT_MODE)
                .map(String::as_str)
            {
                Some("decompose") => Mode::Decompose(Penalty::default()),
                _ => Mode::Normal,
            };
            create_japanese_analyzer(&filters, mode, user_dictionary)
        }
        _ => unreachable!("Invalid tokenizer {}", tokenizer),
    }
}

fn create_english_analyzer(filters: &HashSet<&str>) -> TextAnalyzer {
    let mut analyzer = TextAnalyzer::builder(SimpleTokenizer::default()).filter_dynamic(LowerCaser);

    if filters.contains("english_stop") {
        analyzer = analyzer.filter_dynamic(StopWordFilter::new(Language::English).unwrap());
    }
    if filters.contains("english_stemmer") {
        analyzer = analyzer.filter_dynamic(Stemmer::new(Language::English));
    }

    analyzer.build()
}

/// For text the user has already tokenized: splits on ASCII whitespace only, so punctuation
/// and non-ASCII separators stay inside tokens. Case folding still applies so that queries do
/// not have to reproduce the exact casing of the indexed text.
fn create_whitespace_analyzer(filters: &HashSet<&str>) -> TextAnalyzer {
    let mut analyzer =
        TextAnalyzer::builder(WhitespaceTokenizer::default()).filter_dynamic(LowerCaser);

    if filters.contains("english_stop") {
        analyzer = analyzer.filter_dynamic(StopWordFilter::new(Language::English).unwrap());
    }
    if filters.contains("english_stemmer") {
        analyzer = analyzer.filter_dynamic(Stemmer::new(Language::English));
    }

    analyzer.build()
}

fn create_chinese_analyzer(filters: &HashSet<&str>) -> TextAnalyzer {
    let mut analyzer = TextAnalyzer::builder(JiebaTokenizer::new()).filter_dynamic(LowerCaser);

    if filters.contains("english_stop") {
        analyzer = analyzer.filter_dynamic(StopWordFilter::new(Language::English).unwrap());
    }
    if filters.contains("english_stemmer") {
        analyzer = analyzer.filter_dynamic(Stemmer::new(Language::English));
    }
    if filters.contains("chinese_stop") {
        // Punctuation tokens copied from Lucene's Smart Chinese Analyzer.
        // https://github.com/apache/lucene/blob/main/lucene/analysis/smartcn/src/resources/org/apache/lucene/analysis/cn/smart/stopwords.txt
        analyzer = analyzer.filter_dynamic(StopWordFilter::remove(chinese_stop_words()));
    }

    analyzer.build()
}

fn create_japanese_analyzer(
    filters: &HashSet<&str>,
    mode: Mode,
    user_dictionary: Option<Arc<UserDictionary>>,
) -> TextAnalyzer {
    // `Segmenter` takes the user dictionary by value; the shared copy stays in the process cache.
    let user_dictionary = user_dictionary.map(|dictionary| (*dictionary).clone());
    let segmenter = Segmenter::new(mode, JAPANESE_DICTIONARY.clone(), user_dictionary);
    let mut tokenizer = LinderaTokenizer::from_segmenter(segmenter);

    // Lindera filters must run before conversion to Tantivy tokens because
    // part-of-speech and base-form details are not retained by Tantivy.
    if filters.contains("japanese_stemmer") {
        tokenizer.append_token_filter(BoxTokenFilter::from(JapaneseBaseFormTokenFilter::new()));
    }
    if filters.contains("japanese_stop") {
        tokenizer.append_token_filter(BoxTokenFilter::from(JapaneseStopTagsTokenFilter::new(
            japanese_stop_tags(),
        )));
    }

    let mut analyzer = TextAnalyzer::builder(tokenizer).filter_dynamic(LowerCaser);
    if filters.contains("english_stop") {
        analyzer = analyzer.filter_dynamic(StopWordFilter::new(Language::English).unwrap());
    }
    if filters.contains("english_stemmer") {
        analyzer = analyzer.filter_dynamic(Stemmer::new(Language::English));
    }

    analyzer.build()
}

fn chinese_stop_words() -> Vec<String> {
    [
        ",", ".", "`", "-", "_", "=", "?", "'", "|", "\"", "(", ")", "{", "}", "[", "]", "<", ">",
        "*", "#", "&", "^", "$", "@", "!", "~", ":", ";", "+", "/", "\\", "《", "》", "—", "－",
        "，", "。", "、", "：", "；", "！", "·", "？", "“", "”", "）", "（", "【", "】", "［",
        "］", "●", "　",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

fn japanese_stop_tags() -> HashSet<String> {
    [
        "接続詞",
        "助詞",
        "助詞,格助詞",
        "助詞,格助詞,一般",
        "助詞,格助詞,引用",
        "助詞,格助詞,連語",
        "助詞,係助詞",
        "助詞,副助詞",
        "助詞,間投助詞",
        "助詞,並立助詞",
        "助詞,終助詞",
        "助詞,副助詞／並立助詞／終助詞",
        "助詞,連体化",
        "助詞,副詞化",
        "助詞,特殊",
        "助動詞",
        "記号",
        "記号,一般",
        "記号,読点",
        "記号,句点",
        "記号,空白",
        "記号,括弧閉",
        "その他,間投",
        "フィラー",
        "非言語音",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

pub(crate) fn create_index_schema(
    schema: DataSchemaRef,
    index_options: &BTreeMap<String, String>,
) -> Result<(Schema, Vec<Field>)> {
    let tokenizer_name = index_options
        .get(INVERTED_INDEX_OPT_TOKENIZER)
        .cloned()
        .unwrap_or("english".to_string());

    // There are three types of index records that support different needs.
    //
    // 1. `basic`: only stores `DocId`, takes up minimal space,
    //    but can't search for phrase terms, like `"quick brown fox"`.
    // 2. `freq`: store `DocId` and term frequency, takes up medium space,
    //    and also can't search for phrase terms, but can give better scoring.
    // 3. `position`: store `DocId`, term frequency, and positions,
    //    take up most space, have better scoring, and can search for phrase terms.
    let index_record: IndexRecordOption = match index_options.get(INVERTED_INDEX_OPT_INDEX_RECORD) {
        Some(v) => serde_json::from_str(v)?,
        None => IndexRecordOption::WithFreqsAndPositions,
    };

    let text_field_indexing = TextFieldIndexing::default()
        .set_tokenizer(&tokenizer_name)
        .set_index_option(index_record);
    let text_options = TextOptions::default().set_indexing_options(text_field_indexing.clone());
    // Tantivy executes JSON range queries over fast fields. The remote reader warms the segment's
    // `.fast` file asynchronously before starting synchronous search.
    let json_options = JsonObjectOptions::default()
        .set_indexing_options(text_field_indexing)
        .set_fast(Some("raw"));

    let mut schema_builder = Schema::builder();
    let mut index_fields = Vec::with_capacity(schema.fields.len());
    for field in schema.fields() {
        let index_field = match field.data_type().remove_nullable() {
            DataType::String => schema_builder.add_text_field(field.name(), text_options.clone()),
            DataType::Variant => schema_builder.add_json_field(field.name(), json_options.clone()),
            _ => {
                return Err(ErrorCode::IllegalDataType(format!(
                    "inverted index only support String and Variant type, but got {}",
                    field.data_type()
                )));
            }
        };
        index_fields.push(index_field);
    }
    let index_schema = schema_builder.build();

    Ok((index_schema, index_fields))
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::StringType;
    use databend_storages_common_cache::CachePolicy;
    use databend_storages_common_index::BundleSizes;
    use opendal::services::Memory;
    use tantivy::query::QueryParser;
    use tantivy::query_grammar::parse_query;

    use super::*;
    use crate::io::read::InvertedIndexReader;
    use crate::io::read::InvertedIndexWarmupInfo;
    use crate::test_utils::init_test_globals;

    const ROWS: usize = 4000;
    const WORDS: [&str; 5] = ["alpha", "bravo", "charlie", "delta", "echo"];

    /// Row `i` mentions `WORDS[i % 5]` and `WORDS[i % 3]`.
    fn body(i: usize) -> String {
        format!("row {i} talks about {} and {}", WORDS[i % 5], WORDS[i % 3])
    }

    fn expected_rows(word: &str) -> Vec<usize> {
        let mut rows = Vec::new();
        for i in 0..ROWS {
            if WORDS[i % 5] == word || WORDS[i % 3] == word {
                rows.push(i);
            }
        }
        rows
    }

    fn index_options() -> BTreeMap<String, String> {
        BTreeMap::from([("tokenizer".to_string(), "english".to_string())])
    }

    fn build_index(operator: &Operator, location: &str, stream_threshold: usize) -> BundleSizes {
        let data_schema = Arc::new(DataSchema::new(vec![DataField::new(
            "body",
            DataType::String,
        )]));
        let source_schema = Arc::new(TableSchema::new(vec![TableField::new(
            "body",
            TableDataType::String,
        )]));
        let mut writer = InvertedIndexWriter::try_create_with_stream_threshold(
            data_schema,
            &index_options(),
            operator.clone(),
            location.to_string(),
            stream_threshold,
            None,
        )
        .unwrap();
        let mut texts = Vec::with_capacity(ROWS);
        for i in 0..ROWS {
            texts.push(body(i));
        }
        let block = DataBlock::new_from_columns(vec![StringType::from_data(texts)]);
        writer.add_block(&source_schema, &block).unwrap();
        writer.finalize().unwrap()
    }

    async fn search(
        operator: &Operator,
        location: &str,
        bundle_size: u64,
        word: &str,
    ) -> Vec<usize> {
        let (schema, fields) = create_index_schema(
            Arc::new(DataSchema::new(vec![DataField::new(
                "body",
                DataType::String,
            )])),
            &index_options(),
        )
        .unwrap();
        let query_text = format!("body:{word}");
        let parser = QueryParser::new(
            schema.clone(),
            fields.clone(),
            create_tokenizer_manager(&index_options(), None),
        );
        let query = parser.parse_query(&query_text).unwrap();
        let ast = parse_query(&query_text).unwrap();
        let warmup =
            InvertedIndexWarmupInfo::try_create(query.as_ref(), &ast, &schema, &fields, None)
                .unwrap();
        let reader =
            InvertedIndexReader::create(operator.clone(), CachePolicy::DEFAULT, false, warmup);
        let result = reader
            .do_filter(
                query,
                location,
                INVERTED_INDEX_FILE_FORMAT_VERSION,
                bundle_size,
                ROWS as u64,
            )
            .await
            .unwrap();
        let (rows, _) = result.unwrap_or_default();
        let mut rows = rows.into_iter().map(|row| row as usize).collect::<Vec<_>>();
        rows.sort_unstable();
        rows
    }

    async fn exists(operator: &Operator, path: &str) -> bool {
        operator.exists(path).await.unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_full_warmup_reads_needed_postings_and_positions() {
        init_test_globals().unwrap();
        let operator = Operator::new(Memory::default()).unwrap().finish();
        let location = "t/ast-warmup.index";
        let sizes = build_index(&operator, location, 256);
        let options = index_options();
        let (schema, fields) = create_index_schema(
            Arc::new(DataSchema::new(vec![DataField::new(
                "body",
                DataType::String,
            )])),
            &options,
        )
        .unwrap();
        let field = fields[0];
        let tokenizers = create_tokenizer_manager(&options, None);

        for (text, fuzziness, expected) in [
            (
                "body:\"talks about alp\"*",
                None,
                (0..ROWS).filter(|&i| WORDS[i % 5] == "alpha").collect(),
            ),
            ("body:alpa", Some(1), expected_rows("alpha")),
            ("body:[alpha TO alpha]", None, expected_rows("alpha")),
        ] {
            let mut parser = QueryParser::new(schema.clone(), fields.clone(), tokenizers.clone());
            if let Some(distance) = fuzziness {
                parser.set_field_fuzzy(field, false, distance, true);
            }
            let query = parser.parse_query(text).unwrap();
            let ast = parse_query(text).unwrap();
            let warmup = InvertedIndexWarmupInfo::try_create(
                query.as_ref(),
                &ast,
                &schema,
                &fields,
                fuzziness,
            )
            .unwrap();
            let reader =
                InvertedIndexReader::create(operator.clone(), CachePolicy::DEFAULT, false, warmup);
            let (rows, _) = reader
                .do_filter(
                    query,
                    location,
                    INVERTED_INDEX_FILE_FORMAT_VERSION,
                    sizes.bundle,
                    ROWS as u64,
                )
                .await
                .unwrap()
                .unwrap();
            let mut rows = rows.into_iter().map(|row| row as usize).collect::<Vec<_>>();
            rows.sort_unstable();
            assert_eq!(rows, expected, "{text}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_streamed_and_inline_bundles_answer_the_same_queries() {
        init_test_globals().unwrap();
        let operator = Operator::new(Memory::default()).unwrap().finish();

        let streamed = build_index(&operator, "t/streamed.index", 256);
        let inline = build_index(&operator, "t/inline.index", usize::MAX);

        assert!(exists(&operator, "t/streamed.index.idx").await);
        assert!(exists(&operator, "t/streamed.index.pos").await);
        assert!(streamed.siblings > 0);
        assert!(!exists(&operator, "t/inline.index.idx").await);
        assert!(!exists(&operator, "t/inline.index.pos").await);
        assert_eq!(inline.siblings, 0);
        assert!(streamed.bundle < inline.bundle);
        assert_eq!(
            operator
                .stat("t/streamed.index")
                .await
                .unwrap()
                .content_length(),
            streamed.bundle
        );

        for word in WORDS {
            let expected = expected_rows(word);
            assert_eq!(
                search(&operator, "t/streamed.index", streamed.bundle, word).await,
                expected,
                "streamed {word}"
            );
            assert_eq!(
                search(&operator, "t/inline.index", inline.bundle, word).await,
                expected,
                "inline {word}"
            );
        }
        assert!(
            search(&operator, "t/streamed.index", streamed.bundle, "zulu")
                .await
                .is_empty()
        );
    }
}

#[cfg(test)]
mod merge_tests {
    use std::ops::Range;

    use databend_common_expression::FromData;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::VariantType;
    use databend_storages_common_cache::CachePolicy;
    use databend_storages_common_index::BundleSizes;
    use databend_storages_common_index::MergeOptions;
    use databend_storages_common_index::MergeOutput;
    use databend_storages_common_index::MergeSource;
    use databend_storages_common_index::SourceRows;
    use databend_storages_common_index::merge_in_process;
    use opendal::services::Memory;
    use tantivy::query::QueryParser;
    use tantivy::query_grammar::parse_query;

    use super::*;
    use crate::io::read::InvertedIndexReader;
    use crate::io::read::InvertedIndexWarmupInfo;
    use crate::test_utils::init_test_globals;

    const WORDS: [&str; 4] = ["alpha", "bravo", "charlie", "delta"];

    fn index_options() -> BTreeMap<String, String> {
        BTreeMap::from([("tokenizer".to_string(), "english".to_string())])
    }

    fn schemas() -> (DataSchemaRef, TableSchemaRef) {
        let data_schema = Arc::new(DataSchema::new(vec![
            DataField::new("body", DataType::String),
            DataField::new("meta", DataType::Variant),
        ]));
        let source_schema = Arc::new(TableSchema::new(vec![
            TableField::new("body", TableDataType::String),
            TableField::new("meta", TableDataType::Variant),
        ]));
        (data_schema, source_schema)
    }

    /// Row `id` of the data set: `body` mentions `WORDS[id % 4]`, `meta.n` is `id`.
    fn block(ids: Range<u32>) -> DataBlock {
        let mut bodies = Vec::new();
        let mut metas = Vec::new();
        for id in ids {
            bodies.push(format!("row {id} mentions {}", WORDS[id as usize % 4]));
            let json = format!(r#"{{"n":{id},"tag":"t{}"}}"#, id % 3);
            metas.push(
                jsonb::parse_value(json.as_bytes())
                    .unwrap()
                    .to_vec()
                    .unwrap(),
            );
        }
        DataBlock::new_from_columns(vec![
            StringType::from_data(bodies),
            VariantType::from_data(metas),
        ])
    }

    fn write_source(operator: &Operator, location: &str, ids: Range<u32>) -> MergeSource {
        let (data_schema, source_schema) = schemas();
        let mut writer = InvertedIndexWriter::try_create_with_stream_threshold(
            data_schema,
            &index_options(),
            operator.clone(),
            location.to_string(),
            4096,
            None,
        )
        .unwrap();
        writer
            .add_block(&source_schema, &block(ids.clone()))
            .unwrap();
        let sizes = writer.finalize().unwrap();
        MergeSource {
            location: location.to_string(),
            bundle_size: sizes.bundle,
            num_rows: ids.len() as u32,
        }
    }

    async fn filter(
        operator: &Operator,
        location: &str,
        bundle_size: u64,
        rows: u32,
        query_text: &str,
        fields: &[Field],
    ) -> Vec<usize> {
        let (schema, _) = create_index_schema(schemas().0, &index_options()).unwrap();
        let parser = QueryParser::new(
            schema.clone(),
            fields.to_vec(),
            create_tokenizer_manager(&index_options(), None),
        );
        let query = parser.parse_query(query_text).unwrap();
        let ast = parse_query(query_text).unwrap();
        let warmup =
            InvertedIndexWarmupInfo::try_create(query.as_ref(), &ast, &schema, fields, None)
                .unwrap();
        let reader =
            InvertedIndexReader::create(operator.clone(), CachePolicy::DEFAULT, false, warmup);
        let result = reader
            .do_filter(
                query,
                location,
                INVERTED_INDEX_FILE_FORMAT_VERSION,
                bundle_size,
                rows as u64,
            )
            .await
            .unwrap();
        let (matched, _) = result.unwrap_or_default();
        let mut matched = matched
            .into_iter()
            .map(|row| row as usize)
            .collect::<Vec<_>>();
        matched.sort_unstable();
        matched
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_merged_outputs_answer_term_and_range_queries() {
        init_test_globals().unwrap();
        let operator = Operator::new(Memory::default()).unwrap().finish();
        let sources = vec![
            write_source(&operator, "s/a.index", 0..1500),
            write_source(&operator, "s/b.index", 1500..2600),
            write_source(&operator, "s/c.index", 2600..3000),
        ];
        // Two outputs, each interleaving rows of every source, as a k-way merge would.
        let outputs = vec![
            MergeOutput {
                location: "o/0.index".to_string(),
                rows: Arc::new(vec![
                    SourceRows {
                        source: 0,
                        rows: 0..700,
                    },
                    SourceRows {
                        source: 1,
                        rows: 0..500,
                    },
                    SourceRows {
                        source: 2,
                        rows: 0..100,
                    },
                ]),
            },
            MergeOutput {
                location: "o/1.index".to_string(),
                rows: Arc::new(vec![
                    SourceRows {
                        source: 0,
                        rows: 700..1500,
                    },
                    SourceRows {
                        source: 1,
                        rows: 500..1100,
                    },
                    SourceRows {
                        source: 2,
                        rows: 100..400,
                    },
                ]),
            },
        ];
        let (schema, _) = schemas();
        let (index_schema, _) = create_index_schema(schema, &index_options()).unwrap();
        let sizes: Vec<BundleSizes> = merge_in_process(
            operator.clone(),
            &sources,
            outputs,
            &index_schema,
            IndexSettings {
                docstore_compress_dedicated_thread: false,
                ..Default::default()
            },
            MergeOptions {
                window_bytes: 4096,
                stream_threshold: 4096,
                ..Default::default()
            },
            Arc::new(|| Ok(())),
        )
        .unwrap();

        // Output rows in order, as data set ids.
        let ids_0: Vec<u32> = (0..700).chain(1500..2000).chain(2600..2700).collect();
        let ids_1: Vec<u32> = (700..1500).chain(2000..2600).chain(2700..3000).collect();
        for (output, ids, location) in [(0, &ids_0, "o/0.index"), (1, &ids_1, "o/1.index")] {
            assert!(sizes[output].siblings > 0, "output {output}");
            let rows = ids.len() as u32;
            for word in WORDS {
                let mut expected = Vec::new();
                for (row, id) in ids.iter().enumerate() {
                    if WORDS[*id as usize % 4] == word {
                        expected.push(row);
                    }
                }
                let matched = filter(
                    &operator,
                    location,
                    sizes[output].bundle,
                    rows,
                    &format!("body:{word}"),
                    &[Field::from_field_id(0)],
                )
                .await;
                assert_eq!(matched, expected, "output {output} {word}");
            }
            let mut expected = Vec::new();
            for (row, id) in ids.iter().enumerate() {
                if (1000..2100).contains(id) {
                    expected.push(row);
                }
            }
            let matched = filter(
                &operator,
                location,
                sizes[output].bundle,
                rows,
                "meta.n:[1000 TO 2100}",
                &[Field::from_field_id(1)],
            )
            .await;
            assert_eq!(matched, expected, "output {output} range");

            // Warm exact postings and the fast-field range concurrently. The synchronous
            // search must find both branches after the asynchronous warmup completes.
            let expected: Vec<usize> = ids
                .iter()
                .enumerate()
                .filter_map(|(row, id)| {
                    (WORDS[*id as usize % 4] == "alpha" || (1000..2100).contains(id)).then_some(row)
                })
                .collect();
            let matched = filter(
                &operator,
                location,
                sizes[output].bundle,
                rows,
                "body:alpha OR meta.n:[1000 TO 2100}",
                &[Field::from_field_id(0)],
            )
            .await;
            assert_eq!(matched, expected, "output {output} mixed warmup");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_lazy_inverted_index_writer_threshold_and_streaming_transition() -> Result<()> {
        crate::test_utils::init_test_globals()?;
        let (data_schema, source_schema) = schemas();
        let builder = InvertedIndexBuilder {
            name: "ft".to_string(),
            version: "v1".to_string(),
            schema: data_schema.as_ref().clone(),
            options: index_options(),
            user_dictionary: None,
        };
        let thresholds = BlockThresholds::new(1000, 1_000_000, 100_000, 4);
        let operator = Operator::new(Memory::default())?.finish();

        // 1. Small block below threshold skips building and writes nothing.
        let mut small = LazyInvertedIndexWriter::try_create(
            builder.clone(),
            operator.clone(),
            (
                "lazy/small.index".to_string(),
                INVERTED_INDEX_FILE_FORMAT_VERSION,
            ),
            &source_schema,
            thresholds,
            100,
        )?;
        small.add_block(&block(0..10))?;
        assert!(small.needs_file_size(10, 500));
        assert!(small.finish(500, 200)?.is_none());
        assert!(!operator.exists("lazy/small.index").await?);

        // 2. Wide block below row threshold but full by file_size builds on finish.
        let mut wide = LazyInvertedIndexWriter::try_create(
            builder.clone(),
            operator.clone(),
            (
                "lazy/wide.index".to_string(),
                INVERTED_INDEX_FILE_FORMAT_VERSION,
            ),
            &source_schema,
            thresholds,
            100,
        )?;
        wide.add_block(&block(0..10))?;
        assert!(wide.needs_file_size(10, 500));
        let written = wide
            .finish(500, 80_000)?
            .expect("full by file_size must build");
        assert!(operator.exists(&written.location.0).await?);
        let matched = filter(
            &operator,
            &written.location.0,
            written.bundle_size,
            10,
            "body:alpha",
            &[Field::from_field_id(0)],
        )
        .await;
        assert_eq!(matched, vec![0, 4, 8]);

        // 3. Multi-batch stream crosses row threshold mid-stream and indexes all batches.
        let mut stream = LazyInvertedIndexWriter::try_create(
            builder,
            operator.clone(),
            (
                "lazy/stream.index".to_string(),
                INVERTED_INDEX_FILE_FORMAT_VERSION,
            ),
            &source_schema,
            thresholds,
            12,
        )?;
        stream.add_block(&block(0..8))?;
        assert!(stream.needs_file_size(8, 400));
        stream.add_block(&block(8..16))?;
        assert!(!stream.needs_file_size(16, 800));
        let written = stream
            .finish(800, 300)?
            .expect("stream crossing threshold must build");
        let matched = filter(
            &operator,
            &written.location.0,
            written.bundle_size,
            16,
            "body:alpha",
            &[Field::from_field_id(0)],
        )
        .await;
        assert_eq!(matched, vec![0, 4, 8, 12]);
        Ok(())
    }
}
