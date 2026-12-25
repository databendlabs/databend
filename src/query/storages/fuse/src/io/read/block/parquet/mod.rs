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
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::RecordBatch;
use databend_common_catalog::plan::Projection;
use databend_common_exception::ErrorCode;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FilterVisitor;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::Value;
use databend_common_expression::arrow::nested_struct_field;
use databend_common_expression::types::DataType;
use databend_common_expression::visitor::ValueVisitor;
use databend_storages_common_cache::CachedColumnArray;
use databend_storages_common_cache::TableDataCacheKey;
use databend_storages_common_table_meta::meta::BlockDataFile;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::Compression;
use opendal::Buffer;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
mod adapter;
mod deserialize;
mod dict_chunk;
mod encode;
mod length_chunk;
mod page_header;
mod page_locations;
mod row_selection;

pub use adapter::RowGroupImplBuilder;
pub use deserialize::FieldLevelsCache;
pub use deserialize::ParquetReadSchema;
pub use deserialize::column_chunks_to_record_batch;
pub use deserialize::column_chunks_to_record_batch_with_codecs;
pub use deserialize::dictionary_hint_fields;
use dict_chunk::read_string_dictionary_chunk;
pub use encode::ColumnEncoding;
use length_chunk::StringLengths;
use length_chunk::read_string_lengths_chunk;
pub use page_header::DATA_PAGE;
pub use page_header::DATA_PAGE_V2;
pub use page_header::DICTIONARY_PAGE;
pub use page_header::PageCut;
pub use page_header::PageHeader;
pub use page_header::chunk_parts;
pub use page_header::cut_page;
use page_header::dictionary_len;
pub use page_header::pages;
use parquet::basic::Compression as ParquetCompression;
pub use row_selection::RowSelection;

use self::deserialize::column_chunks_record_reader;
use crate::FuseBlockPartInfo;
use crate::io::BlockReader;
use crate::io::FuseCaches;
use crate::io::read::block::block_reader_merge_io::DataItem;

impl BlockReader {
    /// A [`FieldLevelsCache`] for the blocks this reader reads, to pass along with each of them
    /// by a caller that reads many blocks.
    pub fn field_levels_cache(&self) -> FieldLevelsCache {
        FieldLevelsCache::new(self.parquet_read_schema.clone())
    }

    /// The projected non-nullable string columns kept as dictionaries whose chunk is
    /// dictionary encoded throughout, with a dictionary within the NDV ratio (as in
    /// [`ColumnEncoding::encode`]).
    fn dictionary_chunks(
        &self,
        num_rows: usize,
        column_chunks: &HashMap<ColumnId, DataItem>,
    ) -> HashSet<ColumnId> {
        self.projected_schema
            .fields
            .iter()
            .filter(|field| {
                *field.data_type() == TableDataType::String
                    && self.column_encodings.get(&field.column_id)
                        == Some(&ColumnEncoding::Dictionary)
                    && matches!(
                        column_chunks.get(&field.column_id),
                        Some(DataItem::RawData(chunk))
                            if dictionary_len(chunk).is_some_and(|len| {
                                len > 0
                                    && len as u64 * 100
                                        <= num_rows as u64 * self.dictionary_ndv_ratio
                            })
                    )
            })
            .map(|field| field.column_id)
            .collect()
    }

    /// The columns of `length_only_columns` read from the chunks `chunk_of` gives, see
    /// `length_chunk`. A chunk with other encodings than those it reads is left to the arrow
    /// reader.
    fn length_columns<'a>(
        &self,
        num_rows: usize,
        files: &DataFileLookup,
        chunk_of: impl Fn(ColumnId) -> Option<&'a Buffer>,
        selection: Option<&RowSelection>,
        exclude_column_ids: &HashSet<ColumnId>,
    ) -> databend_common_exception::Result<HashMap<ColumnId, StringLengths>> {
        let mut columns = HashMap::new();
        if self.length_only_columns.is_empty() {
            return Ok(columns);
        }
        for (field, nested) in self
            .projected_schema
            .fields
            .iter()
            .zip(self.project_nested.iter())
        {
            if !self.length_only_columns.contains(&field.column_id)
                || exclude_column_ids.contains(&field.column_id)
                || *nested
            {
                continue;
            }
            let Some(chunk) = chunk_of(field.column_id) else {
                continue;
            };
            let nullable = match field.data_type() {
                TableDataType::String => false,
                TableDataType::Nullable(inner) if **inner == TableDataType::String => true,
                _ => continue,
            };
            let compression = ParquetCompression::from(files.compression_of(field.column_id));
            if let Some(lengths) =
                read_string_lengths_chunk(chunk.clone(), compression, num_rows, nullable)?
            {
                let lengths = match selection {
                    Some(s) => lengths.filter(&s.bitmap),
                    None => lengths,
                };
                columns.insert(field.column_id, lengths);
            }
        }
        Ok(columns)
    }

    pub fn deserialize_part(
        &self,
        part: &FuseBlockPartInfo,
        column_chunks: HashMap<ColumnId, DataItem>,
        selection: Option<&RowSelection>,
        field_levels: Option<&mut FieldLevelsCache>,
    ) -> databend_common_exception::Result<DataBlock> {
        self.deserialize_part_with_num_rows(
            part,
            part.nums_rows,
            column_chunks,
            selection,
            field_levels,
        )
    }

    /// Like [`deserialize_part`], but with an explicit row count. Used by sparse-granule-index
    /// narrowed reads, where the reconstructed partial column chunks contain fewer rows than the
    /// block's `nums_rows`.
    pub fn deserialize_part_with_num_rows(
        &self,
        part: &FuseBlockPartInfo,
        num_rows: usize,
        column_chunks: HashMap<ColumnId, DataItem>,
        selection: Option<&RowSelection>,
        field_levels: Option<&mut FieldLevelsCache>,
    ) -> databend_common_exception::Result<DataBlock> {
        self.deserialize_parquet_files_inner(
            num_rows,
            &part.data_files(),
            column_chunks,
            selection,
            field_levels,
            num_rows == part.nums_rows,
        )
    }

    pub fn deserialize_parquet_chunks(
        &self,
        num_rows: usize,
        column_metas: &HashMap<ColumnId, ColumnMeta>,
        column_chunks: HashMap<ColumnId, DataItem>,
        compression: &Compression,
        block_path: &str,
        selection: Option<&RowSelection>,
    ) -> databend_common_exception::Result<DataBlock> {
        let file = BlockDataFile {
            location: block_path,
            col_metas: column_metas,
            compression: *compression,
        };
        self.deserialize_parquet_files(num_rows, &[file], column_chunks, selection, None)
    }

    /// Deserializes the column chunks a block read from `files`. Each chunk is decompressed
    /// with the codec of the file that stores its column. `field_levels` is a cache from
    /// [`Self::field_levels_cache`], if the caller keeps one.
    fn missing_stored_info(&self, files: &DataFileLookup) -> (Vec<usize>, HashSet<ColumnId>) {
        self.stored_fallback
            .as_deref()
            .map_or_else(Default::default, |fb| {
                fb.missing_with_deps(|id| files.contains_column(*id))
            })
    }

    pub fn deserialize_parquet_files(
        &self,
        num_rows: usize,
        files: &[BlockDataFile<'_>],
        column_chunks: HashMap<ColumnId, DataItem>,
        selection: Option<&RowSelection>,
        field_levels: Option<&mut FieldLevelsCache>,
    ) -> databend_common_exception::Result<DataBlock> {
        self.deserialize_parquet_files_inner(
            num_rows,
            files,
            column_chunks,
            selection,
            field_levels,
            true,
        )
    }

    /// A narrowed granule read is cached under its own range; a partial chunk without one is not cached.
    fn deserialize_parquet_files_inner(
        &self,
        num_rows: usize,
        files: &[BlockDataFile<'_>],
        column_chunks: HashMap<ColumnId, DataItem>,
        selection: Option<&RowSelection>,
        field_levels: Option<&mut FieldLevelsCache>,
        complete_column_chunks: bool,
    ) -> databend_common_exception::Result<DataBlock> {
        let files = DataFileLookup::new(files);
        let result_rows = selection.map(|s| s.selected_rows).unwrap_or(num_rows);
        // If projection is empty, return a DataBlock with the appropriate row count but no columns
        if self.projected_schema.fields.is_empty() {
            return Ok(DataBlock::empty_with_rows(result_rows));
        }

        if result_rows == 0 {
            return Ok(DataBlock::empty_with_schema(&self.data_schema()));
        }

        let (missing_stored, exclude_length_only) = self.missing_stored_info(&files);

        // The dictionary encoded chunks of the string columns kept as dictionaries, and the
        // chunks of the columns of which only the lengths are read, are read without the arrow
        // reader, see `dict_chunk` and `length_chunk`. Both read a chunk from its first page,
        // dictionary page included, so only whole chunks are read this way: the pages of a
        // narrowed granule read are left to the arrow reader, values and all.
        let dictionary_chunks = match complete_column_chunks {
            true => self.dictionary_chunks(num_rows, &column_chunks),
            false => HashSet::new(),
        };
        let length_columns = match complete_column_chunks {
            true => self.length_columns(
                num_rows,
                &files,
                // A dictionary chunk is as cheap to read, and cheaper to filter.
                |column_id| {
                    column_chunks
                        .get(&column_id)
                        .filter(|_| !dictionary_chunks.contains(&column_id))?
                        .as_raw_data()
                },
                selection,
                &exclude_length_only,
            )?,
            false => HashMap::new(),
        };
        let arrow_chunks;
        let arrow_chunks = if dictionary_chunks.is_empty() && length_columns.is_empty() {
            &column_chunks
        } else {
            arrow_chunks = column_chunks
                .iter()
                .filter(|(column_id, _)| {
                    !dictionary_chunks.contains(column_id)
                        && !length_columns.contains_key(column_id)
                })
                .map(|(column_id, item)| (*column_id, item.clone()))
                .collect::<HashMap<_, _>>();
            &arrow_chunks
        };
        let record_batch = column_chunks_to_record_batch_with_codecs(
            &self.original_schema,
            &self.parquet_read_schema,
            field_levels,
            num_rows,
            arrow_chunks,
            files.default_compression(),
            |column_id| files.compression_of(column_id),
            selection.map(RowSelection::to_parquet),
        )?;
        self.record_batch_to_block(
            &record_batch,
            result_rows,
            &files,
            &column_chunks,
            &dictionary_chunks,
            &length_columns,
            &missing_stored,
            num_rows,
            selection,
            complete_column_chunks,
        )
    }

    /// Whether [`Self::parquet_batches`] can decode chunks in batches rather than whole: cache
    /// entries and encodings describe the whole block, not a batch.
    ///
    /// Callers check it once per block, as the column array cache may be enabled by another
    /// session at any time.
    pub(crate) fn can_parquet_batches(&self) -> bool {
        !(self.policy.memory.writes() && FuseCaches::instance().column_arrays.is_enabled())
            && self.column_encodings.is_empty()
    }

    /// Decodes `column_chunks` in batches of at most `batch_rows` rows, for a reader
    /// [`Self::can_parquet_batches`] accepts.
    ///
    /// The returned decoder owns the column chunks, so batches can be pulled after the read
    /// result is gone: each pull decompresses only the pages of that batch. The batches
    /// never fill the column array cache, whose entries hold whole columns.
    pub(crate) fn parquet_batches(
        self: &Arc<Self>,
        part: &FuseBlockPartInfo,
        mut column_chunks: HashMap<ColumnId, Buffer>,
        selection: Option<&RowSelection>,
        batch_rows: usize,
        field_levels: &mut FieldLevelsCache,
    ) -> databend_common_exception::Result<ParquetBatches> {
        debug_assert!(self.column_encodings.is_empty());
        let data_files = part.data_files();
        let files = DataFileLookup::new(&data_files);
        let rows = selection.map_or(part.nums_rows, |s| s.selected_rows);
        let (missing_stored, exclude_length_only) = self.missing_stored_info(&files);
        // The columns of which only the lengths are read are read whole, for the selected rows,
        // and sliced as the batches of the others.
        let lengths = self.length_columns(
            part.nums_rows,
            &files,
            |column_id| column_chunks.get(&column_id),
            selection,
            &exclude_length_only,
        )?;
        // The reader decodes the other chunks; the length-only columns are built from `lengths`.
        column_chunks.retain(|column_id, _| !lengths.contains_key(column_id));
        // Cap the reader batch size by the selected/total row count so sparse pushdowns
        // do not over-allocate output column buffers retained downstream. When a sparse
        // RowSelection spans an oversized block decoding StringView columns, also scale
        // the batch down so each Arrow decode covers roughly `batch_rows` raw rows instead
        // of pinning every decompressed Parquet data page of the whole block simultaneously.
        let cap = rows.min(batch_rows);
        let reader_batch_rows = if selection.is_some()
            && part.nums_rows > batch_rows
            && self.projected_schema.fields.iter().any(|f| {
                column_chunks.contains_key(&f.column_id)
                    && table_data_type_contains_string(f.data_type())
            }) {
            let scaled =
                ((batch_rows as u128 * rows as u128) / part.nums_rows.max(1) as u128) as usize;
            scaled.max(1024).min(cap)
        } else {
            cap
        };
        // With every chunk read for its lengths, the reader reads no column but still counts
        // the rows of each batch.
        let reader = column_chunks_record_reader(
            &self.original_schema,
            &self.parquet_read_schema,
            Some(field_levels),
            part.nums_rows,
            &column_chunks,
            files.default_compression(),
            |column_id| files.compression_of(column_id),
            selection.map(RowSelection::to_parquet),
            reader_batch_rows,
        )?;
        Ok(ParquetBatches {
            block_reader: self.clone(),
            column_chunks,
            reader,
            lengths,
            missing_stored,
            start: 0,
        })
    }

    /// `dictionary_chunks` hold `num_rows` rows before `selection`; `length_columns` hold the
    /// `result_rows` selected rows.
    #[allow(clippy::too_many_arguments)]
    fn record_batch_to_block(
        &self,
        record_batch: &RecordBatch,
        result_rows: usize,
        files: &DataFileLookup,
        column_chunks: &HashMap<ColumnId, DataItem>,
        dictionary_chunks: &HashSet<ColumnId>,
        length_columns: &HashMap<ColumnId, StringLengths>,
        missing_stored: &[usize],
        num_rows: usize,
        selection: Option<&RowSelection>,
        whole_block: bool,
    ) -> databend_common_exception::Result<DataBlock> {
        let mut entries = Vec::with_capacity(self.projected_schema.fields.len());
        let caches = FuseCaches::instance();
        // Only whole columns, all rows, are cached: the column of a whole block, or a
        // narrowed granule read under its own range.
        let array_cache = Some(&caches.column_arrays).filter(|cache| {
            self.policy.memory.writes() && selection.is_none() && cache.is_enabled()
        });

        for (i, field) in self.projected_schema.fields.iter().enumerate() {
            // Length-only columns have no original string values to cache.
            if let Some(lengths) = length_columns.get(&field.column_id) {
                entries.push(lengths.column(0..result_rows)?.into());
                continue;
            }
            let data_type: DataType = field.data_type().into();
            let is_nested = self.project_nested[i];
            let encoding = self.column_encodings.get(&field.column_id).copied();

            // NOTE, there is something tricky here:
            // - `column_chunks` always contains data of leaf columns
            // - here we may processing a nested type field
            // - But, even if the field being processed is a field with multiple leaf columns
            //    `column_chunks.get(&field.column_id)` will still return Some(DataItem::_)[^1],
            //    even if we are getting data from `column_chunks` using a non-leaf
            //    `column_id` of `projected_schema.fields`
            //
            //   [^1]: Except in the current block, there is no data stored for the
            //         corresponding field, and a default value has been declared for
            //         the corresponding field.
            //
            //  Yes, it is too obscure, we need to polish it later.

            let value = match column_chunks.get(&field.column_id) {
                Some(DataItem::RawData(chunk)) if dictionary_chunks.contains(&field.column_id) => {
                    let compression =
                        ParquetCompression::from(files.compression_of(field.column_id));
                    let column =
                        read_string_dictionary_chunk(chunk.clone(), compression, num_rows)?;
                    if let Some(cache) = array_cache.filter(|_| whole_block) {
                        let file = files.file_of(field.column_id).unwrap();
                        let meta = file.col_metas.get(&field.column_id).unwrap();
                        let (offset, len) = meta.offset_length();
                        let cache_key = TableDataCacheKey::new(
                            file.location,
                            field.column_id,
                            offset,
                            len,
                            &ColumnEncoding::cache_type_key(encoding, &data_type),
                        );
                        let memory_size = column.memory_size(false);
                        cache.fill(
                            cache_key.as_ref(),
                            (CachedColumnArray::Column(column.clone()), memory_size),
                        );
                    }
                    // The whole chunk is decoded: filter it as the arrow reader would.
                    let mut value = Value::Column(column);
                    if let Some(selection) = selection {
                        let mut filter_visitor = FilterVisitor::new(&selection.bitmap);
                        filter_visitor.visit_value(value)?;
                        value = filter_visitor.take_result().unwrap();
                    }
                    value
                }
                Some(item @ (DataItem::RawData(_) | DataItem::GranuleData(..))) => {
                    // get the deserialized arrow array, which may be a nested array
                    let arrow_array = column_by_name(record_batch, &self.parquet_name_paths[i]);
                    // Nested columns are neither cached nor encoded. A raw chunk is cached
                    // under its column meta only when it is the whole chunk.
                    let cache_range = files.file_of(field.column_id).and_then(|file| {
                        let range = match item {
                            DataItem::GranuleData(_, range) => range.clone(),
                            _ if whole_block => {
                                let (offset, len) =
                                    file.col_metas.get(&field.column_id)?.offset_length();
                                offset..offset + len
                            }
                            _ => return None,
                        };
                        Some((file.location, range))
                    });
                    let cache = array_cache.filter(|_| !is_nested && cache_range.is_some());
                    let cache_key = || {
                        let (location, range) = cache_range.as_ref().unwrap();
                        TableDataCacheKey::new(
                            location,
                            field.column_id,
                            range.start,
                            range.end - range.start,
                            &ColumnEncoding::cache_type_key(encoding, &data_type),
                        )
                    };
                    match encoding {
                        Some(encoding) => {
                            let column = encoding.encode(
                                arrow_array,
                                &data_type,
                                self.dictionary_ndv_ratio,
                                self.build_encodings,
                            )?;
                            if let Some(cache) = cache {
                                let memory_size = column.memory_size(false);
                                cache.fill(
                                    cache_key().as_ref(),
                                    (CachedColumnArray::Column(column.clone()), memory_size),
                                );
                            }
                            Value::Column(column)
                        }
                        None => {
                            if let Some(cache) = cache {
                                let array_memory_size = arrow_array.get_array_memory_size();
                                cache.fill(
                                    cache_key().as_ref(),
                                    (arrow_array.clone().into(), array_memory_size),
                                );
                            }
                            Value::from_arrow_rs(arrow_array, &data_type)?
                        }
                    }
                }
                Some(DataItem::ColumnArray(cached)) => {
                    if is_nested {
                        // a defensive check, should never happen
                        return Err(ErrorCode::StorageOther(
                            "unexpected nested field: nested leaf field hits cached",
                        ));
                    }
                    let mut value = match &cached.0 {
                        CachedColumnArray::Arrow(array) => {
                            Value::from_arrow_rs(array.clone(), &data_type)?
                        }
                        CachedColumnArray::Column(column) => Value::Column(column.clone()),
                    };
                    if let Some(selection) = selection {
                        let mut filter_visitor = FilterVisitor::new(&selection.bitmap);
                        filter_visitor.visit_value(value)?;
                        value = filter_visitor.take_result().unwrap();
                    }
                    value
                }
                None => Value::Scalar(self.default_vals[i].clone()),
            };
            entries.push(BlockEntry::new(value, || (data_type, result_rows)));
        }
        if let Some(fb) = self
            .stored_fallback
            .as_deref()
            .filter(|_| !missing_stored.is_empty())
        {
            fb.fill_missing_entries(
                missing_stored,
                &mut entries,
                record_batch,
                |id| column_chunks.get(id).cloned(),
                &self.all_field_default_vals,
                result_rows,
                selection,
            )?;
        }
        Ok(DataBlock::new(entries, result_rows))
    }
}

/// Batch decoder of one block from [`BlockReader::parquet_batches`].
pub(crate) struct ParquetBatches {
    block_reader: Arc<BlockReader>,
    /// The chunks the reader decodes: they tell present columns from defaulted ones.
    column_chunks: HashMap<ColumnId, Buffer>,
    reader: ParquetRecordBatchReader,
    /// The lengths of the selected rows of the columns read for their lengths.
    lengths: HashMap<ColumnId, StringLengths>,
    /// Indices into `block_reader.stored_fallback` targets absent from this block.
    missing_stored: Vec<usize>,
    /// The selected rows decoded so far.
    start: usize,
}

impl ParquetBatches {
    /// Decodes the next batch of the block the decoder was built for.
    pub(crate) fn next_block(&mut self) -> Option<databend_common_exception::Result<DataBlock>> {
        let batch = match self.reader.next()? {
            Ok(batch) => batch,
            Err(err) => return Some(Err(err.into())),
        };
        let rows = self.start..self.start + batch.num_rows();
        self.start = rows.end;
        let reader = &self.block_reader;
        let block = || -> databend_common_exception::Result<DataBlock> {
            let mut entries = Vec::with_capacity(reader.projected_schema.fields.len());
            for (i, field) in reader.projected_schema.fields.iter().enumerate() {
                if let Some(lengths) = self.lengths.get(&field.column_id) {
                    entries.push(lengths.column(rows.clone())?.into());
                    continue;
                }
                let data_type: DataType = field.data_type().into();
                let value = match self.column_chunks.contains_key(&field.column_id) {
                    true => {
                        let array = column_by_name(&batch, &reader.parquet_name_paths[i]);
                        Value::from_arrow_rs(array, &data_type)?
                    }
                    false => Value::Scalar(reader.default_vals[i].clone()),
                };
                entries.push(BlockEntry::new(value, || (data_type, rows.len())));
            }
            if let Some(fb) = reader
                .stored_fallback
                .as_deref()
                .filter(|_| !self.missing_stored.is_empty())
            {
                fb.fill_missing_entries(
                    &self.missing_stored,
                    &mut entries,
                    &batch,
                    |id| {
                        self.column_chunks
                            .get(id)
                            .map(|b| DataItem::RawData(b.clone()))
                    },
                    &reader.all_field_default_vals,
                    rows.len(),
                    None,
                )?;
            }
            Ok(DataBlock::new(entries, rows.len()))
        };
        Some(block())
    }
}

/// Finds the file of a block that stores a column.
struct DataFileLookup<'a> {
    files: &'a [BlockDataFile<'a>],
    /// Absent when the block has at most one file.
    file_of_column: Option<HashMap<ColumnId, usize>>,
}

impl<'a> DataFileLookup<'a> {
    fn new(files: &'a [BlockDataFile<'a>]) -> Self {
        let file_of_column = (files.len() > 1).then(|| {
            files
                .iter()
                .enumerate()
                .flat_map(|(i, file)| file.col_metas.keys().map(move |id| (*id, i)))
                .collect()
        });
        Self {
            files,
            file_of_column,
        }
    }

    fn contains_column(&self, column_id: ColumnId) -> bool {
        self.file_of(column_id)
            .is_some_and(|file| file.col_metas.contains_key(&column_id))
    }

    fn file_of(&self, column_id: ColumnId) -> Option<&BlockDataFile<'a>> {
        match &self.file_of_column {
            None => self.files.first(),
            Some(files) => files.get(&column_id).map(|i| &self.files[*i]),
        }
    }

    fn compression_of(&self, column_id: ColumnId) -> Compression {
        self.file_of(column_id)
            .map_or_else(|| self.default_compression(), |file| file.compression)
    }

    /// The codec of the columns without a chunk. Nothing is decompressed with it.
    fn default_compression(&self) -> Compression {
        self.files
            .first()
            .map_or(Compression::None, |file| file.compression)
    }
}

fn table_data_type_contains_string(ty: &TableDataType) -> bool {
    match ty {
        TableDataType::String => true,
        TableDataType::Nullable(inner)
        | TableDataType::Array(inner)
        | TableDataType::Map(inner) => table_data_type_contains_string(inner),
        TableDataType::Tuple { fields_type, .. } => {
            fields_type.iter().any(table_data_type_contains_string)
        }
        _ => false,
    }
}

/// The column at the path `names`, a field of a tuple NULL where the tuple is: the field of a
/// NULL tuple stores anything, and `TableSchema::inner_project` types it nullable.
pub(super) fn column_by_name(record_batch: &RecordBatch, names: &[String]) -> ArrayRef {
    let array = record_batch.column_by_name(&names[0]).unwrap();
    nested_struct_field(array, &names[1..], |parent, name| {
        parent.column_by_name(name).cloned()
    })
    .unwrap()
}

// This function assumes that projection is valid, isn't responsible for checking it.
pub(crate) fn column_name_paths(projection: &Projection, schema: &TableSchema) -> Vec<Vec<String>> {
    match projection {
        Projection::Columns(field_indices) => field_indices
            .iter()
            .map(|i| vec![schema.fields[*i].name().to_string()])
            .collect(),
        Projection::InnerColumns(path_indices) => {
            let mut name_paths = Vec::with_capacity(path_indices.len());
            for index_path in path_indices.values() {
                let mut name_path = Vec::with_capacity(index_path.len());
                let first_index = index_path[0];
                name_path.push(schema.fields[first_index].name().to_string());
                let mut idx = 1;
                let mut ty = schema.fields[first_index].data_type().clone();
                while idx < index_path.len() {
                    match ty.remove_nullable() {
                        TableDataType::Tuple {
                            fields_name,
                            fields_type,
                        } => {
                            let next_index = index_path[idx];
                            name_path.push(fields_name[next_index].clone());
                            ty = fields_type[next_index].clone();
                        }
                        _ => unreachable!(),
                    }
                    idx += 1;
                }
                name_paths.push(name_path);
            }
            name_paths
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::Array;
    use arrow_array::Int32Array;
    use arrow_array::RecordBatch;
    use arrow_array::StructArray;
    use arrow_buffer::NullBuffer;
    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Fields;
    use arrow_schema::Schema;

    use super::column_by_name;

    /// A field of a tuple is NULL where any enclosing tuple is, whatever it stores there.
    #[test]
    fn test_column_by_name_keeps_enclosing_nulls() {
        let b = Field::new("b", DataType::Int32, false);
        let a = StructArray::new(
            Fields::from(vec![b.clone()]),
            vec![Arc::new(Int32Array::from(vec![1, 0, 0]))],
            Some(NullBuffer::from(vec![true, true, false])),
        );
        let a_field = Field::new("a", a.data_type().clone(), true);
        let v = StructArray::new(
            Fields::from(vec![a_field]),
            vec![Arc::new(a)],
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let v_field = Field::new("v", v.data_type().clone(), true);
        let batch =
            RecordBatch::try_new(Arc::new(Schema::new(vec![v_field])), vec![Arc::new(v)]).unwrap();

        let names = ["v", "a", "b"].map(String::from);
        let b = column_by_name(&batch, &names);
        assert_eq!(
            b.logical_nulls(),
            Some(NullBuffer::from(vec![true, false, false]))
        );
        let a = column_by_name(&batch, &names[..2]);
        assert_eq!(
            a.logical_nulls(),
            Some(NullBuffer::from(vec![true, false, false]))
        );
    }
}
