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
use std::collections::hash_map::Entry;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::DictionaryArray;
use arrow_array::RecordBatch;
use arrow_array::RecordBatchOptions;
use arrow_array::RecordBatchReader;
use arrow_array::StringArray;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::FieldRef;
use arrow_schema::Fields;
use arrow_schema::Schema;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnId;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_storages_common_blocks::trusted_utf8_schema;
use databend_storages_common_table_meta::meta::Compression;
use opendal::Buffer;
use parquet::arrow::ArrowSchemaConverter;
use parquet::arrow::FieldLevels;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::arrow::parquet_to_arrow_field_levels;
use parquet::basic::Compression as ParquetCompression;
use parquet::column::page::Page;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::schema::types::ColumnDescPtr;
use parquet::schema::types::SchemaDescPtr;

use crate::io::BlockReader;
use crate::io::read::block::block_reader_merge_io::DataItem;
use crate::io::read::block::parquet::adapter::RowGroupImplBuilder;

/// The sorted Parquet leaves read from a block, and the positions of the dictionary hints
/// dropped for chunks that cannot use dictionary output.
type FieldLevelsKey = (Vec<usize>, Vec<usize>);

const MAX_CACHED_FIELD_LEVEL_LAYOUTS: usize = 16;

/// What reading Parquet column chunks of a table schema needs besides the chunks: the Arrow
/// and Parquet forms of the schema, the Parquet leaf of every column id, and the fields to
/// read the columns as.
///
/// All of it depends on the schema only, not on the block, so a reader builds it once and
/// reads every block with it. Converting a wide schema per block cost more than decoding the
/// columns of a small block.
pub struct ParquetReadSchema {
    arrow_schema: Schema,
    parquet_schema: SchemaDescPtr,
    empty_column_metadatas: Vec<ColumnChunkMetaData>,
    column_id_to_dfs_id: HashMap<ColumnId, usize>,
    /// Arrow fields the columns are read as if they differ from `arrow_schema`, see
    /// [`dictionary_hint_fields`].
    hint_fields: Option<Fields>,
    /// When set, limit dictionary entries relative to the number of selected rows.
    dictionary_ndv_ratio: Option<u64>,
}

impl ParquetReadSchema {
    pub fn try_new(
        original_schema: &TableSchema,
        hint_fields: Option<Fields>,
        dictionary_ndv_ratio: Option<u64>,
    ) -> databend_common_exception::Result<Self> {
        let arrow_schema = Schema::from(original_schema);
        // Fuse blocks are written by Databend: their strings are read without UTF-8 validation.
        let parquet_schema = Arc::new(trusted_utf8_schema(
            &ArrowSchemaConverter::new().convert(&arrow_schema)?,
        )?);
        let empty_column_metadatas = (0..parquet_schema.num_columns())
            .map(|dfs_id| {
                ColumnChunkMetaData::builder(parquet_schema.column(dfs_id))
                    .set_compression(ParquetCompression::UNCOMPRESSED)
                    .set_data_page_offset(0)
                    .set_total_compressed_size(0)
                    .build()
                    .unwrap()
            })
            .collect();
        let column_id_to_dfs_id = original_schema
            .to_leaf_column_ids()
            .iter()
            .enumerate()
            .map(|(dfs_id, column_id)| (*column_id, dfs_id))
            .collect();
        Ok(Self {
            arrow_schema,
            parquet_schema,
            empty_column_metadatas,
            column_id_to_dfs_id,
            hint_fields,
            dictionary_ndv_ratio,
        })
    }

    /// Whether the Parquet leaf of `column_id` is repeated, i.e. inside an array or a map, so
    /// that a page header does not tell the rows of the page. `None` if it is not a leaf.
    pub fn is_repeated_leaf(&self, column_id: ColumnId) -> Option<bool> {
        let dfs_id = *self.column_id_to_dfs_id.get(&column_id)?;
        Some(self.parquet_schema.column(dfs_id).max_rep_level() > 0)
    }

    /// Parquet leaf column descriptor for `column_id`.
    pub fn leaf_column_descriptor(&self, column_id: ColumnId) -> Option<ColumnDescPtr> {
        self.column_id_to_dfs_id
            .get(&column_id)
            .map(|&dfs_id| self.parquet_schema.column(dfs_id))
    }

    /// Precomputes [`FieldLevels`] for decoding `field` alone (no dictionary hints).
    pub fn single_field_levels(
        &self,
        field: &databend_common_expression::TableField,
    ) -> databend_common_exception::Result<FieldLevels> {
        let mut dfs_ids: Vec<usize> = field
            .leaf_column_ids()
            .into_iter()
            .map(|id| self.column_id_to_dfs_id[&id])
            .collect();
        dfs_ids.sort_unstable();
        Ok(parquet_to_arrow_field_levels(
            &self.parquet_schema,
            ProjectionMask::leaves(&self.parquet_schema, dfs_ids),
            Some(self.arrow_schema.fields()),
        )?)
    }

    /// Decodes a single top-level single-leaf field `field_name` from an already-decompressed
    /// [`Page`] in memory (with optional [`RowSelection`] within `0..page_rows`), avoiding a
    /// second decompression and without requiring any `BlockReader` / `TableContext`.
    #[allow(clippy::too_many_arguments)]
    pub fn decode_in_memory_single_leaf_page(
        &self,
        field_name: &str,
        data_type: &DataType,
        field_levels: &FieldLevels,
        column_id: ColumnId,
        page_rows: usize,
        page: Page,
        row_selection: Option<RowSelection>,
    ) -> databend_common_exception::Result<Column> {
        GlobalIORuntime::debug_assert_not_on_io_runtime("Parquet in-memory page decode");
        let out_rows = row_selection
            .as_ref()
            .map_or(page_rows, RowSelection::row_count);
        if out_rows == 0 || page_rows == 0 {
            return Ok(ColumnBuilder::with_capacity(data_type, 0).build());
        }
        let dfs_id = self.column_id_to_dfs_id[&column_id];
        let row_group = RowGroupImplBuilder::new(
            page_rows,
            &self.parquet_schema,
            ParquetCompression::UNCOMPRESSED,
        )
        .with_empty_metadatas(&self.empty_column_metadatas)
        .build_single_in_memory_page(dfs_id, page);
        let reader = ParquetRecordBatchReader::try_new_with_row_groups(
            field_levels,
            &row_group,
            out_rows.max(1),
            row_selection,
        )?;
        let path = [field_name.to_string()];
        let mut columns = Vec::with_capacity(1);
        for batch in reader {
            let array = super::column_by_name(&batch?, &path);
            columns.push(Column::from_arrow_rs(array, data_type)?);
        }
        match columns.len() {
            0 => Ok(ColumnBuilder::with_capacity(data_type, 0).build()),
            1 => Ok(columns.pop().unwrap()),
            _ => Column::concat_columns(columns),
        }
    }

    fn field_levels(&self, key: &FieldLevelsKey) -> databend_common_exception::Result<FieldLevels> {
        let base_fields = self
            .hint_fields
            .as_ref()
            .unwrap_or(self.arrow_schema.fields());
        let adjusted_fields = (!key.1.is_empty()).then(|| {
            let mut fields = base_fields.to_vec();
            for &index in &key.1 {
                fields[index] = self.arrow_schema.fields()[index].clone();
            }
            Fields::from(fields)
        });
        Ok(parquet_to_arrow_field_levels(
            &self.parquet_schema,
            ProjectionMask::leaves(&self.parquet_schema, key.0.iter().copied()),
            Some(adjusted_fields.as_ref().unwrap_or(base_fields)),
        )?)
    }
}

/// Field levels computed with one [`ParquetReadSchema`], by the leaves read and the dictionary
/// hints dropped. A reading processor owns one per reader and passes it along with every block.
/// Once the cache is full, it reuses existing layouts but does not retain new ones.
pub struct FieldLevelsCache {
    read_schema: Arc<ParquetReadSchema>,
    levels: HashMap<FieldLevelsKey, FieldLevels>,
}

impl FieldLevelsCache {
    pub fn new(read_schema: Arc<ParquetReadSchema>) -> Self {
        Self {
            read_schema,
            levels: HashMap::new(),
        }
    }

    /// Whether this cache holds field levels computed with `read_schema`.
    fn is_for(&self, read_schema: &ParquetReadSchema) -> bool {
        std::ptr::eq(Arc::as_ptr(&self.read_schema), read_schema)
    }
}

/// Arrow fields of `original_schema` with the top-level string fields in `dictionary_columns`
/// typed as dictionaries. Passed as the hint of [`column_chunks_to_record_batch`], it makes the
/// Parquet reader preserve the dictionary encoding of these column chunks instead of expanding
/// it; the record batch has them as `Dictionary(UInt32, Utf8)`. `None` if there is no such
/// field.
///
/// The hint has `Binary` values: the leaves of [`ParquetReadSchema`] are not annotated as
/// strings, and the reader types the values of a dictionary by the annotation.
pub fn dictionary_hint_fields(
    original_schema: &TableSchema,
    dictionary_columns: impl IntoIterator<Item = ColumnId>,
) -> Option<Fields> {
    let mut fields: Option<Vec<FieldRef>> = None;
    for column_id in dictionary_columns {
        // The type check guards against a nested field sharing the column id of its leaf.
        let Some(index) = original_schema.fields().iter().position(|field| {
            field.column_id() == column_id
                && field.data_type().remove_nullable() == TableDataType::String
        }) else {
            continue;
        };
        let fields = fields.get_or_insert_with(|| {
            Schema::from(original_schema)
                .fields()
                .iter()
                .cloned()
                .collect()
        });
        let dictionary = ArrowDataType::Dictionary(
            Box::new(ArrowDataType::UInt32),
            Box::new(ArrowDataType::Binary),
        );
        fields[index] = Arc::new(fields[index].as_ref().clone().with_data_type(dictionary));
    }
    fields.map(Fields::from)
}

/// The returned record batch contains all deserialized columns in the same nested structure as the original schema.
///
/// `dictionary_hint` pairs the fields from [`dictionary_hint_fields`] with the maximum NDV
/// percentage of the selected rows. Plain, mixed, and over-threshold chunks use the original
/// Arrow type.
pub fn column_chunks_to_record_batch(
    original_schema: &TableSchema,
    num_rows: usize,
    column_chunks: &HashMap<ColumnId, DataItem>,
    compression: &Compression,
    selection: Option<RowSelection>,
    dictionary_hint: Option<(Fields, u64)>,
) -> databend_common_exception::Result<RecordBatch> {
    let (hint_fields, dictionary_ndv_ratio) = dictionary_hint.unzip();
    let read_schema =
        ParquetReadSchema::try_new(original_schema, hint_fields, dictionary_ndv_ratio)?;
    column_chunks_to_record_batch_with_codecs(
        original_schema,
        &read_schema,
        None,
        num_rows,
        column_chunks,
        *compression,
        |_| *compression,
        selection,
    )
}

/// Like [`column_chunks_to_record_batch`], but with the [`ParquetReadSchema`] of
/// `original_schema` built by the caller, optionally a [`FieldLevelsCache`] of it, and each
/// column chunk decompressed with the codec `compression_of` returns for its leaf column id.
/// `default_compression` describes the columns that have no chunk.
#[allow(clippy::too_many_arguments)]
pub fn column_chunks_to_record_batch_with_codecs(
    original_schema: &TableSchema,
    read_schema: &ParquetReadSchema,
    field_levels: Option<&mut FieldLevelsCache>,
    num_rows: usize,
    column_chunks: &HashMap<ColumnId, DataItem>,
    default_compression: Compression,
    compression_of: impl Fn(ColumnId) -> Compression,
    selection: Option<RowSelection>,
) -> databend_common_exception::Result<RecordBatch> {
    // The reader uses batch_size to preallocate column buffers retained by the output.
    let batch_size = selection.as_ref().map_or(num_rows, RowSelection::row_count);
    let mut record_reader = column_chunks_record_reader(
        original_schema,
        read_schema,
        field_levels,
        num_rows,
        column_chunks
            .iter()
            .filter_map(|(column_id, item)| Some((column_id, item.as_raw_data()?))),
        default_compression,
        compression_of,
        selection,
        batch_size,
    )?;
    let record = match record_reader.next() {
        Some(record) => record?,
        // The reader yields nothing when `selection` keeps no rows, e.g. a prewhere
        // predicate filtered out every row of the block while the block itself
        // survived min/max pruning. Return an empty batch with the projected schema
        // so callers can build zero-row columns without special casing.
        None => RecordBatch::new_empty(record_reader.schema()),
    };
    assert!(record_reader.next().is_none());
    match read_schema.hint_fields {
        Some(_) => dictionary_values_as_utf8(record),
        None => Ok(record),
    }
}

/// `record` with its `Dictionary(UInt32, Binary)` columns, which the dictionary hints of a
/// [`ParquetReadSchema`] give, retyped as `Dictionary(UInt32, Utf8)` without validation: the
/// values are strings Databend wrote, see [`trusted_utf8_schema`].
fn dictionary_values_as_utf8(
    record: RecordBatch,
) -> databend_common_exception::Result<RecordBatch> {
    let is_binary_dictionary = |data_type: &ArrowDataType| {
        matches!(data_type, ArrowDataType::Dictionary(key, value)
            if **key == ArrowDataType::UInt32 && **value == ArrowDataType::Binary)
    };
    if !record
        .schema_ref()
        .fields()
        .iter()
        .any(|field| is_binary_dictionary(field.data_type()))
    {
        return Ok(record);
    }
    let (schema, columns, num_rows) = record.into_parts();
    let mut fields = Vec::with_capacity(columns.len());
    let mut new_columns = Vec::with_capacity(columns.len());
    for (field, column) in schema.fields().iter().zip(columns) {
        if !is_binary_dictionary(field.data_type()) {
            fields.push(field.clone());
            new_columns.push(column);
            continue;
        }
        let dictionary = column.as_dictionary::<UInt32Type>();
        let (offsets, values, nulls) = dictionary.values().as_binary::<i32>().clone().into_parts();
        // SAFETY: the offsets and values are those of a valid binary array, of strings that
        // Databend wrote from valid UTF-8.
        let values = unsafe { StringArray::new_unchecked(offsets, values, nulls) };
        // SAFETY: the keys index the values, as they did before.
        let dictionary = unsafe {
            DictionaryArray::<UInt32Type>::new_unchecked(
                dictionary.keys().clone(),
                Arc::new(values),
            )
        };
        fields.push(Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(dictionary.data_type().clone()),
        ));
        new_columns.push(Arc::new(dictionary) as ArrayRef);
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    Ok(RecordBatch::try_new_with_options(
        schema,
        new_columns,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )?)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn column_chunks_record_reader<'a>(
    original_schema: &TableSchema,
    read_schema: &ParquetReadSchema,
    field_levels: Option<&mut FieldLevelsCache>,
    num_rows: usize,
    column_chunks: impl IntoIterator<Item = (&'a ColumnId, &'a Buffer)>,
    default_compression: Compression,
    compression_of: impl Fn(ColumnId) -> Compression,
    selection: Option<RowSelection>,
    batch_size: usize,
) -> databend_common_exception::Result<ParquetRecordBatchReader> {
    GlobalIORuntime::debug_assert_not_on_io_runtime("parquet column chunk decode");
    let column_chunks = column_chunks.into_iter();
    let mut projection_mask = Vec::with_capacity(column_chunks.size_hint().0);
    let mut builder = RowGroupImplBuilder::new(
        num_rows,
        &read_schema.parquet_schema,
        ParquetCompression::from(default_compression),
    )
    .with_empty_metadatas(&read_schema.empty_column_metadatas);
    for (column_id, bytes) in column_chunks {
        let dfs_id = read_schema.column_id_to_dfs_id[column_id];
        projection_mask.push(dfs_id);
        builder.add_column_chunk_with_compression(
            dfs_id,
            bytes.clone(),
            ParquetCompression::from(compression_of(*column_id)),
        );
    }
    projection_mask.sort_unstable();

    // Drop the hint if the writer disabled dictionaries or fell back to plain pages after
    // a dictionary page. Otherwise Arrow would rebuild a dictionary of plain values row by row.
    let mut plain_hints = Vec::new();
    if let Some(hint_fields) = &read_schema.hint_fields {
        // Arrow retains the chunk's entire dictionary even for a sparse row selection.
        let max_dictionary_len = read_schema.dictionary_ndv_ratio.map(|ratio| {
            let rows = selection.as_ref().map_or(num_rows, RowSelection::row_count);
            rows as u64 * ratio / 100
        });
        for (index, field) in hint_fields.iter().enumerate() {
            let column_id = original_schema.fields()[index].column_id();
            if matches!(field.data_type(), ArrowDataType::Dictionary(..))
                && read_schema
                    .column_id_to_dfs_id
                    .get(&column_id)
                    .is_some_and(|dfs_id| !builder.can_read_dictionary(*dfs_id, max_dictionary_len))
            {
                plain_hints.push(index);
            }
        }
    }

    let row_group = Box::new(builder.build());
    let key = (projection_mask, plain_hints);
    let cache = field_levels.filter(|cache| {
        debug_assert!(
            cache.is_for(read_schema),
            "field levels of another read schema"
        );
        cache.is_for(read_schema)
    });
    let computed;
    let field_levels = match cache {
        Some(cache) if cache.levels.len() < MAX_CACHED_FIELD_LEVEL_LAYOUTS => {
            match cache.levels.entry(key) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let levels = read_schema.field_levels(entry.key())?;
                    entry.insert(levels)
                }
            }
        }
        cache => match cache.and_then(|cache| cache.levels.get(&key)) {
            Some(levels) => levels,
            None => {
                computed = read_schema.field_levels(&key)?;
                &computed
            }
        },
    };
    Ok(ParquetRecordBatchReader::try_new_with_row_groups(
        field_levels,
        row_group.as_ref(),
        batch_size,
        selection,
    )?)
}

impl BlockReader {
    /// Parquet leaves of projected field `index`, each paired with whether it is repeated.
    pub fn field_leaves(&self, index: usize) -> Vec<(ColumnId, bool)> {
        self.projected_schema.fields[index]
            .leaf_column_ids()
            .into_iter()
            .map(|id| {
                (
                    id,
                    self.parquet_read_schema
                        .is_repeated_leaf(id)
                        .unwrap_or(false),
                )
            })
            .collect()
    }

    /// Default value of projected field `index` when absent from a block.
    pub fn default_value(&self, index: usize) -> &Scalar {
        &self.default_vals[index]
    }

    /// Decodes projected field `index` from leaf chunks holding whole pages (optional dictionary
    /// page + data pages) starting on a row boundary.
    pub fn decode_field_pages(
        &self,
        index: usize,
        max_rows: usize,
        chunks: &[(ColumnId, Buffer, Compression)],
    ) -> databend_common_exception::Result<Column> {
        let data_type: DataType = self.projected_schema.fields[index].data_type().into();
        let default_codec = chunks.first().map_or(Compression::None, |c| c.2);
        let codecs: HashMap<_, _> = chunks.iter().map(|&(id, _, c)| (id, c)).collect();
        let reader = column_chunks_record_reader(
            &self.original_schema,
            &self.parquet_read_schema,
            None,
            max_rows,
            chunks.iter().map(|(id, buf, _)| (id, buf)),
            default_codec,
            |id| codecs.get(&id).copied().unwrap_or(default_codec),
            None,
            max_rows.max(1),
        )?;
        let mut columns = Vec::with_capacity(1);
        for batch in reader {
            let array = super::column_by_name(&batch?, &self.parquet_name_paths[index]);
            columns.push(Column::from_arrow_rs(array, &data_type)?);
        }
        match columns.len() {
            0 => Ok(ColumnBuilder::with_capacity(&data_type, 0).build()),
            1 => Ok(columns.pop().unwrap()),
            _ => Column::concat_columns(columns),
        }
    }

    /// Decodes only the projected fields in `field_positions` (at `row_selection` or all
    /// `origin_num_rows` when `None`) from raw column chunks in one batched Parquet reader pass,
    /// reusing `field_levels` across blocks.
    ///
    /// Returns `Ok(None)` if any requested nested field is only partially present in `raw_chunks`.
    /// Completely absent fields (e.g. `ADD COLUMN`) are returned as `Const(default_value)`.
    pub fn deserialize_selected_fields(
        &self,
        field_positions: &[usize],
        origin_num_rows: usize,
        raw_chunks: &HashMap<ColumnId, Buffer>,
        compression: Compression,
        row_selection: Option<RowSelection>,
        field_levels: &mut FieldLevelsCache,
    ) -> databend_common_exception::Result<Option<HashMap<usize, BlockEntry>>> {
        if let Some(fallback) = self.stored_fallback.as_deref()
            && fallback.has_missing_in_positions(field_positions, |id| raw_chunks.contains_key(id))
        {
            return Ok(None);
        }

        let out_rows = row_selection
            .as_ref()
            .map_or(origin_num_rows, RowSelection::row_count);
        let mut out = HashMap::with_capacity(field_positions.len());
        let mut present_fields = Vec::with_capacity(field_positions.len());
        let mut chunk_refs: Vec<(ColumnId, &Buffer)> = Vec::new();
        let mut seen = HashSet::with_capacity(field_positions.len());

        for &pos in field_positions {
            if !seen.insert(pos) {
                continue;
            }
            let leaves = self.projected_schema.fields[pos].leaf_column_ids();
            let present = leaves
                .iter()
                .filter(|id| raw_chunks.contains_key(id))
                .count();
            if present == 0 {
                let dt: DataType = self.projected_schema.fields[pos].data_type().into();
                out.insert(
                    pos,
                    BlockEntry::new_const_column(dt, self.default_vals[pos].clone(), out_rows),
                );
            } else if present == leaves.len() {
                for id in leaves {
                    chunk_refs.push((id, &raw_chunks[&id]));
                }
                present_fields.push(pos);
            } else {
                return Ok(None);
            }
        }

        if present_fields.is_empty() || out_rows == 0 {
            for pos in present_fields {
                let dt: DataType = self.projected_schema.fields[pos].data_type().into();
                out.insert(
                    pos,
                    BlockEntry::Column(ColumnBuilder::with_capacity(&dt, 0).build()),
                );
            }
            return Ok(Some(out));
        }

        let reader = column_chunks_record_reader(
            &self.original_schema,
            &self.parquet_read_schema,
            Some(field_levels),
            origin_num_rows,
            chunk_refs.iter().map(|(id, buf)| (id, *buf)),
            compression,
            |_| compression,
            row_selection,
            out_rows.max(1),
        )?;

        let data_types: Vec<DataType> = present_fields
            .iter()
            .map(|&pos| self.projected_schema.fields[pos].data_type().into())
            .collect();
        let mut per_field: Vec<Vec<Column>> = vec![Vec::with_capacity(1); present_fields.len()];
        for batch in reader {
            let batch = batch?;
            for (slot, (&pos, dt)) in present_fields.iter().zip(&data_types).enumerate() {
                let array = super::column_by_name(&batch, &self.parquet_name_paths[pos]);
                per_field[slot].push(Column::from_arrow_rs(array, dt)?);
            }
        }
        for ((pos, dt), mut cols) in present_fields.into_iter().zip(data_types).zip(per_field) {
            let col = match cols.len() {
                0 => ColumnBuilder::with_capacity(&dt, 0).build(),
                1 => cols.pop().unwrap(),
                _ => Column::concat_columns(cols)?,
            };
            out.insert(pos, BlockEntry::Column(col));
        }
        Ok(Some(out))
    }

    /// Shared pure-schema Parquet reader metadata.
    pub(crate) fn parquet_read_schema(&self) -> &Arc<ParquetReadSchema> {
        &self.parquet_read_schema
    }

    /// Precomputes [`FieldLevels`] for decoding projected field `index` alone (no dictionary
    /// hints), so repeated single-field page decodes avoid re-walking the full table schema.
    pub fn single_field_levels(
        &self,
        index: usize,
    ) -> databend_common_exception::Result<FieldLevels> {
        self.parquet_read_schema
            .single_field_levels(&self.projected_schema.fields[index])
    }

    /// Like [`Self::decode_field_pages`], using precomputed [`FieldLevels`] from
    /// [`Self::single_field_levels`] to avoid per-block schema projection overhead.
    pub fn decode_field_pages_with_levels(
        &self,
        index: usize,
        field_levels: &FieldLevels,
        max_rows: usize,
        chunks: &[(ColumnId, Buffer, Compression)],
    ) -> databend_common_exception::Result<Column> {
        GlobalIORuntime::debug_assert_not_on_io_runtime("Parquet page decode");
        let data_type: DataType = self.projected_schema.fields[index].data_type().into();
        let default_codec = chunks.first().map_or(Compression::None, |c| c.2);
        let mut builder = RowGroupImplBuilder::new(
            max_rows,
            &self.parquet_read_schema.parquet_schema,
            ParquetCompression::from(default_codec),
        )
        .with_empty_metadatas(&self.parquet_read_schema.empty_column_metadatas);
        for (column_id, buf, codec) in chunks {
            let dfs_id = self.parquet_read_schema.column_id_to_dfs_id[column_id];
            builder.add_column_chunk_with_compression(
                dfs_id,
                buf.clone(),
                ParquetCompression::from(*codec),
            );
        }
        let row_group = Box::new(builder.build());
        let reader = ParquetRecordBatchReader::try_new_with_row_groups(
            field_levels,
            row_group.as_ref(),
            max_rows.max(1),
            None,
        )?;
        let mut columns = Vec::with_capacity(1);
        for batch in reader {
            let array = super::column_by_name(&batch?, &self.parquet_name_paths[index]);
            columns.push(Column::from_arrow_rs(array, &data_type)?);
        }
        match columns.len() {
            0 => Ok(ColumnBuilder::with_capacity(&data_type, 0).build()),
            1 => Ok(columns.pop().unwrap()),
            _ => Column::concat_columns(columns),
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use bytes::Bytes;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::types::NumberDataType;
    use opendal::Buffer;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    use super::*;

    #[test]
    fn test_selection_buffer_capacity() -> databend_common_exception::Result<()> {
        let num_rows = 4096;
        let schema = TableSchema::new(vec![TableField::new(
            "n",
            TableDataType::Number(NumberDataType::Int64),
        )]);
        let arrow_schema = Arc::new(Schema::from(&schema));
        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(
            Int64Array::from_iter_values(0..num_rows as i64),
        )])?;
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(128)
            .set_write_batch_size(128)
            .build();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, arrow_schema, Some(properties))?;
        writer.write(&batch)?;
        let metadata = writer.close()?;
        let (offset, length) = metadata.row_group(0).column(0).byte_range();
        let bytes = Bytes::from(bytes);
        let column_chunks = HashMap::from([(
            schema.field(0).column_id(),
            DataItem::RawData(Buffer::from(
                bytes.slice(offset as usize..(offset + length) as usize),
            )),
        )]);

        for selected in [
            Some(vec![1, 2, num_rows - 1]),
            Some((0..num_rows).step_by(2).collect()),
            Some(vec![]),
            None,
        ] {
            let selection = selected.as_ref().map(|rows| {
                RowSelection::from_consecutive_ranges(
                    rows.iter().map(|&row| row..row + 1),
                    num_rows,
                )
            });
            let expected: Vec<i64> = selected
                .unwrap_or_else(|| (0..num_rows).collect())
                .into_iter()
                .map(|row| row as i64)
                .collect();
            let record = column_chunks_to_record_batch(
                &schema,
                num_rows,
                &column_chunks,
                &Compression::None,
                selection,
                None,
            )?;
            let values = record
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(values.values().as_ref(), expected.as_slice());
            // Include spare capacity when checking the retained allocation.
            let capacity = values.values().inner().capacity();
            assert!(
                capacity <= expected.len().max(8) * size_of::<i64>(),
                "{} selected rows retained {capacity} bytes",
                expected.len(),
            );
        }
        Ok(())
    }

    #[test]
    fn test_dictionary_hint_uses_selected_rows() -> databend_common_exception::Result<()> {
        let schema = TableSchema::new(vec![TableField::new(
            "s",
            TableDataType::String.wrap_nullable(),
        )]);
        let arrow_schema = Arc::new(Schema::from(&schema));
        let values =
            arrow_array::StringViewArray::from(vec![Some("a"), Some("b"), Some("a"), None]);
        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(values)])?;
        let num_rows = batch.num_rows();
        let mut bytes = Vec::new();
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(true)
            .build();
        let mut writer = ArrowWriter::try_new(&mut bytes, arrow_schema, Some(properties))?;
        writer.write(&batch)?;
        let metadata = writer.close()?;
        let (offset, len) = metadata.row_group(0).column(0).byte_range();
        let chunk = Bytes::from(bytes).slice(offset as usize..(offset + len) as usize);
        let column_id = schema.field(0).column_id();
        let chunks = HashMap::from([(column_id, DataItem::RawData(Buffer::from(chunk)))]);
        let hint = dictionary_hint_fields(&schema, [column_id]).unwrap();

        // The same two-entry dictionary fits exactly at the threshold, but not above it.
        for (rows, ratio, keep_dictionary) in [
            (None, 50, true),
            (Some(2), 100, true),
            (Some(1), 100, false),
            (Some(2), 50, false),
            (Some(0), 100, false),
        ] {
            let selection = rows
                .map(|n| RowSelection::from_consecutive_ranges(std::iter::once(0..n), num_rows));
            let record = column_chunks_to_record_batch(
                &schema,
                num_rows,
                &chunks,
                &Compression::None,
                selection,
                Some((hint.clone(), ratio)),
            )?;
            assert_eq!(record.num_rows(), rows.unwrap_or(num_rows));
            let output_type = record.column(0).data_type();
            if keep_dictionary {
                assert!(
                    matches!(output_type, ArrowDataType::Dictionary(..)),
                    "rows={rows:?}, ratio={ratio}: got {output_type:?}"
                );
            } else {
                assert_eq!(
                    output_type,
                    &ArrowDataType::Utf8View,
                    "rows={rows:?}, ratio={ratio}"
                );
            }
        }
        Ok(())
    }

    /// A dictionary hint applies only to chunks encoded as dictionaries throughout, even when
    /// one [`FieldLevelsCache`] serves dictionary, plain, and fallback chunks in succession.
    #[test]
    fn test_dictionary_hint_follows_column_chunk() -> databend_common_exception::Result<()> {
        let num_rows = 1000;
        let schema = TableSchema::new(vec![TableField::new("s", TableDataType::String)]);
        let arrow_schema = Arc::new(Schema::from(&schema));
        let column_id = schema.field(0).column_id();
        let hint = dictionary_hint_fields(&schema, [column_id]).unwrap();
        let read_schema = Arc::new(ParquetReadSchema::try_new(&schema, Some(hint), None)?);
        let mut field_levels = FieldLevelsCache::new(read_schema.clone());

        for (dictionary_enabled, falls_back) in
            [(true, false), (true, true), (false, false), (true, false)]
        {
            let distinct = if falls_back { 500 } else { 3 };
            let values = (0..num_rows)
                .map(|i| format!("value-{}", i % distinct))
                .collect::<Vec<_>>();
            let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(
                arrow_array::StringViewArray::from(values.clone()),
            )])?;
            let mut properties = WriterProperties::builder()
                .set_dictionary_enabled(dictionary_enabled)
                .set_data_page_row_count_limit(100)
                .set_write_batch_size(100);
            if falls_back {
                properties = properties.set_dictionary_page_size_limit(64);
            }
            let mut bytes = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut bytes, arrow_schema.clone(), Some(properties.build()))?;
            writer.write(&batch)?;
            let metadata = writer.close()?;
            let column = metadata.row_group(0).column(0);
            assert_eq!(
                column.dictionary_page_offset().is_some(),
                dictionary_enabled
            );
            let (offset, length) = column.byte_range();
            let bytes = Bytes::from(bytes);
            let column_chunks = HashMap::from([(
                column_id,
                DataItem::RawData(Buffer::from(
                    bytes.slice(offset as usize..(offset + length) as usize),
                )),
            )]);

            let record = column_chunks_to_record_batch_with_codecs(
                &schema,
                &read_schema,
                Some(&mut field_levels),
                num_rows,
                &column_chunks,
                Compression::None,
                |_| Compression::None,
                None,
            )?;
            let column = record.column(0);
            assert_eq!(
                matches!(column.data_type(), ArrowDataType::Dictionary(..)),
                dictionary_enabled && !falls_back,
                "dictionary_enabled: {dictionary_enabled}, falls_back: {falls_back}"
            );
            let decoded = databend_common_expression::Column::from_arrow_rs(
                column.clone(),
                &databend_common_expression::types::DataType::String,
            )?;
            assert_eq!(
                decoded,
                <databend_common_expression::types::StringType as databend_common_expression::FromData<_>>::from_data(values.clone())
            );
        }
        Ok(())
    }

    /// Strings are read as they were written, without UTF-8 validation: chunks of invalid UTF-8,
    /// which a block of Databend cannot hold unless corrupted, still decode, plain or kept as a
    /// dictionary.
    #[test]
    fn test_strings_are_not_validated() -> databend_common_exception::Result<()> {
        let values: [&[u8]; 4] = [b"ok", &[0xff, 0xfe], b"ok", &[0xff, 0xfe]];
        let binary_schema = Arc::new(Schema::new(vec![arrow_schema::Field::new(
            "s",
            ArrowDataType::Binary,
            false,
        )]));
        let batch = RecordBatch::try_new(binary_schema.clone(), vec![Arc::new(
            arrow_array::BinaryArray::from_iter_values(values),
        )])?;
        let schema = TableSchema::new(vec![TableField::new("s", TableDataType::String)]);
        let column_id = schema.field(0).column_id();
        for dictionary in [false, true] {
            let properties = WriterProperties::builder()
                .set_dictionary_enabled(dictionary)
                .build();
            let mut bytes = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut bytes, binary_schema.clone(), Some(properties))?;
            writer.write(&batch)?;
            let metadata = writer.close()?;
            let (offset, len) = metadata.row_group(0).column(0).byte_range();
            let chunk = Bytes::from(bytes).slice(offset as usize..(offset + len) as usize);
            let chunks = HashMap::from([(column_id, DataItem::RawData(Buffer::from(chunk)))]);
            let hint =
                dictionary.then(|| (dictionary_hint_fields(&schema, [column_id]).unwrap(), 100));
            let record = column_chunks_to_record_batch(
                &schema,
                values.len(),
                &chunks,
                &Compression::None,
                None,
                hint,
            )?;
            let column = record.column(0);
            assert_eq!(column.len(), values.len());
            let expected = match dictionary {
                false => ArrowDataType::Utf8View,
                true => ArrowDataType::Dictionary(
                    Box::new(ArrowDataType::UInt32),
                    Box::new(ArrowDataType::Utf8),
                ),
            };
            assert_eq!(column.data_type(), &expected);
        }
        Ok(())
    }

    /// A reader of no column still yields the selected rows in batches of `batch_size`, so a
    /// block whose projected columns are all read for their lengths is batched by it too.
    #[test]
    fn test_empty_projection_batches() -> databend_common_exception::Result<()> {
        let num_rows = 4096;
        let batch_size = 1000;
        let schema = TableSchema::new(vec![TableField::new(
            "n",
            TableDataType::Number(NumberDataType::Int64),
        )]);
        let read_schema = ParquetReadSchema::try_new(&schema, None, None)?;
        for selected in [
            None,
            Some((0..num_rows).step_by(3).collect::<Vec<_>>()),
            Some(vec![1, 2, num_rows - 1]),
            Some(vec![]),
        ] {
            let selection = selected.as_ref().map(|rows| {
                RowSelection::from_consecutive_ranges(
                    rows.iter().map(|&row| row..row + 1),
                    num_rows,
                )
            });
            let expected = selected.map_or(num_rows, |rows| rows.len());
            let reader = column_chunks_record_reader(
                &schema,
                &read_schema,
                None,
                num_rows,
                [],
                Compression::None,
                |_| Compression::None,
                selection,
                batch_size,
            )?;
            let mut rows = vec![];
            for batch in reader {
                let batch = batch?;
                assert_eq!(batch.num_columns(), 0);
                rows.push(batch.num_rows());
            }
            let want: Vec<usize> = (0..expected)
                .step_by(batch_size)
                .map(|start| batch_size.min(expected - start))
                .collect();
            assert_eq!(rows, want, "{expected} selected rows");
        }
        Ok(())
    }
}
