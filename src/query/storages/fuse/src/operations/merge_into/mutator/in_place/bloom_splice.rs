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

//! Incremental `.bf` Bloom filter splicing for in-place block patching.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::Schema;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_storages_common_blocks::ParquetAssemblePlan;
use databend_storages_common_blocks::PreEncodedColumnChunk;
use databend_storages_common_blocks::assemble_parquet_with_passthrough;
use databend_storages_common_blocks::assemble_parquet_with_passthrough_plan;
use databend_storages_common_blocks::build_parquet_writer_properties;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::BloomIndexBuilder;
use databend_storages_common_index::BloomIndexType;
use databend_storages_common_index::filters::BlockFilter;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::Versioned;
use databend_storages_common_table_meta::table::TableCompression;
use opendal::Buffer;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::properties::WriterPropertiesPtr;

use crate::io::block_index::PendingBloomIndex;
use crate::io::block_index::PendingIndexFile;

pub(super) struct SplicedBloom {
    pub(super) pending: Option<PendingBloomIndex>,
    pub(super) column_distinct_count: HashMap<ColumnId, usize>,
}

/// Precomputed `.bf` column names and full-schema Parquet assembly plan shared across all blocks
/// of an in-place mutation.
pub(super) struct BloomSplicePlan {
    entries: Vec<(FieldIndex, TableField, String)>,
    current_names: HashSet<String>,
    props: WriterPropertiesPtr,
    full_layout: Option<(Schema, ParquetAssemblePlan)>,
}

impl BloomSplicePlan {
    pub(super) fn try_new(bloom_columns_map: &BTreeMap<FieldIndex, TableField>) -> Result<Self> {
        let mut entries = Vec::with_capacity(bloom_columns_map.len());
        let mut current_names = HashSet::with_capacity(bloom_columns_map.len());
        let mut full_fields = Vec::with_capacity(bloom_columns_map.len());
        for (&idx, field) in bloom_columns_map {
            let name = BloomIndex::build_filter_bloom_name(BlockFilter::VERSION, field)?;
            current_names.insert(name.clone());
            full_fields.push(TableField::new(&name, TableDataType::Binary));
            entries.push((idx, field.clone(), name));
        }
        let empty_schema = TableSchema::new(Vec::new());
        let props = Arc::new(build_parquet_writer_properties(
            TableCompression::None,
            false,
            None::<&StatisticsOfColumns>,
            None,
            1,
            &empty_schema,
            None,
            None,
            None,
        ));
        let full_layout = if full_fields.is_empty() {
            None
        } else {
            let full_schema = TableSchema::new(full_fields);
            let arrow_schema = Schema::from(&full_schema);
            let plan = ParquetAssemblePlan::try_new(&arrow_schema)?;
            Some((arrow_schema, plan))
        };
        Ok(Self {
            entries,
            current_names,
            props,
            full_layout,
        })
    }
}

/// Produces the replacement `.bf` file: reuses old bytes verbatim if no Bloom column changed,
/// otherwise copies unchanged filter chunks zero-copy and rebuilds only changed columns.
#[allow(clippy::too_many_arguments)]
pub(super) fn splice_bloom_index(
    old_bloom_bytes: Option<Buffer>,
    old_bloom_existed: bool,
    plan: &BloomSplicePlan,
    rebuild_columns: &BTreeSet<usize>,
    rebuilt_entries: &HashMap<FieldIndex, BlockEntry>,
    num_rows: usize,
    func_ctx: FunctionContext,
    bloom_index_type: BloomIndexType,
    new_location: Location,
) -> Result<Option<SplicedBloom>> {
    if plan.entries.is_empty() {
        return Ok(Some(SplicedBloom {
            pending: None,
            column_distinct_count: HashMap::new(),
        }));
    }
    let changed: Vec<(FieldIndex, TableField)> = plan
        .entries
        .iter()
        .filter(|(idx, _, _)| rebuild_columns.contains(idx))
        .map(|(idx, f, _)| (*idx, f.clone()))
        .collect();

    if changed.is_empty() && !old_bloom_existed {
        return Ok(Some(SplicedBloom {
            pending: None,
            column_distinct_count: HashMap::new(),
        }));
    }

    let mut old_chunks: HashMap<String, PreEncodedColumnChunk> = HashMap::new();
    if old_bloom_existed {
        let Some(old_buf) = old_bloom_bytes.filter(|b| !b.is_empty()) else {
            return Ok(None);
        };
        let bytes = old_buf.to_bytes();
        let Ok(meta) = ParquetMetaDataReader::new().parse_and_finish(&bytes) else {
            return Ok(None);
        };
        if meta.num_row_groups() != 1 || meta.row_group(0).num_rows() != 1 {
            return Ok(None);
        }

        // Reuse the old `.bf` file verbatim only when no current Bloom column changed AND
        // every column in the old `.bf` is still in `bloom_columns_map`. Otherwise an old
        // filter for a column removed from `bloom_index_columns` (and updated by this patch)
        // would linger stale if that column is later re-added to `bloom_index_columns`.
        if changed.is_empty()
            && meta
                .row_group(0)
                .columns()
                .iter()
                .all(|col| plan.current_names.contains(col.column_descr().name()))
        {
            return Ok(Some(SplicedBloom {
                pending: Some(PendingBloomIndex {
                    file: PendingIndexFile {
                        location: new_location,
                        data: old_buf,
                    },
                    ngram_size: None,
                    column_distinct_count: HashMap::new(),
                }),
                column_distinct_count: HashMap::new(),
            }));
        }

        for col in meta.row_group(0).columns() {
            let (off, len) = col.byte_range();
            let (s, e) = (off as usize, (off as usize).saturating_add(len as usize));
            if e > bytes.len() {
                return Ok(None);
            }
            old_chunks.insert(
                col.column_descr().name().to_string(),
                PreEncodedColumnChunk {
                    data: vec![bytes.slice(s..e)],
                    compression: col.compression(),
                    encodings: col.encodings().collect(),
                    compressed_size: col.compressed_size(),
                    uncompressed_size: col.uncompressed_size(),
                    num_values: col.num_values(),
                    data_page_offset: col.data_page_offset() - off as i64,
                    dictionary_page_offset: col.dictionary_page_offset().map(|d| d - off as i64),
                },
            );
        }
    }

    let mut column_distinct_count = HashMap::new();
    let mut new_filters = HashMap::new();
    if !changed.is_empty() {
        let mut sub_map = BTreeMap::new();
        let mut sub_entries = Vec::with_capacity(changed.len());
        for (local_idx, (field_idx, field)) in changed.iter().enumerate() {
            let Some(entry) = rebuilt_entries.get(field_idx) else {
                return Ok(None);
            };
            sub_map.insert(local_idx, field.clone());
            sub_entries.push(entry.clone());
        }
        let mut builder = BloomIndexBuilder::create(func_ctx, bloom_index_type, sub_map, &[])?;
        builder.add_block(&DataBlock::new(sub_entries, num_rows))?;
        if let Some(new_bloom) = builder.finalize()? {
            column_distinct_count = new_bloom.column_distinct_count.clone();
            let index_block = new_bloom.serialize_to_data_block()?;
            for (f, e) in new_bloom
                .filter_schema
                .fields()
                .iter()
                .zip(index_block.take_columns())
            {
                new_filters.insert(f.name().to_string(), e);
            }
        }
    }

    let (mut out_fields, mut pt, mut enc) = (
        Vec::with_capacity(plan.entries.len()),
        HashMap::with_capacity(plan.entries.len()),
        HashMap::with_capacity(changed.len()),
    );
    for (field_idx, _, name) in &plan.entries {
        if rebuild_columns.contains(field_idx) {
            if let Some(entry) = new_filters.remove(name) {
                enc.insert(out_fields.len(), entry);
                out_fields.push(TableField::new(name, TableDataType::Binary));
            }
        } else if let Some(pre) = old_chunks.remove(name) {
            pt.insert(out_fields.len(), pre);
            out_fields.push(TableField::new(name, TableDataType::Binary));
        }
    }
    if out_fields.is_empty() {
        return Ok(Some(SplicedBloom {
            pending: None,
            column_distinct_count,
        }));
    }

    let ser = if out_fields.len() == plan.entries.len()
        && let Some((arrow_schema, asm_plan)) = &plan.full_layout
    {
        assemble_parquet_with_passthrough_plan(
            asm_plan,
            arrow_schema,
            plan.props.clone(),
            1,
            pt,
            enc,
        )?
    } else {
        let out_schema = TableSchema::new(out_fields);
        let arrow_schema = Schema::from(&out_schema);
        assemble_parquet_with_passthrough(&arrow_schema, plan.props.clone(), 1, pt, enc)?
    };
    Ok(Some(SplicedBloom {
        pending: Some(PendingBloomIndex {
            file: PendingIndexFile {
                location: new_location,
                data: Buffer::from(ser.payload),
            },
            ngram_size: None,
            column_distinct_count: column_distinct_count.clone(),
        }),
        column_distinct_count,
    }))
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;

    use super::*;
    use crate::io::BloomIndexState;

    #[test]
    fn test_splice_bloom_index_roundtrip() {
        let mut f0 = TableField::new("a", TableDataType::Number(NumberDataType::Int64));
        f0.column_id = 10;
        let mut f1 = TableField::new("b", TableDataType::String);
        f1.column_id = 11;
        let mut f2 = TableField::new("c", TableDataType::Number(NumberDataType::Int64));
        f2.column_id = 12;
        let map = BTreeMap::from([(0usize, f0.clone()), (1, f1.clone()), (2, f2)]);
        let old = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![1i64, 2, 3, 4]),
            StringType::from_data(vec!["x", "y", "z", "w"]),
            Int64Type::from_data(vec![10i64, 20, 30, 40]),
        ]);
        let mut b = BloomIndexBuilder::create(
            FunctionContext::default(),
            BloomIndexType::Xor8,
            map.clone(),
            &[],
        )
        .unwrap();
        b.add_block(&old).unwrap();
        let orig = BloomIndexState::from_bloom_index(
            &b.finalize().unwrap().unwrap(),
            ("o.bf".into(), BlockFilter::VERSION),
        )
        .unwrap();
        let rebuilt = HashMap::from([
            (
                1,
                BlockEntry::Column(StringType::from_data(vec!["m", "n", "p", "q"])),
            ),
            (
                2,
                BlockEntry::Column(Int64Type::from_data(vec![7i64, 7, 7, 7])),
            ),
        ]);
        let plan = BloomSplicePlan::try_new(&map).unwrap();
        let res = splice_bloom_index(
            Some(orig.data()),
            true,
            &plan,
            &BTreeSet::from([1, 2]),
            &rebuilt,
            4,
            FunctionContext::default(),
            BloomIndexType::Xor8,
            ("n.bf".into(), BlockFilter::VERSION),
        )
        .unwrap()
        .unwrap();
        assert_eq!(res.column_distinct_count.get(&11), Some(&4));
        assert_eq!(res.column_distinct_count.get(&12), Some(&1));
        let meta = ParquetMetaDataReader::new()
            .parse_and_finish(&res.pending.unwrap().file.data.to_bytes())
            .unwrap();
        let cols: Vec<&str> = meta
            .row_group(0)
            .columns()
            .iter()
            .map(|c| c.column_descr().name())
            .collect();
        assert_eq!(cols, vec![
            BloomIndex::build_filter_bloom_name(BlockFilter::VERSION, &f0).unwrap(),
            BloomIndex::build_filter_bloom_name(BlockFilter::VERSION, &f1).unwrap(),
        ]);
    }

    #[test]
    fn test_splice_bloom_index_drops_removed_column_when_unchanged_set_is_empty() {
        let mut f0 = TableField::new("a", TableDataType::Number(NumberDataType::Int64));
        f0.column_id = 10;
        let mut f1 = TableField::new("b", TableDataType::String);
        f1.column_id = 11;
        let full_map = BTreeMap::from([(0usize, f0.clone()), (1, f1.clone())]);
        let old = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![1i64, 2, 3, 4]),
            StringType::from_data(vec!["x", "y", "z", "w"]),
        ]);
        let mut b = BloomIndexBuilder::create(
            FunctionContext::default(),
            BloomIndexType::Xor8,
            full_map,
            &[],
        )
        .unwrap();
        b.add_block(&old).unwrap();
        let orig = BloomIndexState::from_bloom_index(
            &b.finalize().unwrap().unwrap(),
            ("o.bf".into(), BlockFilter::VERSION),
        )
        .unwrap();

        // Narrow `bloom_columns_map` to column `a` only while updating column `b`.
        let narrowed_map = BTreeMap::from([(0usize, f0.clone())]);
        let narrowed_plan = BloomSplicePlan::try_new(&narrowed_map).unwrap();
        let res = splice_bloom_index(
            Some(orig.data()),
            true,
            &narrowed_plan,
            &BTreeSet::from([1]),
            &HashMap::new(),
            4,
            FunctionContext::default(),
            BloomIndexType::Xor8,
            ("n.bf".into(), BlockFilter::VERSION),
        )
        .unwrap()
        .unwrap();
        let meta = ParquetMetaDataReader::new()
            .parse_and_finish(&res.pending.unwrap().file.data.to_bytes())
            .unwrap();
        let cols: Vec<&str> = meta
            .row_group(0)
            .columns()
            .iter()
            .map(|c| c.column_descr().name())
            .collect();
        assert_eq!(cols, vec![
            BloomIndex::build_filter_bloom_name(BlockFilter::VERSION, &f0).unwrap(),
        ]);
    }
}
