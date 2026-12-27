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

//! Stateless column and option validation for table indexes (`INVERTED`, `NGRAM`, `VECTOR`,
//! `SPATIAL`, `BLOOM`).

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::TableIndexType as AstTableIndexType;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_FILTERS;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_INDEX_RECORD;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_MODE;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_TOKENIZER;
use databend_storages_common_table_meta::table::INVERTED_INDEX_OPT_USER_DICTIONARY;
use databend_storages_common_table_meta::table::NGRAM_INDEX_OPT_BLOOM_SIZE;
use databend_storages_common_table_meta::table::NGRAM_INDEX_OPT_FALSE_POSITIVE_RATE;
use databend_storages_common_table_meta::table::NGRAM_INDEX_OPT_GRAM_SIZE;
use databend_storages_common_table_meta::table::NGRAM_INDEX_OPT_HASH_ALGORITHM;
use databend_storages_common_table_meta::table::VECTOR_INDEX_OPT_DISTANCE;
use databend_storages_common_table_meta::table::VECTOR_INDEX_OPT_EF_CONSTRUCT;
use databend_storages_common_table_meta::table::VECTOR_INDEX_OPT_M;
use databend_storages_common_table_meta::table::VECTOR_INDEX_OPT_REFINE;
use databend_storages_common_table_meta::table::is_internal_table_index_option;
use databend_storages_common_table_meta::table::parse_vector_index_refine;
use itertools::Itertools;

const MAXIMUM_BLOOM_SIZE: u64 = 10 * 1024 * 1024;
const MINIMUM_BLOOM_SIZE: u64 = 512;

struct IndexTypeSpec {
    meta_type: TableIndexType,
    label: &'static str,
    supported_desc: &'static str,
    is_supported: fn(&TableDataType) -> bool,
}

pub(super) fn validate_index_definition(
    schema: &TableSchemaRef,
    index_type: AstTableIndexType,
    columns: &[Identifier],
    options: &BTreeMap<String, String>,
) -> Result<(TableIndexType, Vec<ColumnId>, BTreeMap<String, String>)> {
    let (spec, validated_opts) = match index_type {
        AstTableIndexType::Inverted => (
            IndexTypeSpec {
                meta_type: TableIndexType::Inverted,
                label: "Inverted",
                supported_desc: "currently only support String and Variant",
                is_supported: |ty| matches!(ty, TableDataType::String | TableDataType::Variant),
            },
            validate_inverted_options(options)?,
        ),
        AstTableIndexType::Ngram => (
            IndexTypeSpec {
                meta_type: TableIndexType::Ngram,
                label: "Ngram",
                supported_desc: "currently only support String",
                is_supported: |ty| *ty == TableDataType::String,
            },
            validate_ngram_options(options)?,
        ),
        AstTableIndexType::Vector => (
            IndexTypeSpec {
                meta_type: TableIndexType::Vector,
                label: "Vector",
                supported_desc: "only support Vector",
                is_supported: |ty| matches!(ty, TableDataType::Vector(_)),
            },
            validate_vector_options(options)?,
        ),
        AstTableIndexType::Spatial => (
            IndexTypeSpec {
                meta_type: TableIndexType::Spatial,
                label: "Spatial",
                supported_desc: "only supports Geometry",
                is_supported: |ty| matches!(ty, TableDataType::Geometry),
            },
            BTreeMap::new(),
        ),
        AstTableIndexType::Bloom => (
            IndexTypeSpec {
                meta_type: TableIndexType::Bloom,
                label: "Bloom",
                supported_desc: "only supports Number, String, Timestamp, Date and Map of them",
                is_supported: is_bloom_supported_type,
            },
            validate_bloom_options(options)?,
        ),
    };
    let column_ids = validate_columns(schema, columns, &spec)?;
    Ok((spec.meta_type, column_ids, validated_opts))
}

/// Whether a column type can be indexed by a bloom filter. Mirrors
/// `Xor8Filter::supported_type` (storages-common-index), duplicated here to avoid pulling the
/// index crate into the planner. Keep in sync with that source.
fn is_bloom_supported_type(data_type: &TableDataType) -> bool {
    let inner = data_type.remove_nullable();
    if let TableDataType::Map(inner_ty) = &inner {
        if let TableDataType::Tuple { fields_type, .. } = inner_ty.remove_nullable() {
            return matches!(
                fields_type[1].remove_nullable(),
                TableDataType::Number(_)
                    | TableDataType::String
                    | TableDataType::Variant
                    | TableDataType::Timestamp
                    | TableDataType::Date
            );
        }
        return false;
    }
    matches!(
        inner,
        TableDataType::Number(_)
            | TableDataType::String
            | TableDataType::Timestamp
            | TableDataType::Date
    )
}

fn validate_columns(
    table_schema: &TableSchemaRef,
    columns: &[Identifier],
    spec: &IndexTypeSpec,
) -> Result<Vec<ColumnId>> {
    let mut column_set = BTreeSet::new();
    for column in columns {
        let Ok(field) = table_schema.field_with_name(&column.name) else {
            return Err(ErrorCode::UnsupportedIndex(format!(
                "Table does not have column {}",
                column
            )));
        };
        if matches!(field.computed_expr(), Some(ComputedExpr::Virtual(_))) {
            return Err(ErrorCode::UnsupportedIndex(format!(
                "{} index does not support virtual computed column {}; use a STORED computed column instead",
                spec.label, column
            )));
        }
        if !(spec.is_supported)(&field.data_type.remove_nullable()) {
            return Err(ErrorCode::UnsupportedIndex(format!(
                "{} index {} type, but the type of column {column} is {}",
                spec.label, spec.supported_desc, field.data_type
            )));
        }
        if !column_set.insert(field.column_id) {
            return Err(ErrorCode::UnsupportedIndex(format!(
                "{} index column must be unique, but column {} is duplicate",
                spec.label, column.name
            )));
        }
    }
    Ok(Vec::from_iter(column_set))
}

fn parse_number<T: std::str::FromStr>(value: &str) -> Result<T> {
    value.parse::<T>().map_err(|_| {
        ErrorCode::IndexOptionInvalid(format!("value `{value}` is not a legal number"))
    })
}

fn validate_ngram_options(
    index_options: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let mut options = BTreeMap::new();
    for (opt, val) in index_options {
        let (key, value) = (opt.to_lowercase(), val.to_lowercase());
        match key.as_str() {
            NGRAM_INDEX_OPT_GRAM_SIZE => {
                if parse_number::<usize>(&value)? == 0 {
                    return Err(ErrorCode::IndexOptionInvalid("`gram_size` cannot be 0"));
                }
                options.insert(key, value);
            }
            NGRAM_INDEX_OPT_BLOOM_SIZE => {
                let num = parse_number::<u64>(&value)?;
                if num == 0 {
                    return Err(ErrorCode::IndexOptionInvalid("`bloom_size` cannot be 0"));
                }
                if num < MINIMUM_BLOOM_SIZE {
                    return Err(ErrorCode::IndexOptionInvalid(format!(
                        "bloom_size: `{num}` is too small (bloom_size is minimum: {MINIMUM_BLOOM_SIZE})"
                    )));
                }
                if num > MAXIMUM_BLOOM_SIZE {
                    return Err(ErrorCode::IndexOptionInvalid(format!(
                        "bloom_size: `{num}` is too large (bloom_size is maximum: {MAXIMUM_BLOOM_SIZE})"
                    )));
                }
                options.insert(key, value);
            }
            NGRAM_INDEX_OPT_FALSE_POSITIVE_RATE => {
                let num = parse_number::<f64>(&value)?;
                if !(num.is_finite() && num > 0.0 && num < 1.0) {
                    return Err(ErrorCode::IndexOptionInvalid(
                        "`false_positive_rate` must be finite and between 0 and 1",
                    ));
                }
                options.insert(key, value);
            }
            NGRAM_INDEX_OPT_HASH_ALGORITHM => {
                if !matches!(value.as_str(), "city64_v0" | "rolling_v1") {
                    return Err(ErrorCode::IndexOptionInvalid(format!(
                        "invalid NGRAM hash algorithm `{value}`, must be one of: city64_v0, rolling_v1"
                    )));
                }
                options.insert(key, value);
            }
            _ => {
                return Err(ErrorCode::IndexOptionInvalid(format!(
                    "index option `{key}` is invalid key for create ngram index statement"
                )));
            }
        }
    }
    Ok(options)
}

fn validate_inverted_options(
    index_options: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let mut options = BTreeMap::new();
    for (opt, val) in index_options {
        let (key, value) = (opt.to_lowercase(), val.to_lowercase());
        match key.as_str() {
            INVERTED_INDEX_OPT_TOKENIZER => {
                if !matches!(
                    value.as_str(),
                    "english" | "chinese" | "japanese" | "whitespace"
                ) {
                    return Err(ErrorCode::IndexOptionInvalid(format!(
                        "value `{value}` is invalid index tokenizer"
                    )));
                }
                options.insert(key, value);
            }
            INVERTED_INDEX_OPT_FILTERS => {
                let mut filters = Vec::new();
                for raw_filter in value.split(',') {
                    let filter = raw_filter.trim();
                    if !matches!(
                        filter,
                        "english_stop"
                            | "english_stemmer"
                            | "chinese_stop"
                            | "japanese_stop"
                            | "japanese_stemmer"
                    ) {
                        return Err(ErrorCode::IndexOptionInvalid(format!(
                            "value `{filter}` is invalid index filters"
                        )));
                    }
                    filters.push(filter);
                }
                options.insert(key, filters.join(","));
            }
            INVERTED_INDEX_OPT_INDEX_RECORD => {
                if !matches!(value.as_str(), "basic" | "freq" | "position") {
                    return Err(ErrorCode::IndexOptionInvalid(format!(
                        "value `{value}` is invalid index record option"
                    )));
                }
                options.insert(key, format!("\"{value}\""));
            }
            INVERTED_INDEX_OPT_MODE => {
                if !matches!(value.as_str(), "normal" | "decompose") {
                    return Err(ErrorCode::IndexOptionInvalid(format!(
                        "value `{value}` is invalid index mode option, must be one of: normal, decompose"
                    )));
                }
                options.insert(key, value);
            }
            INVERTED_INDEX_OPT_USER_DICTIONARY => {
                let location = val.trim();
                if !location.starts_with('@') {
                    return Err(ErrorCode::IndexOptionInvalid(format!(
                        "value `{val}` is invalid for index option `{key}`, expected a stage file location like '@stage/path/dict.csv'"
                    )));
                }
                options.insert(key, location.to_string());
            }
            _ if is_internal_table_index_option(&key) => {
                return Err(ErrorCode::IndexOptionInvalid(format!(
                    "index option `{key}` is reserved and cannot be set"
                )));
            }
            _ => {
                return Err(ErrorCode::IndexOptionInvalid(format!(
                    "index option `{key}` is invalid key for create inverted index statement"
                )));
            }
        }
    }
    if options
        .get(INVERTED_INDEX_OPT_TOKENIZER)
        .map(String::as_str)
        != Some("japanese")
    {
        for japanese_only in [INVERTED_INDEX_OPT_USER_DICTIONARY, INVERTED_INDEX_OPT_MODE] {
            if options.contains_key(japanese_only) {
                return Err(ErrorCode::IndexOptionInvalid(format!(
                    "index option `{japanese_only}` requires tokenizer = 'japanese'"
                )));
            }
        }
    }
    Ok(options)
}

fn validate_bloom_options(
    index_options: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let mut options = BTreeMap::new();
    for (opt, val) in index_options {
        let (key, value) = (opt.to_lowercase(), val.to_lowercase());
        match key.as_str() {
            "filter_type" => {
                if !matches!(value.as_str(), "xor8" | "binary_fuse32") {
                    return Err(ErrorCode::IndexOptionInvalid(format!(
                        "value `{value}` is invalid bloom index filter type, must be one of: xor8, binary_fuse32"
                    )));
                }
                options.insert(key, value);
            }
            _ => {
                return Err(ErrorCode::IndexOptionInvalid(format!(
                    "index option `{key}` is invalid key for create bloom index statement"
                )));
            }
        }
    }
    Ok(options)
}

fn validate_vector_options(
    index_options: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let mut options = BTreeMap::new();
    for (opt, val) in index_options {
        let (key, value) = (opt.to_lowercase(), val.to_lowercase());
        match key.as_str() {
            VECTOR_INDEX_OPT_M => {
                if parse_number::<usize>(&value)? == 0 {
                    return Err(ErrorCode::IndexOptionInvalid("`m` cannot be 0"));
                }
                options.insert(key, value);
            }
            VECTOR_INDEX_OPT_EF_CONSTRUCT => {
                if parse_number::<usize>(&value)? < 4 {
                    return Err(ErrorCode::IndexOptionInvalid(
                        "`ef_construct` cannot less than 4",
                    ));
                }
                options.insert(key, value);
            }
            VECTOR_INDEX_OPT_DISTANCE => {
                let mut distances = BTreeSet::new();
                for raw_distance in value.split(',') {
                    let distance = raw_distance.trim();
                    if !matches!(distance, "cosine" | "l1" | "l2") {
                        return Err(ErrorCode::IndexOptionInvalid(format!(
                            "value `{distance}` is invalid index distance type"
                        )));
                    }
                    distances.insert(distance);
                }
                options.insert(key, distances.into_iter().join(","));
            }
            VECTOR_INDEX_OPT_REFINE => {
                if parse_vector_index_refine(&value).is_none() {
                    return Err(ErrorCode::IndexOptionInvalid(
                        "`refine` must be `true` or `false`",
                    ));
                }
                options.insert(key, value);
            }
            _ => {
                return Err(ErrorCode::IndexOptionInvalid(format!(
                    "index option `{key}` is invalid key for create vector index statement"
                )));
            }
        }
    }
    if !options.contains_key(VECTOR_INDEX_OPT_DISTANCE) {
        return Err(ErrorCode::IndexOptionInvalid(
            "must specify `distance` option, valid values are: `cosine`, `l1` and `l2`",
        ));
    }
    Ok(options)
}

/// Validate persisted table-index definitions against a projected schema using the same rules as
/// CREATE INDEX.
pub fn validate_table_indexes_by_schema(
    indexes: &BTreeMap<String, TableIndex>,
    schema: TableSchemaRef,
) -> Result<()> {
    for index in indexes.values() {
        let columns = index
            .column_ids
            .iter()
            .map(|column_id| {
                schema
                    .field_of_column_id(*column_id)
                    .map(|field| Identifier::from_name(None, field.name()))
                    .map_err(|_| {
                        ErrorCode::UnsupportedIndex(format!(
                            "Index '{}' references column ID {} that does not exist in the target schema",
                            index.name, column_id
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;

        let ast_type = match index.index_type {
            TableIndexType::Inverted => AstTableIndexType::Inverted,
            TableIndexType::Ngram => AstTableIndexType::Ngram,
            TableIndexType::Vector => AstTableIndexType::Vector,
            TableIndexType::Spatial => AstTableIndexType::Spatial,
            TableIndexType::Bloom => AstTableIndexType::Bloom,
        };

        let mut cleaned_opts;
        let opts_ref = if ast_type == AstTableIndexType::Inverted {
            cleaned_opts = index
                .options
                .iter()
                .filter(|(k, _)| !is_internal_table_index_option(k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<BTreeMap<_, _>>();
            if let Some(value) = cleaned_opts.get_mut(INVERTED_INDEX_OPT_INDEX_RECORD)
                && let Ok(decoded) = serde_json::from_str::<String>(value)
            {
                *value = decoded;
            }
            &cleaned_opts
        } else {
            &index.options
        };

        validate_index_definition(&schema, ast_type, &columns, opts_ref).map_err(|err| {
            ErrorCode::UnsupportedIndex(format!(
                "Index '{}' is incompatible with the target schema: {}",
                index.name,
                err.message()
            ))
        })?;
    }
    Ok(())
}
