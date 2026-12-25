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

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::fmt::Display;
use std::hash::DefaultHasher;
use std::hash::Hasher;
use std::ops::ControlFlow;
use std::str::FromStr;
use std::sync::Arc;

use bytes::Bytes;
use databend_common_ast::Span;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnId;
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataBlock;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::ExprVisitor;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::LikePattern;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::Value;
use databend_common_expression::conversion::classify_conversion;
use databend_common_expression::converts::datavalues::scalar_to_datavalue;
use databend_common_expression::expr::*;
use databend_common_expression::generate_like_pattern;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::Buffer;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DateType;
use databend_common_expression::types::MapType;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::Number;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::types::ValueType;
use databend_common_expression::types::boolean::BooleanDomain;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::visit_expr;
use databend_common_expression::with_integer_mapped_type;
use databend_common_expression::with_number_mapped_type;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_common_functions::scalars::CityHasher64;
use databend_common_functions::scalars::DFHash;
use databend_storages_common_table_meta::meta::SingleColumnMeta;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::Versioned;
use jsonb::RawJsonb;
use parquet::file::metadata::ParquetMetaData;
use serde::Deserialize;
use serde::Serialize;

use super::index_common::index_columns_from_parquet_meta;
use crate::Index;
use crate::eliminate_cast::cast_const;
use crate::filters::BinaryFuse32Builder;
use crate::filters::BlockBloomFilterIndexVersion;
use crate::filters::BlockFilter;
use crate::filters::BloomBuilder;
use crate::filters::Filter;
use crate::filters::FilterBuilder;
use crate::filters::FilterImpl;
use crate::filters::FilterImplBuilder;
use crate::filters::V2BloomBlock;
use crate::filters::Xor8Builder;
use crate::filters::Xor8Filter;
use crate::statistics_to_domain;

const NGRAM_HASH_SEED: u64 = 1575457558;
const LARGE_STRING_BYTES_THRESHOLD: usize = 256;

const ROLLING_HASH_BASE: u64 = 0x9e3779b185ebca87;
const ROLLING_HASH_MIX1: u64 = 0xbf58476d1ce4e5b9;
const ROLLING_HASH_MIX2: u64 = 0x94d049bb133111eb;

#[inline]
fn wrapping_pow(mut base: u64, mut exponent: usize) -> u64 {
    let mut result = 1_u64;
    while exponent > 0 {
        if exponent & 1 == 1 {
            result = result.wrapping_mul(base);
        }
        base = base.wrapping_mul(base);
        exponent >>= 1;
    }
    result
}

#[inline(always)]
fn avalanche_rolling_hash(mut hash: u64) -> u64 {
    hash ^= hash >> 30;
    hash = hash.wrapping_mul(ROLLING_HASH_MIX1);
    hash ^= hash >> 27;
    hash = hash.wrapping_mul(ROLLING_HASH_MIX2);
    hash ^ (hash >> 31)
}

#[inline(always)]
fn finalize_rolling_hash(hash: u64, gram_size: usize) -> u64 {
    avalanche_rolling_hash(
        hash ^ NGRAM_HASH_SEED ^ (gram_size as u64).wrapping_mul(0x9e3779b97f4a7c15),
    )
}

/// Default false-positive rate used when an ngram index does not specify one.
/// This uses four Bloom filter probes per ngram.
pub const DEFAULT_NGRAM_FALSE_POSITIVE_RATE: f64 = 0.1;

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum NgramHashAlgorithm {
    #[default]
    City64V0,
    RollingV1,
}

impl NgramHashAlgorithm {
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "city64_v0" => Ok(Self::City64V0),
            "rolling_v1" => Ok(Self::RollingV1),
            _ => Err(ErrorCode::IndexOptionInvalid(format!(
                "invalid NGRAM hash algorithm `{value}`, must be one of: city64_v0, rolling_v1"
            ))),
        }
    }

    fn field_suffix(self) -> &'static str {
        match self {
            Self::City64V0 => "",
            Self::RollingV1 => "_rolling_v1",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum BloomIndexType {
    #[default]
    Xor8,
    BinaryFuse32,
}

impl Display for BloomIndexType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            BloomIndexType::Xor8 => "xor8",
            BloomIndexType::BinaryFuse32 => "binary_fuse32",
        })
    }
}

impl FromStr for BloomIndexType {
    type Err = ErrorCode;

    fn from_str(s: &str) -> Result<Self> {
        match s.to_lowercase().as_str() {
            "xor8" => Ok(Self::Xor8),
            "binary_fuse32" => Ok(Self::BinaryFuse32),
            _ => Err(ErrorCode::TableOptionInvalid(format!(
                "invalid bloom_index_type '{s}', must be one of: xor8, binary_fuse32"
            ))),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct BloomIndexMeta {
    pub columns: Vec<(String, SingleColumnMeta)>,
}

impl TryFrom<&BloomIndexMeta> for Vec<u8> {
    type Error = ErrorCode;
    fn try_from(value: &BloomIndexMeta) -> std::result::Result<Self, Self::Error> {
        bincode::serde::encode_to_vec(value, bincode::config::standard()).map_err(|e| {
            ErrorCode::StorageOther(format!("failed to encode bloom index meta {:?}", e))
        })
    }
}

impl TryFrom<Bytes> for BloomIndexMeta {
    type Error = ErrorCode;

    fn try_from(value: Bytes) -> std::result::Result<Self, Self::Error> {
        bincode::serde::decode_from_slice(value.as_ref(), bincode::config::standard())
            .map(|(v, len)| {
                // TODO return error?
                assert_eq!(len, value.len());
                v
            })
            .map_err(|e| {
                ErrorCode::StorageOther(format!("failed to decode bloom index meta {:?}", e))
            })
    }
}

impl TryFrom<ParquetMetaData> for BloomIndexMeta {
    type Error = ErrorCode;

    fn try_from(meta: ParquetMetaData) -> std::result::Result<Self, Self::Error> {
        Ok(Self {
            columns: index_columns_from_parquet_meta(&meta),
        })
    }
}

/// BlockFilter represents multiple per-column filters(bloom filter or xor filter etc) for data block.
///
/// By default we create a filter per column for a parquet data file. For columns whose data_type
/// are not applicable for a filter, we skip the creation.
/// That is to say, it is legal to have a BlockFilter with zero columns.
///
/// For example, for the source data block as follows:
/// ```text
///         +---name--+--age--+
///         | "Alice" |  20   |
///         | "Bob"   |  30   |
///         +---------+-------+
/// ```
/// We will create table of filters as follows:
/// ```text
///         +---Bloom(name)--+--Bloom(age)--+
///         |  123456789abcd |  ac2345bcd   |
///         +----------------+--------------+
/// ```
pub struct BloomIndex {
    pub func_ctx: FunctionContext,

    /// The schema of the filter block.
    ///
    /// It is a sub set of the source table's schema.
    pub filter_schema: TableSchemaRef,

    pub version: u64,

    ///  filters.
    pub filters: Vec<Arc<FilterImpl>>,

    /// Approximate distinct count of columns generated by xor hash function.
    pub column_distinct_count: HashMap<ColumnId, usize>,
}

/// FilterExprEvalResult represents the evaluation result of an expression by a filter.
///
/// For example, expression of 'age = 12' should return false is the filter are sure
/// of the nonexistent of value '12' in column 'age'. Otherwise should return 'Uncertain'.
///
/// If the column is not applicable for a filter, like TypeID::struct, Uncertain is used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterEvalResult {
    MustFalse,
    Uncertain,
}

pub type NgramLikeScalarMap = HashMap<usize, HashMap<Scalar, Vec<u64>>>;

pub struct BloomIndexResult {
    pub bloom_fields: Vec<TableField>,
    pub bloom_scalars: Vec<(usize, Scalar, DataType)>,
    pub ngram_fields: Vec<TableField>,
    pub ngram_scalars: Vec<(usize, Scalar)>,
}

/// A lowercase Unicode ngram window bounded by `gram_size` characters.
struct UnicodeNgramWindow {
    char_widths: VecDeque<u8>,
    bytes: VecDeque<u8>,
}

impl UnicodeNgramWindow {
    fn new() -> Self {
        Self {
            char_widths: VecDeque::new(),
            bytes: VecDeque::new(),
        }
    }

    fn clear(&mut self) {
        self.char_widths.clear();
        self.bytes.clear();
    }

    fn push(&mut self, c: char, gram_size: usize) -> Option<&str> {
        if self.char_widths.len() == gram_size {
            let width = self.char_widths.pop_front().unwrap();
            for _ in 0..width {
                self.bytes.pop_front();
            }
        }

        let mut encoded = [0; 4];
        let encoded = c.encode_utf8(&mut encoded).as_bytes();
        self.char_widths.push_back(encoded.len() as u8);
        self.bytes.extend(encoded);

        if self.char_widths.len() < gram_size {
            return None;
        }

        let bytes = self.bytes.make_contiguous();
        // The window contains only complete UTF-8 encodings.
        Some(unsafe { std::str::from_utf8_unchecked(bytes) })
    }
}

impl BloomIndex {
    /// Load a filter directly from the source table's schema and the corresponding filter parquet file.
    #[fastrace::trace]
    pub fn from_filter_block(
        func_ctx: FunctionContext,
        filter_schema: TableSchemaRef,
        filters: Vec<Arc<FilterImpl>>,
        version: u64,
    ) -> Result<Self> {
        Ok(Self {
            version,
            func_ctx,
            filter_schema,
            filters,
            column_distinct_count: HashMap::new(),
        })
    }

    pub fn serialize_to_data_block(&self) -> Result<DataBlock> {
        let filter_columns = self
            .filters
            .iter()
            .map(|filter| {
                let bs = filter.to_bytes()?;
                Ok(BlockEntry::new_const_column_arg::<BinaryType>(bs, 1))
            })
            .collect::<Result<_>>()?;
        Ok(DataBlock::new(filter_columns, 1))
    }

    /// Apply the predicate expression, return the result.
    /// If we are sure of skipping the scan, return false, e.g. the expression must be false.
    /// This happens when the data doesn't show up in the filter.
    ///
    /// Otherwise return `Uncertain`.
    pub fn apply(
        &self,
        expr: Expr<String>,
        eq_scalar_map: &HashMap<Scalar, u64>,
        like_scalar_map: &NgramLikeScalarMap,
        ngram_args: &[NgramArgs],
        column_stats: &StatisticsOfColumns,
        data_schema: TableSchemaRef,
    ) -> Result<FilterEvalResult> {
        Self::apply_all(
            std::slice::from_ref(self),
            expr,
            eq_scalar_map,
            like_scalar_map,
            ngram_args,
            column_stats,
            data_schema,
        )
    }

    /// Applies the predicate expression to the filters of several indexes of one block, as if
    /// they were one index.
    ///
    /// A block split into column groups has one index file per group, and the files may have
    /// different versions. Consulting the filters of all files in one pass proves
    /// `a = 1 OR b = 2` false even when the filters of `a` and `b` are in different files.
    /// The caller loads from each file only the filters of the columns its group serves, so a
    /// filter that describes values a later group rewrote is never consulted.
    #[fastrace::trace]
    pub fn apply_all(
        indexes: &[BloomIndex],
        expr: Expr<String>,
        eq_scalar_map: &HashMap<Scalar, u64>,
        like_scalar_map: &NgramLikeScalarMap,
        ngram_args: &[NgramArgs],
        column_stats: &StatisticsOfColumns,
        data_schema: TableSchemaRef,
    ) -> Result<FilterEvalResult> {
        let Some(first) = indexes.first() else {
            return Ok(FilterEvalResult::Uncertain);
        };
        let (expr, domains) = Self::rewrite_expr_all(
            indexes,
            &first.func_ctx,
            expr,
            eq_scalar_map,
            like_scalar_map,
            ngram_args,
            column_stats,
            data_schema,
        )?;
        match ConstantFolder::fold_with_domain(
            Cow::Owned(expr),
            &domains,
            &first.func_ctx,
            &BUILTIN_FUNCTIONS,
        )
        .0
        .as_ref()
        {
            Expr::Constant(Constant {
                scalar: Scalar::Boolean(false),
                ..
            }) => Ok(FilterEvalResult::MustFalse),
            _ => Ok(FilterEvalResult::Uncertain),
        }
    }

    pub fn rewrite_expr(
        &self,
        expr: Expr<String>,
        eq_scalar_map: &HashMap<Scalar, u64>,
        like_scalar_map: &NgramLikeScalarMap,
        ngram_args: &[NgramArgs],
        column_stats: &StatisticsOfColumns,
        data_schema: TableSchemaRef,
    ) -> Result<(Expr<String>, HashMap<String, Domain>)> {
        Self::rewrite_expr_all(
            std::slice::from_ref(self),
            &self.func_ctx,
            expr,
            eq_scalar_map,
            like_scalar_map,
            ngram_args,
            column_stats,
            data_schema,
        )
    }

    fn rewrite_expr_all(
        indexes: &[BloomIndex],
        func_ctx: &FunctionContext,
        expr: Expr<String>,
        eq_scalar_map: &HashMap<Scalar, u64>,
        like_scalar_map: &NgramLikeScalarMap,
        ngram_args: &[NgramArgs],
        column_stats: &StatisticsOfColumns,
        data_schema: TableSchemaRef,
    ) -> Result<(Expr<String>, HashMap<String, Domain>)> {
        let mut domains = expr
            .column_refs()
            .into_iter()
            .map(|(id, ty)| {
                match ty.remove_nullable() {
                    DataType::Binary
                    | DataType::String
                    | DataType::Number(_)
                    | DataType::Decimal(_)
                    | DataType::Timestamp
                    | DataType::Date => (),
                    _ => {
                        let domain = Domain::full(&ty);
                        return (id, domain);
                    }
                };
                let domain = data_schema
                    .column_id_of(&id)
                    .ok()
                    .and_then(|col_id| {
                        // The row count is not at hand here. Blocks whose column
                        // holds no value are left to range pruning, which runs first.
                        column_stats
                            .get(&col_id)
                            .map(|stat| statistics_to_domain(vec![stat], &ty, None))
                    })
                    .unwrap_or_else(|| Domain::full(&ty));
                (id, domain)
            })
            .collect::<HashMap<_, _>>();

        let visitor = RewriteVisitor {
            new_col_id: 1,
            indexes,
            func_ctx,
            data_schema,
            eq_scalar_map,
            like_scalar_map,
            ngram_args,
            column_stats,
            domains: &mut domains,
        };
        let expr = visit_expr(&expr, &mut Visitor(visitor))?.unwrap_or(expr);
        Ok((expr, domains))
    }

    /// calculate digest for column
    pub fn calculate_column_digest(
        func_ctx: &FunctionContext,
        column: &Column,
        data_type: &DataType,
        target_type: &DataType,
    ) -> Result<Column> {
        let (value, _) = local_fn!("siphash").eval(
            [(Value::Column(column.clone()), data_type.clone())],
            func_ctx,
            column.len(),
        )?;
        let column = value.convert_to_full_column(target_type, column.len());
        Ok(column)
    }

    pub fn calculate_digest_by_type(data_type: &DataType, column: &Column) -> Result<Vec<u64>> {
        let inner_type = data_type.remove_nullable();
        with_number_mapped_type!(|NUM_TYPE| match inner_type {
            DataType::Number(NumberDataType::NUM_TYPE) => {
                Self::calculate_nullable_column_digests::<NumberType<NUM_TYPE>>(column)
            }
            DataType::String => {
                Self::calculate_nullable_column_digests::<StringType>(column)
            }
            DataType::Date => {
                Self::calculate_nullable_column_digests::<DateType>(column)
            }
            DataType::Timestamp => {
                Self::calculate_nullable_column_digests::<TimestampType>(column)
            }
            _ => Err(ErrorCode::Internal(format!(
                "Unsupported data type: {:?}",
                data_type
            ))),
        })
    }

    #[inline(always)]
    fn hash_one<T: DFHash>(v: &T) -> u64 {
        let mut hasher = DefaultHasher::default();
        DFHash::hash(v, &mut hasher);
        hasher.finish()
    }

    fn is_float_nan(target: &Scalar) -> bool {
        match target {
            Scalar::Number(NumberScalar::Float32(value)) => value.is_nan(),
            Scalar::Number(NumberScalar::Float64(value)) => value.is_nan(),
            _ => false,
        }
    }

    /// Probe set for a zero-class float target on V3/V4 filters.
    ///
    /// Writers hash the canonical class representative (`+0.0`), but indexes
    /// written before canonicalization hold the digest of the raw IEEE bits,
    /// which for `-0.0` differs. Probing the raw digests of both signs keeps
    /// those indexes sound. The raw-bit digest is only ever used for reading
    /// persisted filters, never for building them.
    fn zero_class_raw_digests(target: &Scalar) -> Option<[u64; 2]> {
        match target {
            Scalar::Number(NumberScalar::Float32(value)) if value.0 == 0.0 => Some([
                Self::raw_bits_digest(&0.0_f32.to_bits()),
                Self::raw_bits_digest(&(-0.0_f32).to_bits()),
            ]),
            Scalar::Number(NumberScalar::Float64(value)) if value.0 == 0.0 => Some([
                Self::raw_bits_digest(&0.0_f64.to_bits()),
                Self::raw_bits_digest(&(-0.0_f64).to_bits()),
            ]),
            _ => None,
        }
    }

    /// Digest of a float's raw IEEE-754 bit pattern, as persisted by writers
    /// before float keys were canonicalized.
    pub fn raw_bits_digest<T: DFHash>(bits: &T) -> u64 {
        Self::hash_one(bits)
    }

    fn calculate_nullable_column_digests<T: ValueType>(column: &Column) -> Result<Vec<u64>>
    where for<'a> T::ScalarRef<'a>: DFHash {
        let (column, validity) = if let Column::Nullable(deref!(inner)) = column {
            let validity = if inner.validity().null_count() == 0 {
                None
            } else {
                Some(inner.validity())
            };
            (inner.column(), validity)
        } else {
            (column, None)
        };

        let capacity = validity.map_or(column.len(), |v| v.true_count());
        let mut result = Vec::with_capacity(capacity);
        let column = T::try_downcast_column(column).unwrap();
        if let Some(validity) = validity {
            let column_iter = T::iter_column(&column);
            let value_iter = column_iter
                .zip(validity.iter())
                .filter(|(_, v)| *v)
                .map(|(v, _)| v);
            for value in value_iter {
                result.push(Self::hash_one(&value));
            }
        } else {
            for value in T::iter_column(&column) {
                result.push(Self::hash_one(&value));
            }
        }
        Ok(result)
    }

    /// calculate digest for column that may have null values
    ///
    /// returns (column, validity) where column is the digest of the column
    /// and validity is the optional bitmap of the null values
    pub fn calculate_nullable_column_digest(
        func_ctx: &FunctionContext,
        column: &Column,
        data_type: &DataType,
    ) -> Result<(Buffer<u64>, Option<Bitmap>)> {
        Ok(if data_type.is_nullable() {
            let col = Self::calculate_column_digest(
                func_ctx,
                column,
                data_type,
                &DataType::Nullable(Box::new(DataType::Number(NumberDataType::UInt64))),
            )?;
            let nullable_column = NullableType::<UInt64Type>::try_downcast_column(&col).unwrap();
            let (column, validity) = nullable_column.destructure();
            (column, Some(validity))
        } else {
            let col = Self::calculate_column_digest(
                func_ctx,
                column,
                data_type,
                &DataType::Number(NumberDataType::UInt64),
            )?;
            let column = UInt64Type::try_downcast_column(&col).unwrap();
            (column, None)
        })
    }

    /// Visits all ngrams while keeping row extraction and iteration inside one tight loop.
    pub fn calculate_ngram_nullable_column<F>(arg: Value<AnyType>, gram_size: usize, mut visit: F)
    where F: FnMut(&str) {
        let mut lowercase_ascii = String::new();
        let mut unicode_window = UnicodeNgramWindow::new();

        for row_index in 0..arg.len() {
            let Some(scalar) = arg.index(row_index) else {
                continue;
            };
            let Some(text) = scalar.as_string() else {
                continue;
            };

            if text.is_ascii() {
                let bytes = if text.as_bytes().iter().any(u8::is_ascii_uppercase) {
                    lowercase_ascii.clear();
                    lowercase_ascii.extend(text.chars().map(|c| c.to_ascii_lowercase()));
                    lowercase_ascii.as_bytes()
                } else {
                    text.as_bytes()
                };

                for ngram in bytes.windows(gram_size) {
                    // The source and lowercase buffer contain only ASCII bytes.
                    visit(unsafe { std::str::from_utf8_unchecked(ngram) });
                }
                continue;
            }

            unicode_window.clear();
            for c in text.chars().flat_map(char::to_lowercase) {
                if let Some(ngram) = unicode_window.push(c, gram_size) {
                    visit(ngram);
                }
            }
        }
    }

    pub fn ngram_hash(s: &str) -> u64 {
        let mut hasher = CityHasher64::with_seed(NGRAM_HASH_SEED);
        DFHash::hash(s, &mut hasher);
        hasher.finish()
    }

    fn calculate_ngram_rolling_column<F>(arg: Value<AnyType>, gram_size: usize, mut visit: F)
    where F: FnMut(u64) {
        debug_assert!(gram_size > 0);

        let highest_power = wrapping_pow(ROLLING_HASH_BASE, gram_size - 1);
        let mut ring = Vec::new();

        for row_index in 0..arg.len() {
            let Some(scalar) = arg.index(row_index) else {
                continue;
            };
            let Some(text) = scalar.as_string() else {
                continue;
            };

            ring.clear();
            let mut hash = 0_u64;
            let mut cursor = 0_usize;
            let mut count = 0_usize;
            let mut push = |symbol: u64| {
                let symbol = symbol + 1;
                if count < gram_size {
                    ring.push(symbol);
                    hash = hash.wrapping_mul(ROLLING_HASH_BASE).wrapping_add(symbol);
                    count += 1;
                    if count == gram_size {
                        visit(finalize_rolling_hash(hash, gram_size));
                    }
                    return;
                }

                let outgoing = ring[cursor];
                ring[cursor] = symbol;
                cursor += 1;
                if cursor == gram_size {
                    cursor = 0;
                }
                hash = hash
                    .wrapping_sub(outgoing.wrapping_mul(highest_power))
                    .wrapping_mul(ROLLING_HASH_BASE)
                    .wrapping_add(symbol);
                visit(finalize_rolling_hash(hash, gram_size));
            };

            if text.is_ascii() {
                for byte in text.bytes() {
                    push(byte.to_ascii_lowercase() as u64);
                }
            } else {
                for c in text.chars().flat_map(char::to_lowercase) {
                    push(c as u64);
                }
            }
        }
    }

    pub fn calculate_ngram_digests<F>(
        arg: Value<AnyType>,
        gram_size: usize,
        hash_algorithm: NgramHashAlgorithm,
        mut visit: F,
    ) where
        F: FnMut(u64),
    {
        match hash_algorithm {
            NgramHashAlgorithm::City64V0 => {
                Self::calculate_ngram_nullable_column(arg, gram_size, |ngram| {
                    visit(Self::ngram_hash(ngram))
                });
            }
            NgramHashAlgorithm::RollingV1 => {
                Self::calculate_ngram_rolling_column(arg, gram_size, visit);
            }
        }
    }

    /// calculate digest for constant scalar
    pub fn calculate_scalar_digest(
        func_ctx: &FunctionContext,
        scalar: &Scalar,
        data_type: &DataType,
    ) -> Result<u64> {
        let (value, _) = local_fn!("siphash").eval(
            [(Value::Scalar(scalar.clone()), data_type.clone())],
            func_ctx,
            1,
        )?;
        let number_scalar = value.into_scalar().unwrap().into_number().unwrap();
        let digest = u64::try_downcast_scalar(&number_scalar).unwrap();
        Ok(digest)
    }

    /// Find all columns that can be use for index in the expression.
    pub fn filter_index_field(
        func_ctx: &FunctionContext,
        expr: &Expr<String>,
        bloom_fields: Vec<TableField>,
        ngram_fields: Vec<TableField>,
    ) -> Result<BloomIndexResult> {
        let mut visitor = Visitor(ShortListVisitor {
            func_ctx,
            bloom_fields,
            ngram_fields,
            bloom_founds: Vec::new(),
            ngram_founds: Vec::new(),
            bloom_scalars: Vec::new(),
            ngram_scalars: Vec::new(),
        });
        visit_expr(expr, &mut visitor)?;
        let Visitor(ShortListVisitor {
            bloom_founds,
            ngram_founds,
            bloom_scalars,
            ngram_scalars,
            ..
        }) = visitor;
        Ok(BloomIndexResult {
            bloom_fields: bloom_founds,
            bloom_scalars,
            ngram_fields: ngram_founds,
            ngram_scalars,
        })
    }

    /// For every applicable column, we will create a filter.
    /// The filter will be stored with field name 'Bloom(column_name)'
    pub fn build_filter_bloom_name(version: u64, field: &TableField) -> Result<String> {
        let index_version = BlockBloomFilterIndexVersion::try_from(version)?;
        match index_version {
            BlockBloomFilterIndexVersion::V2(_) | BlockBloomFilterIndexVersion::V3(_) => {
                Ok(format!("Bloom({})", field.name()))
            }
            BlockBloomFilterIndexVersion::V4(_) => Ok(format!("Bloom({})", field.column_id())),
        }
    }

    pub fn build_filter_ngram_name(
        column_id: ColumnId,
        gram_size: usize,
        bloom_size: u64,
        hash_algorithm: NgramHashAlgorithm,
    ) -> String {
        format!(
            "Ngram({column_id})_{gram_size}_{bloom_size}{}",
            hash_algorithm.field_suffix()
        )
    }

    fn find(
        &self,
        table_field: &TableField,
        target: &Scalar,
        ty: &DataType,
        eq_scalar_map: &HashMap<Scalar, u64>,
        like_scalar_map: &NgramLikeScalarMap,
        ngram_args: &[NgramArgs],
        is_like: bool,
    ) -> Result<FilterEvalResult> {
        let mut ngram_arg_index = None;
        let filter_column = if is_like {
            let Some((index, ngram_arg)) = ngram_args
                .iter()
                .enumerate()
                .find(|(_, arg)| &arg.field == table_field)
            else {
                // The column doesn't have a Ngram Arg.
                return Ok(FilterEvalResult::Uncertain);
            };
            ngram_arg_index = Some(index);
            BloomIndex::build_filter_ngram_name(
                table_field.column_id(),
                ngram_arg.gram_size,
                ngram_arg.bloom_size,
                ngram_arg.hash_algorithm,
            )
        } else {
            BloomIndex::build_filter_bloom_name(self.version, table_field)?
        };

        if !self.filter_schema.has_field(&filter_column)
            || !Xor8Filter::supported_type(ty)
            || target.is_null()
        {
            // The column doesn't have a filter.
            return Ok(FilterEvalResult::Uncertain);
        }
        if Self::is_float_nan(target) {
            // Indexes written before float keys were canonicalized hold the
            // digest of whatever NaN payload the row carried, so no finite
            // probe set covers them. Leave NaN pruning to range statistics.
            return Ok(FilterEvalResult::Uncertain);
        }

        let idx = self.filter_schema.index_of(&filter_column)?;
        let filter = &self.filters[idx];

        let contains = if self.version == V2BloomBlock::VERSION {
            let mut data_value = scalar_to_datavalue(target);
            if filter.contains(&data_value) {
                true
            } else if let Some(value) = data_value.as_float64_mut()
                && *value == 0.0
            {
                // V2 hashed the original Float64 bits for both float types, so
                // probe the other sign of zero as well.
                *value = -*value;
                filter.contains(&data_value)
            } else {
                false
            }
        } else if is_like {
            ngram_arg_index
                .and_then(|index| like_scalar_map.get(&index))
                .and_then(|digests| digests.get(target))
                .is_none_or(|digests| digests.iter().all(|digest| filter.contains_digest(*digest)))
        } else {
            eq_scalar_map.get(target).is_none_or(|digest| {
                match Self::zero_class_raw_digests(target) {
                    Some(digests) => {
                        // The canonical digest is the raw `+0.0` digest.
                        debug_assert!(digests.contains(digest));
                        digests.iter().any(|digest| filter.contains_digest(*digest))
                    }
                    None => filter.contains_digest(*digest),
                }
            })
        };

        if contains {
            Ok(FilterEvalResult::Uncertain)
        } else {
            Ok(FilterEvalResult::MustFalse)
        }
    }

    pub fn supported_type(data_type: &TableDataType) -> bool {
        let data_type = DataType::from(data_type);
        Xor8Filter::supported_type(&data_type)
    }
}

pub struct BloomIndexBuilder {
    func_ctx: FunctionContext,
    bloom_columns: Vec<ColumnFilterBuilder>,
    ngram_columns: Vec<ColumnFilterBuilder>,
}

struct BytesThreshold {
    threshold: usize,
    total_bytes: usize,
    values: usize,
}

impl BytesThreshold {
    fn new(threshold: usize) -> Self {
        Self {
            threshold,
            total_bytes: 0,
            values: 0,
        }
    }

    fn update(&mut self, column: &Column) {
        let (column, values) = match column {
            Column::Nullable(inner) => (inner.column(), inner.validity().true_count()),
            column => (column, column.len()),
        };
        if let Column::String(column) = column {
            self.total_bytes += column.total_bytes_len();
            self.values += values;
        }
    }

    fn exceeded(&self) -> bool {
        self.total_bytes / self.values.max(1) > self.threshold
    }
}

struct ColumnFilterBuilder {
    index: FieldIndex,
    field: TableField,
    gram_size: usize,
    bloom_size: u64,
    hash_algorithm: NgramHashAlgorithm,
    builder: FilterImplBuilder,
    threshold: BytesThreshold,
}

#[derive(Clone, Debug)]
pub struct NgramArgs {
    index: FieldIndex,
    field: TableField,
    gram_size: usize,
    bloom_size: u64,
    false_positive_rate: f64,
    hash_algorithm: NgramHashAlgorithm,
}

impl NgramArgs {
    pub fn new(
        index: FieldIndex,
        field: TableField,
        gram_size: usize,
        bloom_size: u64,
        false_positive_rate: f64,
        hash_algorithm: NgramHashAlgorithm,
    ) -> Self {
        Self {
            index,
            field,
            gram_size,
            bloom_size,
            false_positive_rate,
            hash_algorithm,
        }
    }

    pub fn field(&self) -> &TableField {
        &self.field
    }

    pub fn column_id(&self) -> ColumnId {
        self.field.column_id
    }

    pub fn gram_size(&self) -> usize {
        self.gram_size
    }

    pub fn bloom_size(&self) -> u64 {
        self.bloom_size
    }

    pub fn false_positive_rate(&self) -> f64 {
        self.false_positive_rate
    }

    pub fn hash_algorithm(&self) -> NgramHashAlgorithm {
        self.hash_algorithm
    }
}

impl BloomIndexBuilder {
    pub fn create(
        func_ctx: FunctionContext,
        bloom_index_type: BloomIndexType,
        bloom_columns_map: BTreeMap<FieldIndex, TableField>,
        ngram_args: &[NgramArgs],
    ) -> Result<Self> {
        let mut bloom_columns = Vec::with_capacity(bloom_columns_map.len());
        let mut ngram_columns = Vec::with_capacity(ngram_args.len());
        for (&index, field) in bloom_columns_map.iter() {
            bloom_columns.push(ColumnFilterBuilder {
                index,
                field: field.clone(),
                gram_size: 0,
                bloom_size: 0,
                hash_algorithm: NgramHashAlgorithm::City64V0,
                builder: match bloom_index_type {
                    BloomIndexType::Xor8 => FilterImplBuilder::Xor(Xor8Builder::create()),
                    BloomIndexType::BinaryFuse32 => {
                        FilterImplBuilder::BinaryFuse32(BinaryFuse32Builder::create())
                    }
                },
                threshold: BytesThreshold::new(LARGE_STRING_BYTES_THRESHOLD),
            });
        }
        for arg in ngram_args.iter() {
            ngram_columns.push(ColumnFilterBuilder {
                index: arg.index,
                field: arg.field.clone(),
                gram_size: arg.gram_size,
                bloom_size: arg.bloom_size,
                hash_algorithm: arg.hash_algorithm,
                builder: FilterImplBuilder::Ngram(BloomBuilder::create(
                    arg.bloom_size,
                    arg.false_positive_rate,
                    NGRAM_HASH_SEED,
                )),
                threshold: BytesThreshold::new(LARGE_STRING_BYTES_THRESHOLD),
            });
        }

        Ok(Self {
            func_ctx,
            bloom_columns,
            ngram_columns,
        })
    }
}

impl BloomIndexBuilder {
    pub fn add_block(&mut self, block: &DataBlock) -> Result<()> {
        if block.is_empty() {
            return Err(ErrorCode::BadArguments("block is empty"));
        }
        if block.num_columns() == 0 {
            return Ok(());
        }

        let mut bloom_keys_to_remove = Vec::with_capacity(self.bloom_columns.len());

        for (index, index_column) in self.bloom_columns.iter_mut().enumerate() {
            let field_type = &block.data_type(index_column.index);
            if !BloomIndex::supported_type(index_column.field.data_type()) {
                bloom_keys_to_remove.push(index);
                continue;
            }

            let column = block
                .get_by_offset(index_column.index)
                .value()
                .convert_to_full_column(field_type, 1);

            let (column, data_type) = match field_type.remove_nullable() {
                DataType::Map(deref!(inner_ty)) => {
                    // Add bloom filter for the value of map type
                    let map_column = if field_type.is_nullable() {
                        let nullable_column =
                            NullableType::<MapType<AnyType, AnyType>>::try_downcast_column(&column)
                                .unwrap();
                        nullable_column.destructure().0
                    } else {
                        MapType::<AnyType, AnyType>::try_downcast_column(&column).unwrap()
                    };
                    let column = map_column.underlying_column().values;

                    let DataType::Tuple(kv_tys) = inner_ty else {
                        unreachable!();
                    };
                    let val_type = kv_tys[1].clone();
                    // Extract JSON value of string type to create bloom index,
                    // other types of JSON value will be ignored.
                    if val_type.remove_nullable() == DataType::Variant {
                        let mut builder = ColumnBuilder::with_capacity(
                            &DataType::Nullable(Box::new(DataType::String)),
                            column.len(),
                        );
                        for val in column.iter() {
                            if let ScalarRef::Variant(v) = val {
                                let raw_jsonb = RawJsonb::new(v);
                                if let Ok(Some(str_val)) = raw_jsonb.as_str() {
                                    builder.push(ScalarRef::String(&str_val));
                                    continue;
                                }
                            }
                            builder.push_default();
                        }
                        let str_column = builder.build();
                        if str_column.check_large_string() {
                            bloom_keys_to_remove.push(index);
                            continue;
                        }
                        let str_type = DataType::Nullable(Box::new(DataType::String));
                        (str_column, str_type)
                    } else {
                        if column.check_large_string() {
                            bloom_keys_to_remove.push(index);
                            continue;
                        }
                        (column, val_type)
                    }
                }
                _ => {
                    if column.check_large_string() {
                        bloom_keys_to_remove.push(index);
                        continue;
                    }
                    (column, field_type.clone())
                }
            };

            let digests = BloomIndex::calculate_digest_by_type(&data_type, &column)?;
            index_column.builder.add_owned_digests(digests);
        }
        for index_column in self.ngram_columns.iter_mut() {
            let field_type = &block.data_type(index_column.index);
            let column = block
                .get_by_offset(index_column.index)
                .value()
                .convert_to_full_column(field_type, 1);

            BloomIndex::calculate_ngram_digests(
                Value::Column(column),
                index_column.gram_size,
                index_column.hash_algorithm,
                |digest| index_column.builder.add_digest(digest),
            );
        }
        // reverse sorting.
        bloom_keys_to_remove.sort_by(|a, b| b.cmp(a));
        for k in bloom_keys_to_remove {
            self.bloom_columns.remove(k);
        }
        Ok(())
    }

    /// Add one fragment for an explicitly selected top-level physical-schema column.
    pub fn add_column(&mut self, field_index: FieldIndex, column: Column) -> Result<()> {
        let field_type = column.data_type();
        let mut bloom_keys_to_remove = Vec::new();
        for (index, index_column) in self.bloom_columns.iter_mut().enumerate() {
            if index_column.index != field_index {
                continue;
            }
            if !BloomIndex::supported_type(index_column.field.data_type()) {
                bloom_keys_to_remove.push(index);
                continue;
            }

            let (column, data_type) = match field_type.remove_nullable() {
                DataType::Map(deref!(inner_ty)) => {
                    let input = column.clone();
                    let map_column = if field_type.is_nullable() {
                        NullableType::<MapType<AnyType, AnyType>>::try_downcast_column(&input)
                            .unwrap()
                            .destructure()
                            .0
                    } else {
                        MapType::<AnyType, AnyType>::try_downcast_column(&input).unwrap()
                    };
                    let column = map_column.underlying_column().values;
                    let DataType::Tuple(kv_tys) = inner_ty else {
                        unreachable!();
                    };
                    let val_type = kv_tys[1].clone();
                    if val_type.remove_nullable() == DataType::Variant {
                        let mut builder = ColumnBuilder::with_capacity(
                            &DataType::Nullable(Box::new(DataType::String)),
                            column.len(),
                        );
                        for val in column.iter() {
                            if let ScalarRef::Variant(v) = val {
                                let raw_jsonb = RawJsonb::new(v);
                                if let Ok(Some(str_val)) = raw_jsonb.as_str() {
                                    builder.push(ScalarRef::String(&str_val));
                                    continue;
                                }
                            }
                            builder.push_default();
                        }
                        let column = builder.build();
                        (column, DataType::Nullable(Box::new(DataType::String)))
                    } else {
                        (column, val_type)
                    }
                }
                _ => (column.clone(), field_type.clone()),
            };
            index_column.threshold.update(&column);
            let digests = BloomIndex::calculate_digest_by_type(&data_type, &column)?;
            index_column.builder.add_owned_digests(digests);
        }
        bloom_keys_to_remove.sort_unstable_by(|a, b| b.cmp(a));
        for index in bloom_keys_to_remove {
            self.bloom_columns.remove(index);
        }

        for index_column in self.ngram_columns.iter_mut() {
            if index_column.index != field_index {
                continue;
            }
            BloomIndex::calculate_ngram_digests(
                Value::Column(column.clone()),
                index_column.gram_size,
                index_column.hash_algorithm,
                |digest| index_column.builder.add_digest(digest),
            );
        }
        Ok(())
    }

    pub fn finalize(self) -> Result<Option<BloomIndex>> {
        let mut column_distinct_count = HashMap::with_capacity(self.columns_len());
        let mut filters = Vec::with_capacity(self.columns_len());
        let mut filter_fields = Vec::with_capacity(self.columns_len());
        for bloom_column in self.bloom_columns {
            if bloom_column.threshold.exceeded() {
                continue;
            }
            let filter = bloom_column.builder.build()?;
            if let Some(len) = filter.len() {
                if !matches!(
                    bloom_column.field.data_type().remove_nullable(),
                    TableDataType::Map(_) | TableDataType::Variant
                ) {
                    column_distinct_count.insert(bloom_column.field.column_id, len);
                    // Not need to generate bloom index,
                    // it will never be used since range index is checked first.
                    if len < 2 {
                        continue;
                    }
                }
            }
            let filter_name =
                BloomIndex::build_filter_bloom_name(BlockFilter::VERSION, &bloom_column.field)?;
            filter_fields.push(TableField::new(&filter_name, TableDataType::Binary));
            filters.push(Arc::new(filter));
        }
        for ngram_column in self.ngram_columns {
            let filter = ngram_column.builder.build()?;
            let filter_name = BloomIndex::build_filter_ngram_name(
                ngram_column.field.column_id(),
                ngram_column.gram_size,
                ngram_column.bloom_size,
                ngram_column.hash_algorithm,
            );
            filter_fields.push(TableField::new(&filter_name, TableDataType::Binary));
            filters.push(Arc::new(filter));
        }

        if filter_fields.is_empty() {
            return Ok(None);
        }
        let filter_schema = Arc::new(TableSchema::new(filter_fields));
        Ok(Some(BloomIndex {
            func_ctx: self.func_ctx,
            version: BlockFilter::VERSION,
            filter_schema,
            filters,
            column_distinct_count,
        }))
    }

    pub fn columns_len(&self) -> usize {
        self.bloom_columns.len() + self.ngram_columns.len()
    }
}

/// Upper bound on constant array length for `contains(const_array, col)` Bloom probing.
const MAX_BLOOM_CONTAINS_LEN: usize = 256;

fn eq_bloom_scalar_for_column(
    scalar: &Scalar,
    scalar_type: &DataType,
    column_type: &DataType,
) -> Option<Scalar> {
    if scalar_type.remove_nullable() == column_type.remove_nullable() {
        return (!scalar.is_null()).then(|| scalar.clone());
    }
    if scalar.is_null() || !Xor8Filter::supported_type(column_type) {
        return None;
    }

    // Keep the rewrite one-way: integer column = string constant. The reverse
    // direction is not safe because string-number comparison can match strings
    // that are not the canonical cast output, such as "0123" = 123.
    match (scalar_type.remove_nullable(), column_type.remove_nullable()) {
        (DataType::String, DataType::Number(num_ty)) if num_ty.is_integer() => {
            if !string_scalar_parses_as_integer_type(scalar, &num_ty) {
                return None;
            }

            let scalar = cast_const(&FunctionContext::default(), column_type.clone(), Constant {
                span: None,
                scalar: scalar.clone(),
                data_type: scalar_type.clone(),
            })?;
            (!scalar.is_null()).then_some(scalar)
        }
        _ => None,
    }
}

fn string_scalar_parses_as_integer_type(scalar: &Scalar, num_ty: &NumberDataType) -> bool {
    let Some(value) = scalar.as_string() else {
        return false;
    };

    with_integer_mapped_type!(|NUM_TYPE| match num_ty {
        NumberDataType::NUM_TYPE => value.parse::<NUM_TYPE>().is_ok(),
        _ => false,
    })
}

struct Visitor<T: EqVisitor>(T);

impl<T> ExprVisitor<String> for Visitor<T>
where T: EqVisitor
{
    type Error = ErrorCode;

    fn enter_function_call(&mut self, expr: &FunctionCall<String>) -> Result<Option<Expr<String>>> {
        let FunctionCall {
            span,
            id,
            args,
            return_type,
            ..
        } = expr;

        if id.name() != "eq" && id.name() != "like" && id.name() != "contains" {
            return Self::visit_function_call(expr, self);
        }
        let mut result = ControlFlow::Continue(None);

        if id.name() == "contains" {
            if let [
                Expr::Constant(Constant {
                    scalar: Scalar::Array(arr_col),
                    data_type: arr_ty,
                    ..
                }),
                Expr::ColumnRef(ColumnRef {
                    id,
                    data_type: col_ty,
                    ..
                }),
            ] = args.as_slice()
                && arr_col.len() > 0
                && arr_col.len() <= MAX_BLOOM_CONTAINS_LEN
                && !matches!(col_ty.remove_nullable(), DataType::Map(_))
                && let DataType::Array(elem_ty) = arr_ty.remove_nullable()
            {
                let elem_ty = elem_ty.remove_nullable();
                if let Some(scalars) = arr_col
                    .iter()
                    .map(|item| eq_bloom_scalar_for_column(&item.to_owned(), &elem_ty, col_ty))
                    .collect::<Option<Vec<_>>>()
                {
                    result = self
                        .0
                        .enter_contains(*span, id, &scalars, col_ty, return_type)?;
                }
            }
        } else if id.name() == "like" {
            // patterns like `Column like <constant>`
            if let [
                Expr::ColumnRef(ColumnRef {
                    id,
                    data_type: column_type,
                    ..
                }),
                Expr::Constant(Constant { scalar, .. }),
            ] = args.as_slice()
            {
                if let Some(pattern) = scalar.as_string() {
                    match generate_like_pattern(pattern.as_bytes()) {
                        LikePattern::StartOfPercent(v) | LikePattern::EndOfPercent(v) => {
                            let string = String::from_utf8_lossy(v.as_ref()).to_string();

                            result = self.0.enter_target(
                                *span,
                                id,
                                &Scalar::String(string),
                                column_type,
                                return_type,
                                true,
                            )?;
                        }
                        LikePattern::SurroundByPercent(v) => {
                            let string = String::from_utf8_lossy(v.needle()).to_string();

                            result = self.0.enter_target(
                                *span,
                                id,
                                &Scalar::String(string),
                                column_type,
                                return_type,
                                true,
                            )?;
                        }
                        _ => (),
                    }
                }
            }
        } else {
            result = match args.as_slice() {
                // patterns like `Column = <constant>`, `<constant> = Column`
                [
                    Expr::ColumnRef(ColumnRef {
                        id,
                        data_type: column_type,
                        ..
                    }),
                    Expr::Constant(Constant {
                        scalar,
                        data_type: scalar_type,
                        ..
                    }),
                ]
                | [
                    Expr::Constant(Constant {
                        scalar,
                        data_type: scalar_type,
                        ..
                    }),
                    Expr::ColumnRef(ColumnRef {
                        id,
                        data_type: column_type,
                        ..
                    }),
                ] => match eq_bloom_scalar_for_column(scalar, scalar_type, column_type) {
                    Some(scalar) => {
                        self.0
                            .enter_target(*span, id, &scalar, column_type, return_type, false)?
                    }
                    None => ControlFlow::Continue(None),
                },
                // patterns like `MapColumn[<key>] = <constant>`, `<constant> = MapColumn[<key>]`
                [
                    Expr::FunctionCall(FunctionCall { id, args, .. }),
                    Expr::Constant(Constant {
                        scalar,
                        data_type: scalar_type,
                        ..
                    }),
                ]
                | [
                    Expr::Constant(Constant {
                        scalar,
                        data_type: scalar_type,
                        ..
                    }),
                    Expr::FunctionCall(FunctionCall { id, args, .. }),
                ] if id.name() == "get" => {
                    self.0
                        .enter_map_column(*span, args, scalar, scalar_type, return_type, false)?
                }
                // patterns like `CAST(MapColumn[<key>] as X) = <constant>`, `<constant> = CAST(MapColumn[<key>] as X)`
                [
                    Expr::Cast(Cast {
                        expr:
                            deref!(Expr::FunctionCall(FunctionCall {
                                id,
                                args,
                                return_type,
                                ..
                            })),
                        dest_type,
                        ..
                    }),
                    Expr::Constant(Constant {
                        scalar,
                        data_type: scalar_type,
                        ..
                    }),
                ]
                | [
                    Expr::Constant(Constant {
                        scalar,
                        data_type: scalar_type,
                        ..
                    }),
                    Expr::Cast(Cast {
                        expr:
                            deref!(Expr::FunctionCall(FunctionCall {
                                id,
                                args,
                                return_type,
                                ..
                            })),
                        dest_type,
                        ..
                    }),
                ] if id.name() == "get" => {
                    // Only support cast variant value in map to string value
                    if return_type.remove_nullable() != DataType::Variant
                        || dest_type.remove_nullable() != DataType::String
                    {
                        ControlFlow::Break(None)
                    } else {
                        self.0.enter_map_column(
                            *span,
                            args,
                            scalar,
                            scalar_type,
                            return_type,
                            false,
                        )?
                    }
                }
                [cast @ Expr::Cast(_), Expr::Constant(constant)]
                | [Expr::Constant(constant), cast @ Expr::Cast(_)] => {
                    self.0.enter_cast(cast, constant, false)?
                }

                [
                    func @ Expr::FunctionCall(FunctionCall {
                        id,
                        args,
                        return_type: dest_type,
                        ..
                    }),
                    Expr::Constant(constant),
                ]
                | [
                    Expr::Constant(constant),
                    func @ Expr::FunctionCall(FunctionCall {
                        id,
                        args,
                        return_type: dest_type,
                        ..
                    }),
                ] if id.name().starts_with("to_")
                    && args.len() == 1
                    && func.contains_column_ref() =>
                {
                    self.0.enter_cast(
                        &Expr::Cast(Cast {
                            span: *span,
                            is_try: false,
                            expr: Box::new(args[0].clone()),
                            dest_type: dest_type.clone(),
                        }),
                        constant,
                        false,
                    )?
                }
                _ => ControlFlow::Continue(None),
            };
        }
        match result {
            ControlFlow::Continue(Some(expr)) => visit_expr(&expr, self),
            ControlFlow::Continue(None) => Self::visit_function_call(expr, self),
            ControlFlow::Break(expr) => Ok(expr),
        }
    }

    fn enter_lambda_function_call(
        &mut self,
        _: &LambdaFunctionCall<String>,
    ) -> Result<Option<Expr<String>>> {
        Ok(None)
    }
}

type ResultRewrite = Result<ControlFlow<Option<Expr<String>>, Option<Expr<String>>>>;

trait EqVisitor {
    fn enter_target(
        &mut self,
        span: Span,
        col_name: &str,
        scalar: &Scalar,
        ty: &DataType,
        return_type: &DataType,
        is_like: bool,
    ) -> ResultRewrite;

    fn enter_map_column(
        &mut self,
        span: Span,
        args: &[Expr<String>],
        scalar: &Scalar,
        scalar_type: &DataType,
        return_type: &DataType,
        is_like: bool,
    ) -> ResultRewrite {
        if is_like {
            return Ok(ControlFlow::Continue(None));
        }
        match &args[0] {
            Expr::ColumnRef(ColumnRef { id, data_type, .. })
            | Expr::Cast(Cast {
                expr: deref!(Expr::ColumnRef(ColumnRef { id, data_type, .. })),
                ..
            }) => {
                if let DataType::Map(deref!(inner_ty)) = data_type.remove_nullable() {
                    let val_type = match inner_ty {
                        DataType::Tuple(kv_tys) => kv_tys[1].clone(),
                        _ => unreachable!(),
                    };
                    // Only JSON value of string type have bloom index.
                    if val_type.remove_nullable() == DataType::Variant {
                        // If the scalar value is variant string, we can try extract the string
                        // value to take advantage of bloom filtering.
                        if scalar_type.remove_nullable() == DataType::Variant {
                            if let Some(val) = scalar.as_variant() {
                                let raw_jsonb = RawJsonb::new(val);
                                if let Ok(Some(str_val)) = raw_jsonb.as_str() {
                                    let new_scalar = Scalar::String(str_val.to_string());
                                    let new_scalar_type = DataType::String;
                                    return self.enter_target(
                                        span,
                                        id,
                                        &new_scalar,
                                        &new_scalar_type,
                                        return_type,
                                        is_like,
                                    );
                                }
                            }
                        }
                        if scalar_type.remove_nullable() != DataType::String {
                            return Ok(ControlFlow::Continue(None));
                        }
                    } else if val_type.remove_nullable() != scalar_type.remove_nullable() {
                        return Ok(ControlFlow::Continue(None));
                    }
                    return self.enter_target(span, id, scalar, scalar_type, return_type, is_like);
                }
            }
            _ => {}
        }
        Ok(ControlFlow::Continue(None))
    }

    fn enter_cast(&mut self, _cast: &Expr<String>, _constant: &Constant, _: bool) -> ResultRewrite {
        Ok(ControlFlow::Continue(None))
    }

    fn enter_contains(
        &mut self,
        _span: Span,
        _col_name: &str,
        _scalars: &[Scalar],
        _ty: &DataType,
        _return_type: &DataType,
    ) -> ResultRewrite {
        Ok(ControlFlow::Continue(None))
    }
}

struct RewriteVisitor<'a> {
    new_col_id: usize,
    indexes: &'a [BloomIndex],
    /// The session's context, so that the inverse cast of a constant agrees with the
    /// cast the filter applies to the column (`DATE` to `TIMESTAMP` depends on the time zone).
    func_ctx: &'a FunctionContext,
    data_schema: TableSchemaRef,
    eq_scalar_map: &'a HashMap<Scalar, u64>,
    like_scalar_map: &'a NgramLikeScalarMap,
    ngram_args: &'a [NgramArgs],
    column_stats: &'a StatisticsOfColumns,
    domains: &'a mut HashMap<String, Domain>,
}

impl EqVisitor for RewriteVisitor<'_> {
    fn enter_target(
        &mut self,
        span: Span,
        col_name: &str,
        scalar: &Scalar,
        ty: &DataType,
        return_type: &DataType,
        is_like: bool,
    ) -> ResultRewrite {
        let table_field = self.data_schema.field_with_name(col_name)?;

        // If the column doesn't contain the constant,
        // we rewrite the expression to a new column with `false` domain.
        let mut result = FilterEvalResult::Uncertain;
        for index in self.indexes {
            result = index.find(
                table_field,
                scalar,
                ty,
                self.eq_scalar_map,
                self.like_scalar_map,
                self.ngram_args,
                is_like,
            )?;
            if result == FilterEvalResult::MustFalse {
                break;
            }
        }
        if result != FilterEvalResult::MustFalse {
            return Ok(ControlFlow::Continue(None));
        }
        let new_col_name = loop {
            let name = format!("__bloom_column_{}_{}", col_name, self.new_col_id);
            self.new_col_id += 1;
            if !self.domains.contains_key(&name) {
                break name;
            }
        };

        let bool_domain = Domain::Boolean(BooleanDomain {
            has_false: true,
            has_true: false,
        });
        let new_domain = if return_type.is_nullable() {
            // generate `has_null` based on the `null_count` in column statistics. The value of
            // a key of a map is also null in the maps without the key, which no statistics
            // count.
            let is_map = matches!(
                table_field.data_type().remove_nullable(),
                TableDataType::Map(_)
            );
            let has_null = match self.data_schema.column_id_of(col_name) {
                Ok(col_id) if !is_map => match self.column_stats.get(&col_id) {
                    Some(stat) => stat.null_count > 0,
                    None => true,
                },
                _ => true,
            };
            Domain::Nullable(NullableDomain {
                has_null,
                value: Some(Box::new(bool_domain)),
            })
        } else {
            bool_domain
        };
        self.domains.insert(new_col_name.clone(), new_domain);

        Ok(ControlFlow::Break(Some(
            ColumnRef {
                span,
                id: new_col_name.clone(),
                data_type: return_type.clone(),
                display_name: new_col_name,
            }
            .into(),
        )))
    }

    fn enter_contains(
        &mut self,
        span: Span,
        col_name: &str,
        scalars: &[Scalar],
        ty: &DataType,
        return_type: &DataType,
    ) -> ResultRewrite {
        let field = self.data_schema.field_with_name(col_name)?;
        for s in &scalars[1..] {
            let pruned = self.indexes.iter().try_fold(false, |ok, idx| {
                Ok::<_, ErrorCode>(
                    ok || idx.find(
                        field,
                        s,
                        ty,
                        self.eq_scalar_map,
                        self.like_scalar_map,
                        self.ngram_args,
                        false,
                    )? == FilterEvalResult::MustFalse,
                )
            })?;
            if !pruned {
                return Ok(ControlFlow::Continue(None));
            }
        }
        self.enter_target(span, col_name, &scalars[0], ty, return_type, false)
    }

    fn enter_cast(
        &mut self,
        cast: &Expr<String>,
        constant: &Constant,
        is_like: bool,
    ) -> ResultRewrite {
        if is_like {
            return Ok(ControlFlow::Continue(None));
        }
        let Expr::Cast(Cast {
            span,
            is_try: false,
            expr:
                deref!(Expr::ColumnRef(ColumnRef {
                    id,
                    data_type: src_type,
                    ..
                })),
            dest_type,
            ..
        }) = cast
        else {
            return Ok(ControlFlow::Continue(None));
        };

        // For any injective function y = f(x), the eq(column, inverse_f(const)) is a necessary condition for eq(f(column), const).
        // For example, the result of col = '+1'::int contains col::string = '+1'.
        if !Xor8Filter::supported_type(src_type)
            || !classify_conversion(src_type, dest_type).is_lossless_injective()
        {
            return Ok(ControlFlow::Break(None));
        }

        // check domain for possible overflow
        if ConstantFolder::<String>::fold_with_domain(
            Cow::Borrowed(cast),
            self.domains,
            self.func_ctx,
            &BUILTIN_FUNCTIONS,
        )
        .1
        .is_none()
        {
            return Ok(ControlFlow::Break(None));
        }

        let Some(s) = cast_const(self.func_ctx, src_type.to_owned(), constant.clone()) else {
            return Ok(ControlFlow::Break(None));
        };
        if s.is_null() {
            return Ok(ControlFlow::Break(None));
        }

        self.enter_target(
            *span,
            id,
            &s,
            src_type,
            &if dest_type.is_nullable() {
                DataType::Boolean.wrap_nullable()
            } else {
                DataType::Boolean
            },
            is_like,
        )
    }
}

struct ShortListVisitor<'a> {
    /// See `RewriteVisitor::func_ctx`.
    func_ctx: &'a FunctionContext,
    bloom_fields: Vec<TableField>,
    ngram_fields: Vec<TableField>,
    bloom_founds: Vec<TableField>,
    ngram_founds: Vec<TableField>,
    bloom_scalars: Vec<(usize, Scalar, DataType)>,
    ngram_scalars: Vec<(usize, Scalar)>,
}

impl ShortListVisitor<'_> {
    fn found_field<'a>(fields: &'a [TableField], name: &str) -> Option<(usize, &'a TableField)> {
        fields
            .iter()
            .enumerate()
            .find_map(|(i, field)| (field.name == name).then_some((i, field)))
    }
}

impl EqVisitor for ShortListVisitor<'_> {
    fn enter_target(
        &mut self,
        _: Span,
        col_name: &str,
        scalar: &Scalar,
        ty: &DataType,
        _: &DataType,
        is_like: bool,
    ) -> ResultRewrite {
        if is_like {
            if let Some((i, v)) = Self::found_field(&self.ngram_fields, col_name) {
                if !scalar.is_null() && Xor8Filter::supported_type(ty) {
                    self.ngram_founds.push(v.clone());
                    self.ngram_scalars.push((i, scalar.clone()));
                }
            }
        } else if let Some((i, v)) = Self::found_field(&self.bloom_fields, col_name) {
            if !scalar.is_null() && Xor8Filter::supported_type(ty) {
                self.bloom_founds.push(v.clone());
                self.bloom_scalars.push((i, scalar.clone(), ty.clone()));
            }
        }
        Ok(ControlFlow::Break(None))
    }

    fn enter_cast(
        &mut self,
        cast: &Expr<String>,
        constant: &Constant,
        is_like: bool,
    ) -> ResultRewrite {
        if is_like {
            return Ok(ControlFlow::Continue(None));
        }
        let Expr::Cast(Cast {
            is_try: false,
            expr:
                deref!(Expr::ColumnRef(ColumnRef {
                    id,
                    data_type: src_type,
                    ..
                })),
            dest_type,
            ..
        }) = cast
        else {
            return Ok(ControlFlow::Continue(None));
        };

        if is_like {
            let Some((i, field)) = Self::found_field(&self.ngram_fields, id) else {
                return Ok(ControlFlow::Break(None));
            };

            let Some(s) = cast_const(self.func_ctx, src_type.to_owned(), constant.clone()) else {
                return Ok(ControlFlow::Break(None));
            };

            if !s.is_null() {
                self.ngram_founds.push(field.to_owned());
                self.ngram_scalars.push((i, s));
            }
        } else {
            let Some((i, field)) = Self::found_field(&self.bloom_fields, id) else {
                return Ok(ControlFlow::Break(None));
            };
            if !Xor8Filter::supported_type(src_type)
                || !classify_conversion(src_type, dest_type).is_lossless_injective()
            {
                return Ok(ControlFlow::Break(None));
            }

            let Some(s) = cast_const(self.func_ctx, src_type.to_owned(), constant.clone()) else {
                return Ok(ControlFlow::Break(None));
            };

            if !s.is_null() {
                self.bloom_founds.push(field.to_owned());
                self.bloom_scalars.push((i, s, src_type.to_owned()));
            }
        }

        Ok(ControlFlow::Break(None))
    }

    fn enter_contains(
        &mut self,
        _: Span,
        col_name: &str,
        scalars: &[Scalar],
        ty: &DataType,
        _: &DataType,
    ) -> ResultRewrite {
        if let Some((i, field)) = Self::found_field(&self.bloom_fields, col_name)
            && !matches!(ty.remove_nullable(), DataType::Map(_))
            && Xor8Filter::supported_type(ty)
            && !scalars.is_empty()
        {
            self.bloom_founds.push(field.clone());
            self.bloom_scalars
                .extend(scalars.iter().map(|s| (i, s.clone(), ty.clone())));
        }
        Ok(ControlFlow::Break(None))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use databend_common_expression::FromData;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::types::StringType;

    use super::*;

    fn string_builder() -> Result<BloomIndexBuilder> {
        let mut columns = BTreeMap::new();
        columns.insert(0, TableField::new("s", TableDataType::String));
        BloomIndexBuilder::create(
            FunctionContext::default(),
            BloomIndexType::Xor8,
            columns,
            &[],
        )
    }

    #[test]
    fn test_large_string_decision_is_fragment_independent() -> Result<()> {
        let long = "x".repeat(300);
        let column = StringType::from_data(vec![long, String::new()]);

        let mut whole = string_builder()?;
        whole.add_column(0, column.clone())?;
        let whole = whole.finalize()?.unwrap();

        let mut fragmented = string_builder()?;
        fragmented.add_column(0, column.slice(0..1))?;
        fragmented.add_column(0, column.slice(1..2))?;
        let fragmented = fragmented.finalize()?.unwrap();

        assert_eq!(whole.filter_schema, fragmented.filter_schema);
        assert_eq!(
            whole.column_distinct_count,
            fragmented.column_distinct_count
        );
        assert_eq!(whole.filters.len(), 1);
        assert_eq!(fragmented.filters.len(), 1);
        Ok(())
    }

    fn calculate_ngrams(text: &str, gram_size: usize) -> Vec<String> {
        let mut ngrams = Vec::new();
        BloomIndex::calculate_ngram_nullable_column(
            Value::Scalar(Scalar::String(text.to_owned())),
            gram_size,
            |ngram| ngrams.push(ngram.to_owned()),
        );
        ngrams
    }

    fn calculate_rolling_ngrams(text: &str, gram_size: usize) -> Vec<u64> {
        let mut digests = Vec::new();
        BloomIndex::calculate_ngram_digests(
            Value::Scalar(Scalar::String(text.to_owned())),
            gram_size,
            NgramHashAlgorithm::RollingV1,
            |digest| digests.push(digest),
        );
        digests
    }

    #[test]
    fn test_rolling_ngram_hash_golden_vectors() {
        // RollingV1 digests are persisted in index files. These vectors lock its wire format,
        // including lowercase expansion, Unicode scalar encoding, window order and overflow.
        assert_eq!(calculate_rolling_ngrams("AbCdEf", 3), [
            0xd5fb34d10c8f306b,
            0x3b8e872df22c1e2d,
            0xaa6cd49f7bd9d02a,
            0x108896d9ad7aef0e,
        ]);
        assert_eq!(calculate_rolling_ngrams("AİB", 2), [
            0x732a4dd62c7b42bf,
            0xd48959250a20864b,
            0x7ec8f7e698faa1c6,
        ]);
        assert_eq!(calculate_rolling_ngrams("ΟΣ", 2), [0x4a68eeaccb8efba9]);
        assert_eq!(calculate_rolling_ngrams("中文错误", 3), [
            0xff6d280faa3759cb,
            0x0881369a66c99826,
        ]);
        assert!(calculate_rolling_ngrams("xy", 3).is_empty());
    }

    #[test]
    fn test_calculate_ngram_nullable_column_streams_lowercase_chars() {
        assert_eq!(calculate_ngrams("abc", 2), ["ab", "bc"]);
        assert_eq!(calculate_ngrams("AbC", 2), ["ab", "bc"]);
        assert_eq!(calculate_ngrams("a-1", 2), ["a-", "-1"]);
        assert_eq!(calculate_ngrams("AbCdEfGh", 3), [
            "abc", "bcd", "cde", "def", "efg", "fgh"
        ]);
        assert_eq!(calculate_ngrams("AİB", 2), ["ai", "i\u{307}", "\u{307}b"]);
        assert_eq!(calculate_ngrams("ΟΣ", 2), ["οσ"]);
        assert!(calculate_ngrams("a", 2).is_empty());
        assert!(calculate_ngrams("", 2).is_empty());
    }

    #[test]
    fn test_unicode_ngram_window_capacity_is_bounded() {
        const GRAM_SIZE: usize = 10;
        let mut window = UnicodeNgramWindow::new();

        for c in "İ界𐐀".chars().cycle().take(GRAM_SIZE * 4) {
            for c in c.to_lowercase() {
                window.push(c, GRAM_SIZE);
            }
        }
        let char_capacity = window.char_widths.capacity();
        let byte_capacity = window.bytes.capacity();

        for c in "İ界𐐀".chars().cycle().take(100_000) {
            for c in c.to_lowercase() {
                window.push(c, GRAM_SIZE);
            }
            assert!(window.char_widths.len() <= GRAM_SIZE);
            assert!(window.bytes.len() <= GRAM_SIZE * 4);
        }

        assert_eq!(window.char_widths.capacity(), char_capacity);
        assert_eq!(window.bytes.capacity(), byte_capacity);
    }

    #[test]
    fn test_large_unicode_value_streams_ngrams() {
        const CHARS: usize = 100_000;
        const GRAM_SIZE: usize = 4;
        let text = "界".repeat(CHARS);
        let mut count = 0;

        BloomIndex::calculate_ngram_nullable_column(
            Value::Scalar(Scalar::String(text)),
            GRAM_SIZE,
            |ngram| {
                assert_eq!(ngram, "界界界界");
                count += 1;
            },
        );

        assert_eq!(count, CHARS - GRAM_SIZE + 1);
    }

    #[test]
    fn test_calculate_ngram_nullable_column_keeps_row_boundaries() {
        let column = StringType::from_opt_data(vec![Some("ab"), None, Some("cd")]);
        let mut ngrams = Vec::new();
        BloomIndex::calculate_ngram_nullable_column(Value::Column(column), 2, |ngram| {
            ngrams.push(ngram.to_owned())
        });

        assert_eq!(ngrams, ["ab", "cd"]);
    }

    #[test]
    fn test_calculate_ngram_nullable_column_switches_row_modes() {
        let column = StringType::from_data(vec!["abc", "AbC", "AİB", "xyz", "XyZ"]);
        let mut ngrams = Vec::new();
        BloomIndex::calculate_ngram_nullable_column(Value::Column(column), 2, |ngram| {
            ngrams.push(ngram.to_owned())
        });

        assert_eq!(ngrams, [
            "ab", "bc", "ab", "bc", "ai", "i\u{307}", "\u{307}b", "xy", "yz", "xy", "yz"
        ]);
    }

    #[test]
    fn test_ngram_hash_algorithm_versioning() {
        let field = TableField::new("content", TableDataType::String);
        let legacy = NgramArgs::new(
            0,
            field.clone(),
            4,
            1024 * 1024,
            0.1,
            NgramHashAlgorithm::City64V0,
        );
        let rolling = NgramArgs::new(0, field, 4, 1024 * 1024, 0.1, NgramHashAlgorithm::RollingV1);

        assert_eq!(legacy.hash_algorithm(), NgramHashAlgorithm::City64V0);
        assert_eq!(rolling.hash_algorithm(), NgramHashAlgorithm::RollingV1);
        assert_eq!(
            BloomIndex::build_filter_ngram_name(
                legacy.column_id(),
                legacy.gram_size(),
                legacy.bloom_size(),
                legacy.hash_algorithm(),
            ),
            "Ngram(0)_4_1048576"
        );
        assert_eq!(
            BloomIndex::build_filter_ngram_name(
                rolling.column_id(),
                rolling.gram_size(),
                rolling.bloom_size(),
                rolling.hash_algorithm(),
            ),
            "Ngram(0)_4_1048576_rolling_v1"
        );
    }

    fn assert_folded_ngram_filter(hash_algorithm: NgramHashAlgorithm) {
        let field = TableField::new("content", TableDataType::String);
        let args = [NgramArgs::new(
            0,
            field,
            3,
            1024 * 1024,
            0.01,
            hash_algorithm,
        )];
        let mut builder = BloomIndexBuilder::create(
            FunctionContext::default(),
            BloomIndexType::default(),
            BTreeMap::new(),
            &args,
        )
        .unwrap();
        builder
            .add_block(&DataBlock::new_from_columns(vec![StringType::from_data(
                vec!["abcabc"],
            )]))
            .unwrap();
        builder
            .add_block(&DataBlock::new_from_columns(vec![StringType::from_data(
                vec!["abcde"],
            )]))
            .unwrap();

        let index = builder.finalize().unwrap().unwrap();
        assert!(index.filter_schema.has_field(&format!(
            "Ngram(0)_3_1048576{}",
            hash_algorithm.field_suffix()
        )));
        let FilterImpl::Ngram(filter) = index.filters[0].as_ref() else {
            panic!("expected ngram filter");
        };
        assert!(filter.memory_usage_bytes() < 1024 * 1024);

        for ngram in ["abc", "bca", "cab", "bcd", "cde"] {
            BloomIndex::calculate_ngram_digests(
                Value::Scalar(Scalar::String(ngram.to_owned())),
                3,
                hash_algorithm,
                |digest| assert!(filter.contains_digest(digest)),
            );
        }
    }

    #[test]
    fn test_ngram_filter_folds_across_blocks() {
        assert_folded_ngram_filter(NgramHashAlgorithm::City64V0);
        assert_folded_ngram_filter(NgramHashAlgorithm::RollingV1);
    }
    #[test]
    fn test_bloom_contains_and_str_cast_fold() {
        use databend_common_expression::type_check::check_function;
        use databend_common_expression::types::number::Int64Type;
        use databend_common_expression::types::number::NumberDomain;
        use databend_common_expression::types::number::SimpleDomain;

        let mut f = TableField::new("id", TableDataType::Number(NumberDataType::Int64));
        f.column_id = 0;
        let schema = Arc::new(TableSchema::new(vec![f.clone()]));
        let ctx = FunctionContext::default();
        let mut b = BloomIndexBuilder::create(
            ctx.clone(),
            BloomIndexType::Xor8,
            BTreeMap::from([(0, f)]),
            &[],
        )
        .unwrap();
        b.add_block(&DataBlock::new_from_columns(vec![Int64Type::from_data(
            vec![10, 20, 30, 40, 50],
        )]))
        .unwrap();
        let index = b.finalize().unwrap().unwrap();
        let i64_ty = DataType::Number(NumberDataType::Int64);
        let col_ref = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "id".into(),
            data_type: i64_ty.clone(),
            display_name: "id".into(),
        });
        let arr_c = |col, ty| {
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Array(col),
                data_type: DataType::Array(Box::new(ty)),
            })
        };
        let contains =
            |a, b| check_function(None, "contains", &[], vec![a, b], &BUILTIN_FUNCTIONS).unwrap();

        let eval = |ids: Vec<i64>| {
            let e = contains(
                arr_c(Int64Type::from_data(ids), i64_ty.clone()),
                col_ref.clone(),
            );
            let found = BloomIndex::filter_index_field(
                &FunctionContext::default(),
                &e,
                schema.fields().clone(),
                vec![],
            )
            .unwrap();
            let eq: HashMap<_, _> = found
                .bloom_scalars
                .iter()
                .map(|(_, s, ty)| {
                    (
                        s.clone(),
                        BloomIndex::calculate_scalar_digest(&ctx, s, ty).unwrap(),
                    )
                })
                .collect();
            index
                .apply(
                    e,
                    &eq,
                    &HashMap::new(),
                    &[],
                    &HashMap::new(),
                    schema.clone(),
                )
                .unwrap()
        };
        assert_eq!(eval(vec![11, 22, 33, 44]), FilterEvalResult::MustFalse);
        assert_eq!(eval(vec![11, 30, 33]), FilterEvalResult::Uncertain);

        // Synthetic Bloom column name (starting at _1) must not overwrite an existing user column.
        let mut flag_field = TableField::new("__bloom_column_id_1", TableDataType::Boolean);
        flag_field.column_id = 1;
        let schema_or = Arc::new(TableSchema::new(vec![schema.field(0).clone(), flag_field]));
        let miss = contains(
            arr_c(Int64Type::from_data(vec![11, 22]), i64_ty.clone()),
            col_ref.clone(),
        );
        let flag_ref = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "__bloom_column_id_1".into(),
            data_type: DataType::Boolean,
            display_name: "__bloom_column_id_1".into(),
        });
        let or_expr =
            check_function(None, "or", &[], vec![miss, flag_ref], &BUILTIN_FUNCTIONS).unwrap();
        let found_or = BloomIndex::filter_index_field(
            &FunctionContext::default(),
            &or_expr,
            schema_or.fields().clone(),
            vec![],
        )
        .unwrap();
        let eq_or: HashMap<_, _> = found_or
            .bloom_scalars
            .iter()
            .map(|(_, s, ty)| {
                (
                    s.clone(),
                    BloomIndex::calculate_scalar_digest(&ctx, s, ty).unwrap(),
                )
            })
            .collect();
        assert_eq!(
            index
                .apply(
                    or_expr,
                    &eq_or,
                    &HashMap::new(),
                    &[],
                    &HashMap::new(),
                    schema_or
                )
                .unwrap(),
            FilterEvalResult::Uncertain
        );

        // Whole-map needles must not probe value-only Map Bloom filters.
        let map_ty = DataType::Map(Box::new(DataType::Tuple(vec![
            DataType::String,
            i64_ty.clone(),
        ])));
        let map_field = TableField::new(
            "m",
            TableDataType::Map(Box::new(TableDataType::Tuple {
                fields_name: vec!["k".into(), "v".into()],
                fields_type: vec![
                    TableDataType::String,
                    TableDataType::Number(NumberDataType::Int64),
                ],
            })),
        );
        let mut map_arr = ColumnBuilder::with_capacity(&map_ty, 1);
        map_arr.push_default();
        let map_expr = contains(
            arr_c(map_arr.build(), map_ty.clone()),
            Expr::ColumnRef(ColumnRef {
                span: None,
                id: "m".into(),
                data_type: map_ty,
                display_name: "m".into(),
            }),
        );
        let map_found = BloomIndex::filter_index_field(
            &FunctionContext::default(),
            &map_expr,
            vec![map_field],
            vec![],
        )
        .unwrap();
        assert!(map_found.bloom_fields.is_empty() && map_found.bloom_scalars.is_empty());

        let cast = Expr::Cast(Cast {
            span: None,
            is_try: false,
            expr: Box::new(col_ref),
            dest_type: DataType::String,
        });
        let str_e = contains(
            arr_c(
                StringType::from_data(vec!["100", "01", "+2", "abc", "200", "-5"]),
                DataType::String,
            ),
            cast,
        );
        let fold = |min, max| {
            let d = HashMap::from([(
                "id".into(),
                Domain::Number(NumberDomain::Int64(SimpleDomain { min, max })),
            )]);
            ConstantFolder::fold_with_domain(Cow::Borrowed(&str_e), &d, &ctx, &BUILTIN_FUNCTIONS)
                .0
                .into_owned()
        };
        assert_eq!(
            fold(500, 600),
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Boolean(false),
                data_type: DataType::Boolean
            })
        );
        let Expr::FunctionCall(call) = fold(0, 300) else {
            panic!("expected contains")
        };
        let Expr::Constant(Constant {
            scalar: Scalar::Array(Column::Number(n)),
            ..
        }) = &call.args[0]
        else {
            panic!("expected Int64 array")
        };
        assert_eq!(n.as_int64().unwrap().as_ref(), &[100i64, 200, -5]);
    }
}
