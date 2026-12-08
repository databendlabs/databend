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

use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;

use databend_common_base::base::OrderedFloat;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::buffer::Buffer;
use databend_common_column::types::Index;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use super::BATCH_SIZE;
use crate::BlockEntry;
use crate::Column;
use crate::ProjectedBlock;
use crate::Scalar;
use crate::ScalarRef;
use crate::Value;
use crate::types::decimal::Decimal;
use crate::types::i256;
use crate::types::number::Number;
use crate::types::*;
use crate::visitor::ValueVisitor;
use crate::with_decimal_mapped_type;
use crate::with_number_mapped_type;
use crate::with_number_type;

const NULL_HASH_VAL: u64 = 0xd1cefa08eb382d69;

/// Maps a group hash to one of `n` routing targets, such as the nodes or channels of
/// a hash shuffle.
///
/// Local consumers read raw bits of the same group hash: the aggregate hash index uses
/// the low bits as the slot and the top 7 bits as the tag, aggregate radix partitions use
/// bits below 48, and window partitioning uses `hash % num_partitions`. Routing with
/// `hash % n` would fix the low bits of every row a target receives, so each target
/// would only see a fraction of the slots and window partitions. Remixing before the
/// range reduction keeps the routing independent of those bits.
#[inline(always)]
pub fn group_hash_route_index(hash: u64, n: u64) -> u64 {
    let mixed = hash.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    ((mixed as u128 * n as u128) >> 64) as u64
}

pub fn group_hash_entries(entries: ProjectedBlock, values: &mut [u64]) {
    debug_assert!(!entries.is_empty());
    for (i, entry) in entries.iter().enumerate() {
        group_hash_entry(entry, values, i == 0);
    }
}

/// Hash one group key into `values`.
///
/// The first key initializes the hashes; subsequent keys are merged into them.
pub fn group_hash_entry(entry: &BlockEntry, values: &mut [u64], is_first: bool) {
    debug_assert_eq!(entry.len(), values.len());
    if is_first {
        combine_group_hash_entry::<true>(entry, values);
    } else {
        combine_group_hash_entry::<false>(entry, values);
    }
}

/// The hashes of the dictionary values of the group columns that are dictionaries of strings,
/// to hash the batches of a block by their keys.
///
/// The batches of a block carry its whole dictionary, so hashing the batches one by one hashes
/// the dictionary again for each, or decodes the batch when the dictionary has more values
/// than the batch has rows. These hashes are computed once per block and looked up by the keys
/// of each batch. A fixed size value hashes per row as cheaply as its hash is looked up.
pub struct DictValueHashes {
    /// For each group column, the hashes of its dictionary values if it is a dictionary of
    /// strings.
    columns: Vec<Option<Vec<u64>>>,
}

impl DictValueHashes {
    /// `None` when the block fits in one batch or has no dictionary of strings to hash.
    pub fn new(entries: ProjectedBlock, row_count: usize) -> Option<Self> {
        if row_count <= BATCH_SIZE {
            return None;
        }
        let columns = entries
            .iter()
            .map(|entry| {
                let dict = string_dict(entry)?.0;
                // Hashing more values than the block has rows does not pay.
                (dict.values.len() <= row_count).then(|| {
                    let mut hashes = vec![0; dict.values.len()];
                    group_hash_entry(&BlockEntry::from(dict.values.clone()), &mut hashes, true);
                    hashes
                })
            })
            .collect::<Vec<_>>();
        columns
            .iter()
            .any(Option::is_some)
            .then_some(DictValueHashes { columns })
    }

    /// Hash the rows of `entries`, a slice of the block `self` was built from, into `values`,
    /// as `group_hash_entries` does.
    pub fn group_hash_entries(&self, entries: ProjectedBlock, values: &mut [u64]) {
        debug_assert_eq!(entries.len(), self.columns.len());
        for (i, (entry, hashes)) in entries.iter().zip(&self.columns).enumerate() {
            match (hashes, string_dict(entry)) {
                // A slice keeps the dictionary of its block.
                (Some(hashes), Some((dict, validity))) if dict.values.len() == hashes.len() => {
                    combine_dict_hashes(dict, validity, hashes, values, i == 0)
                }
                _ => group_hash_entry(entry, values, i == 0),
            }
        }
    }
}

/// The dictionary of `entry` and its validity, if `entry` is a dictionary of strings.
fn string_dict(entry: &BlockEntry) -> Option<(&DictColumn, Option<&Bitmap>)> {
    let BlockEntry::Column(column) = entry else {
        return None;
    };
    let (column, validity) = match column {
        Column::Nullable(nullable) => (nullable.column(), Some(nullable.validity())),
        column => (column, None),
    };
    let Column::Encoded(encoded) = column else {
        return None;
    };
    let dict = encoded.as_dict()?;
    matches!(dict.values, Column::String(_)).then_some((dict, validity))
}

/// Hash the rows of a dictionary column by the `hashes` of its values, as `HashVisitor` does
/// for the dictionary and the `Nullable` around it.
fn combine_dict_hashes(
    dict: &DictColumn,
    validity: Option<&Bitmap>,
    hashes: &[u64],
    values: &mut [u64],
    is_first: bool,
) {
    let key_hash = |key: u64| hashes[key as usize];
    match (is_first, validity) {
        (true, None) => {
            for (val, key) in values.iter_mut().zip(dict.keys.iter()) {
                *val = key_hash(key);
            }
        }
        (false, None) => {
            for (val, key) in values.iter_mut().zip(dict.keys.iter()) {
                *val = merge_hash(*val, key_hash(key));
            }
        }
        (true, Some(validity)) => {
            for ((val, key), valid) in values.iter_mut().zip(dict.keys.iter()).zip(validity.iter())
            {
                *val = if valid { key_hash(key) } else { NULL_HASH_VAL };
            }
        }
        (false, Some(validity)) => {
            for ((val, key), valid) in values.iter_mut().zip(dict.keys.iter()).zip(validity.iter())
            {
                let hash = if valid { key_hash(key) } else { NULL_HASH_VAL };
                *val = merge_hash(*val, hash);
            }
        }
    }
}

fn combine_group_hash_entry<const IS_FIRST: bool>(entry: &BlockEntry, values: &mut [u64]) {
    match entry {
        BlockEntry::Const(scalar, data_type, _) => {
            combine_group_hash_const::<IS_FIRST>(scalar, data_type, values);
        }
        BlockEntry::Column(column) => combine_group_hash_column::<IS_FIRST>(column, values),
    }
}

fn combine_group_hash_column<const IS_FIRST: bool>(c: &Column, values: &mut [u64]) {
    HashVisitor::<IS_FIRST> { values }
        .visit_column(c.clone())
        .unwrap()
}

fn combine_group_hash_const<const IS_FIRST: bool>(
    scalar: &Scalar,
    data_type: &DataType,
    values: &mut [u64],
) {
    match data_type {
        DataType::Null | DataType::EmptyArray | DataType::EmptyMap => {
            apply_const_hash::<IS_FIRST>(values, NULL_HASH_VAL);
        }
        DataType::Nullable(_) => {
            if scalar.is_null() {
                apply_const_hash::<IS_FIRST>(values, NULL_HASH_VAL);
            } else {
                combine_group_hash_const_nonnull::<IS_FIRST>(scalar, values);
            }
        }
        DataType::Boolean
        | DataType::Binary
        | DataType::String
        | DataType::Number(_)
        | DataType::Decimal(_)
        | DataType::Timestamp
        | DataType::TimestampTz
        | DataType::TimestampNtz
        | DataType::Date
        | DataType::Interval
        | DataType::Array(_)
        | DataType::Map(_)
        | DataType::Bitmap
        | DataType::Tuple(_)
        | DataType::Variant
        | DataType::Geometry
        | DataType::Geography
        | DataType::Vector(_)
        | DataType::Opaque(_)
        | DataType::AggregateState(_) => {
            combine_group_hash_const_nonnull::<IS_FIRST>(scalar, values)
        }
        DataType::Generic(_) | DataType::StageLocation => unreachable!(),
    }
}

fn combine_group_hash_const_nonnull<const IS_FIRST: bool>(scalar: &Scalar, values: &mut [u64]) {
    let hash = match scalar {
        Scalar::Null => unreachable!(),
        // A nullable singleton constant must hash like its column, see `HashVisitor::visit_column`.
        Scalar::EmptyArray | Scalar::EmptyMap => NULL_HASH_VAL,
        Scalar::Number(v) => with_number_type!(|NUM_TYPE| match v {
            NumberScalar::NUM_TYPE(value) => value.agg_hash(),
        }),
        Scalar::Decimal(v) => {
            with_decimal_mapped_type!(|F| match v {
                DecimalScalar::F(v, size) => {
                    with_decimal_mapped_type!(|T| match size.data_kind() {
                        DecimalDataKind::T => {
                            v.as_decimal::<T>().agg_hash()
                        }
                    })
                }
            })
        }
        Scalar::Timestamp(value) | Scalar::TimestampNtz(value) => value.agg_hash(),
        Scalar::Date(value) => value.agg_hash(),
        Scalar::Boolean(value) => value.agg_hash(),
        Scalar::String(value) => value.as_bytes().agg_hash(),
        Scalar::Binary(value) | Scalar::Variant(value) => value.agg_hash(),
        Scalar::Geography(value) => value.0.agg_hash(),
        Scalar::TimestampTz(_)
        | Scalar::Interval(_)
        | Scalar::Array(_)
        | Scalar::Map(_)
        | Scalar::Bitmap(_)
        | Scalar::Tuple(_)
        | Scalar::Geometry(_)
        | Scalar::Vector(_)
        | Scalar::Opaque(_) => scalar.as_ref().agg_hash(),
    };
    apply_const_hash::<IS_FIRST>(values, hash);
}

fn apply_const_hash<const IS_FIRST: bool>(values: &mut [u64], hash: u64) {
    if IS_FIRST {
        for val in values.iter_mut() {
            *val = hash;
        }
    } else {
        for val in values.iter_mut() {
            *val = merge_hash(*val, hash);
        }
    }
}

struct HashVisitor<'a, const IS_FIRST: bool> {
    values: &'a mut [u64],
}

impl<const IS_FIRST: bool> ValueVisitor for HashVisitor<'_, IS_FIRST> {
    type Error = ErrorCode;

    fn visit_scalar(&mut self, _: Scalar) -> Result<()> {
        unreachable!()
    }

    fn visit_typed_column<T: ValueType>(
        &mut self,
        column: T::Column,
        data_type: &DataType,
    ) -> Result<()> {
        self.combine_group_hash_type_column::<AnyType>(&T::upcast_column_with_type(
            column, data_type,
        ));
        Ok(())
    }

    fn visit_any_number(&mut self, column: NumberColumn) -> Result<()> {
        with_number_mapped_type!(|NUM_TYPE| match column.data_type() {
            NumberDataType::NUM_TYPE => {
                let c = <NUM_TYPE as Number>::try_downcast_column(&column).unwrap();
                self.combine_group_hash_type_column::<NumberType<NUM_TYPE>>(&c)
            }
        });
        Ok(())
    }

    fn visit_any_decimal(&mut self, decimal_column: DecimalColumn) -> Result<()> {
        with_decimal_mapped_type!(|F| match decimal_column {
            DecimalColumn::F(buffer, size) => {
                with_decimal_mapped_type!(|T| match size.data_kind() {
                    DecimalDataKind::T => {
                        self.combine_group_hash_type_column::<DecimalView<F, T>>(&buffer);
                    }
                });
            }
        });
        Ok(())
    }

    fn visit_nullable(&mut self, column: Box<NullableColumn<AnyType>>) -> Result<()> {
        let (column, validity) = column.destructure();
        if IS_FIRST {
            self.visit_column(column)?;
            for (val, ok) in self.values.iter_mut().zip(validity.iter()) {
                if !ok {
                    *val = NULL_HASH_VAL;
                }
            }
        } else {
            let mut values2 = vec![0; validity.len()];
            HashVisitor::<true> {
                values: &mut values2,
            }
            .visit_column(column)?;
            for ((x, val), ok) in values2
                .iter()
                .zip(self.values.iter_mut())
                .zip(validity.iter())
            {
                if ok {
                    *val = (*val).wrapping_mul(NULL_HASH_VAL) ^ *x;
                } else {
                    *val = (*val).wrapping_mul(NULL_HASH_VAL) ^ NULL_HASH_VAL;
                }
            }
        }
        Ok(())
    }

    fn visit_boolean(&mut self, bitmap: Bitmap) -> Result<()> {
        self.combine_group_hash_type_column::<BooleanType>(&bitmap);
        Ok(())
    }

    fn visit_timestamp(&mut self, buffer: Buffer<i64>) -> Result<()> {
        self.combine_group_hash_type_column::<TimestampType>(&buffer);
        Ok(())
    }

    fn visit_timestamp_ntz(&mut self, buffer: Buffer<i64>) -> Result<()> {
        self.combine_group_hash_type_column::<TimestampNtzType>(&buffer);
        Ok(())
    }

    fn visit_date(&mut self, buffer: Buffer<i32>) -> Result<()> {
        self.combine_group_hash_type_column::<DateType>(&buffer);
        Ok(())
    }

    fn visit_binary(&mut self, column: BinaryColumn) -> Result<()> {
        self.combine_group_hash_string_column::<BinaryType>(&column);
        Ok(())
    }

    fn visit_string(&mut self, column: StringColumn) -> Result<()> {
        self.combine_group_hash_string_column::<StringType>(&column);
        Ok(())
    }

    fn visit_bitmap(&mut self, column: BinaryColumn) -> Result<()> {
        // Equal bitmaps can have different encodings, including within the hybrid format.
        self.combine_group_hash_type_column::<AnyType>(&Column::Bitmap(column));
        Ok(())
    }

    fn visit_variant(&mut self, column: BinaryColumn) -> Result<()> {
        self.combine_group_hash_string_column::<VariantType>(&column);
        Ok(())
    }

    fn visit_geometry(&mut self, column: BinaryColumn) -> Result<()> {
        self.combine_group_hash_type_column::<AnyType>(&Column::Geometry(column));
        Ok(())
    }

    fn visit_geography(&mut self, column: GeographyColumn) -> Result<()> {
        self.combine_group_hash_string_column::<GeographyType>(&column);
        Ok(())
    }

    fn visit_encoded(&mut self, column: Box<EncodedColumn>) -> Result<()> {
        // Hashing once per dictionary value only pays when there are fewer values than rows:
        // aggregation hashes batches of a block, and each batch carries the whole dictionary.
        let EncodedColumn::Dict(dict) = column.as_ref() else {
            return self.visit_column(column.decode());
        };
        if dict.values.len() > dict.len() {
            return self.visit_column(column.decode());
        }
        let mut hashes = vec![0; dict.values.len()];
        HashVisitor::<true> {
            values: &mut hashes,
        }
        .visit_column(dict.values.clone())?;
        for (val, key) in self.values.iter_mut().zip(dict.keys.iter()) {
            let hash = hashes[key as usize];
            *val = if IS_FIRST {
                hash
            } else {
                (*val).wrapping_mul(NULL_HASH_VAL) ^ hash
            };
        }
        Ok(())
    }

    fn visit_column(&mut self, column: Column) -> Result<()> {
        match column {
            Column::Null { .. } | Column::EmptyArray { .. } | Column::EmptyMap { .. } => {
                apply_const_hash::<IS_FIRST>(self.values, NULL_HASH_VAL);
            }
            _ => {
                Self::default_visit_column(column, self)?;
            }
        };
        Ok(())
    }
}

impl<const IS_FIRST: bool> HashVisitor<'_, IS_FIRST> {
    fn combine_group_hash_type_column<T>(&mut self, col: &T::Column)
    where
        T: AccessType,
        for<'a> T::ScalarRef<'a>: AggHash,
    {
        if IS_FIRST {
            for (x, val) in T::iter_column(col).zip(self.values.iter_mut()) {
                *val = x.agg_hash();
            }
        } else {
            for (x, val) in T::iter_column(col).zip(self.values.iter_mut()) {
                *val = (*val).wrapping_mul(NULL_HASH_VAL) ^ x.agg_hash();
            }
        }
    }

    fn combine_group_hash_string_column<T>(&mut self, col: &T::Column)
    where
        T: ValueType,
        for<'a> T::ScalarRef<'a>: AsRef<[u8]>,
    {
        if IS_FIRST {
            for (x, val) in T::iter_column(col).zip(self.values.iter_mut()) {
                *val = x.as_ref().agg_hash();
            }
        } else {
            for (x, val) in T::iter_column(col).zip(self.values.iter_mut()) {
                *val = (*val).wrapping_mul(NULL_HASH_VAL) ^ x.as_ref().agg_hash();
            }
        }
    }
}

pub fn group_hash_value_spread<I: Index>(
    indices: &[I],
    value: Value<AnyType>,
    first: bool,
    target: &mut [u64],
) -> Result<()> {
    if first {
        let mut v = IndexHashVisitor::<true, _>::new(indices, target);
        v.visit_value(value)
    } else {
        let mut v = IndexHashVisitor::<false, _>::new(indices, target);
        v.visit_value(value)
    }
}

struct IndexHashVisitor<'a, 'b, const IS_FIRST: bool, I>
where I: Index
{
    indices: &'a [I],
    target: &'b mut [u64],
}

impl<'a, 'b, const IS_FIRST: bool, I> IndexHashVisitor<'a, 'b, IS_FIRST, I>
where I: Index
{
    fn new(indices: &'a [I], target: &'b mut [u64]) -> Self {
        Self { indices, target }
    }
}

impl<const IS_FIRST: bool, I> ValueVisitor for IndexHashVisitor<'_, '_, IS_FIRST, I>
where I: Index
{
    fn visit_scalar(&mut self, scalar: Scalar) -> Result<()> {
        let hash = match scalar {
            Scalar::Null | Scalar::EmptyArray | Scalar::EmptyMap => NULL_HASH_VAL,
            Scalar::Number(v) => with_number_type!(|NUM_TYPE| match v {
                NumberScalar::NUM_TYPE(v) => v.agg_hash(),
            }),
            Scalar::Decimal(v) => match v {
                DecimalScalar::Decimal64(v, _) => (v as i128).agg_hash(),
                DecimalScalar::Decimal128(v, _) => v.agg_hash(),
                DecimalScalar::Decimal256(v, _) => v.agg_hash(),
            },
            Scalar::Timestamp(v) | Scalar::TimestampNtz(v) => v.agg_hash(),
            Scalar::Date(v) => v.agg_hash(),
            Scalar::Boolean(v) => v.agg_hash(),
            Scalar::Binary(v) => v.agg_hash(),
            Scalar::String(v) => v.as_bytes().agg_hash(),
            Scalar::Variant(v) => v.agg_hash(),
            Scalar::Geography(v) => v.0.agg_hash(),
            Scalar::Opaque(v) => v.as_ref().agg_hash(),
            v => v.as_ref().agg_hash(),
        };
        self.visit_indices(|_| hash)
    }

    fn visit_null(&mut self, _len: usize) -> Result<()> {
        self.visit_indices(|_| NULL_HASH_VAL)
    }

    fn visit_empty_array(&mut self, _len: usize) -> Result<()> {
        self.visit_indices(|_| NULL_HASH_VAL)
    }

    fn visit_empty_map(&mut self, _len: usize) -> Result<()> {
        self.visit_indices(|_| NULL_HASH_VAL)
    }

    fn visit_any_number(&mut self, column: crate::types::NumberColumn) -> Result<()> {
        with_number_type!(|NUM_TYPE| match column {
            NumberColumn::NUM_TYPE(buffer) => {
                let buffer = buffer.as_ref();
                self.visit_indices(|i| buffer[i.to_usize()].agg_hash())
            }
        })
    }

    fn visit_timestamp(&mut self, buffer: Buffer<i64>) -> Result<()> {
        self.visit_number(buffer)
    }

    fn visit_timestamp_ntz(&mut self, buffer: Buffer<i64>) -> Result<()> {
        self.visit_number(buffer)
    }

    fn visit_date(&mut self, buffer: Buffer<i32>) -> Result<()> {
        self.visit_number(buffer)
    }

    fn visit_any_decimal(&mut self, column: DecimalColumn) -> Result<()> {
        with_decimal_mapped_type!(|F| match &column {
            DecimalColumn::F(_, size) => {
                with_decimal_mapped_type!(|T| match size.data_kind() {
                    DecimalDataKind::T => {
                        type D = DecimalView<F, T>;
                        let buffer = D::try_downcast_column(&Column::Decimal(column)).unwrap();
                        self.visit_indices(|i| buffer[i.to_usize()].agg_hash())
                    }
                })
            }
        })
    }

    fn visit_binary(&mut self, column: crate::types::BinaryColumn) -> Result<()> {
        self.visit_indices(|i| column.index(i.to_usize()).unwrap().agg_hash())
    }

    fn visit_opaque(&mut self, column: crate::types::OpaqueColumn) -> Result<()> {
        self.visit_indices(|i| {
            let scalar = unsafe { column.index_unchecked(i.to_usize()) };
            scalar.agg_hash()
        })
    }

    fn visit_variant(&mut self, column: crate::types::BinaryColumn) -> Result<()> {
        self.visit_binary(column)
    }

    fn visit_bitmap(&mut self, column: crate::types::BinaryColumn) -> Result<()> {
        self.visit_typed_column::<BitmapType>(column, &DataType::Bitmap)
    }

    fn visit_string(&mut self, column: crate::types::StringColumn) -> Result<()> {
        self.visit_indices(|i| column.index(i.to_usize()).unwrap().as_bytes().agg_hash())
    }

    fn visit_boolean(&mut self, bitmap: Bitmap) -> Result<()> {
        self.visit_indices(|i| bitmap.get(i.to_usize()).unwrap().agg_hash())
    }

    fn visit_geometry(&mut self, column: crate::types::BinaryColumn) -> Result<()> {
        self.visit_typed_column::<GeometryType>(column, &DataType::Geometry)
    }

    fn visit_geography(&mut self, column: crate::types::GeographyColumn) -> Result<()> {
        self.visit_binary(column.0)
    }

    fn visit_nullable(&mut self, column: Box<crate::types::NullableColumn<AnyType>>) -> Result<()> {
        let (column, validity) = column.destructure();
        let indices = self
            .indices
            .iter()
            .cloned()
            .filter(|&i| {
                let i = i.to_usize();
                let ok = validity.get(i).unwrap();
                if !ok {
                    let val = &mut self.target[i];
                    if IS_FIRST {
                        *val = NULL_HASH_VAL;
                    } else {
                        *val = merge_hash(*val, NULL_HASH_VAL);
                    }
                }
                ok
            })
            .collect::<Vec<_>>();
        if IS_FIRST {
            let mut v = IndexHashVisitor::<true, _>::new(&indices, self.target);
            v.visit_column(column)
        } else {
            let mut v = IndexHashVisitor::<false, _>::new(&indices, self.target);
            v.visit_column(column)
        }
    }

    fn visit_typed_column<T: ValueType>(
        &mut self,
        column: T::Column,
        data_type: &DataType,
    ) -> Result<()> {
        self.visit_indices(|i| {
            let x = T::upcast_scalar_with_type(
                T::to_owned_scalar(T::index_column(&column, i.to_usize()).unwrap()),
                data_type,
            );
            x.as_ref().agg_hash()
        })
    }
}

impl<const IS_FIRST: bool, I> IndexHashVisitor<'_, '_, IS_FIRST, I>
where I: Index
{
    fn visit_indices<F>(&mut self, do_hash: F) -> Result<()>
    where F: Fn(&I) -> u64 {
        self.visit_indices_update(|i, val| {
            let hash = do_hash(i);
            if IS_FIRST {
                *val = hash;
            } else {
                *val = merge_hash(*val, hash);
            }
        })
    }

    fn visit_indices_update<F>(&mut self, update: F) -> Result<()>
    where F: Fn(&I, &mut u64) {
        for i in self.indices {
            let val = &mut self.target[i.to_usize()];
            update(i, val);
        }
        Ok(())
    }
}

fn merge_hash(a: u64, b: u64) -> u64 {
    a.wrapping_mul(NULL_HASH_VAL) ^ b
}

trait AggHash {
    fn agg_hash(&self) -> u64;
}

// MIT License
// Copyright (c) 2018-2021 Martin Ankerl
// https://github.com/martinus/robin-hood-hashing/blob/3.11.5/LICENSE
// Rewrite using chatgpt

impl AggHash for [u8] {
    fn agg_hash(&self) -> u64 {
        const M: u64 = 0xc6a4a7935bd1e995;
        const SEED: u64 = 0xe17a1465;
        const R: u64 = 47;

        let mut h = SEED ^ (self.len() as u64).wrapping_mul(M);
        let n_blocks = self.len() / 8;

        for i in 0..n_blocks {
            let mut k = unsafe { (&self[i * 8] as *const u8 as *const u64).read_unaligned() };

            k = k.wrapping_mul(M);
            k ^= k >> R;
            k = k.wrapping_mul(M);

            h ^= k;
            h = h.wrapping_mul(M);
        }

        let data8 = &self[n_blocks * 8..];
        for (i, &value) in data8.iter().enumerate() {
            h ^= (value as u64) << (8 * (data8.len() - i - 1));
        }

        h ^= h >> R;
        h = h.wrapping_mul(M);
        h ^= h >> R;

        h
    }
}

macro_rules! impl_agg_hash_for_primitive_types {
    ($t: ty) => {
        impl AggHash for $t {
            #[inline(always)]
            fn agg_hash(&self) -> u64 {
                let mut x = *self as u64;
                x ^= x >> 32;
                x = x.wrapping_mul(0xd6e8feb86659fd93);
                x ^= x >> 32;
                x = x.wrapping_mul(0xd6e8feb86659fd93);
                x ^= x >> 32;
                x
            }
        }
    };
}

impl_agg_hash_for_primitive_types!(u8);
impl_agg_hash_for_primitive_types!(i8);
impl_agg_hash_for_primitive_types!(u16);
impl_agg_hash_for_primitive_types!(i16);
impl_agg_hash_for_primitive_types!(u32);
impl_agg_hash_for_primitive_types!(i32);
impl_agg_hash_for_primitive_types!(u64);
impl_agg_hash_for_primitive_types!(i64);

impl AggHash for bool {
    fn agg_hash(&self) -> u64 {
        *self as u64
    }
}

impl AggHash for i128 {
    fn agg_hash(&self) -> u64 {
        self.to_le_bytes().agg_hash()
    }
}

impl AggHash for i256 {
    fn agg_hash(&self) -> u64 {
        self.to_le_bytes().agg_hash()
    }
}

// Float keys hash the bits of the canonical class representative so that
// `-0.0`/`+0.0` and every NaN payload share one hash. See
// `OrderedFloat::canonicalize`.
impl AggHash for OrderedFloat<f32> {
    #[inline(always)]
    fn agg_hash(&self) -> u64 {
        self.canonicalize().to_bits().agg_hash()
    }
}

impl AggHash for OrderedFloat<f64> {
    #[inline(always)]
    fn agg_hash(&self) -> u64 {
        self.canonicalize().to_bits().agg_hash()
    }
}

impl AggHash for OpaqueScalarRef<'_> {
    fn agg_hash(&self) -> u64 {
        self.to_le_bytes().agg_hash()
    }
}

impl AggHash for ScalarRef<'_> {
    #[inline(always)]
    fn agg_hash(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.hash(&mut hasher);
        hasher.finish()
    }
}

#[cfg(test)]
mod tests {
    use databend_common_column::bitmap::Bitmap;
    use databend_common_column::types::months_days_micros;
    use databend_common_column::types::timestamp_tz;

    use super::*;
    use crate::BlockEntry;
    use crate::DataBlock;
    use crate::FromData;
    use crate::ProjectedBlock;
    use crate::Value;
    use crate::types::ArgType;
    use crate::types::DecimalSize;
    use crate::types::Int32Type;
    use crate::types::NullableColumn;
    use crate::types::NullableType;
    use crate::types::NumberScalar;
    use crate::types::OpaqueScalar;
    use crate::types::VectorDataType;
    use crate::types::VectorScalar;
    use crate::types::geography::Geography;

    fn merge_hash_slice(ls: &[u64]) -> u64 {
        ls.iter().cloned().reduce(merge_hash).unwrap()
    }

    #[test]
    fn test_group_hash_entries_const_equals_column() {
        let num_rows = 5;
        let block = sample_block(num_rows);
        let full_block = block.convert_to_full();

        for projection in (1..block.num_columns())
            .map(|b| vec![b - 1, b])
            .chain(Some((0..block.num_columns()).collect()))
            .collect::<Vec<_>>()
        {
            let mut const_hashes = vec![0; block.num_rows()];
            let mut col_hashes = vec![0; full_block.num_rows()];
            group_hash_entries(
                ProjectedBlock::project(&projection, &block),
                &mut const_hashes,
            );
            group_hash_entries(
                ProjectedBlock::project(&projection, &full_block),
                &mut col_hashes,
            );
            assert_eq!(const_hashes, col_hashes);
        }
    }

    #[test]
    fn test_singleton_group_hash_ignores_previous_hashes() {
        let num_rows = 3;
        let block = sample_block(num_rows);
        let full_block = block.convert_to_full();

        // Null, EmptyArray and EmptyMap have only one possible value. Each must
        // initialize the first key even when the hash buffer is reused.
        for singleton in 0..3 {
            for projection in [vec![singleton], vec![singleton, 6], vec![6, singleton]] {
                let mut expected = vec![0; num_rows];
                group_hash_entries(ProjectedBlock::project(&projection, &block), &mut expected);

                for input in [&block, &full_block] {
                    let entries = ProjectedBlock::project(&projection, input);
                    let mut hashes = vec![u64::MAX; num_rows];
                    group_hash_entries(entries, &mut hashes);
                    assert_eq!(hashes, expected, "projection: {projection:?}");
                    group_hash_entries(entries, &mut hashes);
                    assert_eq!(hashes, expected, "reused buffer: {projection:?}");
                }
            }
        }
    }

    #[test]
    fn test_singleton_group_hash_value_spread_matches_entries() -> Result<()> {
        let num_rows = 3;
        let block = sample_block(num_rows);
        let full_block = block.convert_to_full();
        let indices = [0_u32, 2];

        for singleton in 0..3 {
            for projection in [vec![singleton], vec![singleton, 6], vec![6, singleton]] {
                let mut expected = vec![0; num_rows];
                group_hash_entries(ProjectedBlock::project(&projection, &block), &mut expected);

                for input in [&block, &full_block] {
                    let mut hashes = vec![u64::MAX; num_rows];
                    for (i, entry) in ProjectedBlock::project(&projection, input)
                        .iter()
                        .enumerate()
                    {
                        group_hash_value_spread(&indices, entry.value(), i == 0, &mut hashes)?;
                    }
                    assert_eq!(hashes[0], expected[0], "projection: {projection:?}");
                    assert_eq!(hashes[1], u64::MAX, "unselected row must be unchanged");
                    assert_eq!(hashes[2], expected[2], "projection: {projection:?}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_incremental_group_hash_equals_projected_block() {
        let block = sample_block(5).convert_to_full();
        let projection = (0..block.num_columns()).collect::<Vec<_>>();
        let entries = ProjectedBlock::project(&projection, &block);
        let mut projected_hashes = vec![0; block.num_rows()];
        let mut incremental_hashes = vec![0; block.num_rows()];

        group_hash_entries(entries, &mut projected_hashes);
        for (index, entry) in entries.iter().enumerate() {
            group_hash_entry(entry, &mut incremental_hashes, index == 0);
        }

        assert_eq!(projected_hashes, incremental_hashes);
    }

    fn sample_block(num_rows: usize) -> DataBlock {
        let cases = [
            (DataType::Null, Scalar::Null),
            (DataType::EmptyArray, Scalar::EmptyArray),
            (DataType::EmptyMap, Scalar::EmptyMap),
            (DataType::Boolean, Scalar::Boolean(true)),
            (DataType::Binary, Scalar::Binary(vec![1, 2, 3, 4])),
            (DataType::String, Scalar::String("const_str".to_string())),
            (
                Int32Type::data_type(),
                Scalar::Number(NumberScalar::Int32(123)),
            ),
            (
                DataType::Number(NumberDataType::Float64),
                Scalar::Number(NumberScalar::Float64(OrderedFloat(1.25))),
            ),
            {
                let decimal_size = DecimalSize::new(20, 3).unwrap();
                (
                    DataType::Decimal(decimal_size),
                    Scalar::Decimal(DecimalScalar::Decimal128(123456_i128, decimal_size)),
                )
            },
            (DataType::Timestamp, Scalar::Timestamp(123_456_789)),
            (DataType::TimestampNtz, Scalar::TimestampNtz(123_456_789)),
            (
                DataType::TimestampTz,
                Scalar::TimestampTz(timestamp_tz::new(123_456, 3_600)),
            ),
            (DataType::Date, Scalar::Date(42)),
            (
                DataType::Interval,
                Scalar::Interval(months_days_micros::new(1, 2, 3)),
            ),
            (DataType::Bitmap, Scalar::Bitmap(vec![0b10101010])),
            (DataType::Variant, Scalar::Variant(vec![1, 2, 3, 4])),
            (DataType::Geometry, Scalar::Geometry(vec![9, 9, 9])),
            (
                DataType::Geography,
                Scalar::Geography(Geography(vec![1, 2, 3])),
            ),
            (
                DataType::Vector(VectorDataType::Int8(2)),
                Scalar::Vector(VectorScalar::Int8(vec![1, 2])),
            ),
            (
                DataType::Opaque(2),
                Scalar::Opaque(OpaqueScalar::Opaque2([1, 2])),
            ),
            {
                let array_ty = DataType::Array(Box::new(Int32Type::data_type()));
                (array_ty.clone(), Scalar::default_value(&array_ty))
            },
            {
                let map_ty = DataType::Map(Box::new(DataType::Tuple(vec![
                    DataType::String,
                    Int32Type::data_type(),
                ])));
                let val = Scalar::default_value(&map_ty);
                (map_ty, val)
            },
            {
                let tuple_ty = DataType::Tuple(vec![DataType::String, Int32Type::data_type()]);
                (
                    tuple_ty,
                    Scalar::Tuple(vec![
                        Scalar::String("tuple_0".to_string()),
                        Scalar::Number(NumberScalar::Int32(0)),
                    ]),
                )
            },
            (
                Int32Type::data_type().wrap_nullable(),
                Scalar::Number(NumberScalar::Int32(999)),
            ),
            (Int32Type::data_type().wrap_nullable(), Scalar::Null),
        ];

        DataBlock::from_iter(
            cases.into_iter().map(|(data_type, scalar)| {
                BlockEntry::new_const_column(data_type, scalar, num_rows)
            }),
            num_rows,
        )
    }

    #[test]
    fn test_value_spread() -> Result<()> {
        let data = DataBlock::new(
            vec![
                Int32Type::from_data(vec![3, 1, 2, 2, 4, 3, 7, 0, 3]).into(),
                BlockEntry::new_const_column_arg::<StringType>("a".to_string(), 9),
                Int32Type::from_data(vec![3, 1, 3, 2, 2, 3, 4, 3, 3]).into(),
                StringType::from_data(vec!["a", "b", "c", "d", "e", "f", "g", "h", "i"]).into(),
            ],
            9,
        );
        data.check_valid()?;

        {
            let mut target = vec![0; data.num_rows()];
            for (i, entry) in data.columns().iter().enumerate() {
                let indices = [0, 3, 8];
                group_hash_value_spread(&indices, entry.value(), i == 0, &mut target)?;
            }

            assert_eq!(
                [
                    merge_hash_slice(&[
                        3.agg_hash(),
                        b"a".agg_hash(),
                        3.agg_hash(),
                        b"a".agg_hash(),
                    ]),
                    0,
                    0,
                    merge_hash_slice(&[
                        2.agg_hash(),
                        b"a".agg_hash(),
                        2.agg_hash(),
                        b"d".agg_hash(),
                    ]),
                    0,
                    0,
                    0,
                    0,
                    merge_hash_slice(&[
                        3.agg_hash(),
                        b"a".agg_hash(),
                        3.agg_hash(),
                        b"i".agg_hash(),
                    ]),
                ]
                .as_slice(),
                &target
            );
        }

        {
            let c = Int32Type::from_data(vec![3, 1, 2]);
            let c = NullableColumn::new(c, Bitmap::from([true, true, false]));
            let nc = NullableType::<AnyType>::upcast_column_with_type(
                c,
                &Int32Type::data_type().wrap_nullable(),
            );

            let indices = [0, 1, 2];
            let mut target = vec![0; 3];
            group_hash_value_spread(
                &indices,
                Value::<AnyType>::Column(nc.clone()),
                true,
                &mut target,
            )?;

            assert_eq!(
                [
                    merge_hash_slice(&[3.agg_hash()]),
                    merge_hash_slice(&[1.agg_hash()]),
                    merge_hash_slice(&[NULL_HASH_VAL]),
                ]
                .as_slice(),
                &target
            );

            let c = Int32Type::from_data(vec![2, 4, 3]);
            group_hash_value_spread(&indices, Value::<AnyType>::Column(c), false, &mut target)?;

            assert_eq!(
                [
                    merge_hash_slice(&[3.agg_hash(), 2.agg_hash()]),
                    merge_hash_slice(&[1.agg_hash(), 4.agg_hash()]),
                    merge_hash_slice(&[NULL_HASH_VAL, 3.agg_hash()]),
                ]
                .as_slice(),
                &target
            );

            group_hash_value_spread(&indices, Value::<AnyType>::Column(nc), false, &mut target)?;

            assert_eq!(
                [
                    merge_hash_slice(&[3.agg_hash(), 2.agg_hash(), 3.agg_hash()]),
                    merge_hash_slice(&[1.agg_hash(), 4.agg_hash(), 1.agg_hash()]),
                    merge_hash_slice(&[NULL_HASH_VAL, 3.agg_hash(), NULL_HASH_VAL]),
                ]
                .as_slice(),
                &target
            );
        }
        Ok(())
    }

    #[test]
    fn test_dict_value_hashes_match_group_hash_entries() {
        const ROWS: usize = 5000;
        let dict = |ndv: usize| {
            let values =
                StringType::from_data((0..ndv).map(|i| format!("v{i}")).collect::<Vec<_>>());
            let keys =
                NarrowBuffer::pack((0..ROWS).map(|i| ((i * 7) % ndv) as u64), ndv as u64 - 1);
            Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(keys, values))))
        };
        let validity = (0..ROWS).map(|i| i % 5 != 0).collect::<Bitmap>();
        let block = DataBlock::new(
            vec![
                BlockEntry::from(Int32Type::from_data(
                    (0..ROWS as i32).map(|i| i % 13).collect(),
                )),
                BlockEntry::from(dict(300)),
                BlockEntry::from(dict(4000).wrap_nullable(Some(validity))),
                BlockEntry::from(dict(ROWS + 1)),
            ],
            ROWS,
        );
        for projection in [vec![0, 1, 2, 3], vec![2, 0], vec![1], vec![3, 1]] {
            let entries = ProjectedBlock::project(&projection, &block);
            let dict_hashes = DictValueHashes::new(entries, ROWS).unwrap();
            for range in [0..2048, 2048..4096, 4096..ROWS, 100..3000] {
                let slice = entries
                    .iter()
                    .map(|e| e.slice(range.clone()))
                    .collect::<Vec<_>>();
                let decoded = slice
                    .iter()
                    .map(|e| BlockEntry::from(e.to_column().decode_owned()))
                    .collect::<Vec<_>>();
                let mut expected = vec![0; range.len()];
                group_hash_entries((&decoded).into(), &mut expected);
                let mut actual = vec![u64::MAX; range.len()];
                dict_hashes.group_hash_entries((&slice).into(), &mut actual);
                assert_eq!(
                    actual, expected,
                    "projection {projection:?}, rows {range:?}"
                );
            }
        }
        // One batch, or no dictionary of strings: nothing to hash ahead.
        assert!(DictValueHashes::new(ProjectedBlock::project(&[1], &block), BATCH_SIZE).is_none());
        assert!(DictValueHashes::new(ProjectedBlock::project(&[0, 3], &block), ROWS).is_none());
    }
}
