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

//! Columnar tape buffer, incremental type inference, direct column materialization,
//! and CSR counting-sort shared-map builders for virtual column sidecars.
//!
//! Each observed leaf is recorded as a [`TapeCell`] holding the [`LeafSpan`] of a
//! validated leaf inside pinned `Buffer<u8>` slices of source `Variant` columns.
//! `jsonb` decodes the leaves; this module only maps them to Databend types.

use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;
use databend_common_column::buffer::Buffer;
use databend_common_column::types::months_days_micros;
use databend_common_column::types::timestamp_tz;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableDataType;
use databend_common_expression::conversion::number_common_type;
use databend_common_expression::infer_schema_type;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::array::ArrayColumn;
use databend_common_expression::types::binary::BinaryColumnBuilder;
use databend_common_expression::types::decimal::Decimal;
use databend_common_expression::types::i256;
use databend_common_expression::types::number::F64;
use databend_common_expression::types::string::StringColumnBuilder;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_index::VirtualColumnSharedDataType;
use databend_storages_common_table_meta::meta::VirtualColumnPhysicalType;
use jsonb::ExtensionValue;
use jsonb::LeafKind;
use jsonb::LeafSpan;
use jsonb::LeafValue;
use jsonb::Number;

/// Zero-copy reference to a validated JSONB leaf inside `source_buffers`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct TapeCell {
    pub(super) row: u32,
    pub(super) buf_idx: u32,
    /// Where the leaf is in the buffer `buf_idx`.
    pub(super) span: LeafSpan,
}

impl TapeCell {
    /// Decodes the leaf, which was validated when it was recorded.
    #[inline]
    fn value(self, bufs: &[Buffer<u8>]) -> LeafValue<'_> {
        self.span
            .value(bufs[self.buf_idx as usize].as_slice())
            .expect("validated JSONB leaf")
    }

    #[inline]
    fn as_str(self, bufs: &[Buffer<u8>]) -> &str {
        debug_assert_eq!(self.span.kind(), LeafKind::String);
        let slice = bufs[self.buf_idx as usize].as_slice();
        let start = self.span.payload_offset();
        let bytes = &slice[start..start + self.span.payload_len()];
        debug_assert!(std::str::from_utf8(bytes).is_ok());
        // SAFETY: `TapeCell` is module-private and `as_str` is only invoked on
        // `LeafKind::String` slices inside immutable `Buffer<u8>`s whose payload
        // UTF-8 was already validated by `jsonb::RawJsonb::visit_leaves`
        // (`scalar_kind` -> `decode_str`) when recording `self.span`.
        unsafe { std::str::from_utf8_unchecked(bytes) }
    }

    #[inline]
    fn number(self, bufs: &[Buffer<u8>]) -> Number {
        match self.value(bufs) {
            LeafValue::Number(n) => n,
            _ => unreachable!("validated JSONB number leaf"),
        }
    }

    /// Appends the leaf as a JSONB value of its own, copied from
    /// `source_buffers` without intermediate DOM parsing or re-encoding.
    #[inline]
    fn write_jsonb(self, builder: &mut BinaryColumnBuilder, bufs: &[Buffer<u8>]) {
        self.write_jsonb_to(bufs, &mut builder.data);
    }

    #[inline]
    fn write_jsonb_to(self, bufs: &[Buffer<u8>], out: &mut Vec<u8>) {
        self.span
            .write_jsonb_to(bufs[self.buf_idx as usize].as_slice(), out)
            .expect("validated JSONB leaf");
    }
}

/// Incremental type-inference state per extracted path.
#[derive(Clone, Debug, Default)]
pub(super) enum InferredTypeState {
    #[default]
    Unseen,
    Typed(DataType),
    FallbackJsonb,
}

impl InferredTypeState {
    #[inline]
    pub(super) fn observe(&mut self, data_type: DataType) {
        match self {
            Self::FallbackJsonb => {}
            Self::Unseen => {
                if matches!(data_type, DataType::Variant)
                    || data_type_to_physical_type(&data_type).is_none()
                {
                    *self = Self::FallbackJsonb;
                } else {
                    *self = Self::Typed(data_type);
                }
            }
            Self::Typed(current) => {
                if *current == data_type {
                    return;
                }
                match merge_virtual_data_types(current.clone(), data_type) {
                    Some(merged) if data_type_to_physical_type(&merged).is_some() => {
                        *current = merged;
                    }
                    _ => *self = Self::FallbackJsonb,
                }
            }
        }
    }

    pub(super) fn physical_type(&self, has_json_null: bool) -> VirtualColumnPhysicalType {
        if has_json_null {
            return VirtualColumnPhysicalType::Jsonb;
        }
        match self {
            Self::Typed(dt) => {
                data_type_to_physical_type(dt).unwrap_or(VirtualColumnPhysicalType::Jsonb)
            }
            Self::Unseen | Self::FallbackJsonb => VirtualColumnPhysicalType::Jsonb,
        }
    }
}

/// Columnar tape for a single discovered path within one Variant column.
#[derive(Clone, Debug, Default)]
pub(super) struct PathTape {
    pub(super) cells: Vec<TapeCell>,
    pub(super) type_state: InferredTypeState,
    pub(super) has_json_null: bool,
}

impl PathTape {
    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.cells.is_empty()
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.cells.len()
    }

    /// Records `leaf` of the row `row`, whose bytes `row_bytes` start at
    /// `row_base` in the buffer `buf_idx`.
    #[inline]
    pub(super) fn push(
        &mut self,
        row: u32,
        buf_idx: u32,
        row_base: usize,
        leaf: LeafSpan,
        row_bytes: &[u8],
    ) {
        self.cells.push(TapeCell {
            row,
            buf_idx,
            span: leaf.rebase(row_base),
        });
        self.observe(leaf, row_bytes);
    }

    /// Records `leaf` for `num_rows` rows from `base_row`, where `bytes` are
    /// the whole buffer `buf_idx`.
    pub(super) fn push_repeated(
        &mut self,
        base_row: u32,
        num_rows: usize,
        buf_idx: u32,
        leaf: LeafSpan,
        bytes: &[u8],
    ) {
        if num_rows == 0 {
            return;
        }
        self.cells.reserve(num_rows);
        for r in 0..num_rows {
            self.cells.push(TapeCell {
                row: base_row + r as u32,
                buf_idx,
                span: leaf,
            });
        }
        self.observe(leaf, bytes);
    }

    #[inline]
    fn observe(&mut self, leaf: LeafSpan, bytes: &[u8]) {
        match infer_leaf_type(leaf, bytes) {
            Some(dt) => self.type_state.observe(dt),
            None => self.has_json_null = true,
        }
    }
}

/// The Databend type of a leaf, or `None` for JSON null. Kinds without a
/// native virtual column type, such as containers, stay `Variant`.
#[inline]
fn infer_leaf_type(leaf: LeafSpan, bytes: &[u8]) -> Option<DataType> {
    Some(match leaf.kind() {
        LeafKind::Null => return None,
        LeafKind::False | LeafKind::True => DataType::Boolean,
        LeafKind::String => DataType::String,
        LeafKind::UInt64 => DataType::Number(NumberDataType::UInt64),
        LeafKind::Int64 => DataType::Number(NumberDataType::Int64),
        LeafKind::Float64 => DataType::Number(NumberDataType::Float64),
        // The size of a decimal comes from its value, which `jsonb` widens
        // when it is out of the range of the type it is stored as.
        LeafKind::Decimal => match leaf.value(bytes) {
            Ok(LeafValue::Number(number)) => number_scalar(number).as_ref().infer_data_type(),
            _ => DataType::Variant,
        },
        LeafKind::Binary => DataType::Binary,
        LeafKind::Date => DataType::Date,
        LeafKind::Timestamp => DataType::Timestamp,
        LeafKind::TimestampTz => DataType::TimestampTz,
        LeafKind::Interval => DataType::Interval,
        _ => DataType::Variant,
    })
}

fn number_scalar(number: Number) -> Scalar {
    match number {
        Number::UInt64(v) => Scalar::Number(NumberScalar::UInt64(v)),
        Number::Int64(v) => Scalar::Number(NumberScalar::Int64(v)),
        Number::Float64(v) => Scalar::Number(NumberScalar::Float64(v.into())),
        Number::Decimal64(d) => Scalar::Decimal(DecimalScalar::Decimal64(
            d.value,
            DecimalSize::new_unchecked(i64::MAX_PRECISION, d.scale),
        )),
        Number::Decimal128(d) => Scalar::Decimal(DecimalScalar::Decimal128(
            d.value,
            DecimalSize::new_unchecked(i128::MAX_PRECISION, d.scale),
        )),
        Number::Decimal256(d) => Scalar::Decimal(DecimalScalar::Decimal256(
            i256(d.value),
            DecimalSize::new_unchecked(i256::MAX_PRECISION, d.scale),
        )),
    }
}

#[inline]
fn number_u64(number: Number) -> u64 {
    match number {
        Number::UInt64(v) => v,
        _ => unreachable!("unsigned integer leaf"),
    }
}

#[inline]
fn number_i64(number: Number) -> i64 {
    match number {
        Number::Int64(v) => v,
        _ => unreachable!("signed integer leaf"),
    }
}

/// A float leaf, or a decimal beyond `Decimal256`, which is read as a float.
#[inline]
fn number_f64(number: Number) -> F64 {
    match number {
        Number::Float64(v) => v.into(),
        _ => unreachable!("float leaf"),
    }
}

fn decode_cell_to_scalar(cell: TapeCell, bufs: &[Buffer<u8>]) -> Scalar {
    match cell.value(bufs) {
        LeafValue::Null => Scalar::Null,
        LeafValue::Bool(v) => Scalar::Boolean(v),
        LeafValue::String(v) => Scalar::String(v.to_owned()),
        LeafValue::Array(v) | LeafValue::Object(v) => {
            Scalar::Variant(AsRef::<[u8]>::as_ref(&v).to_vec())
        }
        LeafValue::Number(v) => number_scalar(v),
        LeafValue::Extension(v) => match v {
            ExtensionValue::Binary(v) => Scalar::Binary(v.to_vec()),
            ExtensionValue::Date(v) => Scalar::Date(v.value),
            ExtensionValue::Timestamp(v) => Scalar::Timestamp(v.value),
            ExtensionValue::TimestampTz(v) => {
                Scalar::TimestampTz(timestamp_tz::new(v.value, v.offset))
            }
            ExtensionValue::Interval(v) => {
                Scalar::Interval(months_days_micros::new(v.months, v.days, v.micros))
            }
            // Inferred as `Variant`, so its column copies the JSONB bytes.
            ExtensionValue::TimestampNtz(_) => unreachable!("TimestampNtz leaf stays JSONB"),
        },
        // A kind that `jsonb` added later stays JSONB, as `infer_leaf_type`
        // keeps it `Variant`.
        _ => {
            let mut out = Vec::new();
            cell.write_jsonb_to(bufs, &mut out);
            Scalar::Variant(out)
        }
    }
}

#[inline]
fn fill_sparse_values<T: Clone + Default>(
    total_rows: usize,
    cells: &[TapeCell],
    bufs: &[Buffer<u8>],
    decode: impl Fn(Number) -> T,
) -> (Vec<T>, Bitmap) {
    let mut values = vec![T::default(); total_rows];
    let mut validity = MutableBitmap::from_len_zeroed(total_rows);
    for &cell in cells {
        let row = cell.row as usize;
        values[row] = decode(cell.number(bufs));
        validity.set(row, true);
    }
    (values, validity.into())
}

pub(super) fn direct_column_table_type(
    physical_type: &VirtualColumnPhysicalType,
) -> Result<TableDataType> {
    let data_type = DataType::from(&physical_type.table_data_type()).wrap_nullable();
    infer_schema_type(&data_type)
}

pub(super) fn build_direct_column(
    total_rows: usize,
    tape: &PathTape,
    physical_type: &VirtualColumnPhysicalType,
    bufs: &[Buffer<u8>],
) -> Result<(Column, TableDataType)> {
    let data_type = DataType::from(&physical_type.table_data_type()).wrap_nullable();
    let table_type = direct_column_table_type(physical_type)?;

    let column = match physical_type {
        VirtualColumnPhysicalType::Jsonb => {
            let mut validity = MutableBitmap::from_len_zeroed(total_rows);
            let est: usize = tape.cells.iter().map(|c| c.span.jsonb_len()).sum();
            let mut builder = BinaryColumnBuilder::with_capacity(total_rows, est);
            let mut next_row = 0usize;
            for &cell in &tape.cells {
                let row = cell.row as usize;
                for _ in next_row..row {
                    builder.commit_row();
                }
                validity.set(row, true);
                cell.write_jsonb(&mut builder, bufs);
                builder.commit_row();
                next_row = row + 1;
            }
            for _ in next_row..total_rows {
                builder.commit_row();
            }
            Column::Variant(builder.build()).wrap_nullable(Some(validity.into()))
        }
        VirtualColumnPhysicalType::Boolean => {
            let mut values = MutableBitmap::from_len_zeroed(total_rows);
            let mut validity = MutableBitmap::from_len_zeroed(total_rows);
            for &cell in &tape.cells {
                let row = cell.row as usize;
                if cell.span.kind() == LeafKind::True {
                    values.set(row, true);
                }
                validity.set(row, true);
            }
            Column::Boolean(values.into()).wrap_nullable(Some(validity.into()))
        }
        VirtualColumnPhysicalType::Number(NumberDataType::UInt64) => {
            let (vals, valid) = fill_sparse_values(total_rows, &tape.cells, bufs, number_u64);
            Column::Number(NumberColumn::UInt64(vals.into())).wrap_nullable(Some(valid))
        }
        VirtualColumnPhysicalType::Number(NumberDataType::Int64) => {
            let (vals, valid) = fill_sparse_values(total_rows, &tape.cells, bufs, number_i64);
            Column::Number(NumberColumn::Int64(vals.into())).wrap_nullable(Some(valid))
        }
        VirtualColumnPhysicalType::Number(NumberDataType::Float64) => {
            let (vals, valid) = fill_sparse_values(total_rows, &tape.cells, bufs, number_f64);
            Column::Number(NumberColumn::Float64(vals.into())).wrap_nullable(Some(valid))
        }
        VirtualColumnPhysicalType::String => {
            let mut builder = StringColumnBuilder::with_capacity(total_rows);
            let mut validity = MutableBitmap::from_len_zeroed(total_rows);
            let mut next_row = 0usize;
            for &cell in &tape.cells {
                let row = cell.row as usize;
                if row > next_row {
                    builder.push_repeat("", row - next_row);
                }
                builder.put_and_commit(cell.as_str(bufs));
                validity.set(row, true);
                next_row = row + 1;
            }
            if next_row < total_rows {
                builder.push_repeat("", total_rows - next_row);
            }
            Column::String(builder.build()).wrap_nullable(Some(validity.into()))
        }
        _ => {
            let target_non_null = data_type.remove_nullable();
            let mut builder = ColumnBuilder::with_capacity(&data_type, total_rows);
            let mut next_row = 0usize;
            for &cell in &tape.cells {
                let row = cell.row as usize;
                if row > next_row {
                    builder.push_repeat(&ScalarRef::Null, row - next_row);
                }
                if cell.span.kind() == LeafKind::Null {
                    builder.push(ScalarRef::Null);
                } else {
                    let scalar = decode_cell_to_scalar(cell, bufs);
                    let casted = databend_common_expression::cast_scalar(
                        None,
                        scalar,
                        &target_non_null,
                        &BUILTIN_FUNCTIONS,
                    )?;
                    builder.push(casted.as_ref());
                }
                next_row = row + 1;
            }
            if next_row < total_rows {
                builder.push_repeat(&ScalarRef::Null, total_rows - next_row);
            }
            builder.build()
        }
    };
    Ok((column, table_type))
}

/// Two-pass CSR counting-sort scatter for Shared Map columns.
/// Preserves ascending `key_name_index` order within every row without
/// per-row `HashMap` or `Vec` allocations.
pub(super) fn build_shared_map_column(
    data_type: VirtualColumnSharedDataType,
    shared_path_ids: &[usize],
    tapes: &[PathTape],
    total_rows: usize,
    bufs: &[Buffer<u8>],
) -> Column {
    let mut counts = vec![0u32; total_rows];
    for &pid in shared_path_ids {
        for cell in &tapes[pid].cells {
            counts[cell.row as usize] += 1;
        }
    }

    let mut offsets = Vec::with_capacity(total_rows + 1);
    let mut write_pos = Vec::with_capacity(total_rows);
    let mut running = 0u64;
    offsets.push(0);
    for &count in &counts {
        write_pos.push(running as usize);
        running += count as u64;
        offsets.push(running);
    }
    let total_entries = running as usize;

    let mut keys = vec![0u32; total_entries];
    // Every slot is overwritten below; any cell fills them until then.
    let filler = shared_path_ids
        .iter()
        .find_map(|&pid| tapes[pid].cells.first().copied());
    let mut gathered = filler.map_or_else(Vec::new, |cell| vec![cell; total_entries]);
    for (key_idx, &pid) in shared_path_ids.iter().enumerate() {
        for &cell in &tapes[pid].cells {
            let dst = write_pos[cell.row as usize];
            write_pos[cell.row as usize] = dst + 1;
            keys[dst] = key_idx as u32;
            gathered[dst] = cell;
        }
    }

    let keys_col = Column::Number(NumberColumn::UInt32(keys.into()));
    let values_col = match data_type {
        VirtualColumnSharedDataType::Boolean => {
            let mut bits = MutableBitmap::from_len_zeroed(total_entries);
            for (i, cell) in gathered.iter().enumerate() {
                if cell.span.kind() == LeafKind::True {
                    bits.set(i, true);
                }
            }
            Column::Boolean(bits.into())
        }
        VirtualColumnSharedDataType::UInt64 => Column::Number(NumberColumn::UInt64(
            gathered
                .iter()
                .map(|c| number_u64(c.number(bufs)))
                .collect::<Vec<_>>()
                .into(),
        )),
        VirtualColumnSharedDataType::Int64 => Column::Number(NumberColumn::Int64(
            gathered
                .iter()
                .map(|c| number_i64(c.number(bufs)))
                .collect::<Vec<_>>()
                .into(),
        )),
        VirtualColumnSharedDataType::Float64 => Column::Number(NumberColumn::Float64(
            gathered
                .iter()
                .map(|c| number_f64(c.number(bufs)))
                .collect::<Vec<_>>()
                .into(),
        )),
        VirtualColumnSharedDataType::String => {
            let mut builder = StringColumnBuilder::with_capacity(total_entries);
            for &cell in &gathered {
                builder.put_and_commit(cell.as_str(bufs));
            }
            Column::String(builder.build())
        }
        VirtualColumnSharedDataType::Jsonb => {
            let est: usize = gathered.iter().map(|c| c.span.jsonb_len()).sum();
            let mut builder = BinaryColumnBuilder::with_capacity(total_entries, est);
            for &cell in &gathered {
                cell.write_jsonb(&mut builder, bufs);
                builder.commit_row();
            }
            Column::Variant(builder.build())
        }
    };

    Column::Map(Box::new(ArrayColumn::new(
        Column::Tuple(vec![keys_col, values_col]),
        Buffer::from(offsets),
    )))
}

pub(super) fn shared_data_type_from_variant_type(
    value_type: &VirtualColumnPhysicalType,
) -> VirtualColumnSharedDataType {
    match value_type {
        VirtualColumnPhysicalType::Boolean => VirtualColumnSharedDataType::Boolean,
        VirtualColumnPhysicalType::Number(NumberDataType::UInt64) => {
            VirtualColumnSharedDataType::UInt64
        }
        VirtualColumnPhysicalType::Number(NumberDataType::Int64) => {
            VirtualColumnSharedDataType::Int64
        }
        VirtualColumnPhysicalType::Number(NumberDataType::Float64) => {
            VirtualColumnSharedDataType::Float64
        }
        VirtualColumnPhysicalType::String => VirtualColumnSharedDataType::String,
        _ => VirtualColumnSharedDataType::Jsonb,
    }
}

pub(super) fn shared_value_data_type(data_type: VirtualColumnSharedDataType) -> DataType {
    match data_type {
        VirtualColumnSharedDataType::Boolean => DataType::Boolean,
        VirtualColumnSharedDataType::UInt64 => DataType::Number(NumberDataType::UInt64),
        VirtualColumnSharedDataType::Int64 => DataType::Number(NumberDataType::Int64),
        VirtualColumnSharedDataType::Float64 => DataType::Number(NumberDataType::Float64),
        VirtualColumnSharedDataType::String => DataType::String,
        VirtualColumnSharedDataType::Jsonb => DataType::Variant,
    }
}

fn lossless_decimal_common_type(left: DecimalSize, right: DecimalSize) -> Option<DataType> {
    let scale = left.scale().max(right.scale());
    let precision = left
        .leading_digits()
        .max(right.leading_digits())
        .checked_add(scale)?;
    Some(DataType::Decimal(DecimalSize::new(precision, scale).ok()?))
}

/// Merges distinct types only for compatible Number types or exact Number/Decimal
/// promotions without consulting broader SQL implicit conversion rules.
pub(super) fn merge_virtual_data_types(left: DataType, right: DataType) -> Option<DataType> {
    if left == right {
        return Some(left);
    }
    match (left, right) {
        (DataType::Number(l), DataType::Number(r)) if l.is_float() == r.is_float() => {
            Some(number_common_type(l, r))
        }
        (DataType::Number(num), DataType::Decimal(dec))
        | (DataType::Decimal(dec), DataType::Number(num))
            if !num.is_float() =>
        {
            lossless_decimal_common_type(num.get_decimal_properties()?, dec)
        }
        (DataType::Decimal(l), DataType::Decimal(r)) => lossless_decimal_common_type(l, r),
        _ => None,
    }
}

pub(super) fn data_type_to_physical_type(
    data_type: &DataType,
) -> Option<VirtualColumnPhysicalType> {
    match data_type.remove_nullable() {
        DataType::Variant => Some(VirtualColumnPhysicalType::Jsonb),
        DataType::Boolean => Some(VirtualColumnPhysicalType::Boolean),
        DataType::Number(n) => Some(VirtualColumnPhysicalType::Number(n)),
        DataType::Decimal(s) => Some(VirtualColumnPhysicalType::Decimal(s.into())),
        DataType::String => Some(VirtualColumnPhysicalType::String),
        DataType::Binary => Some(VirtualColumnPhysicalType::Binary),
        DataType::Date => Some(VirtualColumnPhysicalType::Date),
        DataType::Timestamp => Some(VirtualColumnPhysicalType::Timestamp),
        DataType::TimestampTz => Some(VirtualColumnPhysicalType::TimestampTz),
        DataType::Interval => Some(VirtualColumnPhysicalType::Interval),
        DataType::Array(inner) => Some(VirtualColumnPhysicalType::Array(Box::new(
            data_type_to_physical_type(&inner)?,
        ))),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use databend_common_expression::Scalar;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::DecimalDataType;
    use databend_common_expression::types::DecimalScalar;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::i256;
    use databend_storages_common_table_meta::meta::VirtualColumnPhysicalType;

    use super::super::path_trie::JsonbPathTrie;
    use super::super::path_trie::visit_raw_jsonb_object_leaves;
    use super::*;

    fn types(values: impl IntoIterator<Item = DataType>) -> HashSet<DataType> {
        values.into_iter().collect()
    }

    fn common_virtual_data_type(value_types: &HashSet<DataType>) -> Option<DataType> {
        let mut iter = value_types
            .iter()
            .map(DataType::remove_nullable)
            .filter(|dt| !matches!(dt, DataType::Null));
        let mut common = iter.next()?;
        for dt in iter {
            common = merge_virtual_data_types(common, dt)?;
        }
        Some(common)
    }

    #[test]
    fn common_virtual_type_ignores_null_and_repeated_types() {
        let values = types([
            DataType::Null,
            DataType::Number(NumberDataType::UInt64),
            DataType::Number(NumberDataType::UInt64),
        ]);
        assert_eq!(
            common_virtual_data_type(&values),
            Some(DataType::Number(NumberDataType::UInt64))
        );
        assert_eq!(common_virtual_data_type(&types([DataType::Null])), None);
    }

    #[test]
    fn common_virtual_type_rejects_cross_json_scalar_families() {
        for pair in [
            [DataType::Number(NumberDataType::UInt64), DataType::String],
            [DataType::Boolean, DataType::Number(NumberDataType::UInt64)],
            [
                DataType::Array(Box::new(DataType::String)),
                DataType::String,
            ],
        ] {
            assert_eq!(common_virtual_data_type(&types(pair)), None);
        }
    }

    #[test]
    fn common_virtual_type_merges_exact_numbers() {
        let decimal = DecimalSize::new(18, 2).unwrap();
        let result = common_virtual_data_type(&types([
            DataType::Number(NumberDataType::Int64),
            DataType::Decimal(decimal),
        ]))
        .unwrap();
        assert_eq!(result, DataType::Decimal(DecimalSize::new(21, 2).unwrap()));

        let result = common_virtual_data_type(&types([
            DataType::Number(NumberDataType::Int64),
            DataType::Number(NumberDataType::UInt64),
        ]))
        .unwrap();
        assert!(matches!(result, DataType::Decimal(_)));
    }

    #[test]
    fn common_virtual_type_preserves_decimal_integer_capacity() {
        let result = common_virtual_data_type(&types([
            DataType::Decimal(DecimalSize::new(38, 0).unwrap()),
            DataType::Decimal(DecimalSize::new(38, 20).unwrap()),
        ]));
        let expected_size = DecimalSize::new(58, 20).unwrap();
        assert_eq!(result, Some(DataType::Decimal(expected_size)));
        assert_eq!(
            data_type_to_physical_type(result.as_ref().unwrap()),
            Some(VirtualColumnPhysicalType::Decimal(
                DecimalDataType::Decimal256(expected_size)
            ))
        );
    }

    #[test]
    fn decimal_merge_is_order_independent() {
        const ORDERS: [[usize; 3]; 6] = [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [
            2, 1, 0,
        ]];
        let exact = [
            DataType::Decimal(DecimalSize::new(38, 0).unwrap()),
            DataType::Decimal(DecimalSize::new(38, 20).unwrap()),
            DataType::Number(NumberDataType::Int64),
        ];
        let expected = Some(DataType::Decimal(DecimalSize::new(58, 20).unwrap()));
        for order in ORDERS {
            let first = merge_virtual_data_types(exact[order[0]].clone(), exact[order[1]].clone());
            let res = first.and_then(|c| merge_virtual_data_types(c, exact[order[2]].clone()));
            assert_eq!(res, expected);
        }

        let incompatible_sets = [
            [
                DataType::Decimal(DecimalSize::new(76, 0).unwrap()),
                DataType::Decimal(DecimalSize::new(76, 1).unwrap()),
                DataType::Number(NumberDataType::Int8),
            ],
            [
                DataType::Decimal(DecimalSize::new(38, 0).unwrap()),
                DataType::Decimal(DecimalSize::new(38, 20).unwrap()),
                DataType::Number(NumberDataType::Float64),
            ],
        ];
        for values in incompatible_sets {
            for order in ORDERS {
                let first =
                    merge_virtual_data_types(values[order[0]].clone(), values[order[1]].clone());
                let res = first.and_then(|c| merge_virtual_data_types(c, values[order[2]].clone()));
                assert_eq!(res, None);
            }
        }
    }

    #[test]
    fn common_virtual_type_rejects_decimal_beyond_decimal256_capacity() {
        assert_eq!(
            common_virtual_data_type(&types([
                DataType::Decimal(DecimalSize::new(76, 0).unwrap()),
                DataType::Decimal(DecimalSize::new(76, 1).unwrap()),
            ])),
            None
        );
    }

    #[test]
    fn inference_falls_back_to_jsonb_beyond_decimal256_capacity() {
        let mut state = InferredTypeState::default();
        for scalar in [
            Scalar::Decimal(DecimalScalar::Decimal256(
                i256::from(1),
                DecimalSize::new(76, 0).unwrap(),
            )),
            Scalar::Decimal(DecimalScalar::Decimal256(
                i256::from(1),
                DecimalSize::new(76, 1).unwrap(),
            )),
        ] {
            state.observe(scalar.as_ref().infer_data_type());
        }
        assert_eq!(state.physical_type(false), VirtualColumnPhysicalType::Jsonb);
    }

    #[test]
    fn common_virtual_type_merges_only_compatible_floats() {
        assert_eq!(
            common_virtual_data_type(&types([
                DataType::Number(NumberDataType::Float32),
                DataType::Number(NumberDataType::Float64),
            ])),
            Some(DataType::Number(NumberDataType::Float64))
        );
        assert_eq!(
            common_virtual_data_type(&types([
                DataType::Number(NumberDataType::Float64),
                DataType::Number(NumberDataType::Int64),
            ])),
            None
        );
        assert_eq!(
            common_virtual_data_type(&types([
                DataType::Number(NumberDataType::Float64),
                DataType::Decimal(DecimalSize::new(18, 2).unwrap()),
            ])),
            None
        );
    }

    #[test]
    fn decimal_physical_type_preserves_size() {
        let size = DecimalSize::new(18, 3).unwrap();
        assert_eq!(
            data_type_to_physical_type(&DataType::Decimal(size)),
            Some(VirtualColumnPhysicalType::Decimal(
                DecimalDataType::Decimal64(size)
            ))
        );
    }

    #[test]
    fn tape_cell_direct_and_shared_map_materialization() {
        let rows_json = [
            r#"{"b":true,"u":0,"i":-7,"d":1.5,"f":1.5e20,"s":"hi","m":1,"arr":[1,{"k":"v"}]}"#,
            r#"{"b":false,"u":42,"i":-100,"d":2.25,"f":2.25e20,"s":"世界","m":"str","arr":[]}"#,
            r#"{"u":9,"m":null}"#,
        ];
        let mut trie = JsonbPathTrie::default();
        let mut tapes: Vec<PathTape> = Vec::new();
        let mut bufs: Vec<Buffer<u8>> = Vec::new();

        for (row_idx, doc) in rows_json.iter().enumerate() {
            let bytes = doc.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
            let buf_idx = bufs.len() as u32;
            bufs.push(Buffer::from(bytes));
            let slice = bufs[buf_idx as usize].as_slice();
            let mut staged = Vec::new();
            visit_raw_jsonb_object_leaves(slice, &mut trie, |pid, leaf| {
                staged.push((pid, leaf));
            })
            .unwrap();
            if tapes.len() < trie.num_paths() {
                tapes.resize_with(trie.num_paths(), PathTape::default);
            }
            for (pid, leaf) in staged {
                tapes[pid as usize].push(row_idx as u32, buf_idx, 0, leaf, slice);
            }
        }

        let pid_of = |name: &str| {
            (0..trie.num_paths())
                .find(|&p| trie.canonical_path(p as u32) == name)
                .unwrap()
        };

        for (name, expected_ty) in [
            ("b", VirtualColumnPhysicalType::Boolean),
            (
                "u",
                VirtualColumnPhysicalType::Number(NumberDataType::UInt64),
            ),
            (
                "i",
                VirtualColumnPhysicalType::Number(NumberDataType::Int64),
            ),
            (
                "d",
                VirtualColumnPhysicalType::Decimal(DecimalDataType::Decimal128(
                    DecimalSize::new(19, 2).unwrap(),
                )),
            ),
            (
                "f",
                VirtualColumnPhysicalType::Number(NumberDataType::Float64),
            ),
            ("s", VirtualColumnPhysicalType::String),
            ("m", VirtualColumnPhysicalType::Jsonb),
            ("arr", VirtualColumnPhysicalType::Jsonb),
        ] {
            let tape = &tapes[pid_of(name)];
            let phys = tape.type_state.physical_type(tape.has_json_null);
            assert_eq!(phys, expected_ty, "path {name}");
            let (col, _) = build_direct_column(3, tape, &phys, &bufs).unwrap();
            assert_eq!(col.len(), 3);
            if name == "arr" {
                let nullable = col.as_nullable().unwrap();
                let validity = nullable.validity();
                assert!(validity.get_bit(0) && validity.get_bit(1) && !validity.get_bit(2));
                let v0 = nullable.column().as_variant().unwrap().index(0).unwrap();
                assert_eq!(
                    jsonb::from_slice(v0).unwrap().to_string(),
                    r#"[1,{"k":"v"}]"#
                );
            }
            if name == "m" {
                let nullable = col.as_nullable().unwrap();
                let validity = nullable.validity();
                assert!(validity.get_bit(0) && validity.get_bit(1) && validity.get_bit(2));
                let v = nullable.column().as_variant().unwrap();
                assert_eq!(
                    jsonb::from_slice(v.index(0).unwrap()).unwrap().to_string(),
                    "1"
                );
                assert_eq!(
                    jsonb::from_slice(v.index(1).unwrap()).unwrap().to_string(),
                    "\"str\""
                );
                assert_eq!(
                    jsonb::from_slice(v.index(2).unwrap()).unwrap().to_string(),
                    "null"
                );
            }
        }

        let shared_pids = [pid_of("m"), pid_of("arr")];
        let map_col = build_shared_map_column(
            VirtualColumnSharedDataType::Jsonb,
            &shared_pids,
            &tapes,
            3,
            &bufs,
        );
        let arr = map_col.as_map().unwrap();
        assert_eq!(arr.offsets().as_slice(), &[0, 2, 4, 5]);
        let tuple = arr.values().as_tuple().unwrap();
        let keys = tuple[0].as_number().unwrap().as_u_int32().unwrap();
        assert_eq!(keys.as_slice(), &[0, 1, 0, 1, 0]);
        let vals = tuple[1].as_variant().unwrap();
        assert_eq!(
            jsonb::from_slice(vals.index(1).unwrap())
                .unwrap()
                .to_string(),
            r#"[1,{"k":"v"}]"#
        );
        assert_eq!(
            jsonb::from_slice(vals.index(4).unwrap())
                .unwrap()
                .to_string(),
            "null"
        );
    }

    #[test]
    fn tape_cell_mixed_int_uint_and_extension_fallback() {
        let mut buf = Vec::new();
        let mut mk_obj = |val: jsonb::Value<'_>| {
            let mut map = std::collections::BTreeMap::new();
            map.insert("x".to_string(), val);
            let encoded = jsonb::Value::Object(map).to_vec().unwrap();
            let start = buf.len();
            buf.extend_from_slice(&encoded);
            (start, buf.len())
        };
        let r0 = mk_obj(jsonb::Value::Number(jsonb::Number::Int64(-5)));
        let r1 = mk_obj(jsonb::Value::Number(jsonb::Number::UInt64(10)));
        let r2 = mk_obj(jsonb::Value::Date(jsonb::Date { value: 19_000 }));
        let r3 = mk_obj(jsonb::Value::Timestamp(jsonb::Timestamp {
            value: 1_700_000_000_000_000,
        }));
        let shared = Buffer::from(buf);
        let bufs = vec![shared.clone()];

        let mut trie = JsonbPathTrie::default();
        let mut tape = PathTape::default();
        for (row, (s, e)) in [(0u32, r0), (1u32, r1)] {
            visit_raw_jsonb_object_leaves(&shared.as_slice()[s..e], &mut trie, |_, leaf| {
                tape.push(row, 0, s, leaf, &shared.as_slice()[s..e]);
            })
            .unwrap();
        }
        let phys = tape.type_state.physical_type(tape.has_json_null);
        assert!(matches!(phys, VirtualColumnPhysicalType::Decimal(_)));
        let (col, _) = build_direct_column(2, &tape, &phys, &bufs).unwrap();
        assert_eq!(col.len(), 2);

        for ((s, e), expected) in [
            (r2, VirtualColumnPhysicalType::Date),
            (r3, VirtualColumnPhysicalType::Timestamp),
        ] {
            let mut t = PathTape::default();
            visit_raw_jsonb_object_leaves(&shared.as_slice()[s..e], &mut trie, |_, leaf| {
                t.push(0, 0, s, leaf, &shared.as_slice()[s..e]);
            })
            .unwrap();
            let phys = t.type_state.physical_type(t.has_json_null);
            assert_eq!(phys, expected);
            let (col, _) = build_direct_column(1, &t, &phys, &bufs).unwrap();
            assert_eq!(col.len(), 1);
        }
    }

    #[test]
    fn all_shared_map_types_csr_scatter_with_sparse_rows_and_multi_buffers() {
        let mut bufs: Vec<Buffer<u8>> = Vec::new();
        let mut trie = JsonbPathTrie::default();
        let mut tapes: Vec<PathTape> = Vec::new();

        // 5 rows total: row 0 empty, row 1 full, row 2 empty, row 3 partial, row 4 trailing empty.
        let rows = [
            (
                1u32,
                r#"{"b1":true,"b2":false,"u1":10,"u2":20,"i1":-5,"i2":-9,"f1":1.5e10,"f2":-2.5e10,"s1":"a","s2":"b","j1":[1],"j2":[{"k":2}]}"#,
            ),
            (
                3u32,
                r#"{"b2":true,"u1":99,"i2":-1,"f1":3.0e10,"s2":"z","j1":null}"#,
            ),
        ];
        for (row_idx, doc) in rows {
            // Prepend dummy prefix bytes so every TapeCell exercises non-zero buffer offsets.
            let mut raw = vec![0xAA, 0xBB, 0xCC];
            let base = raw.len();
            raw.extend_from_slice(&doc.parse::<jsonb::OwnedJsonb>().unwrap().to_vec());
            let buf_idx = bufs.len() as u32;
            bufs.push(Buffer::from(raw));
            let slice = &bufs[buf_idx as usize].as_slice()[base..];
            let mut staged = Vec::new();
            visit_raw_jsonb_object_leaves(slice, &mut trie, |pid, leaf| {
                staged.push((pid, leaf));
            })
            .unwrap();
            if tapes.len() < trie.num_paths() {
                tapes.resize_with(trie.num_paths(), PathTape::default);
            }
            for (pid, leaf) in staged {
                tapes[pid as usize].push(row_idx, buf_idx, base, leaf, slice);
            }
        }

        let pid_of = |name: &str| {
            (0..trie.num_paths())
                .find(|&p| trie.canonical_path(p as u32) == name)
                .unwrap()
        };

        for (dt, p0, p1) in [
            (VirtualColumnSharedDataType::Boolean, "b1", "b2"),
            (VirtualColumnSharedDataType::UInt64, "u1", "u2"),
            (VirtualColumnSharedDataType::Int64, "i1", "i2"),
            (VirtualColumnSharedDataType::Float64, "f1", "f2"),
            (VirtualColumnSharedDataType::String, "s1", "s2"),
            (VirtualColumnSharedDataType::Jsonb, "j1", "j2"),
        ] {
            let pids = [pid_of(p0), pid_of(p1)];
            let col = build_shared_map_column(dt, &pids, &tapes, 5, &bufs);
            let map = col.as_map().unwrap();
            assert_eq!(map.len(), 5, "{dt:?}");
            // Row 0: 0 entries, Row 1: 2 entries, Row 2: 0 entries, Row 3: 1 entry, Row 4: 0 entries.
            assert_eq!(map.offsets().as_slice(), &[0, 0, 2, 2, 3, 3], "{dt:?}");
            let kv = map.values().as_tuple().unwrap();
            let keys = kv[0].as_number().unwrap().as_u_int32().unwrap().as_slice();
            let expected_row3_key = if matches!(p0, "u1" | "f1" | "j1") {
                0
            } else {
                1
            };
            assert_eq!(keys, &[0, 1, expected_row3_key], "{dt:?}");

            match dt {
                VirtualColumnSharedDataType::Boolean => {
                    let v = kv[1].as_boolean().unwrap();
                    assert_eq!(
                        (v.get_bit(0), v.get_bit(1), v.get_bit(2)),
                        (true, false, true)
                    );
                }
                VirtualColumnSharedDataType::UInt64 => {
                    let v = kv[1].as_number().unwrap().as_u_int64().unwrap().as_slice();
                    assert_eq!(v, &[10, 20, 99]);
                }
                VirtualColumnSharedDataType::Int64 => {
                    let v = kv[1].as_number().unwrap().as_int64().unwrap().as_slice();
                    assert_eq!(v, &[-5, -9, -1]);
                }
                VirtualColumnSharedDataType::Float64 => {
                    let v = kv[1].as_number().unwrap().as_float64().unwrap().as_slice();
                    assert_eq!(v.len(), 3);
                    assert_eq!((v[0].0, v[1].0, v[2].0), (1.5e10, -2.5e10, 3.0e10));
                }
                VirtualColumnSharedDataType::String => {
                    let v: Vec<&str> = kv[1].as_string().unwrap().iter().collect();
                    assert_eq!(v, vec!["a", "b", "z"]);
                }
                VirtualColumnSharedDataType::Jsonb => {
                    let v = kv[1].as_variant().unwrap();
                    assert_eq!(
                        jsonb::from_slice(v.index(0).unwrap()).unwrap().to_string(),
                        "[1]"
                    );
                    assert_eq!(
                        jsonb::from_slice(v.index(1).unwrap()).unwrap().to_string(),
                        r#"[{"k":2}]"#
                    );
                    assert_eq!(
                        jsonb::from_slice(v.index(2).unwrap()).unwrap().to_string(),
                        "null"
                    );
                }
            }
        }
    }

    #[test]
    fn json_null_vs_missing_row_and_exact_cross_number_promotions() {
        let mut buf = Vec::new();
        let mut push_doc = |val: Option<jsonb::Value<'_>>| {
            let mut map = std::collections::BTreeMap::new();
            if let Some(v) = val {
                map.insert("x".to_string(), v);
            }
            let enc = jsonb::Value::Object(map).to_vec().unwrap();
            let s = buf.len();
            buf.extend_from_slice(&enc);
            (s, buf.len())
        };

        let r_u7 = push_doc(Some(jsonb::Value::Number(jsonb::Number::UInt64(7))));
        let r_empty = push_doc(None);
        let r_u9 = push_doc(Some(jsonb::Value::Number(jsonb::Number::UInt64(9))));
        let r_jnull = push_doc(Some(jsonb::Value::Null));
        let r_umax = push_doc(Some(jsonb::Value::Number(jsonb::Number::UInt64(u64::MAX))));
        let r_ineg = push_doc(Some(jsonb::Value::Number(jsonb::Number::Int64(-1))));
        let r_dec = push_doc(Some(jsonb::Value::Number(jsonb::Number::Decimal64(
            jsonb::Decimal64 {
                scale: 2,
                value: 1234,
            },
        ))));
        let r_nan = push_doc(Some(jsonb::Value::Number(jsonb::Number::Float64(f64::NAN))));
        let r_bin = push_doc(Some(jsonb::Value::Binary(b"raw")));
        let shared = Buffer::from(buf);
        let bufs = vec![shared.clone()];

        let build_tape = |rows: &[(u32, (usize, usize))]| {
            let mut trie = JsonbPathTrie::default();
            let mut tape = PathTape::default();
            for &(row, (s, e)) in rows {
                visit_raw_jsonb_object_leaves(&shared.as_slice()[s..e], &mut trie, |_, leaf| {
                    tape.push(row, 0, s, leaf, &shared.as_slice()[s..e]);
                })
                .unwrap();
            }
            tape
        };

        // 1. Missing key keeps typed UInt64 with SQL NULL validity bit = false on missing rows.
        let t_missing = build_tape(&[(0, r_u7), (1, r_empty), (2, r_u9)]);
        let p_missing = t_missing.type_state.physical_type(t_missing.has_json_null);
        assert_eq!(
            p_missing,
            VirtualColumnPhysicalType::Number(NumberDataType::UInt64)
        );
        let (c_missing, _) = build_direct_column(4, &t_missing, &p_missing, &bufs).unwrap();
        let n_missing = c_missing.as_nullable().unwrap();
        assert_eq!(
            (0..4)
                .map(|i| n_missing.validity().get_bit(i))
                .collect::<Vec<_>>(),
            vec![true, false, true, false]
        );
        assert_eq!(
            n_missing
                .column()
                .as_number()
                .unwrap()
                .as_u_int64()
                .unwrap()
                .as_slice(),
            &[7, 0, 9, 0]
        );

        // 2. Explicit JSON `null` forces Jsonb physical type: row 1 is SQL non-null JSONB `null`, row 2 is SQL NULL.
        let t_jnull = build_tape(&[(0, r_u7), (1, r_jnull), (2, r_empty)]);
        assert!(t_jnull.has_json_null);
        let p_jnull = t_jnull.type_state.physical_type(t_jnull.has_json_null);
        assert_eq!(p_jnull, VirtualColumnPhysicalType::Jsonb);
        let (c_jnull, _) = build_direct_column(3, &t_jnull, &p_jnull, &bufs).unwrap();
        let n_jnull = c_jnull.as_nullable().unwrap();
        assert_eq!(
            (0..3)
                .map(|i| n_jnull.validity().get_bit(i))
                .collect::<Vec<_>>(),
            vec![true, true, false]
        );
        assert_eq!(
            jsonb::from_slice(n_jnull.column().as_variant().unwrap().index(1).unwrap()).unwrap(),
            jsonb::Value::Null
        );

        // 3. u64::MAX + (-1_i64) promotes to Decimal128(20, 0) without overflow.
        let t_u64_i64 = build_tape(&[(0, r_umax), (1, r_ineg)]);
        let p_u64_i64 = t_u64_i64.type_state.physical_type(t_u64_i64.has_json_null);
        assert_eq!(
            p_u64_i64,
            VirtualColumnPhysicalType::Decimal(DecimalDataType::Decimal128(
                DecimalSize::new(20, 0).unwrap()
            ))
        );
        let (c_u64_i64, _) = build_direct_column(2, &t_u64_i64, &p_u64_i64, &bufs).unwrap();
        let dec128 = c_u64_i64
            .as_nullable()
            .unwrap()
            .column()
            .as_decimal()
            .unwrap()
            .as_decimal128()
            .unwrap();
        assert_eq!(dec128.0.as_slice(), &[u64::MAX as i128, -1]);

        // 4. Int64 (-1) + Decimal64 (12.34) scales integer by 10^2 into exact Decimal128.
        let t_i64_dec = build_tape(&[(0, r_ineg), (1, r_dec)]);
        let p_i64_dec = t_i64_dec.type_state.physical_type(t_i64_dec.has_json_null);
        let (c_i64_dec, _) = build_direct_column(2, &t_i64_dec, &p_i64_dec, &bufs).unwrap();
        let dec_vals = c_i64_dec
            .as_nullable()
            .unwrap()
            .column()
            .as_decimal()
            .unwrap()
            .as_decimal128()
            .unwrap();
        assert_eq!(dec_vals.0.as_slice(), &[-100, 1234]);

        // 5. IEEE-754 NaN maps to Float64; Binary maps to Binary; incompatible Binary + UInt64 falls back to Jsonb.
        let t_nan = build_tape(&[(0, r_nan)]);
        let p_nan = t_nan.type_state.physical_type(t_nan.has_json_null);
        assert_eq!(
            p_nan,
            VirtualColumnPhysicalType::Number(NumberDataType::Float64)
        );
        let (c_nan, _) = build_direct_column(1, &t_nan, &p_nan, &bufs).unwrap();
        assert!(
            c_nan
                .as_nullable()
                .unwrap()
                .column()
                .as_number()
                .unwrap()
                .as_float64()
                .unwrap()
                .as_slice()[0]
                .0
                .is_nan()
        );

        let t_bin = build_tape(&[(0, r_bin)]);
        let p_bin = t_bin.type_state.physical_type(t_bin.has_json_null);
        assert_eq!(p_bin, VirtualColumnPhysicalType::Binary);
        let (c_bin, _) = build_direct_column(1, &t_bin, &p_bin, &bufs).unwrap();
        assert_eq!(
            c_bin
                .as_nullable()
                .unwrap()
                .column()
                .as_binary()
                .unwrap()
                .index(0)
                .unwrap(),
            b"raw"
        );

        let t_mixed = build_tape(&[(0, r_bin), (1, r_u7)]);
        let p_mixed = t_mixed.type_state.physical_type(t_mixed.has_json_null);
        assert_eq!(p_mixed, VirtualColumnPhysicalType::Jsonb);
        let (c_mixed, _) = build_direct_column(2, &t_mixed, &p_mixed, &bufs).unwrap();
        assert_eq!(
            jsonb::from_slice(
                c_mixed
                    .as_nullable()
                    .unwrap()
                    .column()
                    .as_variant()
                    .unwrap()
                    .index(0)
                    .unwrap()
            )
            .unwrap(),
            jsonb::Value::Binary(b"raw")
        );
    }
}
