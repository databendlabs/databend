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

//! Apache Parquet `LogicalType::Variant` <-> Databend `VARIANT` (`JSONB`) codec.
//!
//! Per the Apache Iceberg v3 and Apache Parquet Variant specifications, an unshredded `variant`
//! column is stored in Parquet as:
//! ```text
//! group <name> (VARIANT) = <field_id> {
//!   required binary metadata;
//!   required binary value;
//! }
//! ```
//! where only the outer `VARIANT` group carries an Iceberg `PARQUET:field_id` and inner
//! `metadata` / `value` (and optional shredded `typed_value`) carry no field IDs.

use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::BinaryViewArray;
use arrow_array::LargeBinaryArray;
use arrow_array::StructArray;
use arrow_array::builder::LargeBinaryBuilder;
use arrow_cast::cast;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::Fields;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet_variant_compute::VariantArray;
use parquet_variant_compute::VariantArrayBuilder;
use parquet_variant_compute::VariantType;
use parquet_variant_compute::unshred_variant;
use parquet_variant_json::JsonToVariant;
use parquet_variant_json::VariantToJson;

const ARROW_EXTENSION_NAME_KEY: &str = "ARROW:extension:name";
const DATABEND_VARIANT_EXTENSION_NAME: &str = "Variant";

/// Constructs the canonical Arrow `Struct` field representing an Apache Parquet `LogicalType::Variant`
/// column (`Struct(metadata: Binary non-null, value: Binary non-null)` with `VariantType` extension
/// metadata and optional outer `PARQUET:field_id`).
pub fn parquet_variant_struct_field(name: &str, nullable: bool, field_id: Option<i32>) -> Field {
    let data_type = DataType::Struct(Fields::from(vec![
        Field::new("metadata", DataType::Binary, false),
        Field::new("value", DataType::Binary, false),
    ]));
    let mut field = Field::new(name, data_type, nullable).with_extension_type(VariantType);
    if let Some(id) = field_id {
        let mut meta = field.metadata().clone();
        meta.insert(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string());
        field = field.with_metadata(meta);
    }
    field
}

/// Returns true when `field` carries the Apache Arrow Parquet `VariantType` extension
/// (`ARROW:extension:name = "arrow.parquet.variant"`).
#[inline]
pub fn is_parquet_variant_struct_field(field: &Field) -> bool {
    field.has_valid_extension_type::<VariantType>()
}

/// Returns true when `field` is Databend's runtime Arrow representation of `TableDataType::Variant`
/// (`DataType::LargeBinary` or `DataType::Binary` with `ARROW:extension:name = "Variant"`).
#[inline]
pub fn is_databend_variant_field(field: &Field) -> bool {
    matches!(field.data_type(), DataType::LargeBinary | DataType::Binary)
        && field
            .metadata()
            .get(ARROW_EXTENSION_NAME_KEY)
            .is_some_and(|ext| ext == DATABEND_VARIANT_EXTENSION_NAME)
}

/// Decodes a Parquet `Variant` `StructArray` (unshredded OR shredded with `typed_value`) into
/// Databend's `LargeBinaryArray` of binary `JSONB` payloads.
pub fn parquet_variant_array_to_jsonb(array: &dyn Array) -> Result<ArrayRef> {
    let variant_array = VariantArray::try_new(array).map_err(|e| {
        ErrorCode::ParquetFileInvalid(format!("Invalid Parquet Variant StructArray: {e}"))
    })?;
    let unshredded = unshred_variant(&variant_array).map_err(|e| {
        ErrorCode::ParquetFileInvalid(format!("Failed to unshred Parquet Variant column: {e}"))
    })?;

    let num_rows = unshredded.len();
    let mut builder = LargeBinaryBuilder::with_capacity(num_rows, num_rows.saturating_mul(64));
    let mut json_scratch = Vec::with_capacity(256);

    for row in 0..num_rows {
        if unshredded.is_null(row) {
            builder.append_null();
        } else {
            json_scratch.clear();
            unshredded
                .value(row)
                .to_json(&mut json_scratch)
                .map_err(|e| {
                    ErrorCode::ParquetFileInvalid(format!(
                        "Failed to decode Parquet Variant value at row {row}: {e}"
                    ))
                })?;
            let owned_jsonb = jsonb::parse_owned_jsonb(&json_scratch).map_err(|e| {
                ErrorCode::ParquetFileInvalid(format!(
                    "Failed to encode Parquet Variant into JSONB at row {row}: {e}"
                ))
            })?;
            builder.append_value(owned_jsonb.as_raw().as_ref());
        }
    }

    Ok(Arc::new(builder.finish()))
}

/// Encodes a Databend `JSONB` binary array (`LargeBinaryArray`, `BinaryArray`, or `BinaryViewArray`)
/// into the canonical Parquet `Variant` `StructArray` (`metadata: Binary non-null, value: Binary non-null`).
pub fn jsonb_array_to_parquet_variant(array: &dyn Array) -> Result<ArrayRef> {
    jsonb_array_to_parquet_variant_with_mask(array, None, true)
}

/// Encodes a Databend `JSONB` binary array into a Parquet `Variant` `StructArray` while honoring
/// an optional `masked_rows` slice indicating rows masked out by an enclosing `NULL` container
/// (such as a nullable `Struct` whose non-nullable `Variant` child holds uninitialized default
/// bytes at parent-`NULL` positions).
pub fn jsonb_array_to_parquet_variant_with_mask(
    array: &dyn Array,
    masked_rows: Option<&[bool]>,
    target_nullable: bool,
) -> Result<ArrayRef> {
    let num_rows = array.len();
    if let Some(mask) = masked_rows
        && mask.len() != num_rows
    {
        return Err(ErrorCode::Internal(format!(
            "Variant ancestor null mask length {} does not match array length {num_rows}",
            mask.len()
        )));
    }
    let mut builder = VariantArrayBuilder::new(num_rows);

    for row in 0..num_rows {
        if array.is_null(row) {
            builder.append_null();
            continue;
        }
        if masked_rows.is_some_and(|m| m[row]) {
            if target_nullable {
                builder.append_null();
            } else {
                // Keep non-nullable child fields null-free for `StructArray::try_new` while
                // avoiding decoding placeholder bytes under a NULL parent row.
                builder.append_json("null").map_err(|e| {
                    ErrorCode::Internal(format!("Failed to encode masked Variant placeholder: {e}"))
                })?;
            }
            continue;
        }
        let raw_bytes = extract_binary_row(array, row)?;
        let jsonb_val = jsonb::from_slice(raw_bytes).map_err(|e| {
            ErrorCode::BadDataValueType(format!(
                "Invalid JSONB payload when encoding Parquet Variant at row {row}: {e}"
            ))
        })?;
        let json_str = jsonb_val.to_string();
        builder.append_json(&json_str).map_err(|e| {
            ErrorCode::BadDataValueType(format!(
                "Failed to encode JSON into Parquet Variant binary format at row {row}: {e}"
            ))
        })?;
    }

    let built_struct: StructArray = builder.build().into();
    let metadata_binary = cast(built_struct.column(0).as_ref(), &DataType::Binary)?;
    let value_binary = cast(built_struct.column(1).as_ref(), &DataType::Binary)?;
    let fields = Fields::from(vec![
        Field::new("metadata", DataType::Binary, false),
        Field::new("value", DataType::Binary, false),
    ]);
    let out = StructArray::try_new(
        fields,
        vec![metadata_binary, value_binary],
        built_struct.nulls().cloned(),
    )?;
    Ok(Arc::new(out))
}

fn extract_binary_row(array: &dyn Array, row: usize) -> Result<&[u8]> {
    if let Some(large) = array.as_any().downcast_ref::<LargeBinaryArray>() {
        return Ok(large.value(row));
    }
    if let Some(bin) = array.as_any().downcast_ref::<BinaryArray>() {
        return Ok(bin.value(row));
    }
    if let Some(view) = array.as_any().downcast_ref::<BinaryViewArray>() {
        return Ok(view.value(row));
    }
    Err(ErrorCode::BadDataValueType(format!(
        "Expected binary JSONB array for Variant encoding, got {}",
        array.data_type()
    )))
}

#[cfg(test)]
mod tests {
    use arrow_array::RecordBatch;
    use arrow_schema::Schema;
    use bytes::Bytes;
    use parquet::arrow::ArrowSchemaConverter;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::LogicalType;
    use parquet_variant_compute::ShreddedSchemaBuilder;
    use parquet_variant_compute::shred_variant;

    use super::*;

    fn make_jsonb_array(inputs: &[Option<&str>]) -> ArrayRef {
        let mut builder = LargeBinaryBuilder::new();
        for item in inputs {
            match item {
                Some(s) => {
                    let jb = jsonb::parse_owned_jsonb(s.as_bytes()).unwrap();
                    builder.append_value(jb.as_raw().as_ref());
                }
                None => builder.append_null(),
            }
        }
        Arc::new(builder.finish())
    }

    #[test]
    fn test_parquet_variant_field_converts_to_parquet_logical_variant_without_inner_ids() {
        let arrow_schema =
            Schema::new(vec![parquet_variant_struct_field("payload", true, Some(7))]);
        assert!(is_parquet_variant_struct_field(arrow_schema.field(0)));

        let parquet_desc = ArrowSchemaConverter::new().convert(&arrow_schema).unwrap();
        let root_field = &parquet_desc.root_schema().get_fields()[0];
        assert_eq!(root_field.name(), "payload");
        assert!(root_field.get_basic_info().has_id());
        assert_eq!(root_field.get_basic_info().id(), 7);
        assert!(matches!(
            root_field.get_basic_info().logical_type_ref(),
            Some(LogicalType::Variant { .. })
        ));
        // Per Iceberg v3 spec, inner `metadata` and `value` leaves must NOT carry field IDs.
        assert_eq!(parquet_desc.num_columns(), 2);
        assert!(!parquet_desc.column(0).self_type().get_basic_info().has_id());
        assert!(!parquet_desc.column(1).self_type().get_basic_info().has_id());
    }

    #[test]
    fn test_parquet_variant_file_roundtrip_and_shredded_variant_read() {
        let inputs = [
            Some(r#"{"user":"alice","score":99,"tags":["v3","iceberg"],"active":true}"#),
            None,
            Some("null"),
            Some("[1,2,3]"),
            Some("42.5"),
        ];
        let jsonb_in = make_jsonb_array(&inputs);
        let variant_struct = jsonb_array_to_parquet_variant(jsonb_in.as_ref()).unwrap();

        let schema = Arc::new(Schema::new(vec![parquet_variant_struct_field(
            "v",
            true,
            Some(3),
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![variant_struct]).unwrap();

        // Write physical Parquet file and verify physical LogicalType::Variant round-trip.
        let mut parquet_bytes = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut parquet_bytes, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let reader_builder =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet_bytes)).unwrap();
        assert!(is_parquet_variant_struct_field(
            reader_builder.schema().field(0)
        ));
        let mut reader = reader_builder.build().unwrap();
        let decoded_batch = reader.next().unwrap().unwrap();
        let jsonb_out = parquet_variant_array_to_jsonb(decoded_batch.column(0).as_ref()).unwrap();
        let out_large = jsonb_out
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        let in_large = jsonb_in
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        assert_eq!(out_large.len(), in_large.len());
        for i in 0..in_large.len() {
            assert_eq!(out_large.is_null(i), in_large.is_null(i));
            if !in_large.is_null(i) {
                let lhs = jsonb::from_slice(in_large.value(i)).unwrap();
                let rhs = jsonb::from_slice(out_large.value(i)).unwrap();
                assert_eq!(lhs, rhs, "mismatch at row {i}");
            }
        }

        // Also verify shredded VariantArray (`typed_value` + residual `value`) unshreds cleanly.
        let va = VariantArray::try_new(decoded_batch.column(0).as_ref()).unwrap();
        let shred_schema = ShreddedSchemaBuilder::default()
            .with_path("user", &DataType::Utf8)
            .unwrap()
            .with_path("score", &DataType::Int64)
            .unwrap()
            .build();
        let shredded = shred_variant(&va, &shred_schema).unwrap();
        assert!(shredded.typed_value_field().is_some());
        let shredded_struct: StructArray = shredded.into();
        let unshredded_jsonb = parquet_variant_array_to_jsonb(&shredded_struct).unwrap();
        let unshredded_large = unshredded_jsonb
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        for i in 0..in_large.len() {
            assert_eq!(unshredded_large.is_null(i), in_large.is_null(i));
            if !in_large.is_null(i) {
                let lhs = jsonb::from_slice(in_large.value(i)).unwrap();
                let rhs = jsonb::from_slice(unshredded_large.value(i)).unwrap();
                assert_eq!(lhs, rhs, "shredded mismatch at row {i}");
            }
        }
    }
}
