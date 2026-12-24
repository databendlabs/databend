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

//! Reading Parquet that Databend wrote itself.

use std::sync::Arc;

use databend_common_exception::Result;
use parquet::basic::ConvertedType;
use parquet::basic::LogicalType;
use parquet::basic::Type as PhysicalType;
use parquet::schema::types::SchemaDescriptor;
use parquet::schema::types::Type;
use parquet::schema::types::TypePtr;

/// `schema` without the string annotation of its `BYTE_ARRAY` leaves, to read Parquet that
/// Databend wrote with: the arrow reader then decodes the strings without validating them.
///
/// The arrow reader validates every value of a leaf annotated as a string (`UTF8`) as UTF-8.
/// Databend writes its strings from `StringColumn`s, which hold valid UTF-8 only, so its own
/// files need no such check. With a `Utf8View` arrow hint, an unannotated leaf is still read as
/// a `StringViewArray`, built unchecked. A `Dictionary` hint of such a leaf must have `Binary`
/// values: the reader types the values of a dictionary by the annotation of the leaf.
///
/// Parquet that others wrote, such as the files of a stage, must be read with its own schema:
/// its strings may not be valid UTF-8.
pub fn trusted_utf8_schema(schema: &SchemaDescriptor) -> Result<SchemaDescriptor> {
    let root = schema.root_schema_ptr();
    Ok(SchemaDescriptor::new(without_utf8(&root)?.unwrap_or(root)))
}

fn is_utf8(ty: &Type) -> bool {
    let info = ty.get_basic_info();
    matches!(info.logical_type_ref(), Some(LogicalType::String))
        || info.converted_type() == ConvertedType::UTF8
}

/// `ty` without the string annotations of its leaves, `None` if it has none.
fn without_utf8(ty: &TypePtr) -> Result<Option<TypePtr>> {
    let info = ty.get_basic_info();
    match ty.as_ref() {
        Type::PrimitiveType { physical_type, .. } => {
            if *physical_type != PhysicalType::BYTE_ARRAY || !is_utf8(ty) {
                return Ok(None);
            }
            let id = info.has_id().then(|| info.id());
            let leaf = Type::primitive_type_builder(info.name(), PhysicalType::BYTE_ARRAY)
                .with_repetition(info.repetition())
                .with_id(id)
                .build()?;
            Ok(Some(Arc::new(leaf)))
        }
        Type::GroupType { fields, .. } => {
            let mut changed = false;
            let mut new_fields = Vec::with_capacity(fields.len());
            for field in fields {
                match without_utf8(field)? {
                    Some(field) => {
                        changed = true;
                        new_fields.push(field);
                    }
                    None => new_fields.push(field.clone()),
                }
            }
            if !changed {
                return Ok(None);
            }
            let mut group = Type::group_type_builder(info.name())
                .with_converted_type(info.converted_type())
                .with_logical_type(info.logical_type_ref().cloned())
                .with_id(info.has_id().then(|| info.id()))
                .with_fields(new_fields);
            if info.has_repetition() {
                group = group.with_repetition(info.repetition());
            }
            Ok(Some(Arc::new(group.build()?)))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use parquet::arrow::ArrowSchemaConverter;
    use parquet::basic::ConvertedType;
    use parquet::basic::LogicalType;

    use super::*;

    #[test]
    fn test_trusted_utf8_schema() -> Result<()> {
        let string = |name: &str| Field::new(name, DataType::Utf8View, true);
        let schema = Schema::new(vec![
            string("s"),
            Field::new("b", DataType::LargeBinary, true),
            Field::new("d", DataType::Decimal128(18, 2), false),
            Field::new_struct(
                "t",
                vec![string("s"), Field::new("n", DataType::Int64, true)],
                true,
            ),
            Field::new_list("a", Arc::new(string("item")), true),
            Field::new_map(
                "m",
                "entries",
                Field::new("key", DataType::Utf8View, false),
                string("value"),
                false,
                true,
            ),
        ]);
        let original = ArrowSchemaConverter::new().convert(&schema)?;
        let trusted = trusted_utf8_schema(&original)?;
        assert_eq!(trusted.num_columns(), original.num_columns());
        for (original, trusted) in original.columns().iter().zip(trusted.columns()) {
            assert_eq!(original.path(), trusted.path());
            assert_eq!(original.physical_type(), trusted.physical_type());
            assert_eq!(original.max_def_level(), trusted.max_def_level());
            assert_eq!(original.max_rep_level(), trusted.max_rep_level());
            if original.logical_type_ref() == Some(&LogicalType::String) {
                assert_eq!(trusted.logical_type_ref(), None);
                assert_eq!(trusted.converted_type(), ConvertedType::NONE);
            } else {
                assert_eq!(original.self_type(), trusted.self_type());
            }
        }
        // The groups keep their annotations: lists and maps are still read as such.
        let groups = |schema: &SchemaDescriptor| {
            schema
                .root_schema()
                .get_fields()
                .iter()
                .map(|field| field.get_basic_info().clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(groups(&original)[3..], groups(&trusted)[3..]);
        Ok(())
    }
}
