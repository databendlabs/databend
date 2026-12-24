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

use std::sync::Arc;

use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_storages_common_stage::schema_date_time_to_int;

pub(crate) fn lower_field_name(field: &ArrowField) -> ArrowField {
    let name = field.name().to_lowercase();
    let field = field.clone().with_name(name);
    match &field.data_type() {
        ArrowDataType::List(f) => {
            let inner = lower_field_name(f);
            field.with_data_type(ArrowDataType::List(Arc::new(inner)))
        }
        ArrowDataType::Struct(fields) => {
            let typ = ArrowDataType::Struct(
                fields
                    .iter()
                    .map(|f| lower_field_name(f))
                    .collect::<Vec<_>>()
                    .into(),
            );
            field.with_data_type(typ)
        }
        _ => field,
    }
}

pub(crate) fn arrow_to_table_schema(
    schema: &ArrowSchema,
    case_sensitive: bool,
    use_logic_type: bool,
) -> Result<TableSchema> {
    let fields = schema
        .fields
        .iter()
        .map(|f| {
            if case_sensitive {
                f.clone()
            } else {
                Arc::new(lower_field_name(f))
            }
        })
        .collect::<Vec<_>>();
    table_schema_of(schema, fields, use_logic_type)
}

/// The schema of a file loaded into the columns of `output_schema`.
///
/// As [`arrow_to_table_schema`], except that a column loaded into a VARIANT column keeps the
/// case of its STRUCT member names: they become the keys of the value, they are not matched
/// against the table.
pub(crate) fn arrow_to_load_schema(
    schema: &ArrowSchema,
    output_schema: &TableSchema,
    case_sensitive: bool,
    use_logic_type: bool,
) -> Result<TableSchema> {
    if case_sensitive {
        return arrow_to_table_schema(schema, case_sensitive, use_logic_type);
    }
    let fields = schema
        .fields
        .iter()
        .map(|f| {
            let name = f.name().to_lowercase();
            let loads_into_variant = output_schema.fields().iter().any(|to| {
                to.name().to_lowercase() == name
                    && to.data_type().remove_nullable() == TableDataType::Variant
            });
            if loads_into_variant {
                Arc::new(f.as_ref().clone().with_name(name))
            } else {
                Arc::new(lower_field_name(f))
            }
        })
        .collect::<Vec<_>>();
    table_schema_of(schema, fields, use_logic_type)
}

fn table_schema_of(
    schema: &ArrowSchema,
    fields: Vec<Arc<ArrowField>>,
    use_logic_type: bool,
) -> Result<TableSchema> {
    let schema = ArrowSchema::new_with_metadata(fields, schema.metadata().clone());
    let mut schema = TableSchema::from_foreign_arrow(&schema).map_err(ErrorCode::from_std_error)?;
    if !use_logic_type {
        schema_date_time_to_int(&mut schema);
    }
    Ok(schema)
}
