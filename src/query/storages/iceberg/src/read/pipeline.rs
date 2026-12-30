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

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::Schema;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::InternalColumnType;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_storage::IcebergFileIO;
use databend_common_storages_orc::ORCSource;
use databend_common_storages_orc::StripeDecoder;
use databend_common_storages_parquet::ParquetReaderBuilder;
use databend_common_storages_parquet::ParquetSchemaResolver;
use databend_common_storages_parquet::ParquetSource;
use databend_common_storages_parquet::ParquetSourceType;
use databend_common_storages_parquet::RowGroupPruner;
use databend_common_storages_parquet::RowGroupQueue;
use iceberg::arrow::schema_to_arrow_schema;

use super::schema_resolver::IcebergParquetSchemaResolver;
use super::schema_resolver::NAME_MAPPING_PROPERTY;
use crate::catalog::credential::build_iceberg_file_io;

const ICEBERG_TABLE_FORMAT_OPT: &str = "write.format.default";
const ICEBERG_TABLE_FORMAT_OPT_ORC: &str = "orc";

fn is_orc_table(table: &iceberg::table::Table) -> bool {
    table
        .metadata()
        .properties()
        .get(ICEBERG_TABLE_FORMAT_OPT)
        .is_some_and(|format| format.eq_ignore_ascii_case(ICEBERG_TABLE_FORMAT_OPT_ORC))
}

/// Collects Iceberg field IDs that must never be silently NULL-filled when physically absent
/// from a Parquet data file: identity-partition source columns (e.g. Hive `add_files` tables
/// where partition values live only in manifest metadata) and fields carrying `initial-default`.
fn collect_non_null_fill_field_ids(metadata: &iceberg::spec::TableMetadata) -> HashSet<i32> {
    fn visit_fields(fields: &[iceberg::spec::NestedFieldRef], out: &mut HashSet<i32>) {
        for field in fields {
            if field.initial_default.is_some() {
                out.insert(field.id);
            }
            match field.field_type.as_ref() {
                iceberg::spec::Type::Struct(st) => visit_fields(st.fields(), out),
                iceberg::spec::Type::List(list) => {
                    visit_fields(std::slice::from_ref(&list.element_field), out);
                }
                iceberg::spec::Type::Map(map) => {
                    visit_fields(std::slice::from_ref(&map.key_field), out);
                    visit_fields(std::slice::from_ref(&map.value_field), out);
                }
                iceberg::spec::Type::Primitive(_) => {}
            }
        }
    }

    let mut ids = HashSet::new();
    for spec in metadata.partition_specs_iter() {
        for field in spec.fields() {
            if matches!(field.transform, iceberg::spec::Transform::Identity) {
                ids.insert(field.source_id);
            }
        }
    }
    for schema in metadata.schemas_iter() {
        visit_fields(schema.as_struct().fields(), &mut ids);
    }
    ids
}

pub(crate) fn build_read_pipeline(
    table: &iceberg::table::Table,
    catalog: Arc<dyn iceberg::Catalog>,
    table_schema: TableSchemaRef,
    ctx: Arc<dyn TableContext>,
    plan: &DataSourcePlan,
    pipeline: &mut Pipeline,
) -> Result<()> {
    let internal_columns = plan
        .internal_columns
        .as_ref()
        .map(|m| {
            m.values()
                .map(|i| i.column_type.clone())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let max_threads = ctx.get_settings().get_max_threads()? as usize;
    let op: Arc<IcebergFileIO> = Arc::new(build_iceberg_file_io(catalog, table));

    if is_orc_table(table) {
        let projection =
            PushDownInfo::projection_of_push_downs(&table_schema, plan.push_downs.as_ref());
        let data_schema: DataSchema = Arc::new(projection.project_schema(&table_schema)).into();
        let arrow_schema = Arc::new(convert_orc_schema(&Schema::from(&data_schema)));
        let data_schema = Arc::new(data_schema);
        pipeline.add_source(
            |output| {
                ORCSource::try_create_with_schema(
                    output,
                    ctx.clone(),
                    op.clone(),
                    arrow_schema.clone(),
                    None,
                    projection.clone(),
                )
            },
            max_threads,
        )?;
        pipeline.try_resize(max_threads)?;
        pipeline.add_accumulating_transformer(|| {
            StripeDecoder::new(
                ctx.clone(),
                data_schema.clone(),
                arrow_schema.clone(),
                vec![],
            )
        });
    } else {
        // TableSchema's Arrow conversion does not retain Iceberg field IDs,
        // especially nested IDs. The initial reader needs the catalog schema
        // just like the per-file readers rebuilt after resolving name mapping.
        let arrow_schema = schema_to_arrow_schema(table.metadata().current_schema().as_ref())
            .map_err(|e| {
                ErrorCode::ReadTableDataError(format!("Cannot convert Iceberg schema: {e}"))
            })?;
        let schema_resolver: Arc<dyn ParquetSchemaResolver> =
            Arc::new(IcebergParquetSchemaResolver::with_non_null_fill_ids(
                arrow_schema.clone(),
                table
                    .metadata()
                    .properties()
                    .get(NAME_MAPPING_PROPERTY)
                    .map(String::as_str),
                collect_non_null_fill_field_ids(table.metadata()),
            )?);
        let need_row_number = internal_columns.contains(&InternalColumnType::FileRowNumber);
        let topk = plan
            .push_downs
            .as_ref()
            .and_then(|p| p.top_k(&table_schema));
        let row_group_pruner = RowGroupPruner::try_create(
            ctx.clone(),
            plan.scan_id,
            &table_schema,
            &schema_resolver.read_schema(),
            plan.push_downs.as_ref(),
        )?
        .map(Arc::new);
        let row_group_queue = Arc::new(RowGroupQueue::default());
        let mut builder = ParquetReaderBuilder::create(
            ctx.clone(),
            op.clone(),
            table_schema.clone(),
            arrow_schema,
        )?
        .with_schema_resolver(schema_resolver)
        .with_push_downs(plan.push_downs.as_ref());

        if !need_row_number {
            builder = builder.with_topk(topk.as_ref());
        }

        let row_group_reader =
            Arc::new(builder.build_row_group_reader(ParquetSourceType::Iceberg, need_row_number)?);

        let topk = Arc::new(topk);

        pipeline.add_source(
            |output| {
                ParquetSource::create(
                    ctx.clone(),
                    ParquetSourceType::Iceberg,
                    output,
                    row_group_reader.clone(),
                    None,
                    topk.clone(),
                    internal_columns.clone(),
                    plan.push_downs.clone(),
                    table_schema.clone(),
                    op.clone(),
                    row_group_queue.clone(),
                    row_group_pruner.clone(),
                )
            },
            max_threads,
        )?;
    }
    Ok(())
}

fn convert_orc_schema(schema: &Schema) -> Schema {
    fn visit_field(field: &arrow_schema::FieldRef) -> arrow_schema::FieldRef {
        Arc::new(
            arrow_schema::Field::new(
                field.name(),
                visit_type(field.data_type()),
                field.is_nullable(),
            )
            .with_metadata(field.metadata().clone()),
        )
    }

    // orc-rust is not compatible with UTF8 View
    fn visit_type(ty: &arrow_schema::DataType) -> arrow_schema::DataType {
        match ty {
            arrow_schema::DataType::Utf8View => arrow_schema::DataType::Utf8,
            arrow_schema::DataType::List(field) => arrow_schema::DataType::List(visit_field(field)),
            arrow_schema::DataType::ListView(field) => {
                arrow_schema::DataType::ListView(visit_field(field))
            }
            arrow_schema::DataType::FixedSizeList(field, len) => {
                arrow_schema::DataType::FixedSizeList(visit_field(field), *len)
            }
            arrow_schema::DataType::LargeList(field) => {
                arrow_schema::DataType::LargeList(visit_field(field))
            }
            arrow_schema::DataType::LargeListView(field) => {
                arrow_schema::DataType::LargeListView(visit_field(field))
            }
            arrow_schema::DataType::Struct(fields) => {
                let visited_fields = fields.iter().map(visit_field).collect::<Vec<_>>();
                arrow_schema::DataType::Struct(arrow_schema::Fields::from(visited_fields))
            }
            arrow_schema::DataType::Union(fields, mode) => {
                let (ids, fields): (Vec<_>, Vec<_>) = fields
                    .iter()
                    .map(|(i, field)| (i, visit_field(field)))
                    .unzip();
                arrow_schema::DataType::Union(
                    arrow_schema::UnionFields::try_new(ids, fields)
                        .expect("existing union fields should remain valid"),
                    *mode,
                )
            }
            arrow_schema::DataType::Dictionary(key, value) => arrow_schema::DataType::Dictionary(
                Box::new(visit_type(key)),
                Box::new(visit_type(value)),
            ),
            arrow_schema::DataType::Map(field, v) => {
                arrow_schema::DataType::Map(visit_field(field), *v)
            }
            ty => {
                debug_assert!(!ty.is_nested());
                ty.clone()
            }
        }
    }

    let fields = schema.fields().iter().map(visit_field).collect::<Vec<_>>();
    Schema::new(fields).with_metadata(schema.metadata().clone())
}
