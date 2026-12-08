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

//! Parquet files shared by the tests of the read policies.

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use bytes::Bytes;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_exception::Result;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::DataBlock;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use opendal::Operator;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::SchemaDescriptor;

use crate::parquet_reader::predicate::ParquetPredicate;
use crate::parquet_reader::predicate::build_predicate;

pub const PATH: &str = "read_policy.parquet";

/// Rows of the files written by [`write_file`].
pub const NUM_ROWS: i64 = 406;

/// Rows of the first row group; the second row group has the remaining 150 rows.
pub const ROW_GROUP_SIZE: usize = 256;

pub fn int64_field(name: &str) -> TableField {
    TableField::new(name, TableDataType::Number(NumberDataType::Int64))
}

/// The value of the TopK column `k` at `row`.
///
/// In the first row group, the TopK of `k` (ascending, limit 2) keeps rows 0 and 1,
/// drops rows 2..100, and keeps rows 100..256: 158 rows.
pub fn k_value(row: i64) -> i64 {
    match row {
        0 | 1 => 1000 + row,
        2..100 => 5000,
        100..256 => 1000 - row,
        _ => 0,
    }
}

/// Writes Int64 columns of [`NUM_ROWS`] rows into row groups of [`ROW_GROUP_SIZE`] rows.
/// The column `k` holds [`k_value`] and every other column holds the row number.
pub async fn write_file(op: &Operator, names: &[&str]) -> ParquetMetaData {
    let columns = names.iter().map(|name| {
        let values: ArrayRef = match *name {
            "k" => Arc::new(Int64Array::from_iter_values((0..NUM_ROWS).map(k_value))),
            _ => Arc::new(Int64Array::from_iter_values(0..NUM_ROWS)),
        };
        (*name, values)
    });
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_size(ROW_GROUP_SIZE)
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let data = Bytes::from(buf);
    op.write(PATH, data.clone()).await.unwrap();
    ParquetMetaDataReader::new()
        .parse_and_finish(&data)
        .unwrap()
}

/// The first row group of `meta` with its chunk of column `short` replaced by the chunk
/// of the second row group, which holds fewer values than the row group declares.
pub fn with_short_column(meta: &ParquetMetaData, short: usize) -> RowGroupMetaData {
    let (full, second) = (meta.row_group(0), meta.row_group(1));
    let columns: Vec<ColumnChunkMetaData> = (0..full.num_columns())
        .map(|i| match i == short {
            true => second.column(i).clone(),
            false => full.column(i).clone(),
        })
        .collect();
    RowGroupMetaData::builder(full.schema_descr_ptr())
        .set_num_rows(full.num_rows())
        .set_column_metadata(columns)
        .build()
        .unwrap()
}

/// The predicate `column >= 0` over field `index` of `table_schema`. It holds for every row
/// of the files written by [`write_file`].
pub fn non_negative(
    table_schema: &TableSchema,
    index: usize,
    schema_desc: &SchemaDescriptor,
) -> Result<(Arc<ParquetPredicate>, Vec<usize>)> {
    let name = table_schema.field(index).name().clone();
    let column = Expr::ColumnRef(ColumnRef {
        span: None,
        id: name.clone(),
        data_type: DataType::Number(NumberDataType::Int64),
        display_name: name,
    });
    let zero = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Number(0i64.into()),
        data_type: DataType::Number(NumberDataType::Int64),
    });
    let filter = check_function(None, "gte", &[], vec![column, zero], &BUILTIN_FUNCTIONS)?;
    let all = (0..table_schema.num_fields()).collect::<Vec<_>>();
    let prewhere = PrewhereInfo {
        output_columns: Projection::Columns(all.clone()),
        prewhere_columns: Projection::Columns(vec![index]),
        remain_columns: Projection::Columns(all.into_iter().filter(|i| *i != index).collect()),
        filter: filter.as_remote_expr(),
        virtual_column_ids: None,
    };
    build_predicate(
        FunctionContext::default(),
        &prewhere,
        table_schema,
        schema_desc,
        None,
        None,
    )
}

/// The values of the Int64 column at `offset` of `block`.
pub fn int64_values(block: &DataBlock, offset: usize) -> Vec<i64> {
    let column = block.get_by_offset(offset).to_column();
    Int64Type::try_downcast_column(&column).unwrap().to_vec()
}
