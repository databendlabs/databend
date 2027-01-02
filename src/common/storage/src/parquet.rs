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

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::FieldIndex;
use databend_common_expression::converts::arrow::EXTENSION_KEY;
use opendal::Operator;
use parquet::arrow::parquet_to_arrow_schema;
use parquet::errors::ParquetError;
// FIXME(xuanwo): refactor code here.
use parquet::file::metadata::FileMetaData;
use parquet::file::metadata::FooterTail;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::ParquetMetaDataReader;

const FOOTER_SIZE: u64 = 8;
/// The number of bytes read at the end of the parquet file on first read
const DEFAULT_FOOTER_READ_SIZE: u64 = 64 * 1024;

#[async_backtrace::framed]
pub async fn read_parquet_schema_async_rs(
    operator: &Operator,
    path: &str,
    file_size: Option<u64>,
) -> Result<ArrowSchema> {
    let meta = read_metadata_async(path, operator, file_size).await?;
    infer_schema_with_extension(meta.file_metadata())
}

/// The extension types that Parquet files unloaded by Databend from #12002 until #16386 name in
/// their key-value metadata, under the name of each column of such a type. Those files have no
/// `ARROW:schema` that carries the types. The names are those files' format, so they are kept
/// here as written then rather than taken from the extension types Databend writes now.
const LEGACY_EXTENSION_TYPES: [&str; 6] = [
    "EmptyArray",
    "EmptyMap",
    "Variant",
    "Bitmap",
    "Geometry",
    "Geography",
];

/// The Arrow schema of a Parquet file with the extension types of Databend: those its
/// `ARROW:schema` carries, and for a column without one, a legacy key-value entry named after
/// the column whose value is one of [`LEGACY_EXTENSION_TYPES`]. Other key-value entries are the
/// metadata of other writers, whatever their keys.
pub fn infer_schema_with_extension(meta: &FileMetaData) -> Result<ArrowSchema> {
    let arrow_schema = parquet_to_arrow_schema(meta.schema_descr(), meta.key_value_metadata())?;
    let mut legacy: HashMap<&str, &str> = HashMap::new();
    for kv in meta.key_value_metadata().into_iter().flatten() {
        if let Some(value) = kv.value.as_deref()
            && LEGACY_EXTENSION_TYPES.contains(&value)
        {
            legacy.entry(kv.key.as_str()).or_insert(value);
        }
    }
    if legacy.is_empty() {
        return Ok(arrow_schema);
    }
    let fields = arrow_schema
        .fields
        .iter()
        .map(|field| match legacy.get(field.name().as_str()) {
            Some(extension) if !field.metadata().contains_key(EXTENSION_KEY) => {
                let mut metadata = field.metadata().clone();
                metadata.insert(EXTENSION_KEY.to_string(), extension.to_string());
                Arc::new(field.as_ref().clone().with_metadata(metadata))
            }
            _ => field.clone(),
        })
        .collect::<Vec<_>>();
    Ok(ArrowSchema::new_with_metadata(
        fields,
        arrow_schema.metadata,
    ))
}

/// Decodes [`ParquetMetaData`] from an in-memory buffer holding the entire Parquet file `0..file_size`.
pub fn decode_metadata_from_bytes(path: &str, buffer: &[u8]) -> Result<ParquetMetaData> {
    let file_size = buffer.len() as u64;
    check_footer_size(file_size, path)?;
    let map_err =
        |e: ParquetError| ErrorCode::BadBytes(format!("Invalid Parquet file '{path}': {e}"));
    let footer_tail =
        FooterTail::try_from(&buffer[(buffer.len() - FOOTER_SIZE as usize)..]).map_err(map_err)?;
    let metadata_len = footer_tail.metadata_length() as u64;
    check_meta_size(file_size, metadata_len, path)?;
    let footer_len = (FOOTER_SIZE + metadata_len) as usize;
    let offset = buffer.len() - footer_len;
    ParquetMetaDataReader::decode_metadata(&buffer[offset..]).map_err(map_err)
}

/// Layout of Parquet file
/// +---------------------------+-----+---+
/// |      Rest of file         |  B  | A |
/// +---------------------------+-----+---+
/// where A: parquet footer, B: parquet metadata.
///
/// The reader first reads DEFAULT_FOOTER_SIZE bytes from the end of the file.
/// If it is not enough according to the length indicated in the footer, it reads more bytes.
pub async fn read_metadata_async(
    path: &str,
    operator: &Operator,
    file_size: Option<u64>,
) -> Result<ParquetMetaData> {
    let file_size = match file_size {
        None => operator.stat(path).await?.content_length(),
        Some(n) => n,
    };

    check_footer_size(file_size, path)?;

    // read and cache up to DEFAULT_FOOTER_READ_SIZE bytes from the end and process the footer
    let default_end_len = DEFAULT_FOOTER_READ_SIZE.min(file_size);
    let buffer = operator
        .read_with(path)
        .range((file_size - default_end_len)..file_size)
        .await?
        .to_vec();
    let buffer_len = buffer.len();

    let map_err =
        |e: ParquetError| ErrorCode::BadBytes(format!("Invalid Parquet file '{path}': {e}",));
    let footer_tail =
        FooterTail::try_from(&buffer[(buffer_len - FOOTER_SIZE as usize)..]).map_err(map_err)?;
    let metadata_len = footer_tail.metadata_length() as u64;
    check_meta_size(file_size, metadata_len, path)?;

    let footer_len = FOOTER_SIZE + metadata_len;
    if (footer_len as usize) <= buffer_len {
        // The whole metadata is in the bytes we already read
        let offset = buffer_len - footer_len as usize;
        Ok(ParquetMetaDataReader::decode_metadata(&buffer[offset..]).map_err(map_err)?)
    } else {
        // The end of file read by default is not long enough, read again including the metadata.
        // TBD: which one is better?
        // 1. Read the whole footer data again. (file_size - footer_len)..file_size
        // 2. Read the remain data only and concat with the previous read data. (file_size - footer_len)..(file_size - buffer.len()
        let mut metadata = operator
            .read_with(path)
            .range((file_size - footer_len)..(file_size - buffer_len as u64))
            .await?
            .to_vec();
        metadata.extend(buffer);
        Ok(ParquetMetaDataReader::decode_metadata(&metadata).map_err(map_err)?)
    }
}

/// check file is large enough to hold footer
fn check_footer_size(file_size: u64, path: &str) -> Result<()> {
    if file_size < FOOTER_SIZE {
        Err(ErrorCode::BadBytes(format!(
            "Not a parquet file ({path}): only {file_size} bytes."
        )))
    } else {
        Ok(())
    }
}

/// check file is large enough to hold metadata
fn check_meta_size(file_size: u64, metadata_len: u64, path: &str) -> Result<()> {
    if metadata_len + FOOTER_SIZE > file_size {
        Err(ErrorCode::BadBytes(format!(
            "Invalid Parquet file '{path}': Reported metadata length of {} + {} byte footer, but file is only {} bytes",
            metadata_len, FOOTER_SIZE, file_size
        )))
    } else {
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ParquetSchemaTreeNode {
    Leaf(usize),
    Inner(Vec<ParquetSchemaTreeNode>),
}

/// Convert [`parquet::schema::types::Type`] to a tree structure.
pub fn build_parquet_schema_tree(
    ty: &parquet::schema::types::Type,
    leave_id: &mut usize,
) -> ParquetSchemaTreeNode {
    match ty {
        parquet::schema::types::Type::PrimitiveType { .. } => {
            let res = ParquetSchemaTreeNode::Leaf(*leave_id);
            *leave_id += 1;
            res
        }
        parquet::schema::types::Type::GroupType { fields, .. } => {
            let mut children = Vec::with_capacity(fields.len());
            for field in fields.iter() {
                children.push(build_parquet_schema_tree(field, leave_id));
            }
            ParquetSchemaTreeNode::Inner(children)
        }
    }
}

/// Traverse the schema tree by `path` to collect the leaves' ids.
pub fn traverse_parquet_schema_tree(
    node: &ParquetSchemaTreeNode,
    path: &[FieldIndex],
    leaves: &mut Vec<usize>,
) {
    match node {
        ParquetSchemaTreeNode::Leaf(id) => {
            leaves.push(*id);
        }
        ParquetSchemaTreeNode::Inner(children) => {
            if path.is_empty() {
                // All children should be included.
                for child in children.iter() {
                    traverse_parquet_schema_tree(child, path, leaves);
                }
            } else {
                let child = path[0];
                traverse_parquet_schema_tree(&children[child], &path[1..], leaves);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::NumberDataType;
    use parquet::arrow::ArrowSchemaConverter;

    use crate::parquet::ParquetSchemaTreeNode;
    use crate::parquet::build_parquet_schema_tree;
    use crate::parquet::infer_schema_with_extension;

    #[test]
    fn test_build_parquet_schema_tree() {
        // Test schema (6 physical columns):
        // a: Int32,            (leave id: 0, path: [0])
        // b: Tuple (
        //    c: Int32,         (leave id: 1, path: [1, 0])
        //    d: Tuple (
        //        e: Int32,     (leave id: 2, path: [1, 1, 0])
        //        f: String,    (leave id: 3, path: [1, 1, 1])
        //    ),
        //    g: String,        (leave id: 4, path: [1, 2])
        // )
        // h: String,           (leave id: 5, path: [2])
        let schema = TableSchema::new(vec![
            TableField::new("a", TableDataType::Number(NumberDataType::Int32)),
            TableField::new("b", TableDataType::Tuple {
                fields_name: vec!["c".to_string(), "d".to_string(), "g".to_string()],
                fields_type: vec![
                    TableDataType::Number(NumberDataType::Int32),
                    TableDataType::Tuple {
                        fields_name: vec!["e".to_string(), "f".to_string()],
                        fields_type: vec![
                            TableDataType::Number(NumberDataType::Int32),
                            TableDataType::String,
                        ],
                    },
                    TableDataType::String,
                ],
            }),
            TableField::new("h", TableDataType::String),
        ]);
        let arrow_schema = (&schema).into();
        let schema_desc = ArrowSchemaConverter::new().convert(&arrow_schema).unwrap();
        let mut leave_id = 0;
        let tree = build_parquet_schema_tree(schema_desc.root_schema(), &mut leave_id);
        assert_eq!(leave_id, 6);
        let expected_tree = ParquetSchemaTreeNode::Inner(vec![
            ParquetSchemaTreeNode::Leaf(0),
            ParquetSchemaTreeNode::Inner(vec![
                ParquetSchemaTreeNode::Leaf(1),
                ParquetSchemaTreeNode::Inner(vec![
                    ParquetSchemaTreeNode::Leaf(2),
                    ParquetSchemaTreeNode::Leaf(3),
                ]),
                ParquetSchemaTreeNode::Leaf(4),
            ]),
            ParquetSchemaTreeNode::Leaf(5),
        ]);
        assert_eq!(tree, expected_tree);
    }

    fn file_metadata(
        schema: &arrow_schema::Schema,
        key_values: Vec<(&str, &str)>,
    ) -> parquet::file::metadata::FileMetaData {
        let schema_descr = ArrowSchemaConverter::new().convert(schema).unwrap();
        let key_values = key_values
            .into_iter()
            .map(|(key, value)| {
                parquet::file::metadata::KeyValue::new(key.to_string(), value.to_string())
            })
            .collect();
        parquet::file::metadata::FileMetaData::new(
            1,
            0,
            None,
            Some(key_values),
            std::sync::Arc::new(schema_descr),
            None,
        )
    }

    fn extension(schema: &arrow_schema::Schema, name: &str) -> Option<String> {
        schema
            .field_with_name(name)
            .unwrap()
            .metadata()
            .get(databend_common_expression::converts::arrow::EXTENSION_KEY)
            .cloned()
    }

    /// A legacy unloaded file names an extension type by a key-value entry under the column name.
    /// Entries of other writers that happen to share a column name are not extension types.
    #[test]
    fn test_legacy_key_value_extension_types() {
        use arrow_schema::DataType;
        use arrow_schema::Field;
        use arrow_schema::Schema;

        let schema = Schema::new(vec![
            Field::new("v", DataType::Binary, true),
            Field::new("description", DataType::Utf8, true),
            Field::new("id", DataType::Int64, true),
        ]);
        let meta = file_metadata(&schema, vec![
            ("v", "Variant"),
            ("description", "free text written by another tool"),
            ("id", "primary key"),
        ]);
        let inferred = infer_schema_with_extension(&meta).unwrap();
        assert_eq!(extension(&inferred, "v").as_deref(), Some("Variant"));
        assert_eq!(extension(&inferred, "description"), None);
        assert_eq!(extension(&inferred, "id"), None);
    }

    /// The extension type an `ARROW:schema` carries is kept over a legacy key-value entry.
    #[test]
    fn test_arrow_schema_extension_type_is_kept() {
        use arrow_schema::DataType;
        use arrow_schema::Field;
        use arrow_schema::Schema;

        let schema = Schema::new(vec![
            Field::new("b", DataType::LargeBinary, true)
                .with_metadata([("Extension".to_string(), "Bitmap".to_string())].into()),
        ]);
        let arrow_schema = parquet::arrow::encode_arrow_schema(&schema);
        let meta = file_metadata(&schema, vec![
            (parquet::arrow::ARROW_SCHEMA_META_KEY, &arrow_schema),
            ("b", "Variant"),
        ]);
        let inferred = infer_schema_with_extension(&meta).unwrap();
        assert_eq!(extension(&inferred, "b").as_deref(), Some("Bitmap"));
    }
}
