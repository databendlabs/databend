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

use std::io::Read;
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::TableSchema;

use crate::meta::AdditionalStatsMeta;
use crate::meta::FormatVersion;
use crate::meta::Location;
use crate::meta::SnapshotId;
use crate::meta::SnapshotVersion;
use crate::meta::Statistics;
use crate::meta::TableSnapshot;
use crate::meta::TableSnapshotV2;
use crate::meta::TableSnapshotV3;
use crate::meta::load_json;
use crate::readers::VersionedReader;

impl VersionedReader<TableSnapshot> for SnapshotVersion {
    type TargetType = TableSnapshot;
    fn read<R>(&self, reader: R) -> Result<TableSnapshot>
    where R: Read + Unpin + Send {
        let r = match self {
            SnapshotVersion::V4(_) => TableSnapshot::from_read(reader)?,
            SnapshotVersion::V3(_) => TableSnapshotV3::from_reader(reader)?.into(),
            SnapshotVersion::V2(v) => {
                let mut ts: TableSnapshotV2 = load_json(reader, v)?;
                ts.schema = TableSchema::init_if_need(ts.schema);
                ts.into()
            }
            SnapshotVersion::V1(v) => {
                let ts = load_json(reader, v)?;
                TableSnapshotV2::from(ts).into()
            }
            SnapshotVersion::V0(v) => {
                let ts = load_json(reader, v)?;
                TableSnapshotV2::from(ts).into()
            }
        };
        r.ensure_schema_columns_valid()?;
        Ok(r)
    }
}

pub trait TableSnapshotAccessor {
    fn segments(&self) -> &[Location];
    fn summary(&self) -> Statistics;
    fn timestamp(&self) -> Option<chrono::DateTime<chrono::Utc>>;
    fn snapshot_id(&self) -> Option<(SnapshotId, FormatVersion)>;
    fn table_statistics_location(&self) -> Option<String>;
    fn additional_stats_meta(&self) -> Option<AdditionalStatsMeta>;
}

impl TableSnapshotAccessor for Option<Arc<TableSnapshot>> {
    fn segments(&self) -> &[Location] {
        self.as_ref()
            .map(|snapshot| snapshot.segments.as_ref())
            .unwrap_or_default()
    }

    fn summary(&self) -> Statistics {
        self.as_ref()
            .map(|snapshot| snapshot.summary.clone())
            .unwrap_or_default()
    }

    fn timestamp(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.as_ref().and_then(|snapshot| snapshot.timestamp)
    }

    fn snapshot_id(&self) -> Option<(SnapshotId, FormatVersion)> {
        self.as_ref()
            .map(|snapshot| (snapshot.snapshot_id, snapshot.format_version))
    }

    fn table_statistics_location(&self) -> Option<String> {
        self.as_ref()
            .and_then(|snapshot| snapshot.table_statistics_location())
    }

    fn additional_stats_meta(&self) -> Option<AdditionalStatsMeta> {
        self.as_ref()
            .and_then(|snapshot| snapshot.summary.additional_stats_meta.clone())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::marker::PhantomData;

    use chrono::TimeDelta;
    use databend_common_expression::ColumnId;
    use databend_common_expression::FILE_LAST_MODIFIED_COLUMN_ID;
    use databend_common_expression::ORIGIN_VERSION_COLUMN_ID;
    use databend_common_expression::ROW_ID_COLUMN_ID;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::types::NumberDataType;

    use super::*;
    use crate::meta::TableMetaTimestamps;

    fn encoded_snapshot(fields: Vec<TableField>) -> Vec<u8> {
        TableSnapshot::try_new(
            None,
            None,
            TableSchema {
                fields,
                metadata: Default::default(),
                next_column_id: 100,
            },
            Statistics::default(),
            vec![],
            None,
            None,
            TableMetaTimestamps::new(None, TimeDelta::hours(1)),
        )
        .unwrap()
        .to_bytes()
        .unwrap()
    }

    fn field(name: &str, data_type: TableDataType, column_id: ColumnId) -> TableField {
        TableField::new_from_column_id(name, data_type, column_id)
    }

    #[test]
    fn test_read_snapshot_with_invalid_columns() {
        let int = TableDataType::Number(NumberDataType::Int64);
        let tuple = TableDataType::Tuple {
            fields_name: vec!["x".to_string(), "y".to_string()],
            fields_type: vec![int.clone(), int.clone()],
        };
        let reader = SnapshotVersion::V4(PhantomData);
        let read = |fields| reader.read(Cursor::new(encoded_snapshot(fields)));

        // The fields of the tuple take the column ids 1 and 2.
        let snapshot = read(vec![
            field("a", int.clone(), 0),
            field("t", tuple.clone(), 1),
            field("b", int.clone(), 3),
        ])
        .unwrap();
        assert_eq!(snapshot.schema.num_fields(), 3);
        // A tuple without fields has no leaf column, so the next column may take its column id.
        let empty_tuple = TableDataType::Tuple {
            fields_name: vec![],
            fields_type: vec![],
        };
        let snapshot = read(vec![
            field("a", int.clone(), 0),
            field("e", empty_tuple, 1),
            field("b", int.clone(), 1),
        ])
        .unwrap();
        assert_eq!(snapshot.schema.num_fields(), 3);

        for (fields, reason) in [
            (
                vec![
                    field("a", int.clone(), 0),
                    field("b", int.clone(), 1),
                    field("a", int.clone(), 2),
                ],
                "duplicate column name \"a\"",
            ),
            (
                vec![field("a", int.clone(), 0), field("b", int.clone(), 0)],
                "duplicate column id 0",
            ),
            (
                vec![field("t", tuple.clone(), 0), field("b", int.clone(), 1)],
                "duplicate column id 1",
            ),
            // Names of stream columns and internal columns.
            (
                vec![
                    field("a", int.clone(), 0),
                    field("_origin_version", TableDataType::String, 1),
                ],
                "reserved column name \"_origin_version\"",
            ),
            (
                vec![field("_row_id", int.clone(), 0)],
                "reserved column name \"_row_id\"",
            ),
            (
                vec![
                    field("a", int.clone(), 0),
                    field(
                        "_origin_version",
                        TableDataType::String,
                        ORIGIN_VERSION_COLUMN_ID,
                    ),
                ],
                "reserved column name",
            ),
            (
                vec![
                    field("a", int.clone(), 0),
                    field("v", TableDataType::String, ORIGIN_VERSION_COLUMN_ID),
                ],
                "reserved column id",
            ),
            (
                vec![field("a", int.clone(), ROW_ID_COLUMN_ID)],
                "reserved column id",
            ),
            (
                vec![field("t", tuple.clone(), ORIGIN_VERSION_COLUMN_ID - 1)],
                "reserved column id",
            ),
            (
                vec![field("t", tuple.clone(), FILE_LAST_MODIFIED_COLUMN_ID - 1)],
                "reserved column id",
            ),
            // The column ids of the tuple would go past the largest column id.
            (
                vec![field("t", tuple, ColumnId::MAX)],
                "column ids of column \"t\" out of range",
            ),
        ] {
            let err = read(fields).unwrap_err();
            assert!(err.message().contains(reason), "{reason}: {err}");
        }
    }
}
