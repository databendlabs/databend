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
        r.ensure_field_names_unique()?;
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
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::types::NumberDataType;

    use super::*;
    use crate::meta::TableMetaTimestamps;

    fn encoded_snapshot(names: &[&str]) -> Vec<u8> {
        let fields = names
            .iter()
            .map(|name| TableField::new(name, TableDataType::Number(NumberDataType::Int64)))
            .collect();
        TableSnapshot::try_new(
            None,
            None,
            TableSchema::new(fields),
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

    #[test]
    fn test_read_snapshot_with_duplicate_column_names() {
        let reader = SnapshotVersion::V4(PhantomData);
        let snapshot = reader
            .read(Cursor::new(encoded_snapshot(&["a", "b"])))
            .unwrap();
        assert_eq!(snapshot.schema.num_fields(), 2);

        let err = reader
            .read(Cursor::new(encoded_snapshot(&["a", "b", "a"])))
            .unwrap_err();
        assert!(err.message().contains("duplicate column name"), "{err}");
    }
}
