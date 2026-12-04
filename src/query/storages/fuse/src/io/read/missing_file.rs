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

use databend_common_exception::ErrorCode;
use databend_common_meta_app::schema::TableInfo;

/// Names the table in the error of a table file that a read did not find. `file_kind`
/// names the file in the message, such as "Block file" or "Segment file".
///
/// A commit to a TRANSIENT table may purge the files that its new snapshot no longer
/// references. An append-only `INSERT` still references the old files, so it removes none
/// of them. A commit that replaces or deletes data (`DELETE`, `UPDATE`, `MERGE`,
/// `INSERT OVERWRITE`, `COMPACT`) may remove them, and a read that started on the old
/// snapshot then does not find them. The error of the object store gives only the path
/// of the file.
pub(crate) fn missing_table_file_error(
    table_info: &TableInfo,
    file_kind: &str,
    err: ErrorCode,
) -> ErrorCode {
    if err.code() != ErrorCode::STORAGE_NOT_FOUND {
        return err;
    }
    let table = &table_info.desc;
    let hint = if table_info.meta.options.contains_key("TRANSIENT") {
        format!(
            "{file_kind} of TRANSIENT table {table} is missing. TRANSIENT tables keep no \
             history: a concurrent commit (such as DELETE, UPDATE, MERGE, INSERT OVERWRITE, \
             or COMPACT) may have purged the file during this read. Avoid concurrent reads \
             and data-replacing writes, or recreate the table without TRANSIENT (for example \
             with a short `data_retention_period_in_hours`)."
        )
    } else {
        format!(
            "{file_kind} of table {table} is missing. A concurrent VACUUM or `DROP TABLE ... \
             ALL` may have purged the file during this read. For automatic cleanup, check \
             `enable_auto_vacuum`. Check table options `data_retention_num_snapshots_to_keep` \
             and `data_retention_period_in_hours`, or settings \
             `data_retention_num_snapshots_to_keep` and `data_retention_time_in_days`."
        )
    };
    err.add_message(hint)
}
