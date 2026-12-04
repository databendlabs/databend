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

/// The table whose files a reader reads, named in the error of a file the read did not find.
///
/// A commit to a TRANSIENT table may purge the files that its new snapshot no longer
/// references. An append-only `INSERT` still references the old files, so it removes none
/// of them. A commit that replaces or deletes data (`DELETE`, `UPDATE`, `MERGE`,
/// `INSERT OVERWRITE`, `COMPACT`) may remove them, and a read that started on the old
/// snapshot then does not find them. The error of the object store gives only the path
/// of the file.
#[derive(Clone, Debug, Default)]
pub struct TableFileOwner {
    /// `TableInfo::desc`, such as `'db'.'t'`.
    desc: String,
    transient: bool,
}

impl TableFileOwner {
    pub fn new(desc: String, transient: bool) -> Self {
        Self { desc, transient }
    }

    /// Adds the table and the likely cause to `err` if it is `StorageNotFound`. `file_kind`
    /// names the file, such as "Block file" or "Segment file". An owner without a table
    /// (`Default`) leaves `err` as it is, as it can tell neither the table nor the cause.
    pub fn missing_file_error(&self, file_kind: &str, err: ErrorCode) -> ErrorCode {
        if err.code() != ErrorCode::STORAGE_NOT_FOUND || self.desc.is_empty() {
            return err;
        }
        let table = &self.desc;
        let hint = if self.transient {
            format!(
                "{file_kind} of TRANSIENT table {table} is missing. TRANSIENT tables keep no \
                 history by design, so concurrent writes can purge old files; retry or stagger \
                 their schedules."
            )
        } else {
            format!(
                "{file_kind} of table {table} is missing. A concurrent VACUUM or `DROP TABLE ... \
                 ALL` may have purged the file during this read."
            )
        };
        err.add_message(hint)
    }
}
