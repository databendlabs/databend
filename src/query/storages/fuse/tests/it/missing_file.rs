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
use databend_common_storages_fuse::io::TableFileOwner;

fn not_found() -> ErrorCode {
    ErrorCode::StorageNotFound("NotFound at read 1/2/_sg/x.mpk")
}

#[test]
fn test_owner_without_table_keeps_the_error() {
    let err = TableFileOwner::default().missing_file_error("Segment file", not_found());
    assert_eq!(err.code(), ErrorCode::STORAGE_NOT_FOUND);
    assert_eq!(err.message(), not_found().message());
}

#[test]
fn test_other_errors_are_kept() {
    let owner = TableFileOwner::new("'db'.'t'".to_string(), true);
    let err = owner.missing_file_error("Block file", ErrorCode::Internal("boom"));
    assert_eq!(err.code(), ErrorCode::INTERNAL);
    assert_eq!(err.message(), "boom");
}

#[test]
fn test_owner_names_the_table_and_the_cause() {
    let normal = TableFileOwner::new("'db'.'t'".to_string(), false);
    let err = normal.missing_file_error("Block file", not_found());
    assert_eq!(err.code(), ErrorCode::STORAGE_NOT_FOUND);
    assert!(
        err.message()
            .starts_with("Block file of table 'db'.'t' is missing. A concurrent VACUUM"),
        "{err}"
    );
    assert!(err.message().contains("1/2/_sg/x.mpk"), "{err}");

    let transient = TableFileOwner::new("'db'.'t'".to_string(), true);
    let err = transient.missing_file_error("Segment file", not_found());
    assert!(
        err.message()
            .starts_with("Segment file of TRANSIENT table 'db'.'t' is missing."),
        "{err}"
    );
}
