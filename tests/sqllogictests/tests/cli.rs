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

use std::process::Command;

#[test]
fn rejects_removed_handler_before_selecting_suites() {
    let suites = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_databend-sqllogictests"))
        .arg("--suites")
        .arg(suites.path())
        .args(["--run_suite", "missing", "--handlers", "http,hybrid"])
        .output()
        .unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("Unknown test handler: hybrid"), "{stderr}");
}
