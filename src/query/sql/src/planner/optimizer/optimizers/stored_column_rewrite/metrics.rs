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

use std::sync::LazyLock;

use databend_common_base::runtime::metrics::Counter;
use databend_common_base::runtime::metrics::FamilyCounter;
use databend_common_base::runtime::metrics::FamilyCounterMember;
use databend_common_base::runtime::metrics::register_counter;
use databend_common_base::runtime::metrics::register_counter_family;
use databend_common_metrics::VecLabels;

static STORED_COLUMN_REWRITE_EXPRESSIONS: LazyLock<FamilyCounter<VecLabels>> =
    LazyLock::new(|| register_counter_family("stored_column_rewrite_expressions"));

static STORED_COLUMN_REWRITE_EXACT: LazyLock<FamilyCounterMember<VecLabels>> =
    LazyLock::new(|| STORED_COLUMN_REWRITE_EXPRESSIONS.member(vec![("kind", "exact".to_string())]));

static STORED_COLUMN_REWRITE_PREFIX: LazyLock<FamilyCounterMember<VecLabels>> =
    LazyLock::new(|| {
        STORED_COLUMN_REWRITE_EXPRESSIONS.member(vec![("kind", "prefix".to_string())])
    });

static STORED_COLUMN_REWRITE_SCANS: LazyLock<Counter> =
    LazyLock::new(|| register_counter("stored_column_rewrite_scans"));

pub(super) fn inc_stored_column_rewrite_exact(count: u64) {
    if count > 0 {
        STORED_COLUMN_REWRITE_EXACT.inc_by(count);
    }
}

pub(super) fn inc_stored_column_rewrite_prefix(count: u64) {
    if count > 0 {
        STORED_COLUMN_REWRITE_PREFIX.inc_by(count);
    }
}

/// Incremented once per `TableScan` / `FuseBlockRead` pipeline build that reads or
/// filters on at least one transparently rewritten `STORED` column (accurate even when
/// reusing a cached plan under `enable_planner_cache = 1`, and not incremented by dry-run `EXPLAIN`).
pub fn inc_stored_column_rewrite_scans() {
    STORED_COLUMN_REWRITE_SCANS.inc();
}
