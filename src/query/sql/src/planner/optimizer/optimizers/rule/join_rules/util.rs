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

use databend_common_exception::Result;

use crate::plans::FunctionCall;
use crate::plans::JoinEquiCondition;
use crate::plans::ScalarExpr;

/// Convert an equi condition to an `eq` predicate.
///
/// Note that the result can't represent a NULL-safe condition (`is_null_equal`), so callers
/// must handle NULL-safe conditions separately instead of converting them with this function.
pub fn equi_condition_to_predicate(equi_condition: &JoinEquiCondition) -> Result<ScalarExpr> {
    Ok(FunctionCall::new(None, "eq", vec![], vec![
        equi_condition.left.clone(),
        equi_condition.right.clone(),
    ])?
    .into())
}
