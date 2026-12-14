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

use databend_common_expression::AutoIncrementExpr;
use databend_common_meta_app::principal::AutoIncrementKey;
use databend_common_meta_app::principal::TempAutoIncrementKey;
use databend_common_meta_app::schema::AutoIncrementStorageIdent;
use databend_common_meta_app::schema::TempAutoIncrementStorageIdent;
use databend_common_meta_app::tenant::ToTenant;
use databend_meta_client::kvapi;
use databend_meta_client::kvapi::StructKey;
use databend_meta_client::types::MetaError;
use databend_meta_client::types::TxnOp;
use databend_meta_client::types::TxnRequest;
use databend_meta_client::types::anyerror::func_name;
use log::debug;

use super::errors::AutoIncrementError;
use crate::meta_txn_error::MetaTxnError;
use crate::send_txn;

/// The implementation of `next_val` for sequence number.
pub(crate) struct NextVal<'a, KV>
where KV: kvapi::KVApi<Error = MetaError> + ?Sized
{
    pub(crate) kv_api: &'a KV,
    pub(crate) key: AutoIncrementKey,
    pub(crate) expr: AutoIncrementExpr,
    /// The temporary table prefix of the owning session, if the table is a temporary table.
    pub(crate) temp_prefix: Option<String>,
}

impl<'a, KV> NextVal<'a, KV>
where KV: kvapi::KVApi<Error = MetaError> + ?Sized
{
    /// AutoIncrement number stores the value in standalone key that support `FetchAddU64`.
    ///
    /// Returns the allocated range `[start, end)`.
    pub(crate) async fn next_val(
        self,
        tenant: impl ToTenant,
        count: u64,
    ) -> Result<Result<(u64, u64), AutoIncrementError>, MetaTxnError> {
        debug!("{}", func_name!());

        // Key for the sequence number value.
        //
        // A normal table writes its start value into the counter when the table is created.
        // Creating a temporary table does not touch the meta-service, so its counter starts
        // from 0 and holds the distance from the start value.
        let (storage_key, offset) = match &self.temp_prefix {
            None => (
                AutoIncrementStorageIdent::new_generic(tenant, self.key.clone()).to_string_key(),
                0,
            ),
            Some(temp_prefix) => (
                TempAutoIncrementStorageIdent::new_generic(
                    tenant,
                    TempAutoIncrementKey::new(
                        temp_prefix.clone(),
                        self.key.table_id,
                        self.key.column_id,
                    ),
                )
                .to_string_key(),
                self.expr.start,
            ),
        };

        // Check `count * step` before the write: it must be non-negative and fit the `i64` that
        // `fetch_add_u64` takes. Unchecked, `step as u64` turns a negative step into a huge one,
        // the product wraps in a release build, and `as i64` turns a delta above `i64::MAX`
        // negative. The meta-service then lowers the counter, stopping at 0, before the
        // `got_delta < delta` check below fails the request, so later requests hand out values
        // that were already handed out. For example, step `i64::MAX` with count 2 gives delta
        // `2^64 - 2`, which casts to -2: the counter drops by 2.
        let delta = u64::try_from(self.expr.step)
            .ok()
            .and_then(|step| count.checked_mul(step))
            .filter(|delta| *delta <= i64::MAX as u64);

        let Some(delta) = delta else {
            return Ok(Err(AutoIncrementError::OutOfAutoIncrementRange {
                key: self.key,
                context: format!(
                    "{}: count: {count}; count * step is negative or above i64::MAX",
                    self.expr.step,
                ),
            }));
        };

        let txn = TxnRequest::new(vec![], vec![TxnOp::fetch_add_u64(
            &storage_key,
            delta as i64,
        )]);

        let (succ, responses) = send_txn(self.kv_api, txn).await?;

        debug!(
            "{} txn result: succ: {succ}, key: {storage_key}, update seq by {delta}",
            func_name!(),
        );
        debug_assert!(succ);

        let resp = responses[0].try_as_fetch_increase_u64().unwrap();
        let got_delta = resp.delta();

        if got_delta < delta {
            return Ok(Err(AutoIncrementError::OutOfAutoIncrementRange {
                key: self.key,
                context: format!(
                    "{}: count: {count}; expected delta: {delta}, but got: {resp}",
                    self.expr.step,
                ),
            }));
        }

        let (Some(start), Some(end)) = (
            resp.before.checked_add(offset),
            resp.after.checked_add(offset),
        ) else {
            return Ok(Err(AutoIncrementError::OutOfAutoIncrementRange {
                key: self.key,
                context: format!("start: {offset}, got: {resp}; the value overflows"),
            }));
        };

        Ok(Ok((start, end)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::new_local_meta_store;
    use crate::testing::tenant;

    fn make_expr(step: i64) -> AutoIncrementExpr {
        AutoIncrementExpr {
            column_id: 1,
            start: 0,
            step,
            is_ordered: true,
        }
    }

    /// A request whose delta does not fit the `i64` of `fetch_add_u64`, or overflows `u64`, or
    /// that has a negative step, fails before it writes: the stored counter stays at 100.
    #[tokio::test]
    async fn test_auto_increment_rejects_sign_cast_overflow_and_negative_step_without_mutation()
    -> anyhow::Result<()> {
        let store = new_local_meta_store().await;
        let t = tenant("t1");
        let key = AutoIncrementKey::new(100, 1);

        let next_val = |step: i64, count: u64| {
            NextVal {
                kv_api: &store,
                key: key.clone(),
                expr: make_expr(step),
                temp_prefix: None,
            }
            .next_val(t.clone(), count)
        };

        let resp = next_val(1, 100).await?.unwrap();
        assert_eq!(resp, (0, 100));

        // delta = 2^63 is above i64::MAX.
        let err = next_val(1, (i64::MAX as u64) + 1).await?.unwrap_err();
        assert!(matches!(
            err,
            AutoIncrementError::OutOfAutoIncrementRange { .. }
        ));

        // 2 * u64::MAX overflows u64.
        let err = next_val(2, u64::MAX).await?.unwrap_err();
        assert!(matches!(
            err,
            AutoIncrementError::OutOfAutoIncrementRange { .. }
        ));

        let err = next_val(-1, 1).await?.unwrap_err();
        assert!(matches!(
            err,
            AutoIncrementError::OutOfAutoIncrementRange { .. }
        ));

        let resp = next_val(1, 1).await?.unwrap();
        assert_eq!(resp, (100, 101));

        Ok(())
    }
}
