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

use databend_common_meta_app::app_error::AppError;
use databend_common_meta_app::app_error::OutOfSequenceRange;
use databend_common_meta_app::app_error::SequenceError;
use databend_common_meta_app::schema::SequenceIdent;
use databend_common_meta_app::schema::SequenceMeta;
use databend_common_meta_app::schema::sequence_storage::SequenceStorageIdent;
use databend_meta_client::kvapi;
use databend_meta_client::kvapi::StructKey;
use databend_meta_client::types::MetaError;
use databend_meta_client::types::SeqV;
use databend_meta_client::types::TxnOp;
use databend_meta_client::types::TxnRequest;
use fastrace::func_name;
use log::debug;

use crate::kv_app_error::KVAppError;
use crate::txn_condition_util::txn_cond_eq_seq;
use crate::txn_core_util::send_txn;
use crate::txn_op_builder_util::txn_put_pb_with_ttl;

/// The implementation of `next_val` for sequence number.
///
/// The implementation is different for different storage versions:
///
/// - v0: `current` field of `SequenceMeta`.
/// - v1: standalone key that support `FetchAddU64` to get next value.
pub(crate) struct NextVal<'a, KV>
where KV: kvapi::KVApi<Error = MetaError> + ?Sized
{
    pub(crate) kv_api: &'a KV,
    pub(crate) ident: SequenceIdent,
    pub(crate) sequence_meta: SeqV<SequenceMeta>,
}

impl<'a, KV> NextVal<'a, KV>
where KV: kvapi::KVApi<Error = MetaError> + ?Sized
{
    fn out_of_range(&self, context: String) -> KVAppError {
        KVAppError::AppError(AppError::SequenceError(SequenceError::OutOfSequenceRange(
            OutOfSequenceRange::new(
                self.ident.name(),
                format!("{:?}: {context}", self.ident.name()),
            ),
        )))
    }

    /// Return `count * step`, the amount by which `count` values advance the sequence, or an
    /// `OutOfSequenceRange` error if it is negative or does not fit `u64`.
    ///
    /// The step is negative when `CREATE SEQUENCE ... INCREMENT BY n` stored an `n` above
    /// `i64::MAX`: `SequenceMeta::from` casts it with `as i64`. Unchecked, `step as u64` turns
    /// such a step into a huge one, the product wraps in a release build, and the sequence
    /// moves to a value it already handed out.
    fn checked_delta(&self, count: u64) -> Result<u64, KVAppError> {
        let step = self.sequence_meta.step;
        u64::try_from(step)
            .ok()
            .and_then(|step| count.checked_mul(step))
            .ok_or_else(|| self.out_of_range(format!("step: {step}, count: {count}")))
    }

    /// Sequence number v0 stores the value in `current` field of `SequenceMeta`.
    /// The update is a clientside CAS.
    pub(crate) async fn next_val_v0(
        mut self,
        count: u64,
    ) -> Result<Result<(u64, u64), &'static str>, KVAppError> {
        debug!("{}", func_name!());

        let start = self.sequence_meta.current;

        // `current + count * step` must fit `u64`. Checking `u64::MAX - current < count` is not
        // enough when the step is above 1: with current `u64::MAX - 5`, step 10 and count 1,
        // the sum wraps to 4 in a release build, and the sequence hands out values from 4
        // again. A build with overflow checks panics instead.
        let delta = self.checked_delta(count)?;
        let Some(end) = start.checked_add(delta) else {
            return Err(self.out_of_range(format!(
                "current: {start}, step: {}, count: {count}",
                self.sequence_meta.step
            )));
        };

        // update meta
        self.sequence_meta.current = end;

        let condition = vec![txn_cond_eq_seq(&self.ident, self.sequence_meta.seq)];
        let if_then = vec![
            txn_put_pb_with_ttl(&self.ident, &self.sequence_meta.data, None), // name -> meta
        ];

        let txn_req = TxnRequest::new(condition, if_then);

        let (succ, _responses) = send_txn(self.kv_api, txn_req).await?;

        debug!(
            "{} txn result: succ: {succ}, ident: {}, update seq to {}",
            func_name!(),
            self.ident,
            self.sequence_meta.current
        );

        if succ {
            Ok(Ok((start, self.sequence_meta.current)))
        } else {
            Ok(Err("transaction conflict"))
        }
    }

    /// Sequence number v1 stores the value in standalone key that support `FetchAddU64`.
    pub(crate) async fn next_val_v1(
        self,
        count: u64,
    ) -> Result<Result<(u64, u64), &'static str>, KVAppError> {
        debug!("{}", func_name!());

        // Key for the sequence number value.
        let storage_ident = SequenceStorageIdent::new_from(self.ident.clone());
        let storage_key = storage_ident.to_string_key();

        let sequence_meta = &self.sequence_meta.data;

        // `fetch_add_u64` takes the delta as an `i64`, and the meta-service lowers the counter,
        // stopping at 0, by a negative one. `delta as i64` turns a delta above `i64::MAX`
        // negative: step `i64::MAX` with count 2 gives delta `2^64 - 2`, which casts to -2. The
        // counter then drops by 2 before the `got_delta < delta` check below fails the request,
        // and later requests hand out those 2 values again. Reject such a delta before the write.
        let delta = self.checked_delta(count)?;
        let Ok(delta_i64) = i64::try_from(delta) else {
            return Err(self.out_of_range(format!(
                "{sequence_meta}: count: {count}; delta {delta} exceeds i64::MAX"
            )));
        };

        let txn = TxnRequest::new(
            vec![txn_cond_eq_seq(&self.ident, self.sequence_meta.seq)],
            vec![TxnOp::fetch_add_u64(&storage_key, delta_i64)],
        );

        let (succ, responses) = send_txn(self.kv_api, txn).await?;

        debug!(
            "{} txn result: succ: {succ}, ident: {}, update seq by {delta}",
            func_name!(),
            self.ident,
        );

        if succ {
            let resp = responses[0].try_as_fetch_increase_u64().unwrap();

            let got_delta = resp.delta();

            if got_delta < delta {
                return Err(KVAppError::AppError(AppError::SequenceError(
                    SequenceError::OutOfSequenceRange(OutOfSequenceRange::new(
                        self.ident.name(),
                        format!(
                            "{sequence_meta}: count: {count}; expected delta: {delta}, but got: {resp}",
                        ),
                    )),
                )));
            }

            Ok(Ok((resp.before, resp.after)))
        } else {
            Ok(Err("transaction conflict"))
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_meta_store::MetaStore;

    use super::*;
    use crate::kv_pb_api::KVPbApi;
    use crate::testing::KVPbApiTestExt;
    use crate::testing::fixed_time;
    use crate::testing::new_local_meta_store;
    use crate::testing::tenant;

    type NextValResult = Result<Result<(u64, u64), &'static str>, KVAppError>;

    fn make_meta(step: i64, current: u64, storage_version: u64) -> SequenceMeta {
        SequenceMeta {
            create_on: fixed_time(1_000),
            update_on: fixed_time(1_000),
            comment: None,
            step,
            current,
            storage_version,
        }
    }

    /// Run `next_val_v0()` or `next_val_v1()`, as the stored storage version says, on the stored
    /// sequence meta, with `step` in place of the stored step if it is given.
    async fn next_val(
        store: &MetaStore,
        ident: &SequenceIdent,
        step: Option<i64>,
        count: u64,
    ) -> NextValResult {
        let mut sequence_meta = store.get_pb(ident).await?.unwrap();
        if let Some(step) = step {
            sequence_meta.data.step = step;
        }

        let version = sequence_meta.data.storage_version;
        let next_val = NextVal {
            kv_api: store,
            ident: ident.clone(),
            sequence_meta,
        };

        match version {
            0 => next_val.next_val_v0(count).await,
            _ => next_val.next_val_v1(count).await,
        }
    }

    fn is_out_of_range(res: NextValResult) -> bool {
        matches!(
            res,
            Err(KVAppError::AppError(AppError::SequenceError(
                SequenceError::OutOfSequenceRange(_)
            )))
        )
    }

    /// A request whose `current + count * step` overflows `u64`, or that has a negative step,
    /// fails without writing the sequence meta.
    #[tokio::test]
    async fn test_next_val_v0_rejects_overflow_and_negative_step_without_mutation()
    -> anyhow::Result<()> {
        let store = new_local_meta_store().await;

        let ident = SequenceIdent::new(tenant("t1"), "seq_v0");
        let meta = make_meta(10, u64::MAX - 5, 0);
        store.insert_pb_assert_seq(&ident, meta.clone(), 1).await?;

        // `u64::MAX - current >= count`, but `current + count * step` overflows.
        assert!(is_out_of_range(next_val(&store, &ident, None, 1).await));
        // `count * step` overflows.
        assert!(is_out_of_range(
            next_val(&store, &ident, None, u64::MAX).await
        ));
        store.assert_pb(&ident, 1, meta).await?;

        let ident = SequenceIdent::new(tenant("t1"), "seq_v0_neg");
        let meta = make_meta(-1, 10, 0);
        store.insert_pb_assert_seq(&ident, meta.clone(), 2).await?;

        assert!(is_out_of_range(next_val(&store, &ident, None, 1).await));
        store.assert_pb(&ident, 2, meta).await?;

        Ok(())
    }

    /// A request whose delta does not fit the `i64` of `fetch_add_u64`, or overflows `u64`, or
    /// that has a negative step, fails before it writes: the stored counter stays at 100.
    #[tokio::test]
    async fn test_next_val_v1_rejects_sign_cast_overflow_and_negative_step_without_mutation()
    -> anyhow::Result<()> {
        let store = new_local_meta_store().await;

        let ident = SequenceIdent::new(tenant("t1"), "seq_v1");
        store
            .insert_pb_assert_seq(&ident, make_meta(1, 0, 1), 1)
            .await?;

        assert_eq!(next_val(&store, &ident, None, 100).await?, Ok((0, 100)));

        // delta = 2^63 is above i64::MAX.
        let count = (i64::MAX as u64) + 1;
        assert!(is_out_of_range(next_val(&store, &ident, None, count).await));
        // 2 * u64::MAX overflows u64.
        assert!(is_out_of_range(
            next_val(&store, &ident, Some(2), u64::MAX).await
        ));
        assert!(is_out_of_range(next_val(&store, &ident, Some(-1), 1).await));

        assert_eq!(next_val(&store, &ident, None, 1).await?, Ok((100, 101)));

        Ok(())
    }
}
