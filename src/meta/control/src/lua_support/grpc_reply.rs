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

//! Keep metactl's Lua tables independent of the Meta client's wire types.
//! Serialize bytes as sequences of Lua numbers, as before.

use databend_meta_client::types::Change;
use databend_meta_client::types::SeqV;
use databend_meta_client::types::protobuf as pb;
use serde::Serialize;

#[derive(Serialize)]
pub(super) struct LuaChange {
    ident: Option<u64>,
    prev: Option<SeqV>,
    result: Option<SeqV>,
}

impl From<Change<Vec<u8>>> for LuaChange {
    fn from(change: Change<Vec<u8>>) -> Self {
        Self {
            ident: change.ident,
            prev: change.prev,
            result: change.result,
        }
    }
}

#[derive(Serialize)]
pub(super) struct LuaTxnReply {
    success: bool,
    responses: Vec<LuaTxnOpResponse>,
    execution_path: String,
}

impl From<pb::TxnReply> for LuaTxnReply {
    fn from(reply: pb::TxnReply) -> Self {
        Self {
            success: reply.success,
            responses: reply
                .responses
                .into_iter()
                .map(|op| LuaTxnOpResponse {
                    response: op.response.map(LuaTxnResponse::from),
                })
                .collect(),
            execution_path: reply.execution_path,
        }
    }
}

#[derive(Serialize)]
struct LuaTxnOpResponse {
    response: Option<LuaTxnResponse>,
}

#[derive(Serialize)]
enum LuaTxnResponse {
    Get {
        key: String,
        value: Option<LuaSeqV>,
    },
    Put {
        key: String,
        prev_value: Option<LuaSeqV>,
        current: Option<LuaSeqV>,
    },
    Delete {
        key: String,
        success: bool,
        prev_value: Option<LuaSeqV>,
    },
    DeleteByPrefix {
        prefix: String,
        count: u32,
    },
    FetchIncreaseU64 {
        key: String,
        before_seq: u64,
        before: u64,
        after_seq: u64,
        after: u64,
    },
}

impl From<pb::txn_op_response::Response> for LuaTxnResponse {
    fn from(response: pb::txn_op_response::Response) -> Self {
        use pb::txn_op_response::Response;

        match response {
            Response::Get(r) => Self::Get {
                key: r.key,
                value: r.value.map(LuaSeqV::from),
            },
            Response::Put(r) => Self::Put {
                key: r.key,
                prev_value: r.prev_value.map(LuaSeqV::from),
                current: r.current.map(LuaSeqV::from),
            },
            Response::Delete(r) => Self::Delete {
                key: r.key,
                success: r.success,
                prev_value: r.prev_value.map(LuaSeqV::from),
            },
            Response::DeleteByPrefix(r) => Self::DeleteByPrefix {
                prefix: r.prefix,
                count: r.count,
            },
            Response::FetchIncreaseU64(r) => Self::FetchIncreaseU64 {
                key: r.key,
                before_seq: r.before_seq,
                before: r.before,
                after_seq: r.after_seq,
                after: r.after,
            },
        }
    }
}

#[derive(Serialize)]
struct LuaSeqV {
    seq: u64,
    meta: Option<LuaKvMeta>,
    data: Vec<u8>,
}

impl From<pb::SeqV> for LuaSeqV {
    fn from(value: pb::SeqV) -> Self {
        Self {
            seq: value.seq,
            meta: value.meta.map(|meta| LuaKvMeta {
                expire_at: meta.expire_at,
                proposed_at_ms: meta.proposed_at_ms,
                cascade_id: meta.cascade_id,
                owner_cascade_id: meta.owner_cascade_id,
            }),
            data: value.data,
        }
    }
}

#[derive(Serialize)]
struct LuaKvMeta {
    expire_at: Option<u64>,
    proposed_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cascade_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    owner_cascade_id: Option<u64>,
}
