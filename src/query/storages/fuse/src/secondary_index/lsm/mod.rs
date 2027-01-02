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

//! Immutable, key-ordered runs. A posting is visible only through the
//! directory in the same manifest. Sequence numbers are never recycled.

pub(crate) mod build;
pub mod bulk;
pub(crate) mod codec;
pub(crate) mod compaction;
pub(crate) mod directory;
mod filter;
pub(crate) mod manifest;
pub(crate) mod parquet;
pub(crate) mod query;
pub(crate) mod sst;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use serde::Serialize;
use serde::de::DeserializeOwned;

// Bound the work between cancellation and memory checks in both posting merges.
const MERGE_CHECK_INTERVAL: usize = 8192;

fn invalid(reason: impl std::fmt::Display) -> ErrorCode {
    ErrorCode::StorageOther(format!("invalid secondary index: {reason}"))
}

// Verify every independently fetched region before using it to prune.
fn checked(mut bytes: Vec<u8>) -> Vec<u8> {
    bytes.extend(crc32fast::hash(&bytes).to_le_bytes());
    bytes
}

fn verify(bytes: &[u8]) -> Result<&[u8]> {
    let (body, crc) = bytes.split_at(bytes.len().saturating_sub(4));
    if crc32fast::hash(body).to_le_bytes() != crc {
        return Err(invalid("checksum mismatch"));
    }
    Ok(body)
}

pub(super) fn serialize<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    bincode::serde::encode_to_vec(value, bincode::config::legacy())
        .map(checked)
        .map_err(invalid)
}

fn deserialize<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    bincode::serde::decode_from_slice(verify(bytes)?, bincode::config::legacy())
        .map(|(value, _)| value)
        .map_err(invalid)
}
