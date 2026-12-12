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

use std::fmt::Display;
use std::hash::BuildHasher;
use std::hash::Hash;
use std::sync::Arc;

use anyerror::AnyError;
use bytes::Bytes;
use cbordata::Cbor;
use cbordata::FromCbor;
use cbordata::IntoCbor;
use databend_common_exception::ErrorCode;
use databend_common_expression::types::DataType;
use parquet::data_type::AsBytes;
use xorfilter::Xor8;

use super::digest_set::DigestSet;
use crate::Index;
use crate::filters::Filter;
use crate::filters::FilterBuilder;

/// A builder that builds a xor8 filter.
///
/// When a filter is built, the source key set should be updated(by calling `add_keys()`), although Xor8 itself allows.
///
/// Keys are hashed and the filter is built exactly as `xorfilter::Xor8Builder` does, so a
/// filter built here is equal, byte for byte, to the one `xorfilter` builds from the same keys.
#[derive(Default)]
pub struct Xor8Builder {
    digests: DigestSet,
}

#[derive(Clone, Default, PartialEq)]
pub struct Xor8Filter {
    pub filter: Xor8,
}

impl TryFrom<&Xor8Filter> for Vec<u8> {
    type Error = ErrorCode;
    fn try_from(value: &Xor8Filter) -> std::result::Result<Self, Self::Error> {
        value.to_bytes().map_err(|e| {
            ErrorCode::StorageOther(format!("failed to encode bloom index meta {:?}", e))
        })
    }
}

impl TryFrom<Bytes> for Xor8Filter {
    type Error = ErrorCode;

    fn try_from(value: Bytes) -> std::result::Result<Self, Self::Error> {
        Xor8Filter::from_bytes(value.as_bytes())
            .map(|(v, len)| {
                // TODO
                assert_eq!(len, value.len());
                v
            })
            .map_err(|e| {
                ErrorCode::StorageOther(format!("failed to decode bloom index meta {:?}", e))
            })
    }
}

#[derive(thiserror::Error, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
#[error("{msg}; cause: {cause}")]
pub struct Xor8CodecError {
    msg: String,
    #[source]
    cause: AnyError,
}

#[derive(thiserror::Error, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
#[error("fail to build xor8 filter; cause: {cause}")]
pub struct Xor8BuildingError {
    #[source]
    cause: AnyError,
}

impl FilterBuilder for Xor8Builder {
    type Filter = Xor8Filter;
    type Error = Xor8BuildingError;

    fn add_key<K: Hash>(&mut self, key: &K) {
        self.digests
            .insert(xorfilter::BuildHasherDefault::default().hash_one(key))
    }

    fn add_keys<K: Hash>(&mut self, keys: &[K]) {
        for key in keys {
            self.add_key(key);
        }
    }

    fn add_digest(&mut self, digest: u64) {
        self.digests.insert(digest)
    }

    fn add_digests<'i, I: IntoIterator<Item = &'i u64>>(&mut self, digests: I) {
        self.digests.extend(digests)
    }

    fn build(self) -> Result<Self::Filter, Self::Error> {
        Ok(Xor8Filter {
            filter: build_xor8(&self.digests.into_vec())?,
        })
    }
}

impl Xor8Builder {
    pub fn create() -> Self {
        Self::default()
    }
}

#[derive(Clone, Copy, Default)]
struct XorSet {
    xor_mask: u64,
    count: u32,
}

#[derive(Clone, Copy)]
struct KeyIndex {
    hash: u64,
    index: u32,
}

/// Seeds [`build_xor8`] tries before it gives up. `xorfilter` retries the Xor8 build without a
/// bound (its fuse filters stop at 100). With distinct digests and 1.23 * n + 32 slots a seed
/// rarely fails, so 100 failures in a row mean digests that never peel, such as duplicates.
/// Every filter built within the bound is the one `xorfilter` builds.
const XOR8_MAX_SEEDS: usize = 100;

/// Port of `xorfilter::Xor8Builder::build_from_digests` (xorfilter-rs 0.5, Apache-2.0) that
/// returns the same filter for the same distinct digests: the same capacity, seed sequence,
/// peeling order and fingerprints. It keeps the three blocks of sets in one vector and writes
/// the fingerprints into a plain vector instead of calling `Arc::get_mut` once per key.
fn build_xor8(digests: &[u64]) -> Result<Xor8, Xor8BuildingError> {
    let size = digests.len();
    let capacity = (32 + (1.23 * size as f64).ceil() as u32) / 3 * 3;
    let block_length = capacity / 3;
    // Slots of a hash in block 0, 1 and 2 (`Xor8::contains_digest`).
    let slots = |hash: u64| -> [usize; 3] {
        let reduce = |r: u64| ((r as u32 as u64 * block_length as u64) >> 32) as u32;
        [
            reduce(hash) as usize,
            (reduce(hash.rotate_left(21)) + block_length) as usize,
            (reduce(hash.rotate_left(42)) + 2 * block_length) as usize,
        ]
    };
    let mut rng_counter = 1_u64;
    let mut seed = splitmix64(&mut rng_counter);
    let mut sets = vec![XorSet::default(); capacity as usize];
    let mut queues: [Vec<KeyIndex>; 3] =
        std::array::from_fn(|_| Vec::with_capacity(block_length as usize));
    let mut stack: Vec<KeyIndex> = Vec::with_capacity(size);
    let mut seeds = 1;
    loop {
        for &digest in digests {
            let hash = murmur64(digest.wrapping_add(seed));
            for slot in slots(hash) {
                sets[slot].xor_mask ^= hash;
                sets[slot].count += 1;
            }
        }
        for (block, queue) in queues.iter_mut().enumerate() {
            queue.clear();
            let start = block * block_length as usize;
            let block_sets = &sets[start..start + block_length as usize];
            for (i, set) in block_sets.iter().enumerate() {
                if set.count == 1 {
                    queue.push(KeyIndex {
                        hash: set.xor_mask,
                        index: (start + i) as u32,
                    });
                }
            }
        }
        stack.clear();
        while queues.iter().any(|queue| !queue.is_empty()) {
            for block in 0..3 {
                while let Some(key) = queues[block].pop() {
                    if sets[key.index as usize].count == 0 {
                        continue;
                    }
                    stack.push(key);
                    for (other, slot) in slots(key.hash).into_iter().enumerate() {
                        if other == block {
                            continue;
                        }
                        let set = &mut sets[slot];
                        set.xor_mask ^= key.hash;
                        set.count -= 1;
                        if set.count == 1 {
                            queues[other].push(KeyIndex {
                                hash: set.xor_mask,
                                index: slot as u32,
                            });
                        }
                    }
                }
            }
        }
        if stack.len() == size {
            break;
        }
        if seeds == XOR8_MAX_SEEDS {
            return Err(Xor8BuildingError {
                cause: AnyError::error(format!(
                    "no seed out of {XOR8_MAX_SEEDS} peels {size} digests"
                )),
            });
        }
        seeds += 1;
        sets.fill(XorSet::default());
        seed = splitmix64(&mut rng_counter);
    }

    // Every key owns a distinct slot that is still 0 when its fingerprint is assigned, so
    // XOR-ing all three slots equals XOR-ing the other two.
    let mut finger_prints = vec![0_u8; capacity as usize];
    for key in stack.iter().rev() {
        let [h0, h1, h2] = slots(key.hash);
        finger_prints[key.index as usize] = (key.hash ^ (key.hash >> 32)) as u8
            ^ finger_prints[h0]
            ^ finger_prints[h1]
            ^ finger_prints[h2];
    }
    Ok(Xor8 {
        hash_builder: xorfilter::BuildHasherDefault::default(),
        seed,
        num_keys: Some(size),
        block_length,
        finger_prints: Arc::new(finger_prints),
    })
}

fn murmur64(mut h: u64) -> u64 {
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^= h >> 33;
    h
}

fn splitmix64(seed: &mut u64) -> u64 {
    *seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *seed;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

impl Filter for Xor8Filter {
    type CodecError = Xor8CodecError;

    fn len(&self) -> Option<usize> {
        self.filter.len()
    }

    fn contains<K: ?Sized + Hash>(&self, key: &K) -> bool {
        self.filter.contains(key)
    }

    fn contains_digest(&self, digest: u64) -> bool {
        self.filter.contains_digest(digest)
    }

    fn to_bytes(&self) -> Result<Vec<u8>, Xor8CodecError> {
        let mut buf: Vec<u8> = vec![];
        let cbor_val = self
            .filter
            .clone()
            .into_cbor()
            .map_err(|e| Xor8CodecError::new("fail to build cbor", &e))?;
        cbor_val
            .encode(&mut buf)
            .map_err(|e| Xor8CodecError::new("fail to encode cbor", &e))?;

        Ok(buf)
    }

    fn from_bytes(mut buf: &[u8]) -> Result<(Self, usize), Xor8CodecError> {
        let (cbor_val, n) =
            Cbor::decode(&mut buf).map_err(|e| Xor8CodecError::new("fail to decode cbor", &e))?;

        let xor_value = Xor8::from_cbor(cbor_val)
            .map_err(|e| Xor8CodecError::new("fail to build filter from cbor", &e))?;
        Ok((Self { filter: xor_value }, n))
    }
}

impl Index for Xor8Filter {
    fn supported_type(data_type: &DataType) -> bool {
        let inner_type = data_type.remove_nullable();
        if let DataType::Map(deref!(inner_ty)) = inner_type {
            match inner_ty {
                DataType::Tuple(kv_tys) => {
                    return matches!(
                        kv_tys[1].remove_nullable(),
                        DataType::Number(_)
                            | DataType::String
                            | DataType::Variant
                            | DataType::Timestamp
                            | DataType::Date
                    );
                }
                _ => unreachable!(),
            };
        }
        matches!(
            inner_type,
            DataType::Number(_) | DataType::String | DataType::Timestamp | DataType::Date
        )
    }
}

impl Xor8CodecError {
    pub fn new(msg: impl Display, cause: &(impl std::error::Error + 'static)) -> Self {
        Self {
            msg: msg.to_string(),
            cause: AnyError::new(cause),
        }
    }
}

impl From<Xor8CodecError> for ErrorCode {
    fn from(e: Xor8CodecError) -> Self {
        ErrorCode::Internal(e.to_string())
    }
}

impl From<Xor8BuildingError> for ErrorCode {
    fn from(e: Xor8BuildingError) -> Self {
        ErrorCode::Internal(e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::build_xor8;

    #[test]
    fn test_build_xor8_stops_on_digests_that_never_peel() {
        // Equal digests share all three slots under every seed, so no seed peels them.
        let Err(err) = build_xor8(&[7, 7]) else {
            panic!("equal digests built a filter");
        };
        assert!(err.to_string().contains("no seed out of 100"), "{err}");
    }
}
