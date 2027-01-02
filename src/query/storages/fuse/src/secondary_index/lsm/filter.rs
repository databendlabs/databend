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
use xorf::BinaryFuse8;
use xorf::BinaryFuse16;
use xorf::Filter;

#[derive(bincode::Encode, bincode::Decode)]
pub enum Partition {
    Tiny(Vec<u64>),
    Tier(BinaryFuse16),
    Base(BinaryFuse8),
}

impl Partition {
    pub fn build(mut hashes: Vec<u64>, bottom: bool) -> Self {
        hashes.sort_unstable();
        hashes.dedup();
        if hashes.len() >= 16 {
            if bottom {
                if let Ok(filter) = BinaryFuse8::try_from(&hashes) {
                    return Self::Base(filter);
                }
            } else if let Ok(filter) = BinaryFuse16::try_from(&hashes) {
                return Self::Tier(filter);
            }
        }
        Self::Tiny(hashes)
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        bincode::encode_to_vec(self, bincode::config::legacy())
            .map(super::checked)
            .map_err(super::invalid)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        bincode::decode_from_slice(super::verify(bytes)?, bincode::config::legacy())
            .map(|(filter, _)| filter)
            .map_err(super::invalid)
    }

    pub fn contains(&self, hash: u64) -> bool {
        match self {
            Self::Tiny(table) => table.binary_search(&hash).is_ok(),
            Self::Tier(filter) => filter.contains(&hash),
            Self::Base(filter) => filter.contains(&hash),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_never_drop_keys() {
        for bottom in [false, true] {
            for n in [0, 1, 15, 256, 4096] {
                let filter =
                    Partition::build((0..n).cycle().take(n as usize * 2).collect(), bottom);
                let filter = Partition::decode(&filter.encode().unwrap()).unwrap();
                assert_eq!(matches!(filter, Partition::Tiny(_)), n < 16);
                assert!((0..n).all(|h| filter.contains(h)));
            }
        }
    }
}
