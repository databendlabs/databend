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

use std::collections::HashSet;
use std::hash::BuildHasherDefault;
use std::hash::Hasher;

/// Digests inspected before [`DigestSet::extend`] decides whether to reserve room for the rest.
const SAMPLE: usize = 1024;

/// The distinct key digests of a filter under construction.
///
/// Digests are already 64-bit hashes, so the set mixes them with one folded multiply instead
/// of hashing them again with SipHash.
#[derive(Default)]
pub(super) struct DigestSet(HashSet<u64, BuildHasherDefault<DigestHasher>>);

impl DigestSet {
    pub(super) fn insert(&mut self, digest: u64) {
        self.0.insert(digest);
    }

    /// Inserts one column of digests. Growing the table one doubling at a time rehashes the
    /// digests several times, so when the first [`SAMPLE`] digests are mostly distinct the set
    /// reserves room for the whole column. It then gives back what a lower-cardinality column
    /// left unused, so the set kept until the filter is built is no larger than one grown step
    /// by step.
    pub(super) fn extend<'i>(&mut self, digests: impl IntoIterator<Item = &'i u64>) {
        let mut digests = digests.into_iter();
        let mut reserved = false;
        if self.0.is_empty() {
            for digest in digests.by_ref().take(SAMPLE) {
                self.0.insert(*digest);
            }
            reserved = self.0.len() * 2 > SAMPLE;
            if reserved {
                self.0.reserve(digests.size_hint().0);
            }
        }
        for digest in digests {
            self.0.insert(*digest);
        }
        if reserved && self.0.len() * 2 < self.0.capacity() {
            self.0.shrink_to_fit();
        }
    }

    pub(super) fn into_vec(self) -> Vec<u64> {
        self.0.into_iter().collect()
    }
}

#[derive(Default)]
struct DigestHasher(u64);

impl Hasher for DigestHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!("DigestSet only hashes u64 digests")
    }

    fn write_u64(&mut self, digest: u64) {
        let product = u128::from(digest) * 0x9E37_79B9_7F4A_7C15;
        self.0 = product as u64 ^ (product >> 64) as u64;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::hash::BuildHasher;
    use std::hash::BuildHasherDefault;

    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use super::DigestHasher;
    use super::DigestSet;

    #[test]
    fn test_extend_keeps_no_more_capacity_than_step_by_step_growth() {
        let hasher = BuildHasherDefault::<std::hash::DefaultHasher>::default();
        let mut rng = StdRng::seed_from_u64(7);
        for distinct in [10_u64, 3_000, 30_000, 70_000, 1 << 40] {
            let digests: Vec<u64> = (0..125_000)
                .map(|_| hasher.hash_one(rng.gen_range(0..distinct)))
                .collect();
            let mut set = DigestSet::default();
            set.extend(&digests);
            let mut grown: HashSet<u64, BuildHasherDefault<DigestHasher>> = HashSet::default();
            for digest in &digests {
                grown.insert(*digest);
            }
            assert_eq!(set.0.len(), grown.len(), "{distinct}");
            assert!(
                set.0.capacity() <= grown.capacity(),
                "{distinct}: {} > {}",
                set.0.capacity(),
                grown.capacity()
            );
        }
    }
}
