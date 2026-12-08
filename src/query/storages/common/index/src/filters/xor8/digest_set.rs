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

    /// Inserts one column of digests. Reserving room for every digest would give a
    /// low-cardinality column a table sized by its row count, so the set reserves only when the
    /// first [`SAMPLE`] digests are mostly distinct and otherwise grows as it fills.
    pub(super) fn extend<'i>(&mut self, digests: impl IntoIterator<Item = &'i u64>) {
        let mut digests = digests.into_iter();
        if self.0.is_empty() {
            for digest in digests.by_ref().take(SAMPLE) {
                self.0.insert(*digest);
            }
            if self.0.len() * 2 > SAMPLE {
                self.0.reserve(digests.size_hint().0);
            }
        }
        for digest in digests {
            self.0.insert(*digest);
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
