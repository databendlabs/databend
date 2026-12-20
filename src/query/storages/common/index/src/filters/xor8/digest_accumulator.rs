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

const INITIAL_DIGEST_COMPACT_THRESHOLD: usize = 16_384;

/// Flat `u64` digest accumulator shared by [`super::Xor8Builder`] and [`super::BinaryFuse32Builder`].
///
/// Single-batch callers (`add_owned` on a fresh builder) transfer ownership with zero copy and
/// sort+deduplicate once at `build()`. Multi-batch streaming callers (`StreamBlockBuilder`) compact
/// duplicate digests incrementally whenever buffered entries reach `next_compact_len`, bounding
/// retained memory proportional to distinct values rather than total streamed rows.
#[derive(Default)]
pub(super) struct DigestAccumulator {
    digests: Vec<u64>,
    next_compact_len: usize,
}

impl DigestAccumulator {
    #[inline]
    pub(super) fn reserve(&mut self, additional: usize) {
        self.digests.reserve(additional);
    }

    #[inline]
    pub(super) fn push(&mut self, digest: u64) {
        self.digests.push(digest);
        self.maybe_compact();
    }

    pub(super) fn extend<I: IntoIterator<Item = u64>>(&mut self, iter: I) {
        self.digests.extend(iter);
        self.maybe_compact();
    }

    pub(super) fn add_owned(&mut self, mut digests: Vec<u64>) {
        if self.digests.is_empty() {
            self.next_compact_len = digests
                .len()
                .saturating_mul(2)
                .max(INITIAL_DIGEST_COMPACT_THRESHOLD);
            self.digests = digests;
        } else {
            self.digests.append(&mut digests);
            self.maybe_compact();
        }
    }

    #[inline]
    fn maybe_compact(&mut self) {
        let threshold = self.next_compact_len.max(INITIAL_DIGEST_COMPACT_THRESHOLD);
        if self.digests.len() >= threshold {
            self.digests.sort_unstable();
            self.digests.dedup();
            self.next_compact_len = self
                .digests
                .len()
                .saturating_mul(2)
                .max(INITIAL_DIGEST_COMPACT_THRESHOLD);
        }
    }

    pub(super) fn into_unique_digests(mut self) -> Vec<u64> {
        self.digests.sort_unstable();
        self.digests.dedup();
        self.digests
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_digest_accumulator_bounds_streaming_duplicates() {
        let mut acc = DigestAccumulator::default();
        // Simulate 40 streaming batches of 4,096 rows each with only 32 distinct values.
        for batch in 0..40_u64 {
            let batch_digests: Vec<u64> = (0..4096_u64)
                .map(|i| ((i + batch) % 32).wrapping_mul(0x9e3779b97f4a7c15))
                .collect();
            acc.add_owned(batch_digests);
            assert!(
                acc.digests.len() < INITIAL_DIGEST_COMPACT_THRESHOLD,
                "retained len {} exceeded streaming bound",
                acc.digests.len()
            );
        }
        let unique = acc.into_unique_digests();
        assert_eq!(unique.len(), 32);
    }
}
