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

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;

/// Transient slice of inline segment body bytes brought in by a cold footer tail read.
///
/// Kept only in the opening search's task-local scope so pages actually requested by warmup can
/// be served and cached without re-reading object storage, while unrequested `.idx` / `.pos`
/// pages on non-matching blocks never enter `payload_cache`.
#[derive(Clone, Debug)]
pub(crate) struct ColdBundleTail {
    location: Arc<str>,
    tail_start: u64,
    footer_start: u64,
    body: Bytes,
}

impl ColdBundleTail {
    pub(crate) fn new(
        location: Arc<str>,
        tail_start: u64,
        footer_start: u64,
        tail_bytes: &Bytes,
    ) -> Option<Self> {
        let body_len = usize::try_from(footer_start.checked_sub(tail_start)?).ok()?;
        if body_len == 0 || body_len > tail_bytes.len() {
            return None;
        }
        Some(Self {
            location,
            tail_start,
            footer_start,
            body: tail_bytes.slice(0..body_len),
        })
    }

    pub(crate) fn slice(&self, object: &str, range: Range<u64>) -> Option<Bytes> {
        if object != self.location.as_ref()
            || range.start > range.end
            || range.start < self.tail_start
            || range.end > self.footer_start
        {
            return None;
        }
        let start = usize::try_from(range.start - self.tail_start).ok()?;
        let end = usize::try_from(range.end - self.tail_start).ok()?;
        (end <= self.body.len()).then(|| self.body.slice(start..end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cold_bundle_tail_slices_covered_inline_ranges() {
        let raw = Bytes::from_static(b"0123456789FOOTER");
        let tail = ColdBundleTail::new(Arc::from("bundle.index"), 100, 110, &raw).unwrap();

        assert_eq!(
            tail.slice("bundle.index", 100..110).unwrap().as_ref(),
            b"0123456789"
        );
        assert_eq!(
            tail.slice("bundle.index", 103..107).unwrap().as_ref(),
            b"3456"
        );
        // Out of covered tail bounds or sibling external object must miss cleanly.
        assert!(tail.slice("bundle.index", 99..105).is_none());
        assert!(tail.slice("bundle.index", 105..111).is_none());
        assert!(tail.slice("bundle.index.idx", 100..105).is_none());
    }

    #[test]
    fn test_cold_bundle_tail_skips_when_footer_fills_entire_tail() {
        let raw = Bytes::from_static(b"FOOTER");
        assert!(ColdBundleTail::new(Arc::from("bundle.index"), 100, 100, &raw).is_none());
        assert!(ColdBundleTail::new(Arc::from("bundle.index"), 100, 80, &raw).is_none());
    }
}
