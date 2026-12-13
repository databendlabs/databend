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

//! The bytes one term window reads of every streamed file, fetched once when the window starts.
//!
//! A window merger opens the posting list of every term of the window in every source, two
//! reads of the shared source streams each. The postings and positions of a window are one
//! contiguous range of each file, so the window fetches those ranges once and serves its reads
//! from them on its own thread, without the lock of the stream. A window that fell behind the
//! stream then fetches its range in one request, not one per posting list.
//!
//! The pins live in a thread-local: a window is merged on one thread from start to end, and
//! Tantivy reads the files through handles shared by every window.

use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::BuildHasherDefault;
use std::hash::Hasher;
use std::ops::Range;

use tantivy::directory::OwnedBytes;

/// Fast multiplicative hasher for pointer-sized `StreamingFileHandle` keys.
#[derive(Default)]
struct IntHasher(u64);

impl Hasher for IntHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = self
                .0
                .wrapping_mul(0x517c_c1b7_2722_0a95)
                .wrapping_add(u64::from(byte));
        }
    }

    #[inline]
    fn write_usize(&mut self, value: usize) {
        self.0 = (value as u64).wrapping_mul(0x517c_c1b7_2722_0a95);
    }
}

type IntBuildHasher = BuildHasherDefault<IntHasher>;

enum PinEntry {
    /// Common case: each streamed file handle has one contiguous window range pinned.
    Single(Range<usize>, OwnedBytes),
    Multi(Vec<(Range<usize>, OwnedBytes)>),
}

impl PinEntry {
    #[inline]
    fn find(&self, range: &Range<usize>) -> Option<OwnedBytes> {
        match self {
            Self::Single(pinned, bytes) => (pinned.start <= range.start && range.end <= pinned.end)
                .then(|| bytes.slice(range.start - pinned.start..range.end - pinned.start)),
            Self::Multi(entries) => entries.iter().find_map(|(pinned, bytes)| {
                (pinned.start <= range.start && range.end <= pinned.end)
                    .then(|| bytes.slice(range.start - pinned.start..range.end - pinned.start))
            }),
        }
    }

    fn push(&mut self, range: Range<usize>, bytes: OwnedBytes) {
        match self {
            Self::Single(existing_range, existing_bytes) => {
                let first = (existing_range.clone(), existing_bytes.clone());
                *self = Self::Multi(vec![first, (range, bytes)]);
            }
            Self::Multi(entries) => entries.push((range, bytes)),
        }
    }
}

thread_local! {
    static WINDOW: RefCell<Option<WindowPins>> = const { RefCell::new(None) };
}

struct WindowPins {
    /// Reads are being pinned rather than served.
    capturing: bool,
    /// Pinned ranges by file handle.
    pins: HashMap<usize, PinEntry, IntBuildHasher>,
    /// OwnedBytes pinned during the current `capture_pinned` call, in call order.
    captured: Vec<OwnedBytes>,
    counts: WindowPinCounts,
}

impl WindowPins {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            capturing: false,
            pins: HashMap::with_capacity_and_hasher(capacity, IntBuildHasher::default()),
            captured: Vec::with_capacity(2),
            counts: WindowPinCounts::default(),
        }
    }
}

/// What the reads of one window found in its pins.
#[derive(Debug, Default, Clone, Copy)]
pub struct WindowPinCounts {
    /// Ranges pinned, and their bytes.
    pub pins: u64,
    pub pinned_bytes: u64,
    /// Reads served by a pin, and reads of a file of the window that no pin covered and went
    /// to the shared stream instead.
    pub hits: u64,
    pub misses: u64,
}

/// How a read of the file `handle` is served.
pub(super) enum PinnedRead {
    /// No window is being merged on this thread.
    Outside,
    /// The window is pinning its ranges: the caller reads the shared stream and pins the bytes.
    Capture,
    /// A pin holds the bytes.
    Hit(OwnedBytes),
    /// No pin holds them: the caller reads the shared stream.
    Miss,
}

/// Pins of the window merged on this thread, until dropped.
pub(super) struct WindowPinsGuard {
    previous: Option<WindowPins>,
}

impl WindowPinsGuard {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn install() -> Self {
        Self::install_with_capacity(0)
    }

    pub(super) fn install_with_capacity(capacity: usize) -> Self {
        let previous =
            WINDOW.with(|window| window.replace(Some(WindowPins::with_capacity(capacity))));
        Self { previous }
    }

    /// Runs `f` with the reads it makes pinned.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn capture<T>(&self, f: impl FnOnce() -> T) -> T {
        let (result, _) = self.capture_pinned(f);
        result
    }

    /// Runs `f` with the reads it makes pinned and returns the captured `OwnedBytes` buffers in
    /// the order they were pinned so the window merger can slice them directly without TLS or
    /// `Arc` overhead on every posting list.
    pub(super) fn capture_pinned<T>(&self, f: impl FnOnce() -> T) -> (T, Vec<OwnedBytes>) {
        WINDOW.with(|window| {
            if let Some(pins) = window.borrow_mut().as_mut() {
                pins.captured.clear();
                pins.capturing = true;
            }
        });
        // Cleared on unwind as well: a later read must not pin.
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                set_capturing(false);
            }
        }
        let _reset = Reset;
        let result = f();
        let captured = WINDOW.with(|window| {
            window
                .borrow_mut()
                .as_mut()
                .map(|pins| std::mem::take(&mut pins.captured))
                .unwrap_or_default()
        });
        (result, captured)
    }

    /// Adds hits served directly from the window's stack-held pinned buffers.
    pub(super) fn add_hits(&self, hits: u64) {
        WINDOW.with(|window| {
            if let Some(pins) = window.borrow_mut().as_mut() {
                pins.counts.hits += hits;
            }
        });
    }

    pub(super) fn counts(&self) -> WindowPinCounts {
        WINDOW.with(|window| {
            window
                .borrow()
                .as_ref()
                .map(|pins| pins.counts)
                .unwrap_or_default()
        })
    }
}

impl Drop for WindowPinsGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        WINDOW.with(|window| window.replace(previous));
    }
}

fn set_capturing(capturing: bool) {
    WINDOW.with(|window| {
        if let Some(pins) = window.borrow_mut().as_mut() {
            pins.capturing = capturing;
        }
    });
}

/// How the window merged on this thread serves a read of `range` of the file `handle`.
pub(super) fn read(handle: usize, range: &Range<usize>) -> PinnedRead {
    WINDOW.with(|window| {
        let mut window = window.borrow_mut();
        let Some(pins) = window.as_mut() else {
            return PinnedRead::Outside;
        };
        if pins.capturing {
            return PinnedRead::Capture;
        }
        let pinned = pins.pins.get(&handle).and_then(|entry| entry.find(range));
        match pinned {
            Some(bytes) => {
                pins.counts.hits += 1;
                PinnedRead::Hit(bytes)
            }
            None => {
                pins.counts.misses += 1;
                PinnedRead::Miss
            }
        }
    })
}

/// Pins `bytes`, read for `range` of the file `handle`, for the window merged on this thread.
pub(super) fn pin(handle: usize, range: Range<usize>, bytes: &OwnedBytes) {
    WINDOW.with(|window| {
        if let Some(pins) = window.borrow_mut().as_mut() {
            pins.counts.pins += 1;
            pins.counts.pinned_bytes += bytes.len() as u64;
            pins.captured.push(bytes.clone());
            pins.pins
                .entry(handle)
                .and_modify(|entry| entry.push(range.clone(), bytes.clone()))
                .or_insert_with(|| PinEntry::Single(range, bytes.clone()));
        }
    });
}

#[cfg(test)]
mod tests {
    use databend_common_base::runtime::Thread;

    use super::*;

    #[test]
    fn test_pins_serve_the_window_on_its_thread_only() {
        let bytes = OwnedBytes::new((0u8..100).collect::<Vec<_>>());
        assert!(matches!(read(1, &(10..20)), PinnedRead::Outside));
        {
            let guard = WindowPinsGuard::install();
            assert!(matches!(
                guard.capture(|| read(1, &(10..60))),
                PinnedRead::Capture
            ));
            pin(1, 10..60, &bytes.slice(10..60));
            match read(1, &(20..30)) {
                PinnedRead::Hit(hit) => assert_eq!(hit.as_slice(), &bytes.as_slice()[20..30]),
                _ => panic!("expected a hit"),
            }
            // Past the pin, and another file.
            assert!(matches!(read(1, &(50..70)), PinnedRead::Miss));
            assert!(matches!(read(2, &(20..30)), PinnedRead::Miss));
            // Another thread has no window.
            Thread::spawn(|| assert!(matches!(read(1, &(20..30)), PinnedRead::Outside)))
                .join()
                .unwrap();
            let counts = guard.counts();
            assert_eq!((counts.pins, counts.pinned_bytes), (1, 50));
            assert_eq!((counts.hits, counts.misses), (1, 2));
        }
        assert!(matches!(read(1, &(20..30)), PinnedRead::Outside));
    }
}
