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
use std::ops::Range;

use tantivy::directory::OwnedBytes;

thread_local! {
    static WINDOW: RefCell<Option<WindowPins>> = const { RefCell::new(None) };
}

#[derive(Default)]
struct WindowPins {
    /// Reads are being pinned rather than served.
    capturing: bool,
    /// Pinned ranges by file handle.
    pins: HashMap<usize, Vec<(Range<usize>, OwnedBytes)>>,
    counts: WindowPinCounts,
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
    pub(super) fn install() -> Self {
        let previous = WINDOW.with(|window| window.replace(Some(WindowPins::default())));
        Self { previous }
    }

    /// Runs `f` with the reads it makes pinned.
    pub(super) fn capture<T>(&self, f: impl FnOnce() -> T) -> T {
        set_capturing(true);
        // Cleared on unwind as well: a later read must not pin.
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                set_capturing(false);
            }
        }
        let _reset = Reset;
        f()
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
        let pinned = pins.pins.get(&handle).and_then(|pins| {
            pins.iter().find_map(|(pinned, bytes)| {
                (pinned.start <= range.start && range.end <= pinned.end)
                    .then(|| bytes.slice(range.start - pinned.start..range.end - pinned.start))
            })
        });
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
            pins.pins
                .entry(handle)
                .or_default()
                .push((range, bytes.clone()));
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
