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

//! Per-day timezone lookup cache.
//!
//! Ambiguous and missing local times always use the shared resolver.

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::RwLock;

use chrono::Datelike;
use chrono::NaiveDate;
use chrono::Weekday;
use chrono_tz::Tz;

use crate::LUT_MAX_YEAR;
use crate::LUT_MIN_YEAR;
use crate::MICROS_PER_SEC;
use crate::SECONDS_PER_DAY;
use crate::civil::DateTimeComponents;
use crate::civil::day_of_year;
use crate::civil::days_before_year;
use crate::civil::days_between;
use crate::civil::last_day_of_month;
use crate::civil::naive_from_parts;
use crate::local_datetime_at;
use crate::offset_seconds_at;
use crate::resolve::LocalTimeResolution;
use crate::resolve::resolve_local_datetime;

#[derive(Clone)]
struct DayEntry {
    // `Later` resolution keeps cached day boundaries monotonic at midnight.
    start_utc: i64,
    // Wall-clock arithmetic is anchored independently of `start_utc`.
    day_epoch_local: i64,
    year: i32,
    month: u8,
    day: u8,
    weekday: Weekday,
    days_in_month: u8,
    day_of_year: u16,
    offset_at_start: i32,
    midnight_is_unique: bool,
    transition_utc: Option<i64>,
    offset_change: i32,
    reliable: bool,
}

const PROBE_STEP_SECONDS: i64 = 8 * 3600;

impl DayEntry {
    fn new(date: NaiveDate, tz: &Tz) -> Self {
        let midnight = date.and_hms_opt(0, 0, 0).expect("midnight is always valid");

        // Midnight folds and gaps must bypass the unique-local-time fast path.
        let unique_midnight =
            resolve_local_datetime(tz, midnight, LocalTimeResolution::Reject, None);
        let midnight_is_unique = unique_midnight.is_some();

        let resolved = match unique_midnight {
            Some(resolved) => resolved,
            None => resolve_local_datetime(tz, midnight, LocalTimeResolution::Later, None)
                .expect("timezone lut: resolve local midnight"),
        };

        let start_utc = resolved.unix_seconds;
        let offset_at_start = resolved.offset_seconds;

        let year = date.year();
        let month = date.month() as u8;
        let day = date.day() as u8;
        let day_of_year = day_of_year(year, month, day);
        let day_epoch_local =
            (days_before_year(year) + day_of_year as i64 - 1 - days_before_year(1970))
                * SECONDS_PER_DAY;

        let (transition_utc, offset_change, reliable) =
            detect_transition(tz, start_utc, offset_at_start);

        Self {
            start_utc,
            day_epoch_local,
            year,
            month,
            day,
            weekday: date.weekday(),
            days_in_month: last_day_of_month(year, month),
            day_of_year,
            offset_at_start,
            midnight_is_unique,
            transition_utc,
            offset_change,
            reliable,
        }
    }

    fn contains(&self, seconds: i64, next: &DayEntry) -> bool {
        seconds >= self.start_utc && seconds < next.start_utc
    }

    fn offset_at(&self, seconds: i64) -> i32 {
        match self.transition_utc {
            Some(transition) if seconds >= transition => self.offset_at_start + self.offset_change,
            _ => self.offset_at_start,
        }
    }

    fn build_components(&self, seconds: i64, micros: u32) -> Option<DateTimeComponents> {
        if !self.reliable {
            return None;
        }

        let offset = self.offset_at(seconds);
        let local_elapsed = seconds + offset as i64 - self.day_epoch_local;
        if !(0..SECONDS_PER_DAY).contains(&local_elapsed) {
            return None;
        }

        Some(DateTimeComponents {
            year: self.year,
            month: self.month,
            day: self.day,
            hour: (local_elapsed / 3600) as u8,
            minute: ((local_elapsed % 3600) / 60) as u8,
            second: (local_elapsed % 60) as u8,
            micro: micros,
            weekday: self.weekday,
            days_in_month: self.days_in_month,
            day_of_year: self.day_of_year,
            offset_seconds: offset,
            unix_seconds: seconds,
        })
    }

    fn unique_instant(&self, local_seconds: i64) -> Option<i64> {
        if !self.reliable || self.transition_utc.is_some() || !self.midnight_is_unique {
            return None;
        }
        Some(self.day_epoch_local + local_seconds - self.offset_at_start as i64)
    }
}

fn detect_transition(tz: &Tz, start_utc: i64, offset_at_start: i32) -> (Option<i64>, i32, bool) {
    let end_utc = start_utc + SECONDS_PER_DAY;

    let mut changed_window = None;
    let mut previous_offset = offset_at_start;
    let mut probe = start_utc;

    while probe < end_utc {
        let next_probe = (probe + PROBE_STEP_SECONDS).min(end_utc);
        let next_offset =
            offset_seconds_at(tz, next_probe).expect("timezone offset is representable");

        if next_offset != previous_offset {
            if changed_window.is_some() {
                // More than one change in a single day: refuse to cache it.
                return (None, 0, false);
            }
            changed_window = Some((probe, next_probe, previous_offset, next_offset));
        }

        previous_offset = next_offset;
        probe = next_probe;
    }

    match changed_window {
        None => (None, 0, true),
        Some((low, high, before, after)) => {
            let boundary = find_transition(tz, low, high, before);
            (Some(boundary), after - before, true)
        }
    }
}

fn find_transition(tz: &Tz, start: i64, end: i64, offset_at_start: i32) -> i64 {
    let mut low = start;
    let mut high = end;

    while low < high {
        let mid = low + (high - low) / 2;
        if offset_seconds_at(tz, mid).expect("timezone offset is representable") == offset_at_start
        {
            low = mid + 1;
        } else {
            high = mid;
        }
    }

    low
}

/// An inclusive UTC microsecond interval `[start_micros, end_micros]` over
/// which a timezone has a constant UTC offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetSpan {
    /// Inclusive lower bound in UTC microseconds.
    pub start_micros: i64,
    /// Inclusive upper bound in UTC microseconds.
    pub end_micros: i64,
    /// Local time minus UTC, in seconds.
    pub offset_seconds: i32,
}

impl OffsetSpan {
    /// An empty span that contains no timestamp.
    pub const EMPTY: Self = Self {
        start_micros: 1,
        end_micros: 0,
        offset_seconds: 0,
    };

    /// Full `i64` span for UTC (`offset_seconds == 0` everywhere).
    pub const UTC: Self = Self {
        start_micros: i64::MIN,
        end_micros: i64::MAX,
        offset_seconds: 0,
    };

    #[inline(always)]
    pub const fn contains(self, micros: i64) -> bool {
        micros >= self.start_micros && micros <= self.end_micros
    }
}

// Scan continuously: per-day windows can miss transitions at midnight folds.
fn collect_transitions(tz: &Tz, start: i64, end: i64) -> (Vec<i64>, Vec<i32>) {
    let mut transitions = Vec::new();
    let mut probe = start;
    let mut offset = offset_seconds_at(tz, probe).expect("timezone offset is representable");
    let mut span_offsets = vec![offset];

    while probe < end {
        let next = (probe + PROBE_STEP_SECONDS).min(end);
        let next_offset = offset_seconds_at(tz, next).expect("timezone offset is representable");
        if next_offset != offset {
            let boundary = find_transition(tz, probe, next, offset);
            let boundary_offset =
                offset_seconds_at(tz, boundary).expect("timezone offset is representable");
            transitions.push(boundary);
            span_offsets.push(boundary_offset);
            // Advance to `boundary` so even closely-spaced transitions cannot be skipped.
            probe = boundary;
            offset = boundary_offset;
        } else {
            probe = next;
        }
    }
    (transitions, span_offsets)
}

struct TimeZoneLut {
    daynum_offset: i64,
    entries: Vec<DayEntry>,
    transitions: Vec<i64>,
    /// UTC offset active in each interval partitioned by `transitions`
    /// (`span_offsets.len() == transitions.len() + 1`).
    span_offsets: Vec<i32>,
}

impl TimeZoneLut {
    fn new(tz: &Tz) -> Self {
        // One extra day past the end acts as the upper sentinel for lookups.
        let total_days = days_between(LUT_MIN_YEAR, LUT_MAX_YEAR + 1) + 1;
        let mut entries = Vec::with_capacity(total_days);

        let mut date =
            NaiveDate::from_ymd_opt(LUT_MIN_YEAR, 1, 1).expect("lut start date is valid");
        for _ in 0..total_days {
            let entry = DayEntry::new(date, tz);
            entries.push(entry);
            date = date
                .succ_opt()
                .expect("lut date stays inside the chrono range");
        }

        let (transitions, span_offsets) = collect_transitions(
            tz,
            entries[0].start_utc,
            entries[entries.len() - 1].start_utc,
        );

        Self {
            daynum_offset: days_before_year(1970) - days_before_year(LUT_MIN_YEAR),
            entries,
            transitions,
            span_offsets,
        }
    }

    #[inline]
    fn offset_span_at(&self, seconds: i64) -> Option<OffsetSpan> {
        let (covered_start, covered_end) = self.covered_range();
        if seconds < covered_start || seconds >= covered_end {
            return None;
        }
        let idx = self.transitions.partition_point(|&t| t <= seconds);
        let start_sec = if idx == 0 {
            covered_start
        } else {
            self.transitions[idx - 1]
        };
        let end_sec = if idx < self.transitions.len() {
            self.transitions[idx].min(covered_end)
        } else {
            covered_end
        };
        Some(OffsetSpan {
            start_micros: start_sec * MICROS_PER_SEC,
            end_micros: end_sec * MICROS_PER_SEC - 1,
            offset_seconds: self.span_offsets[idx],
        })
    }

    fn covered_range(&self) -> (i64, i64) {
        (
            self.entries[0].start_utc,
            self.entries[self.entries.len() - 1].start_utc,
        )
    }

    fn has_transition_in(&self, start: i64, end: i64) -> bool {
        let index = self.transitions.partition_point(|at| *at <= start);
        matches!(self.transitions.get(index), Some(at) if *at <= end)
    }

    fn entry_for_local_date(&self, year: i32, month: u8, day: u8) -> Option<&DayEntry> {
        let index = day_index_for_date(year, month, day)?;
        // The sentinel entry is not a queryable day.
        if index + 1 >= self.entries.len() {
            return None;
        }
        Some(&self.entries[index])
    }

    fn lookup(&self, seconds: i64) -> Option<&DayEntry> {
        // Offsets shift a day by at most a few hours, so the guess is off by no
        // more than one entry.
        let guess = seconds.div_euclid(SECONDS_PER_DAY) + self.daynum_offset;
        if guess < 0 {
            return None;
        }

        let last_index = self.entries.len() - 1;
        let mut index = guess as usize;
        if index >= last_index {
            return None;
        }

        if seconds < self.entries[index].start_utc {
            if index == 0 {
                return None;
            }
            index -= 1;
        } else if !self.entries[index].contains(seconds, &self.entries[index + 1]) {
            index += 1;
            if index >= last_index {
                return None;
            }
        }

        let entry = &self.entries[index];
        debug_assert!(entry.contains(seconds, &self.entries[index + 1]));
        Some(entry)
    }
}

type LutCache = RwLock<Vec<(Tz, Arc<TimeZoneLut>)>>;

static TZ_LUTS: LazyLock<LutCache> = LazyLock::new(|| RwLock::new(Vec::new()));

fn get_or_init_lut(tz: &Tz) -> Arc<TimeZoneLut> {
    {
        let guard = TZ_LUTS.read().unwrap();
        if let Some((_, lut)) = guard.iter().find(|(key, _)| key == tz) {
            return lut.clone();
        }
    }

    let lut = Arc::new(TimeZoneLut::new(tz));

    let mut guard = TZ_LUTS.write().unwrap();
    // Another thread may have inserted the same timezone in the meantime.
    if let Some((_, existing)) = guard.iter().find(|(key, _)| key == tz) {
        return existing.clone();
    }
    guard.push((*tz, lut.clone()));
    lut
}

const THREAD_LUT_CACHE_CAP: usize = 16;

thread_local! {
    // Small per-thread LUT cache. Datetime functions resolve the LUT often, and
    // conversions such as `convert_timezone` alternate between source and target
    // zones (or multi-timezone columns). Going through TZ_LUTS each time takes
    // its lock and clones the Arc, two atomic writes to cache lines every thread
    // shares. Under parallel evaluation those writes serialize the threads:
    // `to_date(ts)` on 16 threads spent ~1.7us per row against ~46ns on one.
    static THREAD_LUTS: RefCell<Vec<(Tz, Arc<TimeZoneLut>)>> = const { RefCell::new(Vec::new()) };
}

fn ensure_cached(luts: &mut Vec<(Tz, Arc<TimeZoneLut>)>, tz: &Tz) {
    if let Some(pos) = luts.iter().position(|(key, _)| key == tz) {
        let last = luts.len() - 1;
        if pos != last {
            luts.swap(pos, last);
        }
        return;
    }
    let lut = get_or_init_lut(tz);
    if luts.len() >= THREAD_LUT_CACHE_CAP {
        luts.remove(0);
    }
    luts.push((*tz, lut));
}

/// Runs `f` with the LUT for `tz`, touching no state shared between threads
/// when this thread has recently used `tz`.
fn with_lut<R>(tz: &Tz, f: impl FnOnce(&TimeZoneLut) -> R) -> R {
    THREAD_LUTS.with(|cell| {
        {
            let luts = cell.borrow();
            if let Some((_, lut)) = luts.iter().rev().find(|(key, _)| key == tz) {
                return f(lut);
            }
        }
        {
            let mut luts = cell.borrow_mut();
            ensure_cached(&mut luts, tz);
        }
        let luts = cell.borrow();
        let (_, lut) = luts.iter().rev().find(|(key, _)| key == tz).unwrap();
        f(lut)
    })
}

/// Borrowed per-timezone handle for tight offset-lookup loops without per-row
/// thread-local borrows, locks, or reference-count updates.
pub struct OffsetLookup<'a> {
    tz: Tz,
    lut: Option<&'a TimeZoneLut>,
}

impl<'a> OffsetLookup<'a> {
    #[inline(always)]
    fn utc() -> Self {
        Self {
            tz: Tz::UTC,
            lut: None,
        }
    }

    #[inline(always)]
    fn with_lut(tz: Tz, lut: &'a TimeZoneLut) -> Self {
        Self { tz, lut: Some(lut) }
    }

    #[inline(always)]
    pub fn is_utc(&self) -> bool {
        self.tz == Tz::UTC
    }

    #[inline(always)]
    pub fn tz(&self) -> Tz {
        self.tz
    }

    /// Return the active [`OffsetSpan`] containing `micros`.
    #[inline(always)]
    pub fn span_at(&self, micros: i64) -> OffsetSpan {
        let Some(lut) = self.lut else {
            return OffsetSpan::UTC;
        };
        let seconds = micros.div_euclid(MICROS_PER_SEC);
        if let Some(span) = lut.offset_span_at(seconds) {
            return span;
        }
        offset_span_via_chrono(&self.tz, seconds)
    }

    /// Return the UTC offset in seconds active at `micros`.
    #[inline(always)]
    pub fn offset_at(&self, micros: i64) -> i32 {
        self.span_at(micros).offset_seconds
    }
}

#[cold]
#[inline(never)]
fn offset_span_via_chrono(tz: &Tz, seconds: i64) -> OffsetSpan {
    let offset_seconds =
        offset_seconds_at(tz, seconds).expect("timestamp is outside chrono's representable range");
    let start_micros = seconds.saturating_mul(MICROS_PER_SEC);
    let end_micros = start_micros.saturating_add(MICROS_PER_SEC - 1);
    OffsetSpan {
        start_micros,
        end_micros,
        offset_seconds,
    }
}

/// Return the active [`OffsetSpan`] for `tz` containing `micros`.
///
/// For `Tz::UTC`, returns [`OffsetSpan::UTC`] immediately without allocating a LUT.
/// For instants inside `[LUT_MIN_YEAR, LUT_MAX_YEAR]`, returns the full DST-constant
/// interval around `micros`; outside that range, falls back to `chrono-tz`.
#[inline]
pub fn offset_span_at(tz: &Tz, micros: i64) -> OffsetSpan {
    if *tz == Tz::UTC {
        return OffsetSpan::UTC;
    }
    let seconds = micros.div_euclid(MICROS_PER_SEC);
    if let Some(span) = with_lut(tz, |lut| lut.offset_span_at(seconds)) {
        return span;
    }
    offset_span_via_chrono(tz, seconds)
}

/// Run `f` with a borrowed [`OffsetLookup`] for `tz`.
pub fn with_offset_lookup<R>(tz: &Tz, f: impl FnOnce(&OffsetLookup<'_>) -> R) -> R {
    if *tz == Tz::UTC {
        return f(&OffsetLookup::utc());
    }
    with_lut(tz, |lut| f(&OffsetLookup::with_lut(*tz, lut)))
}

/// Run `f` with borrowed [`OffsetLookup`] handles for `tz1` and `tz2` simultaneously.
///
/// Neither timezone triggers a LUT allocation when it is `Tz::UTC`.
pub fn with_offset_lookup_pair<R>(
    tz1: &Tz,
    tz2: &Tz,
    f: impl FnOnce(&OffsetLookup<'_>, &OffsetLookup<'_>) -> R,
) -> R {
    if *tz1 == Tz::UTC && *tz2 == Tz::UTC {
        let utc = OffsetLookup::utc();
        return f(&utc, &utc);
    }
    THREAD_LUTS.with(|cell| {
        let needs_insert = {
            let luts = cell.borrow();
            (*tz1 != Tz::UTC && !luts.iter().any(|(k, _)| k == tz1))
                || (*tz2 != Tz::UTC && !luts.iter().any(|(k, _)| k == tz2))
        };
        if needs_insert {
            let mut luts = cell.borrow_mut();
            if *tz1 != Tz::UTC {
                ensure_cached(&mut luts, tz1);
            }
            if *tz2 != Tz::UTC && tz2 != tz1 {
                ensure_cached(&mut luts, tz2);
            }
        }
        let luts = cell.borrow();
        let lookup1 = if *tz1 == Tz::UTC {
            OffsetLookup::utc()
        } else {
            let (_, lut) = luts.iter().rev().find(|(k, _)| k == tz1).unwrap();
            OffsetLookup::with_lut(*tz1, lut)
        };
        let lookup2 = if *tz2 == Tz::UTC {
            OffsetLookup::utc()
        } else {
            let (_, lut) = luts.iter().rev().find(|(k, _)| k == tz2).unwrap();
            OffsetLookup::with_lut(*tz2, lut)
        };
        f(&lookup1, &lookup2)
    })
}

/// Local calendar components for an instant.
///
/// Uses the lookup table when the instant falls inside the cached year range and
/// `chrono-tz` otherwise; both paths return identical results.
///
/// Infallible for Databend's Date/Timestamp ranges. Callers must validate raw
/// values at SQL type boundaries; an invalid internal value fails explicitly
/// rather than being silently clamped to a different instant.
pub fn components_from_timestamp(micros: i64, tz: &Tz) -> DateTimeComponents {
    let seconds = micros.div_euclid(MICROS_PER_SEC);
    let subsec = micros.rem_euclid(MICROS_PER_SEC) as u32;

    if let Some(components) = with_lut(tz, |lut| {
        lut.lookup(seconds)
            .and_then(|entry| entry.build_components(seconds, subsec))
    }) {
        return components;
    }

    components_via_chrono(seconds, subsec, tz)
}

fn components_via_chrono(seconds: i64, subsec: u32, tz: &Tz) -> DateTimeComponents {
    let (local, offset) =
        local_datetime_at(tz, seconds).expect("timestamp is outside chrono's representable range");
    DateTimeComponents::from_naive(&local, offset, seconds, subsec)
}

/// UTC microseconds for a local calendar time.
///
/// Folds and gaps are delegated to [`resolve_local_datetime`], which applies
/// [`LocalTimeResolution::Compatible`]: folds take the earlier instant and gaps
/// move forward by the real width of the gap.
pub fn fast_utc_from_local(
    tz: &Tz,
    year: i32,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    micro: u32,
) -> Option<i64> {
    if hour >= 24 || minute >= 60 || second >= 60 || micro >= MICROS_PER_SEC as u32 {
        return None;
    }

    let local_seconds = (hour as i64) * 3600 + (minute as i64) * 60 + second as i64;

    let unix_seconds = with_lut(tz, |lut| {
        lut.entry_for_local_date(year, month, day)
            .and_then(|entry| entry.unique_instant(local_seconds))
    });

    let unix_seconds = match unix_seconds {
        Some(seconds) => seconds,
        None => {
            let local = naive_from_parts(year, month, day, hour, minute, second, micro)?;
            resolve_local_datetime(tz, local, LocalTimeResolution::Compatible, None)?.unix_seconds
        }
    };

    let total = (unix_seconds as i128) * (MICROS_PER_SEC as i128) + micro as i128;
    if total > i64::MAX as i128 || total < i64::MIN as i128 {
        return None;
    }
    Some(total as i64)
}

/// Whether the local wall clock runs monotonically across `[start_micros, end_micros]`.
///
/// True when no UTC offset transition happens inside the range, which lets
/// callers evaluate a monotonic function at the two end points only. UTC never
/// transitions; a range reaching outside the cached years is reported as
/// non-monotonic rather than guessed.
pub fn wall_clock_is_monotonic(tz: &Tz, start_micros: i64, end_micros: i64) -> bool {
    if *tz == Tz::UTC {
        return true;
    }

    if start_micros > end_micros {
        return false;
    }

    let start = start_micros.div_euclid(MICROS_PER_SEC);
    let end = end_micros.div_euclid(MICROS_PER_SEC);

    with_lut(tz, |lut| {
        let (covered_start, covered_end) = lut.covered_range();
        if start < covered_start || end > covered_end {
            return false;
        }
        !lut.has_transition_in(start, end)
    })
}

fn day_index_for_date(year: i32, month: u8, day: u8) -> Option<usize> {
    if !(LUT_MIN_YEAR..=LUT_MAX_YEAR).contains(&year) {
        return None;
    }
    if month == 0 || month > 12 {
        return None;
    }
    if day == 0 || day > last_day_of_month(year, month) {
        return None;
    }

    let ordinal = day_of_year(year, month, day) as i64;
    let offset = days_before_year(year) - days_before_year(LUT_MIN_YEAR);
    Some((offset + ordinal - 1) as usize)
}

#[cfg(test)]
mod tests {
    use chrono_tz::Tz;

    use super::*;

    fn fields(c: &DateTimeComponents) -> (i32, u8, u8, u8, u8, u8, u32, i32) {
        (
            c.year,
            c.month,
            c.day,
            c.hour,
            c.minute,
            c.second,
            c.micro,
            c.offset_seconds,
        )
    }

    // The per-thread LUT cache must follow the timezone of every call: a
    // thread alternating between zones, as one evaluating several sessions
    // does, gets each zone's local time, which chrono computes independently.
    #[test]
    fn test_components_follow_timezone_switches() {
        let zones = [
            Tz::UTC,
            Tz::Europe__Paris,
            Tz::Asia__Kathmandu,
            Tz::America__St_Johns,
        ];
        std::thread::scope(|s| {
            for t in 0..4usize {
                s.spawn(move || {
                    // 2024-03-31 00:00 UTC, a Paris DST change, in 17-minute steps.
                    let start = 1_711_843_200i64;
                    for i in 0..2000i64 {
                        let seconds = start + i * 1020;
                        let tz = &zones[(t + i as usize) % zones.len()];
                        let micros = seconds * MICROS_PER_SEC + 123_456;
                        let got = components_from_timestamp(micros, tz);
                        let want = components_via_chrono(seconds, 123_456, tz);
                        assert_eq!(fields(&got), fields(&want), "{tz} at {seconds}");
                    }
                });
            }
        });
    }

    #[test]
    fn test_offset_span_matches_chrono_across_transitions_and_edges() {
        let zones = [
            Tz::UTC,
            Tz::America__New_York,
            Tz::America__Los_Angeles,
            Tz::America__Santiago,
            Tz::America__Sao_Paulo,
            Tz::America__Argentina__Buenos_Aires,
            Tz::America__Mexico_City,
            Tz::America__Bogota,
            Tz::America__Lima,
            Tz::America__Montevideo,
            Tz::Asia__Shanghai,
            Tz::Asia__Kathmandu,
            Tz::Australia__Lord_Howe,
            Tz::Pacific__Apia,
            Tz::Europe__Paris,
            Tz::Europe__Dublin,
            Tz::Antarctica__Troll,
        ];

        for tz in zones {
            // Check UTC fast path
            if tz == Tz::UTC {
                let s = offset_span_at(&tz, 0);
                assert_eq!(s, OffsetSpan::UTC);
                assert!(s.contains(i64::MIN));
                assert!(s.contains(i64::MAX));
                continue;
            }

            // Check every transition boundary in the LUT at -1us, 0us, +1us
            with_lut(&tz, |lut| {
                let (covered_start, covered_end) = lut.covered_range();
                assert_eq!(lut.span_offsets.len(), lut.transitions.len() + 1);

                // Check around covered_start and covered_end
                for &boundary_sec in &[covered_start, covered_end] {
                    for delta_us in [-1_000_001i64, -1, 0, 1, 1_000_000] {
                        let ts = boundary_sec * MICROS_PER_SEC + delta_us;
                        let span = offset_span_at(&tz, ts);
                        assert!(span.contains(ts), "{tz} span does not contain {ts}");
                        let want = offset_seconds_at(&tz, ts.div_euclid(MICROS_PER_SEC)).unwrap();
                        assert_eq!(span.offset_seconds, want, "{tz} at {ts}");
                    }
                }

                // Check every single transition in 1900..=2099
                for &t_sec in &lut.transitions {
                    for delta_us in [-1_000_000i64, -1, 0, 1, 999_999, 1_000_000] {
                        let ts = t_sec * MICROS_PER_SEC + delta_us;
                        let span = offset_span_at(&tz, ts);
                        assert!(
                            span.contains(ts),
                            "{tz} transition {t_sec} delta {delta_us}"
                        );
                        let want = offset_seconds_at(&tz, ts.div_euclid(MICROS_PER_SEC)).unwrap();
                        assert_eq!(
                            span.offset_seconds, want,
                            "{tz} transition {t_sec} delta {delta_us}"
                        );
                        // Also check span endpoints themselves match chrono
                        let start_want =
                            offset_seconds_at(&tz, span.start_micros.div_euclid(MICROS_PER_SEC))
                                .unwrap();
                        let end_want =
                            offset_seconds_at(&tz, span.end_micros.div_euclid(MICROS_PER_SEC))
                                .unwrap();
                        assert_eq!(span.offset_seconds, start_want, "{tz} span start");
                        assert_eq!(span.offset_seconds, end_want, "{tz} span end");
                    }
                }
            });

            // Check outside LUT range (year 0001, 1850, 2150, 9999)
            let edge_secs = [
                -62_135_683_200i64, // 0000-12-31 00:00:00 UTC (TIMESTAMP_MIN)
                -3_786_825_600,     // 1850-01-01
                -1,                 // 1969-12-31 23:59:59
                0,                  // 1970-01-01 00:00:00
                5_680_281_600,      // 2150-01-01
                253_402_300_799,    // 9999-12-31 23:59:59 (TIMESTAMP_MAX)
            ];
            for sec in edge_secs {
                for sub_us in [0i64, 500_000, 999_999] {
                    let ts = sec * MICROS_PER_SEC + sub_us;
                    let span = offset_span_at(&tz, ts);
                    assert!(span.contains(ts));
                    let want = offset_seconds_at(&tz, sec).unwrap();
                    assert_eq!(
                        span.offset_seconds, want,
                        "{tz} edge sec={sec} sub={sub_us}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_with_offset_lookup_pair_eviction_safety() {
        // Insert > THREAD_LUT_CACHE_CAP timezones and verify pair lookup never panics
        // even when tz1 is at index 0 and tz2 triggers eviction.
        let zones = [
            Tz::America__New_York,
            Tz::America__Los_Angeles,
            Tz::America__Chicago,
            Tz::America__Denver,
            Tz::America__Phoenix,
            Tz::America__Anchorage,
            Tz::Pacific__Honolulu,
            Tz::America__Sao_Paulo,
            Tz::America__Argentina__Buenos_Aires,
            Tz::America__Santiago,
            Tz::America__Mexico_City,
            Tz::America__Bogota,
            Tz::America__Lima,
            Tz::America__Montevideo,
            Tz::America__Caracas,
            Tz::Europe__London,
            Tz::Europe__Paris,
            Tz::Europe__Berlin,
            Tz::Asia__Tokyo,
            Tz::Asia__Shanghai,
        ];
        let ts = 1_711_843_200i64 * MICROS_PER_SEC;
        // Fill first 16 zones
        for tz in &zones[..16] {
            let _ = offset_span_at(tz, ts);
        }
        // Now zones[0] is at slot 0; pair it with zones[16..20] which are not cached yet!
        for tz2 in &zones[16..] {
            with_offset_lookup_pair(&zones[0], tz2, |l1, l2| {
                assert_eq!(
                    l1.offset_at(ts),
                    offset_seconds_at(&zones[0], ts / MICROS_PER_SEC).unwrap()
                );
                assert_eq!(
                    l2.offset_at(ts),
                    offset_seconds_at(tz2, ts / MICROS_PER_SEC).unwrap()
                );
            });
        }
    }
}
