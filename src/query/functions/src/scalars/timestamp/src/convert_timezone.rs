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

//! Fast vectorized kernel for `convert_timezone(target_timezone, src_timestamp)`.
//!
//! `convert_timezone` shifts a timestamp instant by `(target_offset - source_offset)`
//! so that the target wall clock is reinterpreted in the session timezone.
//!
//! Optimization layers:
//! - Scalar `target_timezone`: parse `Tz` once per block (not per row). When all
//!   active timestamps fall inside one DST-constant span for both source and target
//!   timezones, compute a single `delta_micros` and shift the entire column with a
//!   branchless auto-vectorized integer add (zero-copy when `delta_micros == 0`).
//!   Blocks that cross DST transitions fall back to a single-pass `SafeDeltaSpan`
//!   loop using borrowed LUT handles with zero thread-local borrows or lock traffic.
//! - Column `target_timezone`: keep a 1-slot register cache for runs of identical
//!   timezone names plus a 64-slot L1 stack cache (`&[u8] -> (Tz, SafeDeltaSpan)`)
//!   that avoids repeated `Tz` parsing and offset lookups across multi-timezone
//!   columns (e.g. `CASE region WHEN ... END`).
//! - `source_tz == Tz::UTC`: skips source offset resolution completely (`OffsetSpan::UTC`).

use chrono_tz::Tz;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::buffer::Buffer;
use databend_common_expression::EvalContext;
use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::PartialEvalPolicy;
use databend_common_expression::Value;
use databend_common_expression::runs_row;
use databend_common_expression::types::StringType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::string::StringColumn;
use databend_common_expression::types::timestamp::MICROS_PER_SEC;
use databend_common_expression::types::timestamp::TIMESTAMP_MAX;
use databend_common_expression::types::timestamp::TIMESTAMP_MIN;
use databend_common_timezone::OffsetSpan;
use databend_common_timezone::offset_span_at;
use databend_common_timezone::with_offset_lookup_pair;

const OUT_OF_RANGE_ERR: &str = "Invalid date: converted timestamp is out of range";
const CACHE_SLOTS: usize = 64;
const CACHE_MASK: usize = CACHE_SLOTS - 1;
const MAX_PROBE: usize = 4;

/// Inclusive UTC microsecond interval `[start_micros, end_micros]` over which
/// `target_offset - source_offset == delta_micros` AND `ts + delta_micros` is
/// guaranteed to stay inside `[TIMESTAMP_MIN, TIMESTAMP_MAX]` without overflow.
#[derive(Clone, Copy)]
struct SafeDeltaSpan {
    start_micros: i64,
    end_micros: i64,
    delta_micros: i64,
}

impl SafeDeltaSpan {
    const EMPTY: Self = Self {
        start_micros: 1,
        end_micros: 0,
        delta_micros: 0,
    };

    #[inline(always)]
    fn from_spans(src: OffsetSpan, tgt: OffsetSpan) -> Self {
        let delta_sec = i64::from(tgt.offset_seconds) - i64::from(src.offset_seconds);
        let Some(delta_micros) = delta_sec.checked_mul(MICROS_PER_SEC) else {
            return Self::EMPTY;
        };
        let Some(min_safe_ts) = TIMESTAMP_MIN.checked_sub(delta_micros) else {
            return Self::EMPTY;
        };
        let Some(max_safe_ts) = TIMESTAMP_MAX.checked_sub(delta_micros) else {
            return Self::EMPTY;
        };
        let start = src.start_micros.max(tgt.start_micros).max(min_safe_ts);
        let end = src.end_micros.min(tgt.end_micros).min(max_safe_ts);
        if start > end {
            Self::EMPTY
        } else {
            Self {
                start_micros: start,
                end_micros: end,
                delta_micros,
            }
        }
    }

    #[inline(always)]
    const fn contains(self, ts: i64) -> bool {
        ts >= self.start_micros && ts <= self.end_micros
    }
}

#[derive(Clone, Copy)]
struct TzCacheSlot<'a> {
    name: &'a [u8],
    span: SafeDeltaSpan,
    tz: Option<Tz>,
}

impl TzCacheSlot<'_> {
    const EMPTY: Self = Self {
        name: &[],
        span: SafeDeltaSpan::EMPTY,
        tz: None,
    };
}

#[derive(Clone, Copy)]
struct ScalarTsCacheSlot<'a> {
    name: &'a [u8],
    result: Option<i64>,
    occupied: bool,
}

impl ScalarTsCacheSlot<'_> {
    const EMPTY: Self = Self {
        name: &[],
        result: None,
        occupied: false,
    };
}

#[inline(always)]
fn checked_shift_timestamp(ts: i64, src_offset: i32, tgt_offset: i32) -> Option<i64> {
    let delta_sec = i64::from(tgt_offset) - i64::from(src_offset);
    delta_sec
        .checked_mul(MICROS_PER_SEC)
        .and_then(|offset| ts.checked_add(offset))
        .filter(|result| (TIMESTAMP_MIN..=TIMESTAMP_MAX).contains(result))
}

#[cold]
#[inline(never)]
fn parse_tz_error(err: chrono_tz::ParseError) -> String {
    format!("cannot parse target `timezone`. {}", err)
}

#[inline(always)]
fn fast_bytes_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && (a.as_ptr() == b.as_ptr() || a == b)
}

/// Fast hash for IANA timezone names.
///
/// Timezone names frequently share leading prefixes (`America/`, `Europe/`,
/// `Asia/`), so mixing the final 4 bytes with the string length separates
/// distinct zones with near-zero collisions in a 64-slot table.
#[inline(always)]
fn fast_tz_hash(bytes: &[u8]) -> usize {
    let len = bytes.len();
    let tail = if len >= 4 {
        u32::from_ne_bytes([
            bytes[len - 4],
            bytes[len - 3],
            bytes[len - 2],
            bytes[len - 1],
        ])
    } else if len > 0 {
        (bytes[0] as u32) | ((bytes[len - 1] as u32) << 8)
    } else {
        0
    };
    let h = (tail.wrapping_mul(0x9E37_79B9) ^ (len as u32).wrapping_mul(0x85EB_CA6B)) as usize;
    h ^ (h >> 16)
}

pub(crate) fn register_convert_timezone(registry: &mut FunctionRegistry) {
    // 2 arguments function [target_timezone, src_timestamp]
    registry.register_passthrough_nullable_2_arg::<StringType, TimestampType, TimestampType, _, _>(
        "convert_timezone",
        |_, _, _| FunctionDomain::MayThrow,
        eval_convert_timezone,
    );
}

fn eval_convert_timezone(
    target_tz: Value<StringType>,
    src_timestamp: Value<TimestampType>,
    ctx: &mut EvalContext,
) -> Value<TimestampType> {
    let active_rows = PartialEvalPolicy::SkipInactiveRows.active_rows(ctx);

    match (target_tz, src_timestamp) {
        (Value::Scalar(tz_str), Value::Scalar(ts)) => {
            eval_scalar_tz_scalar_ts(&tz_str, ts, active_rows.as_ref(), ctx)
        }
        (Value::Scalar(tz_str), Value::Column(ts_col)) => {
            eval_scalar_tz_column_ts(&tz_str, ts_col, active_rows.as_ref(), ctx)
        }
        (Value::Column(tz_col), Value::Column(ts_col)) => {
            eval_column_tz_column_ts(&tz_col, &ts_col, active_rows.as_ref(), ctx)
        }
        (Value::Column(tz_col), Value::Scalar(ts)) => {
            eval_column_tz_scalar_ts(&tz_col, ts, active_rows.as_ref(), ctx)
        }
    }
}

fn eval_scalar_tz_scalar_ts(
    tz_str: &str,
    ts: i64,
    active_rows: Option<&Bitmap>,
    ctx: &mut EvalContext,
) -> Value<TimestampType> {
    if !runs_row(active_rows, true, 0) {
        return Value::Scalar(0);
    }
    let t_tz = match tz_str.parse::<Tz>() {
        Ok(tz) => tz,
        Err(e) => {
            ctx.set_all_error(parse_tz_error(e));
            return Value::Scalar(0);
        }
    };
    let source_tz = &ctx.func_ctx.tz;
    let src_offset = if *source_tz == Tz::UTC {
        0
    } else {
        offset_span_at(source_tz, ts).offset_seconds
    };
    let tgt_offset = if t_tz == Tz::UTC {
        0
    } else {
        offset_span_at(&t_tz, ts).offset_seconds
    };
    match checked_shift_timestamp(ts, src_offset, tgt_offset) {
        Some(res) => Value::Scalar(res),
        None => {
            ctx.set_all_error(OUT_OF_RANGE_ERR);
            Value::Scalar(0)
        }
    }
}

fn eval_scalar_tz_column_ts(
    tz_str: &str,
    ts_col: Buffer<i64>,
    active_rows: Option<&Bitmap>,
    ctx: &mut EvalContext,
) -> Value<TimestampType> {
    let len = ts_col.len();
    if len == 0 {
        return Value::Column(Buffer::new());
    }
    if let Some(rows) = active_rows
        && rows.null_count() == rows.len()
    {
        return Value::Column(vec![0i64; len].into());
    }

    let t_tz = match tz_str.parse::<Tz>() {
        Ok(tz) => tz,
        Err(e) => {
            let err = parse_tz_error(e);
            match active_rows {
                None => {
                    for idx in 0..len {
                        ctx.set_error(idx, &err);
                    }
                }
                Some(rows) => {
                    for (idx, active) in rows.iter().enumerate() {
                        if active {
                            ctx.set_error(idx, &err);
                        }
                    }
                }
            }
            return Value::Column(vec![0i64; len].into());
        }
    };

    // Scan min/max of active timestamps; auto-vectorizes when all rows are active.
    let (mut min, mut max) = (i64::MAX, i64::MIN);
    match active_rows {
        None => {
            for &ts in ts_col.iter() {
                min = min.min(ts);
                max = max.max(ts);
            }
        }
        Some(rows) => {
            for (&ts, active) in ts_col.iter().zip(rows.iter()) {
                if active {
                    min = min.min(ts);
                    max = max.max(ts);
                }
            }
        }
    }
    if min > max {
        return Value::Column(vec![0i64; len].into());
    }

    let source_tz = ctx.func_ctx.tz;
    with_offset_lookup_pair(&source_tz, &t_tz, |src_lookup, tgt_lookup| {
        let initial_span =
            SafeDeltaSpan::from_spans(src_lookup.span_at(min), tgt_lookup.span_at(min));

        // Fast path: every active timestamp sits inside one DST-constant safe span.
        if initial_span.contains(min) && initial_span.contains(max) {
            if initial_span.delta_micros == 0 && active_rows.is_none() {
                return Value::Column(ts_col);
            }
            let delta = initial_span.delta_micros;
            let out: Buffer<i64> = ts_col.iter().map(|&ts| ts.wrapping_add(delta)).collect();
            return Value::Column(out);
        }

        // General path: block crosses DST transitions or touches TIMESTAMP_MIN/MAX bounds.
        let mut out = Vec::with_capacity(len);
        let mut span = initial_span;

        match active_rows {
            None => {
                for (idx, &ts) in ts_col.iter().enumerate() {
                    if span.contains(ts) {
                        out.push(ts.wrapping_add(span.delta_micros));
                    } else {
                        let src_span = src_lookup.span_at(ts);
                        let tgt_span = tgt_lookup.span_at(ts);
                        let next_span = SafeDeltaSpan::from_spans(src_span, tgt_span);
                        if next_span.contains(ts) {
                            span = next_span;
                            out.push(ts.wrapping_add(span.delta_micros));
                        } else if let Some(res) = checked_shift_timestamp(
                            ts,
                            src_span.offset_seconds,
                            tgt_span.offset_seconds,
                        ) {
                            out.push(res);
                        } else {
                            out.push(0);
                            ctx.set_error(idx, OUT_OF_RANGE_ERR);
                        }
                    }
                }
            }
            Some(rows) => {
                for (idx, (&ts, active)) in ts_col.iter().zip(rows.iter()).enumerate() {
                    if !active {
                        out.push(0);
                        continue;
                    }
                    if span.contains(ts) {
                        out.push(ts.wrapping_add(span.delta_micros));
                    } else {
                        let src_span = src_lookup.span_at(ts);
                        let tgt_span = tgt_lookup.span_at(ts);
                        let next_span = SafeDeltaSpan::from_spans(src_span, tgt_span);
                        if next_span.contains(ts) {
                            span = next_span;
                            out.push(ts.wrapping_add(span.delta_micros));
                        } else if let Some(res) = checked_shift_timestamp(
                            ts,
                            src_span.offset_seconds,
                            tgt_span.offset_seconds,
                        ) {
                            out.push(res);
                        } else {
                            out.push(0);
                            ctx.set_error(idx, OUT_OF_RANGE_ERR);
                        }
                    }
                }
            }
        }
        Value::Column(out.into())
    })
}

fn eval_column_tz_column_ts(
    tz_col: &StringColumn,
    ts_col: &Buffer<i64>,
    active_rows: Option<&Bitmap>,
    ctx: &mut EvalContext,
) -> Value<TimestampType> {
    let len = ts_col.len();
    if len == 0 {
        return Value::Column(Buffer::new());
    }
    if let Some(rows) = active_rows
        && rows.null_count() == rows.len()
    {
        return Value::Column(vec![0i64; len].into());
    }

    let source_tz = ctx.func_ctx.tz;
    let mut src_span = if source_tz == Tz::UTC {
        OffsetSpan::UTC
    } else {
        OffsetSpan::EMPTY
    };

    let mut cache = [TzCacheSlot::EMPTY; CACHE_SLOTS];
    let mut last_name: &[u8] = &[];
    let mut last_span = SafeDeltaSpan::EMPTY;
    let mut out = Vec::with_capacity(len);

    match active_rows {
        None => {
            for (idx, (tz_str, &ts)) in tz_col.iter().zip(ts_col.iter()).enumerate() {
                let bytes = tz_str.as_bytes();
                if fast_bytes_eq(bytes, last_name) && last_span.contains(ts) {
                    out.push(ts.wrapping_add(last_span.delta_micros));
                    continue;
                }
                let slot = fast_tz_hash(bytes) & CACHE_MASK;
                let entry = cache[slot];
                if entry.tz.is_some() && fast_bytes_eq(bytes, entry.name) && entry.span.contains(ts)
                {
                    last_name = entry.name;
                    last_span = entry.span;
                    out.push(ts.wrapping_add(entry.span.delta_micros));
                    continue;
                }
                eval_column_tz_column_ts_slow(
                    tz_str,
                    ts,
                    idx,
                    slot,
                    &source_tz,
                    &mut src_span,
                    &mut cache,
                    &mut last_name,
                    &mut last_span,
                    &mut out,
                    ctx,
                );
            }
        }
        Some(rows) => {
            for (idx, ((tz_str, &ts), active)) in tz_col
                .iter()
                .zip(ts_col.iter())
                .zip(rows.iter())
                .enumerate()
            {
                if !active {
                    out.push(0);
                    continue;
                }
                let bytes = tz_str.as_bytes();
                if fast_bytes_eq(bytes, last_name) && last_span.contains(ts) {
                    out.push(ts.wrapping_add(last_span.delta_micros));
                    continue;
                }
                let slot = fast_tz_hash(bytes) & CACHE_MASK;
                let entry = cache[slot];
                if entry.tz.is_some() && fast_bytes_eq(bytes, entry.name) && entry.span.contains(ts)
                {
                    last_name = entry.name;
                    last_span = entry.span;
                    out.push(ts.wrapping_add(entry.span.delta_micros));
                    continue;
                }
                eval_column_tz_column_ts_slow(
                    tz_str,
                    ts,
                    idx,
                    slot,
                    &source_tz,
                    &mut src_span,
                    &mut cache,
                    &mut last_name,
                    &mut last_span,
                    &mut out,
                    ctx,
                );
            }
        }
    }

    Value::Column(out.into())
}

#[allow(clippy::too_many_arguments)]
#[cold]
#[inline(never)]
fn eval_column_tz_column_ts_slow<'a>(
    tz_str: &'a str,
    ts: i64,
    idx: usize,
    base_slot: usize,
    source_tz: &Tz,
    src_span: &mut OffsetSpan,
    cache: &mut [TzCacheSlot<'a>; CACHE_SLOTS],
    last_name: &mut &'a [u8],
    last_span: &mut SafeDeltaSpan,
    out: &mut Vec<i64>,
    ctx: &mut EvalContext,
) {
    let bytes = tz_str.as_bytes();
    let mut hit_slot = None;
    let mut empty_slot = None;

    for probe in 0..MAX_PROBE {
        let s = (base_slot + probe) & CACHE_MASK;
        let entry = cache[s];
        if entry.tz.is_some() {
            if fast_bytes_eq(bytes, entry.name) {
                hit_slot = Some(s);
                break;
            }
        } else if empty_slot.is_none() {
            empty_slot = Some(s);
        }
    }

    if let Some(s) = hit_slot {
        let entry = cache[s];
        if entry.span.contains(ts) {
            *last_name = entry.name;
            *last_span = entry.span;
            out.push(ts.wrapping_add(entry.span.delta_micros));
            return;
        }
        let t_tz = entry.tz.unwrap();
        if !src_span.contains(ts) {
            *src_span = offset_span_at(source_tz, ts);
        }
        let tgt_span = offset_span_at(&t_tz, ts);
        let next_span = SafeDeltaSpan::from_spans(*src_span, tgt_span);
        if next_span.contains(ts) {
            cache[s].span = next_span;
            *last_name = entry.name;
            *last_span = next_span;
            out.push(ts.wrapping_add(next_span.delta_micros));
        } else if let Some(res) =
            checked_shift_timestamp(ts, src_span.offset_seconds, tgt_span.offset_seconds)
        {
            out.push(res);
        } else {
            out.push(0);
            ctx.set_error(idx, OUT_OF_RANGE_ERR);
        }
        return;
    }

    let t_tz = match tz_str.parse::<Tz>() {
        Ok(tz) => tz,
        Err(e) => {
            out.push(0);
            ctx.set_error(idx, parse_tz_error(e));
            return;
        }
    };

    if !src_span.contains(ts) {
        *src_span = offset_span_at(source_tz, ts);
    }
    let tgt_span = offset_span_at(&t_tz, ts);
    let next_span = SafeDeltaSpan::from_spans(*src_span, tgt_span);
    let write_slot = empty_slot.unwrap_or(base_slot);
    cache[write_slot] = TzCacheSlot {
        name: bytes,
        span: next_span,
        tz: Some(t_tz),
    };

    if next_span.contains(ts) {
        *last_name = bytes;
        *last_span = next_span;
        out.push(ts.wrapping_add(next_span.delta_micros));
    } else if let Some(res) =
        checked_shift_timestamp(ts, src_span.offset_seconds, tgt_span.offset_seconds)
    {
        out.push(res);
    } else {
        out.push(0);
        ctx.set_error(idx, OUT_OF_RANGE_ERR);
    }
}

fn eval_column_tz_scalar_ts(
    tz_col: &StringColumn,
    ts: i64,
    active_rows: Option<&Bitmap>,
    ctx: &mut EvalContext,
) -> Value<TimestampType> {
    let len = tz_col.len();
    if len == 0 {
        return Value::Column(Buffer::new());
    }
    if let Some(rows) = active_rows
        && rows.null_count() == rows.len()
    {
        return Value::Column(vec![0i64; len].into());
    }

    let source_tz = ctx.func_ctx.tz;
    let src_offset = if source_tz == Tz::UTC {
        0
    } else {
        offset_span_at(&source_tz, ts).offset_seconds
    };

    let mut cache = [ScalarTsCacheSlot::EMPTY; CACHE_SLOTS];
    let mut last_name: &[u8] = &[];
    let mut last_res: i64 = 0;
    let mut last_valid = false;
    let mut out = Vec::with_capacity(len);

    for (idx, tz_str) in tz_col.iter().enumerate() {
        if let Some(rows) = active_rows
            && !rows.get_bit(idx)
        {
            out.push(0);
            continue;
        }
        let bytes = tz_str.as_bytes();
        if last_valid && fast_bytes_eq(bytes, last_name) {
            out.push(last_res);
            continue;
        }
        let base_slot = fast_tz_hash(bytes) & CACHE_MASK;
        let entry = cache[base_slot];
        if entry.occupied && fast_bytes_eq(bytes, entry.name) {
            match entry.result {
                Some(res) => {
                    last_name = entry.name;
                    last_res = res;
                    last_valid = true;
                    out.push(res);
                }
                None => {
                    out.push(0);
                    ctx.set_error(idx, OUT_OF_RANGE_ERR);
                }
            }
            continue;
        }

        let mut hit = None;
        let mut empty_slot = None;
        for probe in 0..MAX_PROBE {
            let s = (base_slot + probe) & CACHE_MASK;
            let e = cache[s];
            if e.occupied {
                if fast_bytes_eq(bytes, e.name) {
                    hit = Some(s);
                    break;
                }
            } else if empty_slot.is_none() {
                empty_slot = Some(s);
            }
        }

        let result = if let Some(s) = hit {
            cache[s].result
        } else {
            let t_tz = match tz_str.parse::<Tz>() {
                Ok(tz) => tz,
                Err(e) => {
                    out.push(0);
                    ctx.set_error(idx, parse_tz_error(e));
                    continue;
                }
            };
            let tgt_offset = if t_tz == Tz::UTC {
                0
            } else {
                offset_span_at(&t_tz, ts).offset_seconds
            };
            let res = checked_shift_timestamp(ts, src_offset, tgt_offset);
            let write_slot = empty_slot.unwrap_or(base_slot);
            cache[write_slot] = ScalarTsCacheSlot {
                name: bytes,
                result: res,
                occupied: true,
            };
            res
        };

        match result {
            Some(res) => {
                last_name = bytes;
                last_res = res;
                last_valid = true;
                out.push(res);
            }
            None => {
                out.push(0);
                ctx.set_error(idx, OUT_OF_RANGE_ERR);
            }
        }
    }

    Value::Column(out.into())
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use chrono::NaiveDate;
    use chrono::TimeZone;
    use databend_common_column::bitmap::MutableBitmap;
    use databend_common_expression::EvalErrors;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::try_vectorize_with_builder_2_arg_with_policy;
    use databend_common_expression::types::string::StringColumnBuilder;
    use databend_common_timezone::components_from_timestamp;

    use super::*;

    /// Exact legacy per-row implementation used as a ground-truth oracle.
    fn eval_legacy(
        target_tz: Value<StringType>,
        src_timestamp: Value<TimestampType>,
        ctx: &mut EvalContext,
    ) -> Value<TimestampType> {
        try_vectorize_with_builder_2_arg_with_policy::<StringType, TimestampType, TimestampType, _>(
            PartialEvalPolicy::SkipInactiveRows,
            |target_tz, src_timestamp, output, ctx| {
                let source_tz = &ctx.func_ctx.tz;
                let t_tz = match target_tz.parse::<Tz>() {
                    Ok(tz) => tz,
                    Err(e) => {
                        output.push(0);
                        return Err(format!("cannot parse target `timezone`. {}", e));
                    }
                };

                let source_components = components_from_timestamp(src_timestamp, source_tz);
                let target_components = components_from_timestamp(src_timestamp, &t_tz);
                let src_dst_from_utc = source_components.offset_seconds;
                let target_dst_from_utc = target_components.offset_seconds;

                let instant_micros = src_timestamp;
                let offset_as_micros_sec = (target_dst_from_utc - src_dst_from_utc) as i64;
                let result = offset_as_micros_sec
                    .checked_mul(MICROS_PER_SEC)
                    .and_then(|offset| instant_micros.checked_add(offset))
                    .filter(|result| (TIMESTAMP_MIN..=TIMESTAMP_MAX).contains(result));
                match result {
                    Some(result) => output.push(result),
                    None => {
                        output.push(0);
                        return Err("Invalid date: converted timestamp is out of range".to_string());
                    }
                }
                Ok(())
            },
        )(target_tz, src_timestamp, ctx)
    }

    fn utc_micros(y: i32, m: u32, d: u32, h: u32, min: u32, s: u32, us: i64) -> i64 {
        let dt = NaiveDate::from_ymd_opt(y, m, d)
            .unwrap()
            .and_hms_opt(h, min, s)
            .unwrap();
        chrono::Utc.from_utc_datetime(&dt).timestamp() * MICROS_PER_SEC + us
    }

    fn build_string_col(items: &[&str]) -> StringColumn {
        let mut builder = StringColumnBuilder::with_capacity(items.len());
        for &s in items {
            builder.put_and_commit(s);
        }
        builder.build()
    }

    fn make_ctx<'a>(
        func_ctx: &'a FunctionContext,
        generics: &'a [databend_common_expression::types::DataType],
        num_rows: usize,
        validity: Option<Bitmap>,
    ) -> EvalContext<'a> {
        EvalContext {
            generics,
            num_rows,
            func_ctx,
            validity,
            errors: None,
            suppress_error: false,
            strict_eval: true,
        }
    }

    fn assert_equiv(
        tz_val: Value<StringType>,
        ts_val: Value<TimestampType>,
        source_tz: Tz,
        num_rows: usize,
        validity: Option<Bitmap>,
    ) {
        let func_ctx = FunctionContext {
            tz: source_tz,
            ..Default::default()
        };
        let generics = [];
        let mut ctx_old = make_ctx(&func_ctx, &generics, num_rows, validity.clone());
        let mut ctx_new = make_ctx(&func_ctx, &generics, num_rows, validity.clone());

        let old_out = eval_legacy(tz_val.clone(), ts_val.clone(), &mut ctx_old);
        let new_out = eval_convert_timezone(tz_val, ts_val, &mut ctx_new);

        assert_eq!(
            ctx_new.errors, ctx_old.errors,
            "errors mismatch for source_tz={source_tz}"
        );

        match (old_out, new_out) {
            (Value::Scalar(a), Value::Scalar(b)) => {
                if ctx_old.errors.is_none() {
                    assert_eq!(b, a, "scalar value mismatch");
                }
            }
            (Value::Column(a), Value::Column(b)) => {
                assert_eq!(b.len(), a.len());
                for i in 0..a.len() {
                    let active = validity.as_ref().is_none_or(|v| v.get_bit(i));
                    let failed = ctx_old.errors.as_ref().is_some_and(|e| e.is_failed(i));
                    if active && !failed {
                        assert_eq!(b[i], a[i], "row {i} mismatch for source_tz={source_tz}");
                    }
                }
            }
            _ => panic!("value shape mismatch"),
        }
    }

    #[test]
    fn test_equivalence_dst_transitions_and_edge_cases() {
        let test_zones = [
            "UTC",
            "America/New_York",
            "America/Los_Angeles",
            "America/Santiago",
            "America/Sao_Paulo",
            "America/Argentina/Buenos_Aires",
            "America/Mexico_City",
            "America/Bogota",
            "America/Lima",
            "America/Montevideo",
            "Asia/Shanghai",
            "Asia/Kathmandu",
            "Australia/Lord_Howe",
            "Europe/Paris",
        ];

        let mut timestamps = vec![
            // Near SQL bounds
            TIMESTAMP_MIN,
            TIMESTAMP_MIN + 24 * 3600 * MICROS_PER_SEC,
            TIMESTAMP_MAX - 24 * 3600 * MICROS_PER_SEC,
            TIMESTAMP_MAX,
            // Pre-1900 & post-2099
            utc_micros(1850, 6, 15, 12, 0, 0, 123_456),
            utc_micros(1899, 12, 31, 23, 59, 59, 999_999),
            utc_micros(1900, 1, 1, 0, 0, 0, 0),
            utc_micros(2099, 12, 31, 23, 59, 59, 999_999),
            utc_micros(2100, 1, 1, 0, 0, 0, 0),
            utc_micros(2500, 7, 4, 0, 0, 0, 0),
            // Pre-1970 / epoch / leap days
            utc_micros(1941, 3, 14, 15, 59, 59, 999_999),
            utc_micros(1941, 3, 14, 16, 0, 0, 0),
            utc_micros(1969, 12, 31, 23, 59, 59, 999_999),
            0,
            1,
            utc_micros(2000, 2, 29, 12, 0, 0, 0),
            utc_micros(2024, 2, 29, 23, 59, 59, 999_999),
        ];

        // Exact microsecond boundaries around key DST transitions:
        let dst_instants = [
            // America/New_York 2024 spring-forward (2024-03-10 07:00:00 UTC) & fall-back (2024-11-03 06:00:00 UTC)
            utc_micros(2024, 3, 10, 7, 0, 0, 0),
            utc_micros(2024, 11, 3, 6, 0, 0, 0),
            // America/Santiago 2024 fall-back (2024-04-07 03:00:00 UTC) & spring-forward (2024-09-08 04:00:00 UTC)
            utc_micros(2024, 4, 7, 3, 0, 0, 0),
            utc_micros(2024, 9, 8, 4, 0, 0, 0),
            // America/Sao_Paulo last DST end (2019-02-17 02:00:00 UTC) & modern fixed offset
            utc_micros(2019, 2, 17, 2, 0, 0, 0),
            utc_micros(2024, 6, 15, 12, 0, 0, 0),
            // America/Argentina/Buenos_Aires last DST end (2009-03-15 02:00:00 UTC)
            utc_micros(2009, 3, 15, 2, 0, 0, 0),
            // America/Mexico_City last DST end (2022-10-30 07:00:00 UTC)
            utc_micros(2022, 10, 30, 7, 0, 0, 0),
            // Australia/Lord_Howe 30-min DST
            utc_micros(2024, 4, 6, 15, 0, 0, 0),
            utc_micros(2024, 10, 5, 15, 30, 0, 0),
        ];
        for t in dst_instants {
            timestamps.extend_from_slice(&[t - 1_000_000, t - 1, t, t + 1, t + 1_000_000]);
        }

        let source_zones = [
            Tz::UTC,
            Tz::Asia__Shanghai,
            Tz::America__New_York,
            Tz::America__Santiago,
            Tz::America__Argentina__Buenos_Aires,
        ];

        let ts_buf: Buffer<i64> = timestamps.clone().into();
        let n = timestamps.len();

        // 1. Scalar tz x Column ts (both all-active and mixed validity)
        for source_tz in source_zones {
            for &target in &test_zones {
                assert_equiv(
                    Value::Scalar(target.to_string()),
                    Value::Column(ts_buf.clone()),
                    source_tz,
                    n,
                    None,
                );
            }
            // Same single-season column to exercise the SIMD single-span fast path
            let single_season: Buffer<i64> = (0..1024)
                .map(|i| utc_micros(2024, 6, 1, 0, 0, 0, 0) + i * 60 * MICROS_PER_SEC)
                .collect();
            for &target in &test_zones {
                assert_equiv(
                    Value::Scalar(target.to_string()),
                    Value::Column(single_season.clone()),
                    source_tz,
                    single_season.len(),
                    None,
                );
            }
        }

        // 2. Column tz x Column ts (interleaved + clustered)
        let tz_vec: Vec<&str> = (0..n).map(|i| test_zones[i % test_zones.len()]).collect();
        let tz_col = build_string_col(&tz_vec);
        for source_tz in source_zones {
            assert_equiv(
                Value::Column(tz_col.clone()),
                Value::Column(ts_buf.clone()),
                source_tz,
                n,
                None,
            );
        }

        // 3. Column tz x Scalar ts
        for source_tz in source_zones {
            for &ts in &[
                TIMESTAMP_MIN,
                utc_micros(2024, 3, 10, 7, 0, 0, 0),
                utc_micros(2024, 7, 1, 12, 0, 0, 0),
                TIMESTAMP_MAX,
            ] {
                assert_equiv(
                    Value::Column(tz_col.clone()),
                    Value::Scalar(ts),
                    source_tz,
                    n,
                    None,
                );
            }
        }

        // 4. Scalar tz x Scalar ts
        for source_tz in source_zones {
            for &target in &test_zones {
                for &ts in &[
                    TIMESTAMP_MIN,
                    0,
                    utc_micros(2024, 11, 3, 5, 59, 59, 999_999),
                    TIMESTAMP_MAX,
                ] {
                    assert_equiv(
                        Value::Scalar(target.to_string()),
                        Value::Scalar(ts),
                        source_tz,
                        1,
                        None,
                    );
                }
            }
        }
    }

    #[test]
    fn test_nulls_inactive_rows_and_errors() {
        let mut validity = MutableBitmap::from_len_zeroed(6);
        validity.set(0, true);
        validity.set(2, true);
        validity.set(4, true);
        let validity: Bitmap = validity.into();

        // Inactive rows contain invalid tz names and extreme i64::MIN/MAX timestamps:
        // SkipInactiveRows must skip them without error or panic!
        let tz_col = build_string_col(&[
            "America/Argentina/Buenos_Aires",
            "NOT_A_TIMEZONE",
            "America/Sao_Paulo",
            "ALSO_INVALID",
            "UTC",
            "",
        ]);
        let ts_col: Buffer<i64> = vec![
            utc_micros(2024, 6, 1, 12, 0, 0, 0),
            i64::MIN,
            utc_micros(2024, 6, 1, 12, 0, 0, 0),
            i64::MAX,
            utc_micros(2024, 6, 1, 12, 0, 0, 0),
            i64::MIN,
        ]
        .into();

        assert_equiv(
            Value::Column(tz_col.clone()),
            Value::Column(ts_col.clone()),
            Tz::UTC,
            6,
            Some(validity.clone()),
        );
        assert_equiv(
            Value::Scalar("America/New_York".to_string()),
            Value::Column(ts_col.clone()),
            Tz::UTC,
            6,
            Some(validity.clone()),
        );
        // Invalid scalar tz with ALL rows inactive must NOT error
        let all_null = Bitmap::new_constant(false, 6);
        assert_equiv(
            Value::Scalar("NOT_A_TIMEZONE".to_string()),
            Value::Column(ts_col.clone()),
            Tz::UTC,
            6,
            Some(all_null.clone()),
        );
        assert_equiv(
            Value::Scalar("NOT_A_TIMEZONE".to_string()),
            Value::Scalar(i64::MIN),
            Tz::UTC,
            6,
            Some(all_null.clone()),
        );
        // Empty 0-row block with invalid scalar tz must NOT error
        assert_equiv(
            Value::Scalar("NOT_A_TIMEZONE".to_string()),
            Value::Column(Buffer::new()),
            Tz::UTC,
            0,
            None,
        );
        // Invalid scalar tz with mixed active/inactive rows errors ONLY on active rows
        assert_equiv(
            Value::Scalar("NOT_A_TIMEZONE".to_string()),
            Value::Column(ts_col.clone()),
            Tz::UTC,
            6,
            Some(validity.clone()),
        );
        // Invalid tz on active row inside Column tz
        let bad_col = build_string_col(&[
            "America/New_York",
            "IGNORED_BAD",
            "ACTIVE_BAD_TZ",
            "IGNORED_BAD_2",
            "UTC",
            "IGNORED_BAD_3",
        ]);
        assert_equiv(
            Value::Column(bad_col),
            Value::Column(ts_col.clone()),
            Tz::UTC,
            6,
            Some(validity.clone()),
        );
        // Column tz x Scalar ts with invalid active row & out-of-range active row
        let range_col = build_string_col(&[
            "Asia/Shanghai",    // active: TIMESTAMP_MAX + 8h -> out of range!
            "BAD_INACTIVE",     // inactive
            "America/New_York", // active: TIMESTAMP_MAX - 5h -> valid!
            "BAD_INACTIVE_2",   // inactive
            "ACTIVE_BAD_TZ",    // active: parse error
            "Asia/Shanghai",    // inactive
        ]);
        assert_equiv(
            Value::Column(range_col),
            Value::Scalar(TIMESTAMP_MAX),
            Tz::UTC,
            6,
            Some(validity),
        );

        // Verify exact error message strings
        let func_ctx = FunctionContext {
            tz: Tz::UTC,
            ..Default::default()
        };
        let generics = [];
        let mut ctx = make_ctx(&func_ctx, &generics, 1, None);
        let _ = eval_convert_timezone(
            Value::Scalar("Bogus/Zone".to_string()),
            Value::Scalar(0),
            &mut ctx,
        );
        assert!(matches!(
            ctx.errors,
            Some(EvalErrors::All(ref msg)) if msg.starts_with("cannot parse target `timezone`. ")
        ));

        let mut ctx2 = make_ctx(&func_ctx, &generics, 1, None);
        let _ = eval_convert_timezone(
            Value::Scalar("Asia/Shanghai".to_string()),
            Value::Scalar(TIMESTAMP_MAX),
            &mut ctx2,
        );
        assert_eq!(
            ctx2.errors,
            Some(EvalErrors::All(OUT_OF_RANGE_ERR.to_string()))
        );
    }

    #[test]
    fn test_high_cardinality_column_cache_eviction() {
        // More than CACHE_SLOTS (64) distinct timezones in one column to test probe/eviction!
        let zones: Vec<&str> = chrono_tz::TZ_VARIANTS
            .iter()
            .take(120)
            .map(|tz| tz.name())
            .collect();
        let mut tz_names = Vec::with_capacity(zones.len() * 3);
        let mut ts_vals = Vec::with_capacity(zones.len() * 3);
        for round in 0..3i64 {
            for (i, &name) in zones.iter().enumerate() {
                tz_names.push(name);
                // Span across winter and summer to also test DST span refresh on cache hit
                let base = if round == 1 {
                    utc_micros(2024, 7, 15, 12, 0, 0, 0)
                } else {
                    utc_micros(2024, 1, 15, 12, 0, 0, 0)
                };
                ts_vals.push(base + (i as i64) * 3600 * MICROS_PER_SEC);
            }
        }
        let tz_col = build_string_col(&tz_names);
        let ts_col: Buffer<i64> = ts_vals.into();
        let n = tz_names.len();
        assert_equiv(
            Value::Column(tz_col.clone()),
            Value::Column(ts_col.clone()),
            Tz::UTC,
            n,
            None,
        );
        assert_equiv(
            Value::Column(tz_col),
            Value::Column(ts_col),
            Tz::America__New_York,
            n,
            None,
        );
    }

    #[test]
    fn test_multithreaded_equivalence() {
        let multi_tz_zones = [
            "America/Argentina/Buenos_Aires",
            "America/Sao_Paulo",
            "America/Mexico_City",
            "America/Santiago",
            "America/Bogota",
            "America/Lima",
            "America/Montevideo",
            "UTC",
        ];
        let n = 4096;
        let tz_names: Vec<&str> = (0..n)
            .map(|i| multi_tz_zones[i % multi_tz_zones.len()])
            .collect();
        let tz_col = build_string_col(&tz_names);
        let ts_col: Buffer<i64> = (0..n)
            .map(|i| utc_micros(2024, 1, 1, 0, 0, 0, 0) + (i as i64) * 7200 * MICROS_PER_SEC)
            .collect();

        std::thread::scope(|s| {
            for t in 0..8 {
                let tz_col = tz_col.clone();
                let ts_col = ts_col.clone();
                s.spawn(move || {
                    let source_tz = if t % 2 == 0 {
                        Tz::UTC
                    } else {
                        Tz::America__New_York
                    };
                    assert_equiv(
                        Value::Column(tz_col),
                        Value::Column(ts_col),
                        source_tz,
                        n,
                        None,
                    );
                });
            }
        });
    }

    /// 10M-row release microbenchmark comparing legacy vs optimized `convert_timezone`.
    /// Run with:
    /// `cargo test --release -p databend-functions-scalar-datetime bench_convert_timezone_10m -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench_convert_timezone_10m() {
        const TOTAL_ROWS: usize = 10_000_000;
        const BLOCK_ROWS: usize = 65_536;
        let num_blocks = TOTAL_ROWS.div_ceil(BLOCK_ROWS);

        let multi_tz_zones = [
            "America/Argentina/Buenos_Aires",
            "America/Sao_Paulo",
            "America/Mexico_City",
            "America/Santiago",
            "America/Bogota",
            "America/Lima",
            "America/Montevideo",
            "UTC",
        ];

        // Realistic 2024 analytical timestamps spanning ~1 year (60s spacing per block, shifted per block)
        let base_ts = utc_micros(2024, 1, 1, 0, 0, 0, 0);
        let ts_block_single_season: Buffer<i64> = (0..BLOCK_ROWS)
            .map(|i| base_ts + (i as i64) * 60 * MICROS_PER_SEC) // ~45 days (single season)
            .collect();
        let ts_block_multi_season: Buffer<i64> = (0..BLOCK_ROWS)
            .map(|i| base_ts + (i as i64) * 500 * MICROS_PER_SEC) // ~1 year (crosses DST!)
            .collect();

        // Interleaved 8-tz column
        let multi_tz_interleaved_names: Vec<&str> = (0..BLOCK_ROWS)
            .map(|i| multi_tz_zones[i % multi_tz_zones.len()])
            .collect();
        let multi_tz_interleaved_col = build_string_col(&multi_tz_interleaved_names);

        // Clustered 8-tz column (sorted by region, 8192-row runs)
        let multi_tz_clustered_names: Vec<&str> = (0..BLOCK_ROWS)
            .map(|i| multi_tz_zones[(i * multi_tz_zones.len()) / BLOCK_ROWS])
            .collect();
        let multi_tz_clustered_col = build_string_col(&multi_tz_clustered_names);

        let run_case = |label: &str,
                        tz_val: Value<StringType>,
                        ts_val: Value<TimestampType>,
                        source_tz: Tz| {
            let func_ctx = FunctionContext {
                tz: source_tz,
                ..Default::default()
            };
            let generics = [];

            // Warmup LUTs once before timing
            {
                let mut ctx = make_ctx(&func_ctx, &generics, BLOCK_ROWS, None);
                let _ = eval_legacy(tz_val.clone(), ts_val.clone(), &mut ctx);
                let mut ctx2 = make_ctx(&func_ctx, &generics, BLOCK_ROWS, None);
                let _ = eval_convert_timezone(tz_val.clone(), ts_val.clone(), &mut ctx2);
            }

            let t0 = Instant::now();
            let mut old_checksum = 0i64;
            for _ in 0..num_blocks {
                let mut ctx = make_ctx(&func_ctx, &generics, BLOCK_ROWS, None);
                if let Value::Column(c) = eval_legacy(tz_val.clone(), ts_val.clone(), &mut ctx) {
                    old_checksum = old_checksum.wrapping_add(c[0]).wrapping_add(c[c.len() - 1]);
                }
            }
            let old_secs = t0.elapsed().as_secs_f64();

            let t1 = Instant::now();
            let mut new_checksum = 0i64;
            for _ in 0..num_blocks {
                let mut ctx = make_ctx(&func_ctx, &generics, BLOCK_ROWS, None);
                if let Value::Column(c) =
                    eval_convert_timezone(tz_val.clone(), ts_val.clone(), &mut ctx)
                {
                    new_checksum = new_checksum.wrapping_add(c[0]).wrapping_add(c[c.len() - 1]);
                }
            }
            let new_secs = t1.elapsed().as_secs_f64();
            assert_eq!(old_checksum, new_checksum, "checksum mismatch in {label}");

            let rows = (num_blocks * BLOCK_ROWS) as f64;
            let old_rps = rows / old_secs / 1e6;
            let new_rps = rows / new_secs / 1e6;
            println!(
                "{label:<52} | old: {old_rps:7.2}M/s ({old_secs:.3}s) | new: {new_rps:8.2}M/s ({new_secs:.3}s) | speedup: {:6.1}x",
                new_rps / old_rps
            );
        };

        println!("\n=== Single-thread 10M-row microbenchmark (65536-row blocks) ===");
        run_case(
            "Scalar Buenos_Aires (UTC -> fixed, 1 season)",
            Value::Scalar("America/Argentina/Buenos_Aires".to_string()),
            Value::Column(ts_block_single_season.clone()),
            Tz::UTC,
        );
        run_case(
            "Scalar Los_Angeles (UTC -> DST, 1 season)",
            Value::Scalar("America/Los_Angeles".to_string()),
            Value::Column(ts_block_single_season.clone()),
            Tz::UTC,
        );
        run_case(
            "Scalar Los_Angeles (UTC -> DST, crosses DST)",
            Value::Scalar("America/Los_Angeles".to_string()),
            Value::Column(ts_block_multi_season.clone()),
            Tz::UTC,
        );
        run_case(
            "Scalar Los_Angeles (Shanghai -> DST, crosses DST)",
            Value::Scalar("America/Los_Angeles".to_string()),
            Value::Column(ts_block_multi_season.clone()),
            Tz::Asia__Shanghai,
        );
        run_case(
            "Column 8-tz clustered (UTC, 1 season)",
            Value::Column(multi_tz_clustered_col.clone()),
            Value::Column(ts_block_single_season.clone()),
            Tz::UTC,
        );
        run_case(
            "Column 8-tz interleaved (UTC, 1 season)",
            Value::Column(multi_tz_interleaved_col.clone()),
            Value::Column(ts_block_single_season.clone()),
            Tz::UTC,
        );
        run_case(
            "Column 8-tz interleaved (UTC, crosses DST)",
            Value::Column(multi_tz_interleaved_col.clone()),
            Value::Column(ts_block_multi_season.clone()),
            Tz::UTC,
        );
        run_case(
            "Column 8-tz interleaved (New_York, crosses DST)",
            Value::Column(multi_tz_interleaved_col.clone()),
            Value::Column(ts_block_multi_season.clone()),
            Tz::America__New_York,
        );

        // Multi-threaded 8-thread contention benchmark (10M rows TOTAL across 8 threads)
        let run_mt = |label: &str,
                      threads: usize,
                      tz_val: Value<StringType>,
                      ts_val: Value<TimestampType>,
                      source_tz: Tz| {
            let blocks_per_thread = num_blocks / threads;
            let total_rows = (blocks_per_thread * threads * BLOCK_ROWS) as f64;
            let func_ctx = FunctionContext {
                tz: source_tz,
                ..Default::default()
            };

            let t0 = Instant::now();
            std::thread::scope(|s| {
                for _ in 0..threads {
                    let tz_val = tz_val.clone();
                    let ts_val = ts_val.clone();
                    let func_ctx = func_ctx.clone();
                    s.spawn(move || {
                        let generics = [];
                        for _ in 0..blocks_per_thread {
                            let mut ctx = make_ctx(&func_ctx, &generics, BLOCK_ROWS, None);
                            std::hint::black_box(eval_legacy(
                                tz_val.clone(),
                                ts_val.clone(),
                                &mut ctx,
                            ));
                        }
                    });
                }
            });
            let old_secs = t0.elapsed().as_secs_f64();

            let t1 = Instant::now();
            std::thread::scope(|s| {
                for _ in 0..threads {
                    let tz_val = tz_val.clone();
                    let ts_val = ts_val.clone();
                    let func_ctx = func_ctx.clone();
                    s.spawn(move || {
                        let generics = [];
                        for _ in 0..blocks_per_thread {
                            let mut ctx = make_ctx(&func_ctx, &generics, BLOCK_ROWS, None);
                            std::hint::black_box(eval_convert_timezone(
                                tz_val.clone(),
                                ts_val.clone(),
                                &mut ctx,
                            ));
                        }
                    });
                }
            });
            let new_secs = t1.elapsed().as_secs_f64();

            let old_rps = total_rows / old_secs / 1e6;
            let new_rps = total_rows / new_secs / 1e6;
            println!(
                "{label:<52} | old: {old_rps:7.2}M/s ({old_secs:.3}s) | new: {new_rps:8.2}M/s ({new_secs:.3}s) | speedup: {:6.1}x",
                new_rps / old_rps
            );
        };

        println!("\n=== Multi-threaded 8-thread 10M-row contention benchmark ===");
        run_mt(
            "8T Scalar Buenos_Aires (UTC, 1 season)",
            8,
            Value::Scalar("America/Argentina/Buenos_Aires".to_string()),
            Value::Column(ts_block_single_season.clone()),
            Tz::UTC,
        );
        run_mt(
            "8T Column 8-tz interleaved (UTC, 1 season)",
            8,
            Value::Column(multi_tz_interleaved_col),
            Value::Column(ts_block_single_season),
            Tz::UTC,
        );
    }
}
