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

//! `convert_timezone(target_timezone, src_timestamp)` shifts the instant by
//! `target_offset - source_offset`, so the target wall clock reads in the session timezone.
//!
//! The offset difference only changes at DST transitions. Each target zone caches the
//! interval over which it is constant, so most rows cost one comparison and one add.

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
use databend_common_expression::types::timestamp::MICROS_PER_SEC;
use databend_common_expression::types::timestamp::TIMESTAMP_MAX;
use databend_common_expression::types::timestamp::TIMESTAMP_MIN;
use databend_common_timezone::OffsetSpan;
use databend_common_timezone::offset_span_at;

const OUT_OF_RANGE_ERR: &str = "Invalid date: converted timestamp is out of range";
/// Bound on cached target zones per block; the cache is reset when it is full.
const MAX_CACHED_ZONES: usize = 64;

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
    let active_rows = active_rows.as_ref();
    let mut converter = Converter::new(ctx.func_ctx.tz);
    match (&target_tz, &src_timestamp) {
        (Value::Scalar(tz), Value::Scalar(ts)) => {
            if !runs_row(active_rows, true, 0) {
                return Value::Scalar(0);
            }
            match converter.span(tz, *ts) {
                Ok(span) => Value::Scalar(ts + span.delta),
                Err(err) => {
                    ctx.set_all_error(err);
                    Value::Scalar(0)
                }
            }
        }
        (Value::Scalar(tz), Value::Column(ts)) => {
            if let Some(shifted) = converter.shift_column(tz, ts, active_rows) {
                return Value::Column(shifted);
            }
            let ts = ts.as_slice();
            convert_rows::<true>(ts.len(), |_| tz, |row| ts[row], active_rows, converter, ctx)
        }
        (Value::Column(tz), Value::Scalar(ts)) => {
            // SAFETY: `row < tz.len()`.
            let tz_at = |row| unsafe { tz.index_unchecked(row) };
            convert_rows::<false>(tz.len(), tz_at, |_| *ts, active_rows, converter, ctx)
        }
        (Value::Column(tz), Value::Column(ts)) => {
            // SAFETY: `row < ts.len() == tz.len()`.
            let tz_at = |row| unsafe { tz.index_unchecked(row) };
            let ts = ts.as_slice();
            convert_rows::<false>(ts.len(), tz_at, |row| ts[row], active_rows, converter, ctx)
        }
    }
}

/// `SCALAR_TZ`: every row has the same timezone.
fn convert_rows<'a, const SCALAR_TZ: bool>(
    len: usize,
    tz: impl Fn(usize) -> &'a str,
    ts: impl Fn(usize) -> i64,
    active_rows: Option<&Bitmap>,
    mut converter: Converter<'a>,
    ctx: &mut EvalContext,
) -> Value<TimestampType> {
    // The span of the previous row, kept in registers for runs of one timezone and season.
    let mut last = ("", DeltaSpan::EMPTY);
    let output = (0..len)
        .map(|row| {
            if !runs_row(active_rows, false, row) {
                return 0;
            }
            let (tz, ts) = (tz(row), ts(row));
            if !((SCALAR_TZ || same_str(last.0, tz)) && last.1.contains(ts)) {
                match converter.span(tz, ts) {
                    Ok(span) => last = (tz, span),
                    Err(err) => {
                        ctx.set_error(row, err);
                        return 0;
                    }
                }
            }
            ts + last.1.delta
        })
        .collect();
    Value::Column(output)
}

/// UTC microsecond interval `[start, end]` over which the target minus source offset is
/// `delta` and `ts + delta` stays a valid timestamp.
#[derive(Clone, Copy)]
struct DeltaSpan {
    start: i64,
    end: i64,
    delta: i64,
}

impl DeltaSpan {
    const EMPTY: Self = Self {
        start: 1,
        end: 0,
        delta: 0,
    };

    fn new(source: OffsetSpan, target: OffsetSpan) -> Self {
        let delta =
            (i64::from(target.offset_seconds) - i64::from(source.offset_seconds)) * MICROS_PER_SEC;
        Self {
            start: (source.start_micros.max(target.start_micros)).max(TIMESTAMP_MIN - delta),
            end: (source.end_micros.min(target.end_micros)).min(TIMESTAMP_MAX - delta),
            delta,
        }
    }

    fn contains(&self, ts: i64) -> bool {
        self.start <= ts && ts <= self.end
    }
}

/// A scalar timezone is the same `&str` on every row.
fn same_str(a: &str, b: &str) -> bool {
    std::ptr::eq(a, b) || a == b
}

struct Zone<'a> {
    name: &'a str,
    tz: Tz,
    span: DeltaSpan,
}

struct Converter<'a> {
    source_tz: Tz,
    source_span: OffsetSpan,
    zones: Vec<Zone<'a>>,
    /// Last used zone by name length, which tells most timezone names apart.
    by_len: [usize; 32],
}

impl<'a> Converter<'a> {
    fn new(source_tz: Tz) -> Self {
        Self {
            source_tz,
            source_span: OffsetSpan::EMPTY,
            zones: Vec::new(),
            by_len: [0; 32],
        }
    }

    /// The span of `tz` containing `ts`.
    #[inline(always)]
    fn span(&mut self, tz: &'a str, ts: i64) -> Result<DeltaSpan, String> {
        let span = match self.zones.get(self.by_len[tz.len() % 32]) {
            Some(zone) if same_str(zone.name, tz) && zone.span.contains(ts) => zone.span,
            _ => self.span_at(tz, ts)?,
        };
        match span.contains(ts) {
            true => Ok(span),
            false => Err(OUT_OF_RANGE_ERR.to_string()),
        }
    }

    /// Shifts the whole column by one add when all active rows share one offset difference.
    fn shift_column(
        &mut self,
        tz: &'a str,
        ts: &Buffer<i64>,
        active_rows: Option<&Bitmap>,
    ) -> Option<Buffer<i64>> {
        let active = |(row, ts): (usize, &i64)| runs_row(active_rows, false, row).then_some(*ts);
        let first = ts.iter().enumerate().find_map(active)?;
        let (min, max) = match active_rows {
            None => ts
                .iter()
                .fold((first, first), |(min, max), &ts| (min.min(ts), max.max(ts))),
            Some(_) => (ts.iter().enumerate().filter_map(active))
                .fold((first, first), |(min, max), ts| (min.min(ts), max.max(ts))),
        };
        let span = self.span_at(tz, min).ok()?;
        if span.contains(min) && span.contains(max) {
            if span.delta == 0 {
                return Some(ts.clone());
            }
            return Some(ts.iter().map(|ts| ts.wrapping_add(span.delta)).collect());
        }
        // Inactive rows may hold any value, out of every span.
        if active_rows.is_some() {
            return None;
        }
        let mut span = span;
        let mut shifted = Vec::with_capacity(ts.len());
        for &ts in ts.iter() {
            if !span.contains(ts) {
                span = self.span(tz, ts).ok()?;
            }
            shifted.push(ts + span.delta);
        }
        Some(shifted.into())
    }

    /// The span of `tz` containing `ts`, or the closest one if `ts + delta` is out of range.
    #[inline(never)]
    fn span_at(&mut self, tz: &'a str, ts: i64) -> Result<DeltaSpan, String> {
        let idx = self.zone_index(tz)?;
        let zone = &mut self.zones[idx];
        if !zone.span.contains(ts) {
            if !self.source_span.contains(ts) {
                self.source_span = offset_span_at(&self.source_tz, ts);
            }
            zone.span = DeltaSpan::new(self.source_span, offset_span_at(&zone.tz, ts));
        }
        Ok(zone.span)
    }

    fn zone_index(&mut self, tz: &'a str) -> Result<usize, String> {
        let slot = tz.len() % 32;
        let cached = Some(self.by_len[slot]).filter(|&idx| {
            self.zones
                .get(idx)
                .is_some_and(|zone| same_str(zone.name, tz))
        });
        let idx = match cached.or_else(|| self.zones.iter().position(|zone| zone.name == tz)) {
            Some(idx) => idx,
            None => {
                let parsed = tz
                    .parse::<Tz>()
                    .map_err(|e| format!("cannot parse target `timezone`. {e}"))?;
                if self.zones.len() == MAX_CACHED_ZONES {
                    self.zones.clear();
                }
                self.zones.push(Zone {
                    name: tz,
                    tz: parsed,
                    span: DeltaSpan::EMPTY,
                });
                self.zones.len() - 1
            }
        };
        self.by_len[slot] = idx;
        Ok(idx)
    }
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use chrono::TimeZone;
    use databend_common_column::bitmap::MutableBitmap;
    use databend_common_expression::EvalErrors;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::try_vectorize_with_builder_2_arg_with_policy;
    use databend_common_expression::types::string::StringColumn;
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
}
